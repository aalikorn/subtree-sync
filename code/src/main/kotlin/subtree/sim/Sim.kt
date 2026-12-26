package subtree.sim

import subtree.model.ALL_ENTITIES
import subtree.model.BALANCE
import subtree.model.Change
import subtree.model.HISTORY
import subtree.model.OFFERS
import subtree.model.ORDER
import subtree.model.OTHER
import subtree.model.PROFILE
import subtree.model.offerText
import subtree.model.profileText
import subtree.model.Op
import subtree.model.RenderReport
import subtree.model.SCREEN_ENTITIES
import subtree.model.Txn
import subtree.model.Value
import subtree.model.apply
import subtree.model.initialValue
import subtree.protocol.ClientProtocol
import subtree.protocol.Delivery
import subtree.protocol.Ingest
import subtree.protocol.IngestEnv
import subtree.protocol.ScreenStep
import subtree.protocol.StoreSnapshot
import subtree.protocol.Strategy
import subtree.protocol.ToClient
import subtree.protocol.ToServer
import subtree.protocol.newClient
import subtree.protocol.newDelivery
import subtree.protocol.newIngest
import java.util.PriorityQueue
import java.util.SplittableRandom

enum class Fault { NONE, F1, F2, F3, F4, F5 }

/** P1 — все сущности экрана в одной партиции; P2 — у каждой сущности своя партиция. */
enum class Partitioning { P1, P2 }

/** Параметры сценария. Значения по умолчанию — пилотные, их фиксирует предрегистрация. */
data class Scenario(
    val strategy: Strategy,
    val fault: Fault,
    val partitioning: Partitioning,
    val seed: Long,
    val durationMs: Double = 60_000.0,
    val warmupMs: Double = 3_000.0,
    val faultStartMs: Double = 20_000.0,
    val faultDurationMs: Double = defaultFaultDuration(fault),
    val txPerSec: Double = 20.0,
    /** Доля транзакций, меняющих холодные поддеревья: витрину предложений и профиль. */
    val offersShare: Double = 0.002,
    val profileShare: Double = 0.0005,
    /** Пропускная способность канала до клиента, кбит/с (слабая мобильная сеть). */
    val linkKbps: Double = 1_000.0,
    val clients: Int = 3,
    val replLagMs: Double = 3.0,
    val fetchLagMeanMs: Double = 8.0,
    val pollMs: Double = 5.0,
    val commitIntervalMs: Double = 1_000.0,
    val linkBaseMs: Double = 20.0,
    val linkJitterMeanMs: Double = 10.0,
    val storeLatencyMs: Double = 15.0,
    val reconcileMs: Double = 500.0,
    val holdTimeoutMs: Double = 300.0,
    val historyLimit: Int = 200,
    val reconnectRetryMs: Double = 500.0,
) {
    val faultEndMs get() = faultStartMs + faultDurationMs
}

fun defaultFaultDuration(f: Fault): Double = when (f) {
    Fault.NONE -> 0.0
    Fault.F1 -> 5_000.0   // разрыв сети до лидера партиции
    Fault.F2 -> 300.0     // окно, в котором записи при acks=1 подтверждены, но потеряны
    Fault.F3 -> 3_000.0   // ребалансировка группы консьюмеров
    Fault.F4 -> 5_000.0   // сервер интерфейса не работает
    Fault.F5 -> 10_000.0  // клиенты отключены
}

/** Отправленное клиенту сообщение (для M4). */
data class Sent(val t: Double, val client: Int, val bytes: Int, val recovery: Boolean)

data class RunResult(
    val scenario: Scenario,
    val journal: List<Txn>,
    val reports: List<RenderReport>,
    val sent: List<Sent>,
)

/** Дискретно-событийный симулятор цепочки «источник — Kafka — сервер интерфейса — клиенты». */
class Simulation(private val sc: Scenario) {
    private var now = 0.0
    private var evSeq = 0L
    private data class Ev(val t: Double, val seq: Long, val action: () -> Unit)
    private val queue = PriorityQueue<Ev>(compareBy<Ev>({ it.t }, { it.seq }))
    private fun at(t: Double, action: () -> Unit) { queue += Ev(maxOf(t, now), evSeq++, action) }
    private fun after(d: Double, action: () -> Unit) = at(now + d, action)

    // Отдельные потоки случайных чисел: нагрузка одинакова для всех стратегий при одном зерне.
    private val rngLoad = SplittableRandom(sc.seed)
    private val rngNet = SplittableRandom(sc.seed * 31 + 7)
    private fun exp(rng: SplittableRandom, mean: Double) = -mean * kotlin.math.ln(1.0 - rng.nextDouble())

    private val journal = ArrayList<Txn>()
    private val reports = ArrayList<RenderReport>()
    private val sent = ArrayList<Sent>()

    // ---------- Источник: журнал, хранилище и outbox в одной локальной транзакции ----------
    private val storeValues = HashMap<String, Value>().apply { ALL_ENTITIES.forEach { put(it, initialValue(it)) } }
    private val storeSeqs = HashMap<String, Int>().apply { ALL_ENTITIES.forEach { put(it, 0) } }
    private var storeQ = 0L
    private var g = 0L
    private var lastRelayT = 0.0

    private fun storeSnapshot() = StoreSnapshot(
        storeQ,
        SCREEN_ENTITIES.associateWith { storeSeqs.getValue(it) },
        SCREEN_ENTITIES.associateWith { storeValues.getValue(it) },
    )

    private fun generateTxn() {
        g += 1
        val r = rngLoad.nextDouble()
        val ops: List<Pair<String, Op>> = when {
            r < 0.38 -> { val a = 1 + rngLoad.nextInt(200).toLong(); listOf(BALANCE to Op.Add(-a), HISTORY to Op.Append("pay$g:-$a")) }
            r < 0.52 -> { val a = 1 + rngLoad.nextInt(500).toLong(); listOf(BALANCE to Op.Add(a), HISTORY to Op.Append("dep$g:+$a")) }
            r < 0.76 -> listOf(ORDER to Op.SetStr(listOf("PAID", "PACKED", "SHIPPED", "DELIVERED")[rngLoad.nextInt(4)] + "#$g"))
            r < 0.76 + sc.offersShare -> listOf(OFFERS to Op.Append(offerText(g)))
            r < 0.76 + sc.offersShare + sc.profileShare -> listOf(PROFILE to Op.SetStr(profileText(g)))
            else -> listOf(OTHER to Op.Add(1))
        }
        val screenParts = ops.count { it.first in SCREEN_ENTITIES }
        val q = if (screenParts > 0) ++storeQ else 0L
        val changes = ops.map { (e, op) ->
            val seq = storeSeqs.getValue(e) + 1
            storeSeqs[e] = seq
            storeValues[e] = storeValues.getValue(e).apply(op)
            Change(g, q, e, seq, op, screenParts)
        }
        journal += Txn(g, q, now, changes, changes.associate { it.entity to storeValues.getValue(it.entity) })
        // Ретранслятор outbox публикует записи с небольшой задержкой, строго в порядке outbox.
        val publishAt = maxOf(lastRelayT, now + 1.0 + exp(rngNet, 1.0))
        lastRelayT = publishAt
        changes.forEach { c -> at(publishAt) { publish(c) } }
        after(exp(rngLoad, 1000.0 / sc.txPerSec)) { if (now < sc.durationMs) generateTxn() }
    }

    // ---------- Kafka ----------
    private inner class Rec(val change: Change, val readyT: Double)
    private inner class Partition {
        val log = ArrayList<Rec>()
        var position = 0
        var committed = 0
        var lastReady = 0.0
        var unreachable = false
        val backlog = ArrayList<Change>()
        var lossUntil = -1.0
        var lossFrom = -1.0
        var lastPublishT = -1.0
    }
    private val partitions = List(if (sc.partitioning == Partitioning.P1) 1 else ALL_ENTITIES.size) { Partition() }
    private fun partitionOf(e: String) = if (sc.partitioning == Partitioning.P1) 0 else ALL_ENTITIES.indexOf(e)

    private fun publish(c: Change) {
        val p = partitions[partitionOf(c.entity)]
        if (p.unreachable) { p.backlog += c; return } // продюсер повторяет отправку после восстановления
        if (now >= p.lossFrom && now < p.lossUntil) return // F2: подтверждено при acks=1, но потеряно
        // Записи, отправленные в партицию одним пакетом, становятся видны консьюмеру вместе.
        val ready = if (now == p.lastPublishT) p.lastReady
        else maxOf(p.lastReady, now + sc.replLagMs + exp(rngNet, sc.fetchLagMeanMs))
        p.lastReady = ready
        p.lastPublishT = now
        p.log += Rec(c, ready)
    }

    // ---------- Сервер интерфейса ----------
    private var serverUp = true
    private var consumerActive = true
    private var compacted: StoreSnapshot? = null
    private val sessions = HashSet<Int>()

    private val env = object : IngestEnv {
        override fun now() = now
        override fun fetchEntity(entity: String) {
            val epoch = serverEpoch
            after(sc.storeLatencyMs / 2) {
                val seq = storeSeqs.getValue(entity); val v = storeValues.getValue(entity)
                after(sc.storeLatencyMs / 2) { if (serverUp && epoch == serverEpoch) deliverSteps(ingest.onEntitySnapshot(entity, seq, v)) }
            }
        }
        override fun fetchScreen() {
            val epoch = serverEpoch
            after(sc.storeLatencyMs / 2) {
                val s = storeSnapshot()
                after(sc.storeLatencyMs / 2) { if (serverUp && epoch == serverEpoch) deliverSteps(ingest.onScreenSnapshot(s)) }
            }
        }
    }
    private var serverEpoch = 0
    private val ingest: Ingest = newIngest(sc.strategy, env, sc.holdTimeoutMs)
    private val delivery: Delivery = newDelivery(sc.strategy, sc.historyLimit)

    private fun deliverSteps(steps: List<ScreenStep>) {
        if (steps.isEmpty()) return
        for (step in steps) for (m in delivery.onStep(step, ingest)) for (c in sessions) sendToClient(c, m)
        // S5: состояние пишется в компактный топик после каждого применения.
        if (sc.strategy == Strategy.S5) compacted = ingest.snapshot()
    }

    private fun poll() {
        if (serverUp && consumerActive) {
            val order = partitions.indices.shuffled(java.util.Random(rngNet.nextLong()))
            for (i in order) {
                val p = partitions[i]
                if (p.unreachable) continue
                while (p.position < p.log.size && p.log[p.position].readyT <= now) {
                    deliverSteps(ingest.onRecord(p.log[p.position].change))
                    p.position++
                }
            }
            deliverSteps(ingest.onTick())
        }
        if (now < sc.durationMs) after(sc.pollMs) { poll() }
    }

    private fun commit() {
        if (serverUp && consumerActive) partitions.forEach { it.committed = it.position }
        if (now < sc.durationMs) after(sc.commitIntervalMs) { commit() }
    }

    private fun reconcile() {
        if (serverUp) {
            val s = storeSnapshot()
            val epoch = serverEpoch
            after(sc.storeLatencyMs) { if (serverUp && epoch == serverEpoch) ingest.onReconcile(s) }
        }
        if (now < sc.durationMs) after(sc.reconcileMs) { reconcile() }
    }

    private fun onServerRequest(client: Int, req: ToServer) {
        if (!serverUp) return
        if (req is subtree.protocol.Hello) sessions += client
        if (client !in sessions) return
        for (m in delivery.onRequest(req, ingest)) sendToClient(client, m)
    }

    // ---------- Клиенты и связь ----------
    private inner class ClientNode(val id: Int) {
        val proto: ClientProtocol = newClient(sc.strategy)
        var linkEpoch = 0
        var connected = false
        var lastArrival = 0.0
        var lastSendT = -1.0
        var lastServerArrival = 0.0
        var lastShown: Map<String, Value> = emptyMap()

        fun connect() {
            if (connected) return
            connected = true
            linkEpoch++
            sendToServer(proto.hello())
        }

        fun disconnect() {
            connected = false
            linkEpoch++
            sessions -= id
        }

        fun sendToServer(m: ToServer) {
            val epoch = linkEpoch
            val arrive = maxOf(lastServerArrival, now + sc.linkBaseMs + exp(rngNet, sc.linkJitterMeanMs))
            lastServerArrival = arrive
            at(arrive) {
                if (connected && epoch == linkEpoch) {
                    if (serverUp) onServerRequest(id, m) else at(now + sc.reconnectRetryMs) { if (connected && epoch == linkEpoch) sendToServer(proto.hello()) }
                }
            }
        }

        fun receive(m: ToClient) {
            proto.onMessage(m).forEach { sendToServer(it) }
            val d = proto.display
            if (d.isNotEmpty() && d != lastShown) {
                lastShown = HashMap(d)
                reports += RenderReport(now, id, lastShown)
            }
        }
    }
    private val clients = List(sc.clients) { ClientNode(it) }

    private fun sendToClient(client: Int, m: ToClient) {
        val c = clients[client]
        if (!c.connected) return
        sent += Sent(now, client, m.bytes(), m.recovery)
        val epoch = c.linkEpoch
        // Сообщения, отправленные в один момент, уходят одним кадром; время передачи
        // зависит от размера и пропускной способности канала.
        val transmit = m.bytes() * 8.0 / sc.linkKbps
        val arrive = if (now == c.lastSendT) c.lastArrival + transmit
        else maxOf(c.lastArrival, now + sc.linkBaseMs + exp(rngNet, sc.linkJitterMeanMs)) + transmit
        c.lastArrival = arrive
        c.lastSendT = now
        at(arrive) { if (c.connected && epoch == c.linkEpoch) c.receive(m) }
    }

    // ---------- Сбои ----------
    private fun scheduleFault() {
        val fs = sc.faultStartMs; val fe = sc.faultEndMs
        val target = partitions[partitionOf(BALANCE)]
        when (sc.fault) {
            Fault.NONE -> {}
            Fault.F1 -> {
                at(fs) { target.unreachable = true }
                at(fe) { target.unreachable = false; val b = ArrayList(target.backlog); target.backlog.clear(); b.forEach { publish(it) } }
            }
            Fault.F2 -> { target.lossFrom = fs; target.lossUntil = fe }
            Fault.F3 -> {
                at(fs) { consumerActive = false }
                at(fe) { partitions.forEach { it.position = it.committed }; consumerActive = true }
            }
            Fault.F4 -> {
                at(fs) {
                    serverUp = false; serverEpoch++; sessions.clear()
                    clients.forEach { it.disconnect() }
                }
                at(fe) {
                    serverUp = true
                    partitions.forEach { it.position = it.committed }
                    ingest.restore(storeSnapshot(), compacted)
                    delivery.reset()
                    consumerActive = true
                }
                // клиенты переподключаются с повторами, пока сервер не поднимется
                clients.forEach { c -> at(fs + sc.reconnectRetryMs) { retryConnect(c) } }
            }
            Fault.F5 -> {
                at(fs) { clients.forEach { it.disconnect() } }
                at(fe) { clients.forEach { it.connect() } }
            }
        }
    }

    private fun retryConnect(c: ClientNode) {
        if (serverUp) c.connect() else at(now + sc.reconnectRetryMs * (0.8 + 0.4 * rngNet.nextDouble())) { retryConnect(c) }
    }

    fun run(): RunResult {
        at(0.0) { generateTxn() }
        at(0.0) { poll() }
        at(sc.commitIntervalMs) { commit() }
        at(sc.reconcileMs) { reconcile() }
        clients.forEach { c -> at(100.0 + 50.0 * c.id) { c.connect() } }
        scheduleFault()
        while (queue.isNotEmpty()) {
            val ev = queue.poll()
            if (ev.t > sc.durationMs) break
            now = ev.t
            ev.action()
        }
        return RunResult(sc, journal, reports, sent)
    }
}
