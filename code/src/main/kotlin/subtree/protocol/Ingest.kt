package subtree.protocol

import subtree.model.Change
import subtree.model.SCREEN_ENTITIES
import subtree.model.Value
import subtree.model.apply
import subtree.model.initialValue

/** Побочные эффекты обработки потока: запросы к хранилищу авторитетного состояния. */
interface IngestEnv {
    fun now(): Double
    fun fetchEntity(entity: String)
    fun fetchScreen()
}

/** Снимок из хранилища авторитетного состояния. */
data class StoreSnapshot(val q: Long, val seqs: Map<String, Int>, val values: Map<String, Value>)

/** Если ответ хранилища не пришёл за это время, запрос повторяется. */
const val FETCH_TIMEOUT_MS = 1_000.0

/**
 * Обработка потока Kafka на сервере интерфейса: из записей об изменениях строится
 * состояние экрана. Каждый вызов возвращает шаги экрана, которые надо доставить клиентам.
 */
abstract class Ingest(protected val env: IngestEnv) : ScreenView {
    protected val vals = HashMap<String, Value>()
    protected val sq = HashMap<String, Int>()
    protected var screenQ = 0L
    override val values: Map<String, Value> get() = vals
    override val seqs: Map<String, Int> get() = sq
    override val q: Long get() = screenQ

    init { resetToInitial() }

    protected fun resetToInitial() {
        vals.clear(); sq.clear(); screenQ = 0
        SCREEN_ENTITIES.forEach { vals[it] = initialValue(it); sq[it] = 0 }
    }

    abstract fun onRecord(c: Change): List<ScreenStep>
    open fun onEntitySnapshot(entity: String, seq: Int, value: Value): List<ScreenStep> = emptyList()
    open fun onScreenSnapshot(s: StoreSnapshot): List<ScreenStep> = emptyList()
    open fun onTick(): List<ScreenStep> = emptyList()
    /** Периодическая сверка с вектором версий хранилища (период Δ). */
    open fun onReconcile(store: StoreSnapshot) {}
    /** Восстановление после перезапуска сервера интерфейса. */
    abstract fun restore(store: StoreSnapshot, compacted: StoreSnapshot?)

    /** Состояние для компактного топика (S5): то, что сервер уже обработал. */
    fun snapshot(): StoreSnapshot = StoreSnapshot(screenQ, HashMap(sq), HashMap(vals))

    protected fun setEntity(e: String, seq: Int, v: Value): EntityChange {
        val ch = EntityChange(e, sq.getValue(e), seq, vals.getValue(e), v)
        sq[e] = seq; vals[e] = v
        return ch
    }
}

/** S1: применяет каждую запись как есть. Дубли и пропуски не замечает, после перезапуска начинает с начальных значений. */
class NaiveIngest(env: IngestEnv) : Ingest(env) {
    override fun onRecord(c: Change): List<ScreenStep> {
        if (c.entity !in vals) return emptyList()
        val ch = setEntity(c.entity, c.seq, vals.getValue(c.entity).apply(c.op))
        return listOf(ScreenStep(screenQ, screenQ, listOf(ch)))
    }

    override fun restore(store: StoreSnapshot, compacted: StoreSnapshot?) = resetToInitial()
}

/**
 * S4 и S5: версия сущности без пропусков. Дубли отбрасываются, пропуск обнаруживается
 * по скачку версии или по сверке с хранилищем и закрывается снимком одной сущности.
 */
class EntityIngest(env: IngestEnv, private val restoreFromCompacted: Boolean) : Ingest(env) {
    /** Сущности, для которых запрошен снимок, и время запроса. */
    private val fetching = HashMap<String, Double>()

    private fun fetch(e: String) {
        if (e in fetching) return
        fetching[e] = env.now()
        env.fetchEntity(e)
    }

    override fun onTick(): List<ScreenStep> {
        for ((e, since) in fetching.entries.toList()) {
            if (env.now() - since >= FETCH_TIMEOUT_MS) { fetching[e] = env.now(); env.fetchEntity(e) } // повтор
        }
        return emptyList()
    }
    private val buffer = HashMap<String, java.util.TreeMap<Int, Change>>()
    private val suspect = HashMap<String, Int>()

    override fun onRecord(c: Change): List<ScreenStep> {
        val e = c.entity
        if (e !in vals) return emptyList()
        if (c.seq <= sq.getValue(e)) return emptyList() // дубль
        buffer.getOrPut(e) { java.util.TreeMap() }[c.seq] = c
        if (e in fetching) return emptyList()
        return drain(e)
    }

    private fun drain(e: String): List<ScreenStep> {
        val b = buffer[e] ?: return emptyList()
        val steps = ArrayList<ScreenStep>()
        while (b.isNotEmpty()) {
            val first = b.firstKey()
            val cur = sq.getValue(e)
            when {
                first <= cur -> b.remove(first)
                first == cur + 1 -> {
                    val c = b.remove(first)!!
                    steps += ScreenStep(screenQ, screenQ, listOf(setEntity(e, c.seq, vals.getValue(e).apply(c.op))))
                }
                else -> { // пропуск: запросить снимок сущности
                    fetch(e)
                    break
                }
            }
        }
        return steps
    }

    override fun onEntitySnapshot(entity: String, seq: Int, value: Value): List<ScreenStep> {
        fetching.remove(entity)
        val steps = ArrayList<ScreenStep>()
        if (seq > sq.getValue(entity)) steps += ScreenStep(screenQ, screenQ, listOf(setEntity(entity, seq, value)))
        steps += drain(entity)
        return steps
    }

    override fun onReconcile(store: StoreSnapshot) {
        for (e in SCREEN_ENTITIES) {
            val local = sq.getValue(e)
            if (store.seqs.getValue(e) > local && e !in fetching) {
                // отставание, которое держится две сверки подряд, считается потерей
                if (suspect[e] == local) fetch(e) else suspect[e] = local
            } else suspect.remove(e)
        }
    }

    override fun restore(store: StoreSnapshot, compacted: StoreSnapshot?) {
        fetching.clear(); buffer.clear(); suspect.clear()
        val src = if (restoreFromCompacted && compacted != null) compacted else store
        resetToInitial()
        SCREEN_ENTITIES.forEach { vals[it] = src.values.getValue(it); sq[it] = src.seqs.getValue(it) }
    }
}

/**
 * S3: одна версия экрана q, назначенная источником. Экранная транзакция применяется
 * целиком и строго по порядку q. Если следующая транзакция не пришла за [holdTimeoutMs],
 * сервер берёт полный снимок экрана из хранилища.
 */
class ScreenIngest(env: IngestEnv, private val holdTimeoutMs: Double) : Ingest(env) {
    private val pending = java.util.TreeMap<Long, HashMap<String, Change>>()
    private var holdSince: Double? = null
    private var fetching = false
    private var fetchSince = 0.0
    private var suspect: Long? = null

    private fun fetch() {
        if (fetching) return
        fetching = true; fetchSince = env.now(); env.fetchScreen()
    }

    override fun onRecord(c: Change): List<ScreenStep> {
        if (c.entity !in vals || c.q == 0L) return emptyList()
        if (c.q <= screenQ) return emptyList() // дубль
        pending.getOrPut(c.q) { HashMap() }[c.entity] = c
        return drain()
    }

    private fun drain(): List<ScreenStep> {
        val steps = ArrayList<ScreenStep>()
        while (!fetching) {
            val next = pending[screenQ + 1] ?: break
            val parts = next.values.first().screenParts
            if (next.size < parts) break
            pending.remove(screenQ + 1)
            val from = screenQ
            val changes = next.values.sortedBy { it.entity }.map { setEntity(it.entity, it.seq, vals.getValue(it.entity).apply(it.op)) }
            screenQ = from + 1
            steps += ScreenStep(from, screenQ, changes)
        }
        while (pending.isNotEmpty() && pending.firstKey() <= screenQ) pending.pollFirstEntry()
        holdSince = when {
            pending.isEmpty() -> null
            steps.isNotEmpty() || holdSince == null -> env.now()
            else -> holdSince
        }
        return steps
    }

    override fun onTick(): List<ScreenStep> {
        if (fetching && env.now() - fetchSince >= FETCH_TIMEOUT_MS) { fetchSince = env.now(); env.fetchScreen() } // повтор
        val since = holdSince ?: return emptyList()
        if (env.now() - since >= holdTimeoutMs) fetch()
        return emptyList()
    }

    override fun onScreenSnapshot(s: StoreSnapshot): List<ScreenStep> {
        fetching = false
        val steps = ArrayList<ScreenStep>()
        if (s.q > screenQ) {
            val from = screenQ
            val changes = SCREEN_ENTITIES.filter { s.seqs.getValue(it) != sq.getValue(it) }
                .map { setEntity(it, s.seqs.getValue(it), s.values.getValue(it)) }
            screenQ = s.q
            steps += ScreenStep(from, screenQ, changes)
        }
        holdSince = null
        steps += drain()
        return steps
    }

    override fun onReconcile(store: StoreSnapshot) {
        if (store.q > screenQ && !fetching) {
            if (suspect == screenQ) fetch() else suspect = screenQ
        } else suspect = null
    }

    override fun restore(store: StoreSnapshot, compacted: StoreSnapshot?) {
        pending.clear(); holdSince = null; fetching = false; suspect = null
        resetToInitial()
        screenQ = store.q
        SCREEN_ENTITIES.forEach { vals[it] = store.values.getValue(it); sq[it] = store.seqs.getValue(it) }
    }
}

fun newIngest(s: Strategy, env: IngestEnv, holdTimeoutMs: Double): Ingest = when (s) {
    Strategy.S1 -> NaiveIngest(env)
    Strategy.S3 -> ScreenIngest(env, holdTimeoutMs)
    Strategy.S4 -> EntityIngest(env, restoreFromCompacted = false)
    Strategy.S5 -> EntityIngest(env, restoreFromCompacted = true)
}
