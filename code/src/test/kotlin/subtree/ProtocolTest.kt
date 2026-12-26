package subtree

import subtree.model.BALANCE
import subtree.model.HISTORY
import subtree.model.OFFERS
import subtree.model.ORDER
import subtree.model.Op
import subtree.model.SCREEN_ENTITIES
import subtree.model.Value
import subtree.model.apply
import subtree.model.initialValue
import subtree.protocol.EntityChange
import subtree.protocol.Hello
import subtree.protocol.ResyncSubtree
import subtree.protocol.ScreenPatch
import subtree.protocol.ScreenStep
import subtree.protocol.ScreenVersionClient
import subtree.protocol.ScreenVersionDelivery
import subtree.protocol.ScreenView
import subtree.protocol.SubtreePatch
import subtree.protocol.SubtreeVersionClient
import subtree.protocol.SubtreeVersionDelivery
import subtree.protocol.ToClient
import subtree.protocol.ToServer
import java.util.SplittableRandom
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Локальный детерминированный стенд протокола без Kafka и чекера (раздел 1.8):
 * поток патчей искажается дублями, пропусками и перестановками, проверяются инварианты.
 */
class ProtocolTest {
    private class Truth : ScreenView {
        override val values = HashMap<String, Value>().apply { SCREEN_ENTITIES.forEach { put(it, initialValue(it)) } }
        override val seqs = HashMap<String, Int>().apply { SCREEN_ENTITIES.forEach { put(it, 0) } }
        override var q = 0L
        /** История значений каждой сущности по версиям: для проверки безопасности. */
        val history = HashMap<String, MutableList<Value>>().apply { SCREEN_ENTITIES.forEach { put(it, mutableListOf(initialValue(it))) } }

        fun step(rng: SplittableRandom, g: Int): ScreenStep {
            val ops = when (rng.nextInt(4)) {
                0 -> listOf(BALANCE to Op.Add(-1L - rng.nextInt(50), g.toLong()), HISTORY to Op.Append("pay$g"))
                1 -> listOf(HISTORY to Op.Append("note$g"))
                2 -> listOf(OFFERS to Op.Append("offer$g"))
                else -> listOf(ORDER to Op.SetStr("S#$g"))
            }
            val from = q
            val changes = ops.map { (e, op) ->
                val old = values.getValue(e); val nv = old.apply(op); val os = seqs.getValue(e)
                values[e] = nv; seqs[e] = os + 1; history.getValue(e) += nv
                EntityChange(e, os, os + 1, old, nv)
            }
            q += 1
            return ScreenStep(from, q, changes)
        }
    }

    /** Искажает поток: пропуски, дубли, перестановки соседних сообщений. */
    private fun perturb(stream: List<ToClient>, rng: SplittableRandom): List<ToClient> {
        val out = ArrayList<ToClient>()
        for (m in stream) {
            when (rng.nextInt(10)) {
                0 -> {} // пропуск
                1 -> { out += m; out += m } // дубль
                else -> out += m
            }
            if (out.size >= 2 && rng.nextInt(8) == 0) { val a = out.removeAt(out.size - 1); out.add(out.size - 1, a) }
        }
        return out
    }

    /** Отвечает на запросы восстановления, пока клиент их отправляет. Приветствие не используется. */
    private fun answer(requests: List<ToServer>, onRequest: (ToServer) -> List<ToClient>, client: (ToClient) -> List<ToServer>) {
        var pending = requests
        var rounds = 0
        while (pending.isNotEmpty()) {
            check(rounds++ < 20) { "восстановление не завершается" }
            pending = pending.flatMap { r -> onRequest(r).flatMap(client) }
        }
    }

    @Test
    fun `S4 stays safe and monotonic on a perturbed stream and never gets stuck`() {
        repeat(300) { seed ->
            val rng = SplittableRandom(seed.toLong())
            val truth = Truth()
            val delivery = SubtreeVersionDelivery(historyBytes = 3_000)
            val client = SubtreeVersionClient()
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            val maxSeen = HashMap<String, Int>()
            for (i in 1..60) {
                val msgs = delivery.onStep(truth.step(rng, i), truth)
                for (m in perturb(msgs, rng)) {
                    // Запросы восстановления обслуживаются сразу, как в живом соединении.
                    answer(client.onMessage(m), { delivery.onRequest(it, truth) }, { client.onMessage(it) })
                    for (e in SCREEN_ENTITIES) {
                        val v = client.version(e)!!
                        assertTrue(v >= (maxSeen[e] ?: 0), "seed=$seed: версия $e откатилась")
                        maxSeen[e] = v
                        assertEquals(truth.history.getValue(e)[v], client.display[e], "seed=$seed: $e не совпадает с историей в версии $v")
                    }
                }
            }
            assertFalse(client.isAwaiting(), "seed=$seed: клиент завис в ожидании снимка")
            // Хвостовую потерю внутри соединения клиент заметить не может; её закрывает переподключение.
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            assertEquals(truth.values, client.display, "seed=$seed")
        }
    }

    @Test
    fun `S4 resync answered with a history chain does not get stuck`() {
        val rng = SplittableRandom(3)
        val truth = Truth()
        val delivery = SubtreeVersionDelivery(historyBytes = 6_000)
        val client = SubtreeVersionClient()
        delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
        var lostOne = false
        repeat(40) { i ->
            for (m in delivery.onStep(truth.step(rng, i), truth)) {
                if (!lostOne && (m as SubtreePatch).entity == OFFERS) { lostOne = true; continue }
                answer(client.onMessage(m), { delivery.onRequest(it, truth) }, { client.onMessage(it) })
            }
        }
        assertTrue(lostOne)
        assertFalse(client.isAwaiting())
        assertEquals(truth.values, client.display)
    }

    @Test
    fun `S4 resync touches only the damaged subtree`() {
        val rng = SplittableRandom(7)
        val truth = Truth()
        val delivery = SubtreeVersionDelivery(historyBytes = 0) // без истории: только снимки
        val client = SubtreeVersionClient()
        delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
        var dropped = false
        repeat(30) { i ->
            for (m in delivery.onStep(truth.step(rng, i), truth)) {
                val p = m as SubtreePatch
                if (!dropped && p.entity == HISTORY) { dropped = true; continue } // теряем один патч истории
                client.onMessage(m).forEach { r ->
                    assertTrue(r is ResyncSubtree && r.entity == HISTORY, "восстановление затронуло не то поддерево: $r")
                    val reply = delivery.onRequest(r, truth)
                    assertTrue(reply.all { it is subtree.protocol.SubtreeSnapshot && it.entity == HISTORY })
                    reply.forEach { client.onMessage(it) }
                }
            }
        }
        assertEquals(truth.values, client.display)
    }

    @Test
    fun `S4 applies a duplicated patch only once`() {
        val truth = Truth()
        val delivery = SubtreeVersionDelivery(1_000)
        val client = SubtreeVersionClient()
        delivery.onRequest(Hello(vector = emptyMap()), truth).forEach { client.onMessage(it) }
        val msgs = delivery.onStep(truth.step(SplittableRandom(1), 1), truth)
        msgs.forEach { client.onMessage(it) }
        msgs.forEach { assertTrue(client.onMessage(it).isEmpty()) }
        assertEquals(truth.values, client.display)
    }

    @Test
    fun `S3 stays safe and monotonic on a perturbed stream and never gets stuck`() {
        repeat(300) { seed ->
            val rng = SplittableRandom(1000L + seed)
            val truth = Truth()
            val screens = HashMap<Long, Map<String, Value>>().apply { put(0L, HashMap(truth.values)) }
            val delivery = ScreenVersionDelivery(historyBytes = 3_000)
            val client = ScreenVersionClient()
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            var maxQ = client.q
            for (i in 1..60) {
                val msgs = delivery.onStep(truth.step(rng, i), truth)
                screens[truth.q] = HashMap(truth.values)
                for (m in perturb(msgs, rng)) {
                    answer(client.onMessage(m), { delivery.onRequest(it, truth) }, { client.onMessage(it) })
                    assertTrue(client.q >= maxQ, "seed=$seed: версия экрана откатилась"); maxQ = client.q
                    assertEquals(screens.getValue(client.q), client.display, "seed=$seed: экран не совпадает с состоянием q=${client.q}")
                }
            }
            assertFalse(client.isAwaiting(), "seed=$seed: клиент завис в ожидании снимка")
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            assertEquals(truth.values, client.display, "seed=$seed")
        }
    }

    @Test
    fun `S3 resync answered with a history chain does not get stuck`() {
        val rng = SplittableRandom(5)
        val truth = Truth()
        val delivery = ScreenVersionDelivery(historyBytes = 6_000)
        val client = ScreenVersionClient()
        delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
        repeat(40) { i ->
            val msgs = delivery.onStep(truth.step(rng, i), truth)
            if (i == 0) return@repeat // теряем первый патч
            for (m in msgs) answer(client.onMessage(m as ScreenPatch), { delivery.onRequest(it, truth) }, { client.onMessage(it) })
        }
        assertFalse(client.isAwaiting())
        assertEquals(truth.values, client.display)
        assertEquals(truth.q, client.q)
    }
}
