package subtree

import subtree.model.BALANCE
import subtree.model.HISTORY
import subtree.model.ORDER
import subtree.model.Op
import subtree.model.SCREEN_ENTITIES
import subtree.model.Value
import subtree.model.apply
import subtree.model.initialValue
import subtree.protocol.EntityChange
import subtree.protocol.Hello
import subtree.protocol.ResyncScreen
import subtree.protocol.ResyncSubtree
import subtree.protocol.ScreenStep
import subtree.protocol.ScreenVersionClient
import subtree.protocol.ScreenVersionDelivery
import subtree.protocol.ScreenView
import subtree.protocol.SubtreeVersionClient
import subtree.protocol.SubtreeVersionDelivery
import subtree.protocol.ToClient
import java.util.SplittableRandom
import kotlin.test.Test
import kotlin.test.assertEquals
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

        fun step(rng: SplittableRandom, g: Int): ScreenStep {
            val ops = when (rng.nextInt(3)) {
                0 -> listOf(BALANCE to Op.Add(-1L - rng.nextInt(50)), HISTORY to Op.Append("pay$g"))
                1 -> listOf(HISTORY to Op.Append("note$g"))
                else -> listOf(ORDER to Op.SetStr("S#$g"))
            }
            val from = q
            val changes = ops.map { (e, op) ->
                val old = values.getValue(e); val nv = old.apply(op); val os = seqs.getValue(e)
                values[e] = nv; seqs[e] = os + 1
                EntityChange(e, os, os + 1, old, nv)
            }
            q += 1
            return ScreenStep(from, q, changes)
        }
    }

    /** Перемешивает поток: дубли, пропуски, перестановки соседних сообщений. */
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

    @Test
    fun `S4 never moves a subtree version backwards and converges after resync`() {
        repeat(200) { seed ->
            val rng = SplittableRandom(seed.toLong())
            val truth = Truth()
            val delivery = SubtreeVersionDelivery(historyLimit = 50)
            val client = SubtreeVersionClient()
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            val stream = (1..60).flatMap { delivery.onStep(truth.step(rng, it), truth) }
            val maxSeen = HashMap<String, Int>()
            val requests = ArrayList<subtree.protocol.ToServer>()
            for (m in perturb(stream, rng)) {
                requests += client.onMessage(m)
                for (e in SCREEN_ENTITIES) {
                    val v = client.version(e) ?: continue
                    assertTrue(v >= (maxSeen[e] ?: 0), "версия $e откатилась")
                    maxSeen[e] = v
                }
            }
            // Ответы на запросы восстановления и повторное приветствие.
            requests.filterIsInstance<ResyncSubtree>().forEach { r -> delivery.onRequest(r, truth).forEach { client.onMessage(it) } }
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            assertEquals(truth.values, client.display, "seed=$seed: итоговое состояние не совпало с эталоном")
            SCREEN_ENTITIES.forEach { assertEquals(truth.seqs[it], client.version(it)) }
        }
    }

    @Test
    fun `S4 resync touches only the damaged subtree`() {
        val rng = SplittableRandom(7)
        val truth = Truth()
        val delivery = SubtreeVersionDelivery(historyLimit = 0) // без истории: только снимки
        val client = SubtreeVersionClient()
        delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
        var dropped = false
        repeat(30) { i ->
            for (m in delivery.onStep(truth.step(rng, i), truth)) {
                val p = m as subtree.protocol.SubtreePatch
                if (!dropped && p.entity == HISTORY) { dropped = true; continue } // теряем один патч истории
                val reqs = client.onMessage(m)
                reqs.forEach { r ->
                    assertTrue(r is ResyncSubtree && r.entity == HISTORY, "восстановление затронуло не то поддерево: $r")
                    val answer = delivery.onRequest(r, truth)
                    assertTrue(answer.all { it is subtree.protocol.SubtreeSnapshot && it.entity == HISTORY })
                    answer.forEach { client.onMessage(it) }
                }
            }
        }
        assertEquals(truth.values, client.display)
    }

    @Test
    fun `S4 applies a duplicated patch only once`() {
        val truth = Truth()
        val delivery = SubtreeVersionDelivery(10)
        val client = SubtreeVersionClient()
        delivery.onRequest(Hello(vector = emptyMap()), truth).forEach { client.onMessage(it) }
        val msgs = delivery.onStep(truth.step(SplittableRandom(1), 1), truth)
        msgs.forEach { client.onMessage(it) }
        msgs.forEach { assertTrue(client.onMessage(it).isEmpty()) }
        assertEquals(truth.values, client.display)
    }

    @Test
    fun `S3 converges and keeps the screen version monotonic`() {
        repeat(200) { seed ->
            val rng = SplittableRandom(1000L + seed)
            val truth = Truth()
            val delivery = ScreenVersionDelivery(historyLimit = 50)
            val client = ScreenVersionClient()
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            val stream = (1..60).flatMap { delivery.onStep(truth.step(rng, it), truth) }
            var maxQ = client.q
            val requests = ArrayList<subtree.protocol.ToServer>()
            for (m in perturb(stream, rng)) {
                requests += client.onMessage(m)
                assertTrue(client.q >= maxQ); maxQ = client.q
            }
            requests.filterIsInstance<ResyncScreen>().forEach { r -> delivery.onRequest(r, truth).forEach { client.onMessage(it) } }
            delivery.onRequest(client.hello(), truth).forEach { client.onMessage(it) }
            assertEquals(truth.values, client.display, "seed=$seed")
            assertEquals(truth.q, client.q)
        }
    }
}
