package subtree

import subtree.checker.History
import subtree.checker.evaluateClient
import subtree.model.BALANCE
import subtree.model.Change
import subtree.model.HISTORY
import subtree.model.OFFERS
import subtree.model.ORDER
import subtree.model.PROFILE
import subtree.model.initialValue
import subtree.model.Op
import subtree.model.RenderReport
import subtree.model.Txn
import subtree.model.Value
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Проверка чекера на подсаженных нарушениях (раздел 1.5.1). */
class CheckerTest {
    // Эталон: g1 — платёж 100 (баланс и история), g2 — заказ оплачен, g3 — платёж 50.
    private val journal = listOf(
        Txn(1, 1, 10.0, listOf(Change(1, 1, BALANCE, 1, Op.Add(-100), 2), Change(1, 1, HISTORY, 1, Op.Append("p1"), 2)),
            mapOf(BALANCE to Value.Num(900), HISTORY to Value.Lst(listOf("p1")))),
        Txn(2, 2, 20.0, listOf(Change(2, 2, ORDER, 1, Op.SetStr("PAID#2"), 1)), mapOf(ORDER to Value.Str("PAID#2"))),
        Txn(3, 3, 30.0, listOf(Change(3, 3, BALANCE, 2, Op.Add(-50), 2), Change(3, 3, HISTORY, 2, Op.Append("p3"), 2)),
            mapOf(BALANCE to Value.Num(850), HISTORY to Value.Lst(listOf("p1", "p3")))),
    )
    private val h = History(journal)

    private fun screen(b: Long, hist: List<String>, o: String) =
        mapOf(BALANCE to Value.Num(b), HISTORY to Value.Lst(hist), ORDER to Value.Str(o),
            PROFILE to initialValue(PROFILE), OFFERS to initialValue(OFFERS))

    private fun eval(vararg shown: Pair<Double, Map<String, Value>>) =
        evaluateClient(h, shown.map { RenderReport(it.first, 0, it.second) })

    @Test
    fun `clean trace has no violations and only consistent cuts`() {
        val st = eval(
            5.0 to screen(1000, emptyList(), "CREATED#0"),
            15.0 to screen(900, listOf("p1"), "CREATED#0"),
            25.0 to screen(900, listOf("p1"), "PAID#2"),
            35.0 to screen(850, listOf("p1", "p3"), "PAID#2"),
        )
        assertTrue(st.none { it.violation })
        assertTrue(st.all { it.consistentCut })
    }

    @Test
    fun `duplicate delta produces an impossible balance`() {
        val st = eval(15.0 to screen(800, listOf("p1"), "CREATED#0")) // -100 применено дважды
        assertTrue(st.single().violation)
        assertEquals(setOf(BALANCE), st.single().impossible)
    }

    @Test
    fun `skipped list patch produces an impossible history`() {
        val st = eval(35.0 to screen(850, listOf("p3"), "PAID#2")) // потерян патч p1
        assertEquals(setOf(HISTORY), st.single().impossible)
    }

    @Test
    fun `rollback to an older version is a violation`() {
        val st = eval(35.0 to screen(850, listOf("p1", "p3"), "PAID#2"), 36.0 to screen(900, listOf("p1"), "PAID#2"))
        assertFalse(st[0].violation)
        assertTrue(st[1].violation)
        assertEquals(setOf(BALANCE, HISTORY), st[1].rollback)
    }

    @Test
    fun `value not yet confirmed at render time is a violation`() {
        val st = eval(25.0 to screen(850, listOf("p1", "p3"), "PAID#2")) // показано до подтверждения g3
        assertTrue(st.single().violation)
    }

    @Test
    fun `mixed subtree versions are safe but not a consistent cut`() {
        // Баланс уже после g3, история ещё до g3: такого сочетания в истории не было.
        val st = eval(35.0 to screen(850, listOf("p1"), "PAID#2"))
        assertFalse(st.single().violation)
        assertFalse(st.single().consistentCut)
    }

    @Test
    fun `stale but whole screen is a consistent cut`() {
        val st = eval(35.0 to screen(900, listOf("p1"), "CREATED#0")) // всё на момент g1
        assertFalse(st.single().violation)
        assertTrue(st.single().consistentCut)
    }
}
