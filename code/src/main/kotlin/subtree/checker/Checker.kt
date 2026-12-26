package subtree.checker

import subtree.model.RenderReport
import subtree.model.SCREEN_ENTITIES
import subtree.model.Txn
import subtree.model.Value
import subtree.model.initialValue

/**
 * Чекер согласованности. Работает как «чёрный ящик»: использует только журнал источника
 * и отчёты рендера (что клиент показывал и когда). Версии протокола он не видит,
 * поэтому одинаково проверяет все стратегии, включая S1 без версий.
 */
class History(journal: List<Txn>) {
    /** Состояния сущности: индекс = версия seq. */
    class EntityHistory(val values: List<Value>, val g: List<Long>, val tConfirm: List<Double>) {
        private val bySeqs = HashMap<Value, MutableList<Int>>().also { m -> values.forEachIndexed { s, v -> m.getOrPut(v) { ArrayList() } += s } }
        /** Версии, в которых сущность имела значение [v] (по возрастанию). */
        fun seqsOf(v: Value): List<Int> = bySeqs[v] ?: emptyList()
        /** Последняя версия, подтверждённая к моменту [t]. */
        fun confirmedAt(t: Double): Int {
            var lo = 0; var hi = tConfirm.size - 1
            while (lo < hi) { val mid = (lo + hi + 1) / 2; if (tConfirm[mid] <= t) lo = mid else hi = mid - 1 }
            return lo
        }
        /** Интервал глобальных номеров транзакций [g(s), g(s+1)), в котором сущность была в версии s. */
        fun interval(s: Int): LongRange = g[s] until (if (s + 1 < g.size) g[s + 1] else Long.MAX_VALUE)
    }

    val entities: Map<String, EntityHistory>
    val screenTxns: List<Txn> = journal.filter { it.q > 0 }

    init {
        val vals = SCREEN_ENTITIES.associateWith { mutableListOf(initialValue(it)) }
        val gs = SCREEN_ENTITIES.associateWith { mutableListOf(0L) }
        val ts = SCREEN_ENTITIES.associateWith { mutableListOf(0.0) }
        for (txn in journal) for (c in txn.changes) {
            if (c.entity !in vals) continue
            check(c.seq == vals.getValue(c.entity).size) { "журнал с пропуском версий: ${c.entity} ${c.seq}" }
            vals.getValue(c.entity) += txn.after.getValue(c.entity)
            gs.getValue(c.entity) += c.g
            ts.getValue(c.entity) += txn.tConfirm
        }
        entities = SCREEN_ENTITIES.associateWith { EntityHistory(vals.getValue(it), gs.getValue(it), ts.getValue(it)) }
    }
}

/** Оценка одного отчёта рендера. */
data class ReportStatus(
    val t: Double,
    /** Нарушение безопасности поддерева: значение, которого не было, или откат назад. */
    val violation: Boolean,
    val impossible: Set<String>,
    val rollback: Set<String>,
    /** Наибольшая версия каждого поддерева, совместимая с показанным значением (для свежести). */
    val visible: Map<String, Int>,
    /** Сочетание поддеревьев соответствует одному состоянию истории (согласованный срез). */
    val consistentCut: Boolean,
)

fun evaluateClient(h: History, reports: List<RenderReport>): List<ReportStatus> {
    val minFeasible = HashMap<String, Int>()
    val out = ArrayList<ReportStatus>(reports.size)
    for (r in reports) {
        val impossible = HashSet<String>(); val rollback = HashSet<String>()
        val visible = HashMap<String, Int>()
        val candidates = HashMap<String, List<Int>>()
        for (e in SCREEN_ENTITIES) {
            val eh = h.entities.getValue(e)
            val confirmed = eh.confirmedAt(r.t)
            val cands = eh.seqsOf(r.display.getValue(e)).filter { it <= confirmed }
            if (cands.isEmpty()) { impossible += e; continue }
            // Монотонное чтение: должна существовать неубывающая последовательность версий.
            val prev = minFeasible[e] ?: 0
            val m = cands.firstOrNull { it >= prev }
            if (m == null) { rollback += e; continue }
            minFeasible[e] = m
            val feasible = cands.filter { it >= m }
            candidates[e] = feasible
            visible[e] = feasible.last()
        }
        val violation = impossible.isNotEmpty() || rollback.isNotEmpty()
        val cut = !violation && cutIsConsistent(h, candidates)
        out += ReportStatus(r.t, violation, impossible, rollback, visible, cut)
    }
    return out
}

/** Существует ли g, при котором каждое поддерево было в одной из своих возможных версий. */
fun cutIsConsistent(h: History, candidates: Map<String, List<Int>>): Boolean {
    var acc: List<LongRange> = listOf(0L until Long.MAX_VALUE)
    for ((e, seqs) in candidates) {
        val eh = h.entities.getValue(e)
        val ranges = seqs.map { eh.interval(it) }
        val next = ArrayList<LongRange>()
        for (a in acc) for (b in ranges) {
            val lo = maxOf(a.first, b.first); val hi = minOf(a.last, b.last)
            if (lo <= hi) next += lo..hi
        }
        if (next.isEmpty()) return false
        acc = next
    }
    return true
}
