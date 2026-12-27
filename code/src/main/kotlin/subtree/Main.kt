package subtree

import subtree.analysis.Ci
import subtree.analysis.bootstrapMedian
import subtree.analysis.bootstrapPairedMedianDiff
import subtree.analysis.median
import subtree.checker.Metrics
import subtree.checker.computeMetrics
import subtree.model.TraceFormat
import subtree.protocol.Strategy
import subtree.sim.Fault
import subtree.sim.Partitioning
import subtree.sim.Scenario
import subtree.sim.Simulation
import java.io.File
import java.util.Locale

data class Row(val sc: Scenario, val m: Metrics)

private val METRICS: List<Pair<String, (Metrics) -> Double>> = listOf(
    "M1" to { it.m1ViolationShare * 100 },
    "M2v_med" to { it.m2MedianLagVersions },
    "M2v_max" to { it.m2MaxLagVersions },
    "M2ms_med" to { it.m2MedianLagMs },
    "M2ms_max" to { it.m2MaxLagMs },
    "M3ms" to { it.m3ConvergenceMs },
    "M4rec_B" to { it.m4RecoveryBytesPerClient },
    "M4_B_per_txn" to { it.m4BytesPerScreenTxnPerClient },
    "M5p50" to { it.m5P50Ms },
    "M5p99" to { it.m5P99Ms },
    "M6" to { it.m6InconsistentShare * 100 },
    "M6maxEp" to { it.m6MaxEpisodeMs },
)

fun main(args: Array<String>) {
    when (args.firstOrNull() ?: "matrix") {
        "matrix" -> matrix(seeds = args.getOrNull(1)?.toInt() ?: 30, out = File(args.getOrNull(2) ?: "out"))
        "trace" -> trace(File(args.getOrNull(1) ?: "out/trace"))
        "sweep" -> sweep(seeds = args.getOrNull(1)?.toInt() ?: 30, out = File(args.getOrNull(2) ?: "out"))
        else -> error("usage: matrix [seeds] [outDir] | sweep [seeds] [outDir] | trace [outDir]")
    }
}

fun runOne(sc: Scenario): Row = Row(sc, computeMetrics(Simulation(sc).run()))

fun matrix(seeds: Int, out: File) {
    out.mkdirs()
    val scenarios = buildList {
        for (p in Partitioning.entries) for (f in Fault.entries) for (s in Strategy.entries) for (seed in 1..seeds)
            add(Scenario(s, f, p, seed.toLong()))
    }
    val started = System.currentTimeMillis()
    val rows = scenarios.parallelStream().map { runOne(it) }.toList()
        .sortedWith(compareBy({ it.sc.partitioning }, { it.sc.fault }, { it.sc.strategy }, { it.sc.seed }))
    System.err.println("прогонов: ${rows.size}, время: ${(System.currentTimeMillis() - started) / 1000.0} с")

    File(out, "runs.csv").printWriter().use { w ->
        w.println((listOf("partitioning", "fault", "strategy", "seed") + METRICS.map { it.first } + "M3censored").joinToString(","))
        for (r in rows) w.println(
            (listOf(r.sc.partitioning, r.sc.fault, r.sc.strategy, r.sc.seed).map { it.toString() } +
                METRICS.map { "%.4f".format(Locale.ROOT, it.second(r.m)) } + r.m.m3Censored.toString()).joinToString(","),
        )
    }
    File(out, "summary.md").writeText(summarize(rows, seeds))
}

private fun f(x: Double, d: Int = 1) = if (x.isNaN()) "—" else "%.${d}f".format(Locale.ROOT, x)
private fun ci(c: Ci, d: Int = 1) = "${f(c.estimate, d)} [${f(c.lo, d)}; ${f(c.hi, d)}]"

/** Число сравнений в проверке H1: (S4−S3, S4−S5) × (F3, F4, F5) × (M1, M3, M4). */
const val H1_COMPARISONS = 18

fun summarize(rows: List<Row>, seeds: Int): String = buildString {
    val cells = rows.groupBy { Triple(it.sc.partitioning, it.sc.fault, it.sc.strategy) }
    fun values(p: Partitioning, fl: Fault, s: Strategy, metric: (Metrics) -> Double) =
        cells.getValue(Triple(p, fl, s)).sortedBy { it.sc.seed }.map { metric(it.m) }.toDoubleArray()

    appendLine("# Пилотное моделирование: сводка")
    appendLine()
    appendLine("Прогонов на ячейку: $seeds. Медианы по прогонам, в скобках 95 % bootstrap-интервал медианы (10 000 повторных выборок).")
    appendLine()
    val shown = listOf("M1", "M2ms_med", "M3ms", "M4rec_B", "M5p50", "M5p99", "M6", "M6maxEp")
    for (p in Partitioning.entries) {
        appendLine("## Партиционирование $p")
        appendLine()
        appendLine("| Сбой | Стратегия | " + shown.joinToString(" | ") + " |")
        appendLine("|---|---|" + shown.joinToString("") { "---|" })
        for (fl in Fault.entries) for (s in Strategy.entries) {
            val cellsTxt = shown.map { name ->
                val metric = METRICS.first { it.first == name }.second
                val xs = values(p, fl, s, metric).filter { !it.isNaN() }.toDoubleArray()
                if (xs.isEmpty()) "—" else if (name == "M1" || name == "M6") ci(bootstrapMedian(xs), 2) else ci(bootstrapMedian(xs), 0)
            }
            val censored = cells.getValue(Triple(p, fl, s)).count { it.m.m3Censored }
            appendLine("| $fl | $s${if (censored > 0) " ($censored не сошлись)" else ""} | " + cellsTxt.joinToString(" | ") + " |")
        }
        appendLine()
    }

    val level = 1 - 0.05 / H1_COMPARISONS
    appendLine("## Проверка H1 (P2): разность медиан S4 − база, парный bootstrap")
    appendLine()
    appendLine("Уровень интервалов ${f(level * 100, 2)} % (поправка Бонферрони на $H1_COMPARISONS сравнений).")
    appendLine("Отрицательная разность по M3 и M4 — выигрыш S4. По M1 нужна неуступаемость.")
    appendLine()
    appendLine("| Сбой | База | ΔM1, п.п. | ΔM3, мс | Изменение медианы M3 | ΔM4, байт | Отношение M4 база/S4 |")
    appendLine("|---|---|---|---|---|---|---|")
    for (fl in listOf(Fault.F3, Fault.F4, Fault.F5)) for (base in listOf(Strategy.S3, Strategy.S5)) {
        val p = Partitioning.P2
        fun d(name: String): Ci {
            val m = METRICS.first { it.first == name }.second
            return bootstrapPairedMedianDiff(values(p, fl, Strategy.S4, m), values(p, fl, base, m), level)
        }
        val m3s4 = median(values(p, fl, Strategy.S4, METRICS.first { it.first == "M3ms" }.second))
        val m3b = median(values(p, fl, base, METRICS.first { it.first == "M3ms" }.second))
        val m4s4 = median(values(p, fl, Strategy.S4, METRICS.first { it.first == "M4rec_B" }.second))
        val m4b = median(values(p, fl, base, METRICS.first { it.first == "M4rec_B" }.second))
        val rel = if (m3b > 0) "${f((m3s4 - m3b) / m3b * 100, 0)} %" else "—"
        val ratio = if (m4s4 > 0) f(m4b / m4s4, 2) else if (m4b > 0) "∞" else "—"
        appendLine("| $fl | $base | ${ci(d("M1"), 2)} | ${ci(d("M3ms"), 0)} | $rel | ${ci(d("M4rec_B"), 0)} | $ratio |")
    }
}

/**
 * Граница применимости: как выигрыш S4 зависит от длительности разрыва клиента (F5)
 * и от того, как часто меняется холодная часть экрана.
 */
fun sweep(seeds: Int, out: File) {
    out.mkdirs()
    val durations = listOf(1_000.0, 3_000.0, 10_000.0, 30_000.0)
    val coldScales = listOf(1.0, 10.0, 50.0)
    val scenarios = buildList {
        for (scale in coldScales) for (d in durations) for (s in listOf(Strategy.S3, Strategy.S4, Strategy.S5)) for (seed in 1..seeds)
            add(Scenario(s, Fault.F5, Partitioning.P2, seed.toLong(), durationMs = 70_000.0, faultDurationMs = d,
                offersShare = 0.002 * scale, profileShare = 0.0005 * scale))
    }
    val rows = scenarios.parallelStream().map { runOne(it) }.toList()
    val cells = rows.groupBy { Triple(it.sc.offersShare, it.sc.faultDurationMs, it.sc.strategy) }
    File(out, "sweep.csv").printWriter().use { w ->
        w.println("cold_scale,outage_ms,strategy,seed,M3ms,M4rec_B")
        for (r in rows.sortedWith(compareBy({ it.sc.offersShare }, { it.sc.faultDurationMs }, { it.sc.strategy }, { it.sc.seed })))
            w.println("${r.sc.offersShare / 0.002},${r.sc.faultDurationMs},${r.sc.strategy},${r.sc.seed},${r.m.m3ConvergenceMs},${r.m.m4RecoveryBytesPerClient}")
    }
    File(out, "sweep.md").writeText(buildString {
        appendLine("# Граница применимости S4: разрыв клиента (F5), P2")
        appendLine()
        appendLine("Медианы по $seeds прогонам. Холодная часть экрана ≈ 4 КБ (профиль 2 000 символов, витрина 5 × 400), горячая ≈ 0,2 КБ. Канал 1 Мбит/с.")
        appendLine("Множитель частоты холодных изменений 1 — витрина меняется в среднем раз в 25 с, профиль раз в 100 с.")
        appendLine()
        appendLine("| Множитель частоты | Разрыв, с | M4 S3, байт | M4 S4, байт | M4 S5, байт | S3/S4 | S5/S4 | M3 S3, мс | M3 S4, мс | M3 S5, мс |")
        appendLine("|---|---|---|---|---|---|---|---|---|---|")
        for (scale in coldScales) for (d in durations) {
            fun med(s: Strategy, m: (Metrics) -> Double) = median(cells.getValue(Triple(0.002 * scale, d, s)).map { m(it.m) }.toDoubleArray())
            val m4 = Strategy.entries.filter { it != Strategy.S1 }.associateWith { med(it) { x -> x.m4RecoveryBytesPerClient } }
            val m3 = Strategy.entries.filter { it != Strategy.S1 }.associateWith { med(it) { x -> x.m3ConvergenceMs } }
            val s4 = m4.getValue(Strategy.S4)
            appendLine("| ${f(scale, 0)} | ${f(d / 1000, 0)} | ${f(m4.getValue(Strategy.S3), 0)} | ${f(s4, 0)} | ${f(m4.getValue(Strategy.S5), 0)} | " +
                "${f(m4.getValue(Strategy.S3) / s4, 1)} | ${f(m4.getValue(Strategy.S5) / s4, 1)} | " +
                "${f(m3.getValue(Strategy.S3), 0)} | ${f(m3.getValue(Strategy.S4), 0)} | ${f(m3.getValue(Strategy.S5), 0)} |")
        }
    })
}

fun trace(out: File) {
    out.mkdirs()
    for (s in Strategy.entries) {
        val res = Simulation(Scenario(s, Fault.F5, Partitioning.P2, seed = 1, durationMs = 30_000.0)).run()
        File(out, "trace-${s.code}-F5-P2.jsonl").printWriter().use { w ->
            res.journal.forEach { w.println(TraceFormat.txn(it)) }
            res.reports.forEach { w.println(TraceFormat.render(it)) }
        }
    }
}
