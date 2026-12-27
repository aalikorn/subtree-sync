package subtree.analysis

import java.util.SplittableRandom

fun median(xs: DoubleArray): Double {
    if (xs.isEmpty()) return Double.NaN
    val s = xs.sortedArray()
    val n = s.size
    return if (n % 2 == 1) s[n / 2] else (s[n / 2 - 1] + s[n / 2]) / 2
}

data class Ci(val estimate: Double, val lo: Double, val hi: Double)

private fun quantile(sorted: DoubleArray, p: Double): Double {
    val pos = p * (sorted.size - 1)
    val i = pos.toInt().coerceIn(0, sorted.size - 1)
    val j = (i + 1).coerceAtMost(sorted.size - 1)
    return sorted[i] + (sorted[j] - sorted[i]) * (pos - i)
}

/** Перцентильный bootstrap-интервал для медианы. */
fun bootstrapMedian(xs: DoubleArray, level: Double = 0.95, b: Int = 10_000, seed: Long = 1): Ci {
    val rng = SplittableRandom(seed)
    val n = xs.size
    val stats = DoubleArray(b) { val r = DoubleArray(n) { xs[rng.nextInt(n)] }; median(r) }.sortedArray()
    val a = (1 - level) / 2
    return Ci(median(xs), quantile(stats, a), quantile(stats, 1 - a))
}

/**
 * Парный bootstrap для разности медиан: прогоны с одинаковым сценарием (зерном)
 * выбираются вместе. [xs] и [ys] упорядочены по зерну.
 */
fun bootstrapPairedMedianDiff(xs: DoubleArray, ys: DoubleArray, level: Double, b: Int = 10_000, seed: Long = 1): Ci {
    require(xs.size == ys.size)
    val rng = SplittableRandom(seed)
    val n = xs.size
    val stats = DoubleArray(b) {
        val idx = IntArray(n) { rng.nextInt(n) }
        median(DoubleArray(n) { xs[idx[it]] }) - median(DoubleArray(n) { ys[idx[it]] })
    }.sortedArray()
    val a = (1 - level) / 2
    return Ci(median(xs) - median(ys), quantile(stats, a), quantile(stats, 1 - a))
}
