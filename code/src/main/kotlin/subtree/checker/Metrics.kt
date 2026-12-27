package subtree.checker

import subtree.model.SCREEN_ENTITIES
import subtree.sim.Fault
import subtree.sim.RunResult

/** Метрики одного прогона. NaN — метрика не определена для этого прогона. */
data class Metrics(
    val m1ViolationShare: Double,
    val m2MedianLagVersions: Double,
    val m2MaxLagVersions: Double,
    val m2MedianLagMs: Double,
    val m2MaxLagMs: Double,
    val m3ConvergenceMs: Double,
    val m3Censored: Boolean,
    val m4RecoveryBytesPerClient: Double,
    val m4BytesPerScreenTxnPerClient: Double,
    val m5P50Ms: Double,
    val m5P99Ms: Double,
    val m6InconsistentShare: Double,
    val m6MaxEpisodeMs: Double,
    val violationEpisodes: Int,
)

const val SAMPLE_MS = 10.0

fun percentile(xs: List<Double>, p: Double): Double {
    if (xs.isEmpty()) return Double.NaN
    val s = xs.sorted()
    val idx = (p * (s.size - 1)).let { kotlin.math.round(it).toInt() }
    return s[idx.coerceIn(0, s.size - 1)]
}

fun computeMetrics(run: RunResult): Metrics {
    val sc = run.scenario
    val h = History(run.journal)
    val byClient = run.reports.groupBy { it.client }
    val statuses = (0 until sc.clients).associateWith { evaluateClient(h, byClient[it] ?: emptyList()) }

    var samples = 0; var violSamples = 0; var inconsSamples = 0
    val lagV = ArrayList<Double>(); val lagT = ArrayList<Double>()
    var maxEpisode = 0.0
    var violationEpisodes = 0

    // Сетка выборок: статус экрана кусочно-постоянен между отчётами рендера.
    for (c in 0 until sc.clients) {
        val st = statuses.getValue(c)
        var idx = -1
        var episodeStart: Double? = null
        var inViolation = false
        var t = sc.warmupMs
        while (t <= sc.durationMs) {
            while (idx + 1 < st.size && st[idx + 1].t <= t) idx++
            if (idx >= 0) {
                val s = st[idx]
                samples++
                if (s.violation) {
                    violSamples++
                    if (!inViolation) { violationEpisodes++; inViolation = true }
                } else {
                    inViolation = false
                    var worstV = 0.0; var worstT = 0.0
                    for (e in SCREEN_ENTITIES) {
                        val eh = h.entities.getValue(e)
                        val conf = eh.confirmedAt(t)
                        val vis = s.visible.getValue(e)
                        if (conf > vis) {
                            worstV = maxOf(worstV, (conf - vis).toDouble())
                            worstT = maxOf(worstT, t - eh.tConfirm[vis + 1])
                        }
                    }
                    lagV += worstV; lagT += worstT
                }
                val incons = !s.violation && !s.consistentCut
                if (incons) {
                    inconsSamples++
                    if (episodeStart == null) episodeStart = t
                } else if (episodeStart != null) {
                    maxEpisode = maxOf(maxEpisode, t - episodeStart); episodeStart = null
                }
            }
            t += SAMPLE_MS
        }
        if (episodeStart != null) maxEpisode = maxOf(maxEpisode, sc.durationMs - episodeStart)
    }

    // M3: время, за которое все клиенты показывают всё, что источник подтвердил до конца сбоя.
    var m3 = Double.NaN; var censored = false
    if (sc.fault != Fault.NONE) {
        val fe = sc.faultEndMs
        val target = SCREEN_ENTITIES.associateWith { h.entities.getValue(it).confirmedAt(fe) }
        var t = fe
        var found = false
        val idx = IntArray(sc.clients) { -1 }
        while (t <= sc.durationMs) {
            var ok = true
            for (c in 0 until sc.clients) {
                val st = statuses.getValue(c)
                while (idx[c] + 1 < st.size && st[idx[c] + 1].t <= t) idx[c]++
                val s = if (idx[c] >= 0) st[idx[c]] else null
                if (s == null || s.violation || SCREEN_ENTITIES.any { s.visible.getValue(it) < target.getValue(it) }) { ok = false; break }
            }
            if (ok) { found = true; break }
            t += SAMPLE_MS
        }
        m3 = if (found) t - fe else sc.durationMs - fe
        censored = !found
    }

    // M4: трафик восстановления и трафик на экранную транзакцию.
    val recoveryBytes = run.sent.filter { it.recovery && it.t >= sc.warmupMs }.sumOf { it.bytes }.toDouble() / sc.clients
    val screenTxns = h.screenTxns.size.coerceAtLeast(1)
    val perTxn = run.sent.sumOf { it.bytes }.toDouble() / sc.clients / screenTxns

    // M5: задержка от подтверждения в источнике до первого показа изменения.
    val latencies = ArrayList<Double>()
    for (c in 0 until sc.clients) {
        val st = statuses.getValue(c)
        val firstSeen = SCREEN_ENTITIES.associateWith { DoubleArray(h.entities.getValue(it).values.size) { Double.NaN } }
        val runningMax = HashMap<String, Int>()
        for (s in st) for ((e, v) in s.visible) {
            val prev = runningMax[e] ?: -1
            if (v > prev) {
                val arr = firstSeen.getValue(e)
                for (k in (prev + 1)..v) if (arr[k].isNaN()) arr[k] = s.t
                runningMax[e] = v
            }
        }
        for (txn in h.screenTxns) {
            if (txn.tConfirm < sc.warmupMs || txn.tConfirm > sc.durationMs - 5_000) continue
            var seen = 0.0
            for (ch in txn.changes) {
                if (ch.entity !in SCREEN_ENTITIES) continue
                val ts = firstSeen.getValue(ch.entity)[ch.seq]
                seen = maxOf(seen, if (ts.isNaN()) sc.durationMs else ts)
            }
            latencies += seen - txn.tConfirm
        }
    }

    return Metrics(
        m1ViolationShare = if (samples == 0) Double.NaN else violSamples.toDouble() / samples,
        m2MedianLagVersions = percentile(lagV, 0.5),
        m2MaxLagVersions = lagV.maxOrNull() ?: Double.NaN,
        m2MedianLagMs = percentile(lagT, 0.5),
        m2MaxLagMs = lagT.maxOrNull() ?: Double.NaN,
        m3ConvergenceMs = m3,
        m3Censored = censored,
        m4RecoveryBytesPerClient = recoveryBytes,
        m4BytesPerScreenTxnPerClient = perTxn,
        m5P50Ms = percentile(latencies, 0.5),
        m5P99Ms = percentile(latencies, 0.99),
        m6InconsistentShare = if (samples == 0) Double.NaN else inconsSamples.toDouble() / samples,
        m6MaxEpisodeMs = maxEpisode,
        violationEpisodes = violationEpisodes,
    )
}
