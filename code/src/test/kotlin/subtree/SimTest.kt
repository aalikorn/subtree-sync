package subtree

import subtree.checker.computeMetrics
import subtree.protocol.Strategy
import subtree.sim.Fault
import subtree.sim.Partitioning
import subtree.sim.Scenario
import subtree.sim.Simulation
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SimTest {
    private fun metrics(s: Strategy, f: Fault, p: Partitioning, seed: Long = 1) =
        computeMetrics(Simulation(Scenario(s, f, p, seed, durationMs = 40_000.0)).run())

    @Test
    fun `without faults versioned strategies never show impossible states`() {
        for (s in listOf(Strategy.S3, Strategy.S4, Strategy.S5)) for (p in Partitioning.entries) {
            assertEquals(0.0, metrics(s, Fault.NONE, p).m1ViolationShare, "$s $p")
        }
    }

    @Test
    fun `S3 shows only consistent cuts`() {
        for (f in Fault.entries) for (p in Partitioning.entries) {
            assertEquals(0.0, metrics(Strategy.S3, f, p).m6InconsistentShare, "$f $p")
        }
    }

    @Test
    fun `naive strategy is clean without faults`() {
        for (p in Partitioning.entries) assertEquals(0.0, metrics(Strategy.S1, Fault.NONE, p).m1ViolationShare, "$p")
    }

    @Test
    fun `naive strategy is caught by the checker on redelivery`() {
        assertTrue(metrics(Strategy.S1, Fault.F3, Partitioning.P1).m1ViolationShare > 0.0)
    }

    @Test
    fun `versioned strategies stay safe and converge with message loss inside the connection`() {
        for (s in listOf(Strategy.S3, Strategy.S4)) for (p in Partitioning.entries) {
            val m = computeMetrics(Simulation(Scenario(s, Fault.F5, p, 2, durationMs = 40_000.0, linkLossProb = 0.03)).run())
            assertEquals(0.0, m.m1ViolationShare, "$s $p")
            assertTrue(!m.m3Censored, "$s $p не сошлась")
        }
    }

    @Test
    fun `kafka timings do not depend on the strategy`() {
        // Нагрузка и тайминги Kafka берутся из отдельных потоков случайных чисел.
        val a = Simulation(Scenario(Strategy.S3, Fault.F2, Partitioning.P2, 4, durationMs = 30_000.0)).run()
        val b = Simulation(Scenario(Strategy.S4, Fault.F2, Partitioning.P2, 4, durationMs = 30_000.0)).run()
        assertEquals(a.journal, b.journal)
        assertEquals(a.kafkaLog, b.kafkaLog)
    }

    @Test
    fun `simulation is deterministic for a seed`() {
        assertEquals(metrics(Strategy.S4, Fault.F5, Partitioning.P2, 3), metrics(Strategy.S4, Fault.F5, Partitioning.P2, 3))
    }

    @Test
    fun `versioned strategies converge after every fault`() {
        for (s in listOf(Strategy.S3, Strategy.S4, Strategy.S5)) for (f in Fault.entries.drop(1)) for (p in Partitioning.entries) {
            val m = metrics(s, f, p)
            assertTrue(!m.m3Censored, "$s $f $p не сошлась")
            assertEquals(0.0, m.m1ViolationShare, "$s $f $p")
        }
    }
}
