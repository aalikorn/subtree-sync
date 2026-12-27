package subtree.protocol

import subtree.model.Diff
import subtree.model.SCREEN_ENTITIES
import subtree.model.Value
import subtree.model.applyDiff
import subtree.model.bytes
import subtree.model.diffOf

/**
 * Ядро протокола доставки: сообщения, клиентские автоматы и серверная часть доставки.
 * Код не зависит от транспорта и используется и симулятором, и стендом с Kafka.
 */
enum class Strategy(val code: String) {
    S1("S1"), // наивные патчи, наивная обработка потока
    S3("S3"), // одна версия экрана q, атомарное применение экранных транзакций
    S4("S4"), // версии поддеревьев = версии сущностей источника
    S5("S5"), // идемпотентный консьюмер, компактный топик, монтирование экрана при подключении
}

// ---------- Сообщения ----------

sealed interface ToClient {
    /** true, если сообщение отправлено ради восстановления (ответ на Hello или Resync). */
    val recovery: Boolean
    fun bytes(): Int
}

/** Полное состояние экрана без версий (S1, S5). */
data class PlainMount(val values: Map<String, Value>, override val recovery: Boolean) : ToClient {
    override fun bytes() = 16 + values.entries.sumOf { it.key.length + 4 + it.value.bytes() }
}

/** Дифф поддерева без версии (S1, S5). */
data class PlainPatch(val entity: String, val diff: Diff, override val recovery: Boolean = false) : ToClient {
    override fun bytes() = 16 + entity.length + diff.bytes()
}

/** Экранный патч S3: переводит экран из версии [base] в версию [next]. */
data class ScreenPatch(
    val base: Long,
    val next: Long,
    val diffs: Map<String, Diff>,
    override val recovery: Boolean = false,
) : ToClient {
    override fun bytes() = 28 + diffs.entries.sumOf { it.key.length + 4 + it.value.bytes() }
}

/** Полный снимок экрана S3 в версии [q]. */
data class ScreenSnapshot(val q: Long, val values: Map<String, Value>, override val recovery: Boolean) : ToClient {
    override fun bytes() = 24 + values.entries.sumOf { it.key.length + 4 + it.value.bytes() }
}

/** Патч поддерева S4: переводит поддерево из версии [base] в версию [next]. */
data class SubtreePatch(
    val entity: String,
    val base: Int,
    val next: Int,
    val diff: Diff,
    override val recovery: Boolean = false,
) : ToClient {
    override fun bytes() = 28 + entity.length + diff.bytes()
}

/** Снимок одного поддерева S4. */
data class SubtreeSnapshot(
    val entity: String,
    val version: Int,
    val value: Value,
    override val recovery: Boolean,
) : ToClient {
    override fun bytes() = 24 + entity.length + value.bytes()
}

sealed interface ToServer {
    fun bytes(): Int
}

/** Приветствие при (пере)подключении. Несёт то, что клиент уже показывает. */
data class Hello(val q: Long? = null, val vector: Map<String, Int>? = null) : ToServer {
    override fun bytes() = 16 + (if (q != null) 10 else 0) + (vector?.entries?.sumOf { it.key.length + 8 } ?: 0)
}

data class ResyncScreen(val q: Long) : ToServer {
    override fun bytes() = 24
}

data class ResyncSubtree(val entity: String, val version: Int) : ToServer {
    override fun bytes() = 24 + entity.length
}

// ---------- Клиенты ----------

interface ClientProtocol {
    /** Текущее отображение. Пусто, пока экран не смонтирован. */
    val display: Map<String, Value>
    fun hello(): Hello
    fun onMessage(m: ToClient): List<ToServer>
}

/** S1 и S5: применяет всё, что пришло, без проверки версий. */
class PlainClient : ClientProtocol {
    private val shown = HashMap<String, Value>()
    override val display: Map<String, Value> get() = shown

    override fun hello() = Hello()

    override fun onMessage(m: ToClient): List<ToServer> {
        when (m) {
            is PlainMount -> { shown.clear(); shown.putAll(m.values) }
            is PlainPatch -> shown[m.entity]?.let { shown[m.entity] = it.applyDiff(m.diff) }
            else -> error("unexpected $m")
        }
        return emptyList()
    }
}

/** S3: одна версия экрана. Патч применяется, только если его база совпадает с версией клиента. */
class ScreenVersionClient : ClientProtocol {
    private val shown = HashMap<String, Value>()
    override val display: Map<String, Value> get() = shown
    var q: Long = -1
        private set
    private var awaitingSnapshot = false
    fun isAwaiting(): Boolean = awaitingSnapshot

    override fun hello(): Hello {
        awaitingSnapshot = false // запрос восстановления мог потеряться вместе с соединением
        return Hello(q = if (shown.isEmpty()) null else q)
    }

    override fun onMessage(m: ToClient): List<ToServer> = when (m) {
        is ScreenSnapshot -> {
            if (m.q >= q || awaitingSnapshot || shown.isEmpty()) {
                shown.clear(); shown.putAll(m.values); q = m.q; awaitingSnapshot = false
            }
            emptyList()
        }
        is ScreenPatch -> when {
            shown.isEmpty() -> emptyList()
            m.next <= q -> emptyList() // дубль или устаревший патч
            m.base == q -> {
                // Патч с подходящей базой безопасен и во время ожидания: так приходит досылка истории.
                m.diffs.forEach { (e, d) -> shown[e] = shown.getValue(e).applyDiff(d) }
                q = m.next
                if (m.recovery) awaitingSnapshot = false
                emptyList()
            }
            awaitingSnapshot -> emptyList() // запрос восстановления уже отправлен
            else -> { awaitingSnapshot = true; listOf(ResyncScreen(q)) } // пропуск
        }
        else -> error("unexpected $m")
    }
}

/** S4: у каждого поддерева своя версия, восстанавливается только повреждённое поддерево. */
class SubtreeVersionClient : ClientProtocol {
    private val shown = HashMap<String, Value>()
    override val display: Map<String, Value> get() = if (shown.size == SCREEN_ENTITIES.size) shown else emptyMap()
    private val versions = HashMap<String, Int>()
    private val awaiting = HashSet<String>()

    fun version(entity: String): Int? = versions[entity]
    fun isAwaiting(): Boolean = awaiting.isNotEmpty()

    override fun hello(): Hello {
        awaiting.clear() // запросы восстановления могли потеряться вместе с соединением
        return Hello(vector = HashMap(versions))
    }

    override fun onMessage(m: ToClient): List<ToServer> = when (m) {
        is SubtreeSnapshot -> {
            val v = versions[m.entity]
            if (v == null || m.version >= v || m.entity in awaiting) {
                shown[m.entity] = m.value; versions[m.entity] = m.version; awaiting.remove(m.entity)
            }
            emptyList()
        }
        is SubtreePatch -> {
            val v = versions[m.entity]
            when {
                v == null -> emptyList()
                m.next <= v -> emptyList() // дубль или устаревший патч
                m.base == v -> {
                    // Патч с подходящей базой безопасен и во время ожидания: так приходит досылка истории.
                    shown[m.entity] = shown.getValue(m.entity).applyDiff(m.diff)
                    versions[m.entity] = m.next
                    if (m.recovery) awaiting.remove(m.entity)
                    emptyList()
                }
                m.entity in awaiting -> emptyList() // запрос восстановления уже отправлен
                else -> { awaiting += m.entity; listOf(ResyncSubtree(m.entity, v)) } // пропуск
            }
        }
        else -> error("unexpected $m")
    }
}

fun newClient(s: Strategy): ClientProtocol = when (s) {
    Strategy.S1, Strategy.S5 -> PlainClient()
    Strategy.S3 -> ScreenVersionClient()
    Strategy.S4 -> SubtreeVersionClient()
}

// ---------- Серверная часть доставки ----------

/** Изменение состояния экрана на сервере интерфейса после обработки потока. */
data class EntityChange(
    val entity: String,
    val oldSeq: Int,
    val newSeq: Int,
    val oldValue: Value,
    val newValue: Value,
)

/** Шаг экрана: набор изменений, которые применились вместе, и версия экрана до и после (для S3). */
data class ScreenStep(val qFrom: Long, val qTo: Long, val changes: List<EntityChange>)

/** Текущее состояние экрана на сервере интерфейса. */
interface ScreenView {
    val values: Map<String, Value>
    val seqs: Map<String, Int>
    val q: Long
}

/**
 * Серверная часть доставки. [onStep] вызывается после каждого изменения состояния экрана
 * и возвращает сообщения для всех подключённых клиентов; [onRequest] отвечает одному клиенту.
 * История последних патчей позволяет догнать клиента без снимка после короткого разрыва.
 * Её объём ограничен в байтах ([historyBytes]), чтобы у S3 и S4 был одинаковый бюджет памяти.
 */
abstract class Delivery(protected val historyBytes: Int) {
    abstract fun onStep(step: ScreenStep, view: ScreenView): List<ToClient>
    abstract fun onRequest(req: ToServer, view: ScreenView): List<ToClient>
    /** Вызывается при перезапуске сервера: история в памяти теряется. */
    abstract fun reset()
}

class PlainDelivery(historyBytes: Int) : Delivery(historyBytes) {
    override fun onStep(step: ScreenStep, view: ScreenView) =
        step.changes.map { PlainPatch(it.entity, diffOf(it.oldValue, it.newValue)) }

    override fun onRequest(req: ToServer, view: ScreenView): List<ToClient> =
        listOf(PlainMount(HashMap(view.values), recovery = true))

    override fun reset() {}
}

class ScreenVersionDelivery(historyBytes: Int) : Delivery(historyBytes) {
    private val history = ArrayDeque<ScreenPatch>()
    private var stored = 0

    override fun onStep(step: ScreenStep, view: ScreenView): List<ToClient> {
        val p = ScreenPatch(step.qFrom, step.qTo, step.changes.associate { it.entity to diffOf(it.oldValue, it.newValue) })
        history.addLast(p); stored += p.bytes()
        while (stored > historyBytes && history.isNotEmpty()) stored -= history.removeFirst().bytes()
        return listOf(p)
    }

    override fun onRequest(req: ToServer, view: ScreenView): List<ToClient> {
        val from = when (req) {
            is Hello -> req.q
            is ResyncScreen -> req.q
            else -> null
        }
        if (from != null && from == view.q && req is Hello) return emptyList()
        val snapshot = ScreenSnapshot(view.q, HashMap(view.values), recovery = true)
        if (from != null && from < view.q) {
            val start = history.indexOfFirst { it.base == from }
            if (start >= 0 && history.last().next == view.q) {
                val chain = history.drop(start).map { it.copy(recovery = true) }
                // Досылаем пропущенные патчи, только если это дешевле снимка.
                if (chain.sumOf { it.bytes() } < snapshot.bytes()) return chain
            }
        }
        return listOf(snapshot)
    }

    override fun reset() { history.clear(); stored = 0 }
}

class SubtreeVersionDelivery(historyBytes: Int) : Delivery(historyBytes) {
    // Общий для всех поддеревьев буфер последних патчей с тем же бюджетом в байтах, что у S3.
    private val log = ArrayDeque<SubtreePatch>()
    private var stored = 0
    private val history: Map<String, List<SubtreePatch>> get() = log.groupBy { it.entity }

    override fun onStep(step: ScreenStep, view: ScreenView): List<ToClient> = step.changes.map {
        val p = SubtreePatch(it.entity, it.oldSeq, it.newSeq, diffOf(it.oldValue, it.newValue))
        log.addLast(p); stored += p.bytes()
        while (stored > historyBytes && log.isNotEmpty()) stored -= log.removeFirst().bytes()
        p
    }

    override fun onRequest(req: ToServer, view: ScreenView): List<ToClient> {
        val wanted: Map<String, Int?> = when (req) {
            is Hello -> SCREEN_ENTITIES.associateWith { req.vector?.get(it) }
            is ResyncSubtree -> mapOf(req.entity to req.version)
            else -> emptyMap()
        }
        val out = ArrayList<ToClient>()
        val byEntity = history
        for ((e, v) in wanted) {
            val current = view.seqs.getValue(e)
            if (v != null && v == current && req is Hello) continue
            val h = byEntity[e]
            val start = if (v == null || h == null) -1 else h.indexOfFirst { it.base == v }
            val snapshot = SubtreeSnapshot(e, current, view.values.getValue(e), recovery = true)
            val chain = if (v != null && v < current && h != null && start >= 0 && h.last().next == current)
                h.drop(start).map { it.copy(recovery = true) } else null
            // Досылаем пропущенные патчи поддерева, только если это дешевле его снимка.
            if (chain != null && chain.sumOf { it.bytes() } < snapshot.bytes()) out += chain else out += snapshot
        }
        return out
    }

    override fun reset() { log.clear(); stored = 0 }
}

fun newDelivery(s: Strategy, historyBytes: Int): Delivery = when (s) {
    Strategy.S1, Strategy.S5 -> PlainDelivery(historyBytes)
    Strategy.S3 -> ScreenVersionDelivery(historyBytes)
    Strategy.S4 -> SubtreeVersionDelivery(historyBytes)
}
