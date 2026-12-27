package subtree.model

/**
 * Модель данных экрана «кошелёк».
 *
 * Экран состоит из пяти поддеревьев, каждое показывает одну сущность источника.
 * Горячие: баланс (число), история операций (последние [HISTORY_LIMIT] записей), статус заказа.
 * Холодные и крупные: профиль и витрина предложений — меняются редко, но занимают
 * бо́льшую часть экрана, как баннеры и карточки в реальных BDUI-экранах.
 * Сущность [OTHER] в экран не входит: она нужна, чтобы глобальный номер транзакции g
 * не совпадал с номером экранной транзакции q.
 */
const val HISTORY_LIMIT = 5

const val BALANCE = "balance"
const val HISTORY = "history"
const val ORDER = "order"
const val PROFILE = "profile"
const val OFFERS = "offers"
const val OTHER = "other"

/** Размер холодных поддеревьев в символах (параметр экрана). */
const val PROFILE_CHARS = 2000
const val OFFER_CHARS = 400

val SCREEN_ENTITIES: List<String> = listOf(BALANCE, HISTORY, ORDER, PROFILE, OFFERS)
val ALL_ENTITIES: List<String> = SCREEN_ENTITIES + OTHER

sealed interface Value {
    /** Число с меткой последней транзакции: на экране это «обновлено в …», значения не повторяются. */
    data class Num(val v: Long, val tag: Long = 0) : Value
    data class Str(val v: String) : Value
    data class Lst(val items: List<String>) : Value
}

fun initialValue(entity: String): Value = when (entity) {
    BALANCE -> Value.Num(1000)
    HISTORY -> Value.Lst(emptyList())
    ORDER -> Value.Str("CREATED#0")
    PROFILE -> Value.Str(profileText(0))
    OFFERS -> Value.Lst((1..HISTORY_LIMIT).map { offerText(-it.toLong()) })
    else -> Value.Num(0)
}

/** Детерминированный текст заданной длины с уникальной меткой версии. */
private fun filler(tag: String, chars: Int): String = (tag + "|" + "lorem ipsum dolor sit amet ".repeat(chars / 27 + 1)).take(chars)
fun profileText(g: Long): String = filler("profile#$g", PROFILE_CHARS)
fun offerText(g: Long): String = filler("offer#$g", OFFER_CHARS)

/** Изменение сущности в источнике. Add и Append не идемпотентны: дубль меняет результат. */
sealed interface Op {
    data class Add(val delta: Long, val tag: Long = 0) : Op
    data class SetStr(val v: String) : Op
    data class Append(val item: String) : Op
}

fun Value.apply(op: Op): Value = when (op) {
    is Op.Add -> Value.Num((this as Value.Num).v + op.delta, op.tag)
    is Op.SetStr -> Value.Str(op.v)
    is Op.Append -> Value.Lst(((this as Value.Lst).items + op.item).takeLast(HISTORY_LIMIT))
}

/** Дифф поддерева, который сервер интерфейса отправляет клиенту. AppendItems зависит от базы. */
sealed interface Diff {
    data class Replace(val value: Value) : Diff
    data class AppendItems(val items: List<String>) : Diff
}

fun Value.applyDiff(d: Diff): Value = when (d) {
    is Diff.Replace -> d.value
    is Diff.AppendItems -> Value.Lst(((this as Value.Lst).items + d.items).takeLast(HISTORY_LIMIT))
}

/** Минимальный дифф, переводящий [old] в [new]. Для списка пробует дописать хвост. */
fun diffOf(old: Value, new: Value): Diff {
    if (old is Value.Lst && new is Value.Lst) {
        for (k in 0..new.items.size) {
            val tail = new.items.takeLast(k)
            if ((old.items + tail).takeLast(HISTORY_LIMIT) == new.items) {
                val replaceCost = new.bytes()
                val appendCost = tail.sumOf { it.length + 3 } + 2
                return if (appendCost < replaceCost) Diff.AppendItems(tail) else Diff.Replace(new)
            }
        }
    }
    return Diff.Replace(new)
}

/** Оценка размера в байтах для JSON-представления. Используется для метрики M4. */
fun Value.bytes(): Int = when (this) {
    is Value.Num -> 10 + v.toString().length + tag.toString().length
    is Value.Str -> 2 + v.length
    is Value.Lst -> 2 + items.sumOf { it.length + 3 }
}

fun Diff.bytes(): Int = when (this) {
    is Diff.Replace -> 12 + value.bytes()
    is Diff.AppendItems -> 14 + items.sumOf { it.length + 3 }
}

/**
 * Одна запись об изменении сущности. Транзакция источника с номером [g] порождает
 * по записи на каждую затронутую сущность.
 *
 * @property g глобальный логический номер транзакции источника (сквозной).
 * @property q номер экранной транзакции (только транзакции, затрагивающие экран; 0 для прочих).
 *   Используется стратегией S3 как единая версия экрана.
 * @property seq номер изменения сущности (версия сущности, без пропусков).
 *   Используется стратегией S4 как версия поддерева.
 * @property screenParts сколько записей экранной транзакции q относится к экрану.
 */
data class Change(
    val g: Long,
    val q: Long,
    val entity: String,
    val seq: Int,
    val op: Op,
    val screenParts: Int,
)

/** Запись журнала источника (эталон чекера). */
data class Txn(
    val g: Long,
    val q: Long,
    val tConfirm: Double,
    val changes: List<Change>,
    /** Значения сущностей после транзакции. */
    val after: Map<String, Value>,
)

/** Отчёт рендера: что клиент показывает после изменения экрана. */
data class RenderReport(
    val t: Double,
    val client: Int,
    val display: Map<String, Value>,
)
