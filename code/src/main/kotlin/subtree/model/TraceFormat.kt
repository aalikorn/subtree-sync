package subtree.model

/**
 * Общий формат трассы (JSON Lines). Одна строка — одна запись.
 *
 * Журнал источника:
 *   {"type":"txn","g":12,"q":9,"t":431.7,"changes":[{"entity":"balance","seq":5,"op":{"add":-40}}],
 *    "after":{"balance":{"num":960}}}
 * Отчёт рендера:
 *   {"type":"render","t":455.1,"client":0,"display":{"balance":{"num":960},"history":{"list":["pay12:-40"]},"order":{"str":"PAID#3"}}}
 *
 * Времена в миллисекундах от начала прогона. Чекеру достаточно этих двух видов записей.
 */
object TraceFormat {
    private fun str(s: String) = buildString {
        append('"')
        for (ch in s) when (ch) {
            '"' -> append("\\\""); '\\' -> append("\\\\"); '\n' -> append("\\n")
            else -> append(ch)
        }
        append('"')
    }

    fun value(v: Value): String = when (v) {
        is Value.Num -> "{\"num\":${v.v},\"tag\":${v.tag}}"
        is Value.Str -> "{\"str\":${str(v.v)}}"
        is Value.Lst -> "{\"list\":[${v.items.joinToString(",") { str(it) }}]}"
    }

    fun op(o: Op): String = when (o) {
        is Op.Add -> "{\"add\":${o.delta},\"tag\":${o.tag}}"
        is Op.SetStr -> "{\"set\":${str(o.v)}}"
        is Op.Append -> "{\"append\":${str(o.item)}}"
    }

    fun txn(t: Txn): String =
        "{\"type\":\"txn\",\"g\":${t.g},\"q\":${t.q},\"t\":${"%.3f".format(java.util.Locale.ROOT, t.tConfirm)}," +
            "\"changes\":[${t.changes.joinToString(",") { "{\"entity\":${str(it.entity)},\"seq\":${it.seq},\"op\":${op(it.op)}}" }}]," +
            "\"after\":{${t.after.entries.joinToString(",") { "${str(it.key)}:${value(it.value)}" }}}}"

    fun render(r: RenderReport): String =
        "{\"type\":\"render\",\"t\":${"%.3f".format(java.util.Locale.ROOT, r.t)},\"client\":${r.client}," +
            "\"display\":{${r.display.entries.sortedBy { it.key }.joinToString(",") { "${str(it.key)}:${value(it.value)}" }}}}"
}
