"""Regenerate the human and machine readable evidence from a single journal."""
import csv
from html import escape
import json
from pathlib import Path
import sys

from evidence import PLAN, confirmed, phase


def seconds(t):
    return "—" if t is None else f"{t:.6f}"


def route(row):
    if not row.get("rpc"):
        return "—"
    if row["hold_s"] is not None:
        return "long poll до метки"
    if row["sent_hash"]:
        return "long poll после метки"
    return "обычный запрос"


def comparison(sdks, rows):
    switches = [step for step, (action, _, _) in enumerate(PLAN) if action == "switch"]
    by_step = {(r["step"], r["sdk"]): r for r in rows}
    parts = ["""<section><h2>Получение изменённого списка, с</h2>
<table><tr><th>SDK</th><th>A → B · ON</th><th>B → A · OFF</th>
<th>A → B · ON</th><th>B → A · ON</th><th>Ответов на начатый long poll</th></tr>"""]
    for sdk in sdks:
        samples = [by_step[step, sdk] for step in switches]
        direct = sum(confirmed(r) and r["enabled"] and r.get("pending_rpc") == r.get("rpc")
                     for r in samples)
        cells = "".join(f"<td>{seconds(r['recv_s']) if confirmed(r) else '—'}</td>" for r in samples)
        parts.append(f"<tr><td>{escape(sdk)}</td>{cells}<td>{direct} из 3</td></tr>")
    parts.append("</table></section>")
    return "".join(parts)


def html_report(meta, rows, events, description, issues):
    mode = "Локальная имитация · TLS" if meta["mode"] == "local" else "Стенд · TLS"
    parts = [f"""<!doctype html><html lang="ru"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>YDB · {mode} · Discovery</title>
<style>
body{{margin:32px auto;max-width:1100px;padding:0 16px;font:16px/1.5 system-ui;color:#17283f;background:#f6f7fb}}
section,details{{background:white;border:1px solid #dee4ee;border-radius:12px;padding:8px 20px;margin:18px 0;overflow:auto}}
table{{width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums}}
th,td{{padding:7px 10px;text-align:right;border-bottom:1px solid #e7ebf3}}
th:first-child,td:first-child{{text-align:left;font-weight:600}}
h1{{line-height:1.15}}h2{{font-size:18px}} small,th{{color:#485872}} summary{{cursor:pointer;font-weight:600}}
code,pre{{overflow-wrap:anywhere;white-space:pre-wrap}}pre{{font-size:13px}}.bar{{display:flex;height:9px;min-width:100px}}
.bar i{{background:#007c83}}.bar b{{background:#d88b19}}strong{{color:#006d71}}
</style>
<small>{mode} · {escape(meta['utc'])}</small><h1>YDB · Обновление эндпоинтов</h1>
<p><code>{escape(meta['address'])} {escape(meta['database'])}</code></p>
<h2>{escape(description)}</h2>
<p>Все времена в секундах от метки. Бирюзовый отрезок показывает время до получения списка,
оранжевый — до следующего запроса SDK с хешем из ответа.
Масштаб отдельный для каждого шага. Порога по времени нет.</p>
<p>При выключении флага проверяется также ответ на следующий запрос без хеша.
В обычном режиме для смены списка измеряется только получение ответа.</p>"""]
    if meta["mode"] == "local":
        parts.append("<p>Использованы настоящие драйверы и локальный имитатор DiscoveryService. Задержки на реальном стенде измеряются отдельно.</p>")
    else:
        parts.append("<p>Время отсчитывается от нажатия Enter. В него входят действия оператора, применение настроек и сеть.</p>")
    marks = [e for e in events if e["kind"] == "mark"]
    parts.append("<p>" + " · ".join(f"{escape(s)} {escape(v)}" for s, v in meta["versions"].items()) + "</p>")
    parts.append(comparison(meta["versions"], rows))
    for step, (_, _, name) in enumerate(PLAN):
        items = [r for r in rows if r["step"] == step]
        scale = max([0.000001] + [r["request_s"] or r["recv_s"] or 0 for r in items])
        stamp = marks[step]["utc"] if step < len(marks) else "нет метки"
        parts.append(f"""<section><h2>{step}. {name}</h2><small>{stamp} · шкала до {scale:.6f} с</small>
<table><tr><th>SDK</th><th>Ответ</th><th>След. запрос</th><th>Время</th><th>Запрос за списком</th><th>RPC</th><th>Свидетельство</th></tr>""")
        for r in items:
            first = (r["recv_s"] or 0) * 100 / scale
            extra = max(0, (r["request_s"] or 0) * 100 / scale - first)
            calls = str(r.get("rpc", "—")) + (" → " + str(r["next_rpc"]) if r.get("next_rpc") else "")
            parts.append(f"""<tr><td>{escape(r['sdk'])}</td><td>{seconds(r['recv_s'])}</td>
<td>{seconds(r['request_s'])}</td><td><div class="bar"><i style="width:{first}%"></i><b style="width:{extra}%"></b></div></td>
<td>{route(r)}</td><td>{calls}</td><td>{r['result']}</td></tr>""")
        parts.append("</table><details><summary>PID, хеши и состав эндпоинтов</summary>")
        for r in items:
            prev, new = set(r.get("before", [])), set(r.get("endpoints", []))
            if not new:
                continue
            delta = ["− " + x for x in sorted(prev - new)] + ["+ " + x for x in sorted(new - prev)]
            text = (f"{r['sdk']} · PID {r['pid']} · {r['sent_hash'] or '∅'} → {r['hash'] or '∅'}\n"
                    + "\n".join(delta or ["Список прежний"]) + "\nПолучены " + ", ".join(sorted(new)))
            parts.append("<pre>" + escape(text) + "</pre>")
        parts.append("</details></section>")
    parts.append(f"<details><summary>Ошибки и завершения RPC до остановки ({len(issues)})</summary>")
    for e in issues:
        parts.append("<pre>" + escape(json.dumps(e, ensure_ascii=False)) + "</pre>")
    parts.append("""</details><p>Длительность долгого запроса может включать ожидание до метки.
Повтор хеша показывает, что драйвер принял снимок для discovery. Выполнение запросов к данным не проверяется.</p>
<a href="timings.csv">CSV</a> · <a href="events.jsonl">События с protobuf</a> · <a href="summary.json">Итоговый JSON</a></html>""")
    return "".join(parts)


def generate(path):
    events = [json.loads(line) for line in (path / "events.jsonl").read_text().splitlines()]
    meta = events[0]
    sdks = meta["versions"]
    finished = any(e["kind"] == "complete" for e in events)
    stop = next((e["ns"] for e in events if e["kind"] == "stop"), float("inf"))
    observed = [e for e in events if e["ns"] < stop]
    rows = [r for step in range(len(PLAN)) for r in phase(observed, sdks, step)]
    issues = [e for e in observed if e["kind"] in ("error", "reader_error")]
    polls = {(e["sdk"], e["rpc"]) for e in observed if e["kind"] == "send" and e["hash"]}
    deadlines = [e for e in issues if e["error"] == "grpc/4" and (e["sdk"], e["rpc"]) in polls]
    for sdk in sdks:
        starts = [e["pid"] for e in events if e.get("sdk") == sdk and e["kind"] == "start"]
        exits = [e for e in events if e.get("sdk") == sdk and e["kind"] == "exit"]
        if len(starts) != 1 or len(exits) != 1 or not exits[0]["stopping"] or exits[0]["code"] != 0:
            finished = False
    count = sum(map(confirmed, rows))
    complete = finished and count == len(rows)
    description = ("Сценарий завершён" if complete else "Недостаточно данных или прогон прерван")
    description += f" · подтверждено {count} из {len(rows)} наблюдений"
    description += f" · дедлайны long poll {len(deadlines)} · другие ошибки {len(issues) - len(deadlines)}"
    summary = dict(run=meta, complete=complete, measurements=rows, errors=issues, long_poll_deadlines=len(deadlines))
    (path / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
    fields = ["step", "action", "enabled", "sdk", "pid", "result", "recv_s", "request_s", "hold_s",
              "rpc_s", "pending_rpc", "rpc", "next_rpc", "sent_hash", "hash", "before", "endpoints"]
    with (path / "timings.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v) if isinstance(v, list) else v for k, v in row.items()})
    (path / "report.html").write_text(html_report(meta, rows, events, description, issues))
    print(description, path / "report.html", sep="\n", flush=True)
    return complete


if __name__ == "__main__":
    sys.exit(0 if generate(Path(sys.argv[1])) else 1)
