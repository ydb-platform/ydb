"""Derive measurements from observed discovery traffic, including incomplete runs."""
import base64

from ydb._grpc.common.protos import ydb_discovery_pb2 as pb, ydb_status_codes_pb2 as codes

# The final two changes exercise recovery and return the balancer to its original site.
PLAN = [
    ("start", True, "Начальный long poll"),
    ("switch", True, "Перевод A → B, флаг включён"),
    ("off", False, "Выключение флага"),
    ("switch", False, "Возврат B → A, флаг выключен"),
    ("on", True, "Включение флага"),
    ("switch", True, "Повтор A → B, флаг включён"),
    ("switch", True, "Возврат B → A, флаг включён"),
]


def decode(line, database):
    prefix, number, kind, value = line.rstrip("\n").split(" ", 3)
    if prefix != "LP" or kind not in ("send", "recv", "error"):
        raise ValueError("unrecognized client output")
    event = dict(kind=kind, rpc=int(number))
    if kind == "error":
        return dict(event, error="grpc/" + value)
    raw = base64.b64decode(value, validate=True)
    if kind == "send":
        request = pb.ListEndpointsRequest.FromString(raw)
        if request.database != database or request.service:
            raise ValueError("unexpected discovery database or service filter")
        return dict(event, hash=request.snapshot_hash.hex(), request_b64=value)
    operation = pb.ListEndpointsResponse.FromString(raw).operation
    if operation.status != codes.StatusIds.SUCCESS or not operation.ready:
        return dict(event, kind="error", error=f"ydb/{operation.status}", ready=operation.ready)
    snapshot = pb.ListEndpointsResult()
    if not operation.result.Unpack(snapshot) or not snapshot.endpoints:
        return dict(event, kind="error", error="missing or empty ListEndpointsResult")
    endpoints = sorted({f"{ep.node_id}@{ep.address}:{ep.port}/{'tls' if ep.ssl else 'plain'}"
                        for ep in snapshot.endpoints})
    return dict(event, hash=snapshot.snapshot_hash.hex(), endpoints=endpoints,
                result_b64=base64.b64encode(operation.result.value).decode())


def elapsed(start, end):
    return round((end["ns"] - start["ns"]) / 1e9, 6)


def measure(events, sdk, step, target=None):
    action, enabled, _ = PLAN[step]
    marks = [e for e in events if e["kind"] == "mark"]
    row = dict(step=step, sdk=sdk, action=action, enabled=enabled,
               result="нет отметки", recv_s=None, request_s=None, hold_s=None)
    if step >= len(marks):
        return row
    mark = marks[step]
    stop = marks[step + 1]["ns"] if step + 1 < len(marks) else float("inf")
    data = [e for e in events if e.get("sdk") == sdk and e["ns"] < stop]
    before = [e for e in data if e["ns"] < mark["ns"]]
    after = [e for e in data if e["ns"] >= mark["ns"]]
    sends = {e["rpc"]: e for e in data if e["kind"] == "send"}
    previous = next((e for e in reversed(before) if e["kind"] == "recv"), None)
    if step and (not previous or bool(previous["hash"]) != PLAN[step - 1][1]):
        return dict(row, result="нет исходного снимка в нужном режиме")
    if len({e["pid"] for e in data}) > 1:
        return dict(row, result="сменился PID")
    if previous:
        row["before"] = previous["endpoints"]
        last = before[-1]
        if last["kind"] == "send" and last["hash"] and last["hash"] == previous["hash"]:
            row["pending_rpc"] = last["rpc"]
    row["result"] = "ждём ответ"
    for i, reply in enumerate(after):
        if reply["kind"] != "recv" or bool(reply["hash"]) != enabled:
            continue
        send = sends.get(reply["rpc"])
        if not send or send["ns"] >= reply["ns"]:
            continue
        if target is not None and reply["endpoints"] != target:
            continue
        if action == "switch":
            if previous["endpoints"] == reply["endpoints"]:
                row["result"] = "список прежний"
                continue
            if enabled and previous["hash"] == reply["hash"]:
                return dict(row, result="список изменился с прежним хешем")
        if action == "on" and send["hash"]:
            continue
        if not enabled and action == "switch" and send["hash"]:
            continue
        row.update(hold_s=None, request_s=None, next_rpc=None, pid=reply["pid"],
                   rpc=reply["rpc"], endpoints=reply["endpoints"],
                   hash=reply["hash"], recv_s=elapsed(mark, reply),
                   rpc_s=elapsed(send, reply), sent_hash=send["hash"])
        if send["hash"] and send["ns"] < mark["ns"]:
            row["hold_s"] = elapsed(send, mark)
        if action == "switch" and not enabled:
            # There is no hash to acknowledge in periodic mode.
            return dict(row, result="получен")
        following = after[i + 1:]
        follow = next((e for e in following if e["kind"] == "send"), None)
        if not follow:
            return dict(row, result="ждём следующий запрос")
        if follow["hash"] != reply["hash"]:
            row["result"] = "следующий запрос с другим хешем"
            continue
        row.update(next_rpc=follow["rpc"], request_s=elapsed(mark, follow))
        if not enabled:
            # Require a full successful cycle without a hash, not just an error retry.
            confirmation = next((e for e in following if e.get("rpc") == follow["rpc"]
                                 and e["kind"] in ("recv", "error")), None)
            if not confirmation:
                return dict(row, result="ждём ответ без хеша")
            if confirmation["kind"] != "recv" or confirmation["hash"]:
                row["result"] = "нет полного цикла без хеша"
                continue
        return dict(row, result="подтверждено")
    return row


def confirmed(row):
    return row["result"] in ("подтверждено", "получен")


def phase(events, sdks, step):
    rows = [measure(events, sdk, step) for sdk in sdks]
    if not all(map(confirmed, rows)):
        return rows
    # A rollout may expose intermediate lists. Measure arrival at the common list.
    marks = [e for e in events if e["kind"] == "mark"]
    stop = marks[step + 1]["ns"] if step + 1 < len(marks) else float("inf")
    latest = {}
    for event in events:
        if event["kind"] == "recv" and event["ns"] < stop:
            latest[event["sdk"]] = event["endpoints"]
    if len({tuple(value) for value in latest.values()}) > 1:
        for row in rows:
            row["result"] = "списки SDK различаются"
    elif any(row["endpoints"] != latest[row["sdk"]] for row in rows):
        return [measure(events, sdk, step, latest[sdk]) for sdk in sdks]
    return rows
