"""Embedded JSON Lines worker for trusted Query Replay analysis scripts."""
import hashlib
import json
import os
import sys


# Reserve the protocol descriptors. Even native print calls go to stderr.
requests = os.fdopen(os.dup(0), "rb")
responses = os.fdopen(os.dup(1), "wb")
os.dup2(2, 1)
with open(os.devnull, "rb") as devnull:
    os.dup2(devnull.fileno(), 0)


def load_script(path, digest):
    with open(path, "rb") as source:
        code = source.read()
    if hashlib.sha256(code).hexdigest().upper() != digest:
        raise ValueError("script changed since submission")
    namespace = {"__file__": path, "__name__": "query_replay_analysis"}
    exec(compile(code, path, "exec"), namespace)
    requires = namespace.get("requires", ["old_plan", "new_plan"])
    if not isinstance(requires, (list, tuple)) or not set(requires) <= {"old_plan", "new_plan"}:
        raise ValueError("requires must list old_plan and/or new_plan")
    return requires, namespace["analyze"]


def run(script, request):
    requires, analyze = script
    context = request.copy()
    # Decode a fresh message per script so mutations cannot leak between checks.
    message = json.loads(request["replay_message"]) if "replay_message" in request else None
    context["replay_message"] = message
    context["old_plan"] = message.get("QueryPlan") if message else None
    for key in ("old_plan", "new_plan"):
        context[key] = json.loads(context[key]) if context[key] else None
    missing = [key for key in requires if context[key] is None]
    if missing:
        return {"analysis_status": "skipped", "error": "missing " + ", ".join(missing)}

    result = analyze(context)
    if not isinstance(result, dict) or result.keys() - {"features", "checks"}:
        raise ValueError("analyze must return a dict with optional features and checks")
    features, checks = result.get("features", {}), result.get("checks", [])
    if not isinstance(features, dict) or not isinstance(checks, list):
        raise ValueError("features must be a dict and checks a list")
    for check in checks:
        if (not isinstance(check, dict) or not isinstance(check.get("name"), str)
                or not check["name"] or check.get("status") not in ("pass", "fail", "skip")):
            raise ValueError("each check needs a name and a pass, fail or skip status")
    return {"analysis_status": "ok", "features": features, "checks": checks}


scripts = {}
for line in requests:
    try:
        message = json.loads(line)
        if "context" in message:
            request = message["context"]
        path = message["path"]
        if path not in scripts:
            scripts[path] = load_script(path, message["hash"])
        row = run(scripts[path], request)
        output = json.dumps(row, allow_nan=False).encode()
        if len(output) > 1024 * 1024:
            raise ValueError("analysis result exceeds 1 MiB")
    except BaseException as exc:
        output = json.dumps({"analysis_status": "error", "error": f"{type(exc).__name__}: {exc}"[:2048]}).encode()
    responses.write(output + b"\n")
    responses.flush()
