"""Measure the change in table read operations for a replayed query."""

requires = ["old_plan", "new_plan"]


def count_reads(plan):
    return sum(len(table.get("reads", [])) for table in plan.get("tables", []))


def analyze(context):
    old = count_reads(context["old_plan"])
    new = count_reads(context["new_plan"])
    return {
        "features": {
            "query_type": context["replay_message"].get("QueryType", "unknown"),
            "old_reads": old,
            "new_reads": new,
            "read_delta": new - old,
        },
        "checks": [{"name": "no_added_reads", "status": "pass" if new <= old else "fail"}],
    }
