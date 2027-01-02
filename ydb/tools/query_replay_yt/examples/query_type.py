"""Group replay outcomes by KQP entry point, even when no plans are available."""

requires = []


def analyze(context):
    message = context["replay_message"]
    if message is None:
        return {"checks": [{"name": "has_query_type", "status": "skip"}]}

    query_type = message.get("QueryType")
    return {
        "features": {"query_type": query_type, "replay_status": context["replay_status"]},
        "checks": [{"name": "has_query_type", "status": "pass" if query_type else "fail"}],
    }
