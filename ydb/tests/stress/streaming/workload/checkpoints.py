import json
from collections import Counter
from urllib.request import urlopen


def completed_checkpoints(monitoring_endpoints, paths) -> Counter[str]:
    counts: Counter[str] = Counter()
    for endpoint in monitoring_endpoints:
        with urlopen(endpoint.rstrip("/") + "/counters/counters=kqp/json", timeout=10) as response:
            data = json.load(response)
        for metric in data.get("metrics", data.get("sensors", [])):
            labels = metric["labels"]
            name = paths.get(labels.get("path"))
            if (
                name
                and labels.get("subsystem") == "checkpoint_coordinator"
                and labels.get("sensor") == "CompletedCheckpoints"
            ):
                counts[name] += metric.get("value", 0)
    return counts
