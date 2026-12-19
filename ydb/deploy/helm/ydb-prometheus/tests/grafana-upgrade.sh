#!/usr/bin/env bash
# Requires Helm and Python 3. Run after helm dependency build.
set -euo pipefail

chart=$(dirname "$0")/..
render() {
    helm template test "$chart" "$@"
}

# GitOps can render existing installations in install mode.
check_images() {
    render "$@" | grep -F 'image: "grafana/grafana:9.3.1"'
    render "$@" -f "$chart/grafana-12.yaml" | grep -F 'image: "grafana/grafana:12.4.17"'
}
check_images
check_images --is-upgrade

# Dashboard sidecars in the same namespace can read both releases.
dashboards() {
    render --show-only templates/configmaps-grafana.yaml "$@"
}
default=$(dashboards)
test "$default" = "$(dashboards -f "$chart/grafana-12.yaml")"
# Helm stores dashboard JSON as a quoted string. Check both the saved and active queries.
python3 -c '
import json
import sys

line = next(line for line in sys.stdin if line.strip().startswith("distributed-storage-latencies-leveled.json:"))
dashboard = json.loads(json.loads(line.split(": ", 1)[1]))
variables = {v["name"]: v for v in dashboard["templating"]["list"]}
for name, query in {
    "vdiskJob": "label_values(vdisks_VDiskCount, job)",
    "storagePool": "label_values(vdisks_VDiskCount{job=\"$vdiskJob\"}, storagePool)",
    "dsProxyPool": (
        "label_values({__name__=\"dsproxynode_responseTimeMs_bucket\", container=\"ydb-dynamic\", "
        "database=\"$database\", le=\"+Inf\"}, storagePool)"
    ),
}.items():
    var = variables[name]
    assert var["definition"] == var["query"]["query"] == query, name
    assert var["refresh"] == 2, name
assert not variables["database"]["includeAll"]
' <<< "$default"

# Render the documented SQLite restore example against the locked Grafana chart.
example() {
    awk -v heading="$1" '
        $0 == heading {section=1}
        section && /^```yaml$/ {copy=1; next}
        copy && /^```$/ {exit}
        copy
    ' "$chart/README.md"
}
restore=$(example '## Upgrading Grafana')
# The restored claim belongs in the Grafana namespace, which can differ from Helm's.
deployment=$(render --is-upgrade --namespace observability \
    --set kube-prometheus-stack.grafana.namespaceOverride=visualization \
    -f - -f "$chart/grafana-12.yaml" \
    --show-only charts/kube-prometheus-stack/charts/grafana/templates/deployment.yaml <<< "$restore")
grep -Fx '  namespace: visualization' <<< "$deployment"
grep -F 'type: Recreate' <<< "$deployment"
grep -F 'claimName: grafana-restored' <<< "$deployment"

# Only an additional data source can supply seriesEndpoint in the locked chart.
legacy=$(example '### Prometheus before 2.24')
source_config=$(render --is-upgrade -f - -f "$chart/grafana-12.yaml" \
    --show-only charts/kube-prometheus-stack/templates/grafana/configmaps-datasources.yaml <<< "$legacy")
test "$(grep -c 'uid: prometheus' <<< "$source_config")" -eq 1
grep -F 'url: http://old-prometheus:9090' <<< "$source_config"
grep -F 'seriesEndpoint: true' <<< "$source_config"
