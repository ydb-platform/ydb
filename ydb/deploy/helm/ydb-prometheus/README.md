# YDB Monitoring Prometheus

Chart with resources for monitoring YDB clusters with Prometheus and Grafana.

This chart depends on [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack).

This chart installs following resources:

* Prometheus [additional scrape configs](https://github.com/prometheus-community/helm-charts/blob/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack/values.yaml#L3031) for external cluster
* Prometheus service-monitor object for internal cluster
* Configmaps with Grafana dashboards

## VDisk background latency during upgrades

The PutAsyncBlob, GetDiscover and GetAsync panels need an optional storage scrape.
The default `vdisks` scrape covers foreground latency. Enabling `vdisks_extended`
also collects detailed VDisk counters.

Before upgrading the first storage node, keep the existing `vdisks_async` entry
and add `vdisks_extended` to `ydb.counters`. Both entries are shown in
`values.yaml`. Keep the rest of the list because Helm replaces lists on override.
Deploy the updated chart before rolling out the storage binaries.

During the rollout, check that each storage node exports latency buckets through
one of the two jobs. A node may lack the other endpoint. After the last storage
node is upgraded, remove only `vdisks_async`. The dashboard continues to read
retained samples under both metric names.

## Monitoring External YDB Cluster (bare metal or virtual machines)

1. Set following in values.yaml:

```yaml
kube-prometheus-stack:
  prometheus:
    prometheusSpec:
      additionalScrapeConfigsSecret:
        enabled: true
        name: ydb-prometheus-additional-scrape-configs
        key: additional-scrape-configs.yaml
```

2. Secret (ydb-prometheus-additional-scrape-configs) will be generated with chart installation and referenced in prometheus CRD.

3. Set following in values.yaml to cluster monitor:

```yaml

ydb:
  clusters:
  - name: <cluster-name>
    type: external
    storage:
      name: <prometheus job name, will be formatted as ydb/<name>/counter/<counter name>>
      hosts:
      - <ydb storage hosts>
      port:
        number: <ydb storage monitoring port number>
    databases:
    - name: <prometheus job name, will be formatted as ydb/<name>/counter/<counter name>>
      hosts:
      - <ydb dynamic hosts>
      port:
        number: <ydb dynamic monitoring port number>

```

4. Install chart with `helm`

## Monitoring Internal YDB Cluster (deployed with ydb-operator)

1. Set following in values.yaml to cluster monitor:

```yaml

ydb:
  clusters:
  - name: <cluster-name>
    type: internal
    storage:
      name: <prometheus job name, will be formatted as serviceMonitor/<release namespace>/<release-name>/<counter number>
      namespace: <ydb cluster namespace>
      selector: <kubernetes label selector for ydb storage pods>
      port:
        name: <ydb storage service (status) port number>
    databases:
    - name: <prometheus job name, will be formatted as serviceMonitor/<release namespace>/<release-name>/<counter number>
      namespace: <ydb cluster namespace>
      selector: <kubernetes label selector for ydb database pods>
      port:
        name: <ydb database service (status) port number>

```

2. Install chart with `helm`
