# YDB Monitoring Prometheus

Chart with resources for monitoring YDB clusters with Prometheus and Grafana.

This chart depends on [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack).

This chart installs following resources:

* Prometheus [additional scrape configs](https://github.com/prometheus-community/helm-charts/blob/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack/values.yaml#L3031) for external cluster
* Prometheus service-monitor object for internal cluster
* Configmaps with Grafana dashboards

## VDisk background latency during upgrades

Select the regular **VDisk job** before choosing a storage pool on the distributed
storage latency dashboard. Use distinct storage job names for clusters sharing
a Prometheus data source. The VDisk panels match the selected job and its
`_async` and `_extended` suffixes. Select the database and **DSProxy pool**
independently for the proxy panels. Update saved links that used
`var-storagePool=pool-b` for both sets of panels to include
`var-storagePool=pool-b&var-proxyPool=pool-b`.

By default, the chart tells Grafana the bundled Prometheus version so it can
request distinct label values. This requires an image tag like `v2.41.0` and
the default data source URL. Leave
`kube-prometheus-stack.grafana.sidecar.datasources.defaultDatasourceEnabled`
at `null` for this behavior. An explicit `true` uses the stack's original
provisioning without version metadata. Set it to `false` to disable the source.
For an external data source, configure `jsonData.prometheusType` and
`jsonData.prometheusVersion` to match the actual backend.

The default `vdisks` scrape covers foreground latency. On upgraded nodes,
`vdisks_extended` supplies PutAsyncBlob, GetDiscover and GetAsync latency
regardless of `ExtendedVDiskCounters`. Detailed counters such as
`LatencyCompletedCount` require that flag. It defaults to true and changing it
requires a storage node restart.

If `monitoring_config.database_labels.services` explicitly includes `vdisks` or
`vdisks_async`, add `vdisks_extended` before upgrading the first node to preserve
the `database` and `slot` labels. Keep the existing entries while their services
are in use. Leave the default empty list unchanged.

Each node populates only one background endpoint. An absent counter group
returns HTTP 204, which Prometheus 2.41 reports as `up=0`. Explicit service
labels can create an empty group that returns HTTP 200 and reports `up=1`.

1. Before enabling both jobs, set two time-limited Alertmanager silences to
   suppress `TargetDown` notifications during the rollout. Match
   `alertname="TargetDown"` and one exact job per silence. For example, for
   `ydb/prod/store/counter/vdisks`, use `job="ydb/prod/store/counter/vdisks_async"`
   and `job="ydb/prod/store/counter/vdisks_extended"` in separate silences.
2. Enable both optional entries in `ydb.counters` and deploy the updated chart
   before upgrading storage nodes. Keep the rest of the list because Helm
   replaces lists on override.
3. Keep the regular job monitored. Alerts can still fire, and the silences also
   suppress notifications for real failures. For each storage node, verify
   a fresh `vdisks_async_LatencyMs_bucket` or `vdisks_extended_LatencyMs_bucket`
   sample after each upgrade step. Checking `up` alone can miss an empty response.
4. After the last upgrade, remove `vdisks_async` and expire both silences.
   The dashboard still reads retained samples from both jobs.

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
