# YDB Monitoring Prometheus

Chart with resources for monitoring YDB clusters with Prometheus and Grafana.

This chart depends on [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack).

This chart installs following resources:

* Prometheus [additional scrape configs](https://github.com/prometheus-community/helm-charts/blob/8a4f9ea1fb0fe32f3169cbfbd9f0fc517f4aaa10/charts/kube-prometheus-stack/values.yaml#L3031) for external cluster
* Prometheus service-monitor object for internal cluster
* Configmaps with Grafana dashboards

## Upgrading Grafana

With the locked dependencies the chart keeps Grafana 9.3.1 by default.
To use indexed Prometheus lookups for the VDisk job, VDisk pool and DSProxy
pool, opt into Grafana 12.4.17. This changes Grafana for **all** dashboards.
Use the optional values file for both new installs and upgrades.

**Check storage pool names before updating the chart on either image.**
The latency panels use PromQL raw strings to preserve double quotes and
backslashes. A backtick in a name ends the string early, even if Grafana
selects that pool automatically. For affected pools, make a separate copy
of the new dashboard with a different UID and title. In its panel queries,
use `storagePool=${storagePool:doublequote}` for VDisks and
`storagePool=${dsProxyPool:doublequote}` for DSProxy in place of the
backtick-delimited matchers. Use this copy for names with backticks but
no backslashes. The doublequote formatter does not escape backslashes.
Update saved links to use the copy's UID.

Avoid Grafana time macros in pool, job and database names. The plugin
can replace `$__interval`, `$__range`, `$__rate_interval` and their variants
even inside quoted strings. For example, Grafana 12.4.17 can query
`pool-120000` for a pool named `pool-${__rate_interval_ms}`. If you use
such names, test the upgrade on a copy and verify the final query in
Prometheus. Stay on the previous image if the selected pool changes.

**Protect local data before replacing the pod.** By default, Grafana stores
SQLite on an `emptyDir` volume. The image change replaces the pod. Chart
dashboards are provisioned again, but the new pod loses local changes,
API-installed dashboards and tokens unless you migrate them.

For a single Grafana replica using SQLite, pause writes and take a
consistent snapshot outside the pod with SQLite's online backup API **before**
scaling down or upgrading. Test the restore on a copy. Keep the Grafana
secret key so that saved data source credentials can be decrypted. Stop
the old pod before another Grafana process opens the same database. For
a Deployment, use `Recreate` and clear any saved `rollingUpdate` settings.

* **Already using persistent storage.** Keep the existing persistence
  settings, including any `subPath`. If Helm manages the persistent volume
  claim (PVC), setting `existingClaim` removes the PVC from the manifest
  and Helm can delete it, even if the name is unchanged. Check the full
  render without `--show-only` for the original PVC. For a restore, place
  the database in the mounted data directory.
* **Migrating from the default `emptyDir`.** Create a separate PVC in the
  namespace of the Grafana Deployment. Check its rendered `metadata.namespace`
  first. With `kube-prometheus-stack.grafana.namespaceOverride` this can differ
  from the release namespace. Restore `grafana.db` to the root of the volume
  and ensure the Grafana user can write there. Enabling persistence alone
  does not copy the database.
  The example below is for this migration with no `subPath`. Replace
  `grafana-restored` with the new claim's name in your usual values file.

```yaml
kube-prometheus-stack:
  grafana:
    persistence:
      enabled: true
      existingClaim: grafana-restored
    deploymentStrategy:
      type: Recreate
      rollingUpdate: null
```

Alternatively, export resources before replacing the pod, then reimport them
and recreate credentials. For other storage configurations, follow
[Grafana's backup guide](https://grafana.com/docs/grafana/latest/administration/back-up-grafana/).

For rollback, stop all Grafana processes and restore the original snapshot
to a **clean** data directory or a new PVC. Never copy just `grafana.db`
over the upgraded database. SQLite can replay upgraded pages from a
leftover journal or write-ahead log. If reusing a volume, move the upgraded
database and all its side files (`grafana.db-journal`, `grafana.db-wal` and
`grafana.db-shm`, if present) to a backup location before restoring. With
the previous image and settings, verify the Deployment mounts the restored
claim before starting Grafana.
Rolling back the image alone leaves the migrated database.

Before upgrading, check the following settings.

* Check [data source UIDs](https://grafana.com/docs/grafana/latest/upgrade-guide/upgrade-v12/upgrade-v12.0/#grafana-data-source-uid-format-enforcement)
  in the rendered provisioning files, including replicas and additional
  sources. Each explicit UID must match `^[A-Za-z0-9_-]{1,40}$`. The suffix
  `-replica-0` leaves 30 characters for the base UID. Migrate incompatible
  UIDs and update references and saved links before upgrading. An invalid UID
  can stop startup **after** `deleteDatasources` has removed the old sources.
* Migrate legacy alerts to Grafana Alerting before upgrading past Grafana 10.
  Replace [AngularJS plugins](https://grafana.com/whats-new/2025-05-05-removal-of-angular/)
  before Grafana 12.
* Check `tag` and `sha` under `kube-prometheus-stack.grafana.image` in the
  effective Helm values. A pinned digest takes precedence over the tag.
* For filtered label lookups, use Prometheus 2.24 or later and leave
  **Use series endpoint** off. On a separately managed data source, set
  `jsonData.prometheusType` and `jsonData.prometheusVersion` to match the
  backend. Grafana 9.3.1 requires both for indexed lookups. Grafana 12.4.17
  assumes support when either is missing. For an older backend, see
  [Prometheus before 2.24](#prometheus-before-224) before upgrading.
* Grafana 12.4.17 sends `jsonData.seriesLimit` (default 40,000) on both
  paths. Backends enforcing the limit can truncate distinct label values
  on indexed lookups or matching series on `/series`. A single pool can
  account for many series. Raise the limit above the applicable count if
  needed, allowing for more network traffic and browser memory.
* For jobs or databases with backslashes in their names, use indexed
  lookups or stay on Grafana 9.3.1. Grafana 12.4.17 can discard matching
  pools when rechecking escaped names on `/series`, regardless of the limit.
* Check job and database names for dashboard variable references. On
  Grafana 12.4.17, both pool dropdowns can expand these references twice.
  For example, with data source UID `prometheus`, selecting `/Root/$ds` can
  list pools for `/Root/prometheus`. Check the `job` and `database` matchers
  in the browser's network log for label or `/series` requests. Stay on
  Grafana 9.3.1 if the requested name changes.
* The bundled latency **panels** use a scope without filters to prevent
  this second expansion. Keep the scope when copying the panels. The time
  macro restriction still applies.

### Prometheus before 2.24

Older Prometheus versions can ignore `match[]` filters on label lookups and
show unrelated jobs and pools. On a separately managed source, set both
version fields above or, on Grafana 12, force `jsonData.seriesEndpoint: true`.

If the chart points to an older backend through
`kube-prometheus-stack.grafana.sidecar.datasources.url`, the locked chart
ignores `seriesEndpoint` under the sidecar settings.
In your usual values file, disable the generated source and supply its
replacement together. This example assumes a single default source. Keep
the existing name, UID, URL, default status, scrape interval and any
authentication or exemplar settings. Merge the entry into any existing
`additionalDataSources` list. Disabling the generated source also disables
generated replica sources. Include replacements for any replicas you use.

```yaml
kube-prometheus-stack:
  grafana:
    sidecar:
      datasources:
        defaultDatasourceEnabled: false
    additionalDataSources:
      - name: Prometheus
        uid: prometheus
        type: prometheus
        access: proxy
        url: http://old-prometheus:9090
        isDefault: true
        jsonData:
          timeInterval: 30s
          seriesEndpoint: true
```

Before starting Grafana 12, verify the rendered `datasource.yaml` contains
one entry for the original UID with `seriesEndpoint: true`. After startup,
check for `/api/v1/series` requests instead of label requests.

### Render and upgrade

Prepare the locked dependencies in this chart directory. Skip the first
command if you have already added the repository. In both commands, replace
`monitoring`, `observability` and `my-values.yaml` with your release name,
release namespace and values file. Choose an existing namespace for a new
install. For an upgrade, keep the release namespace in both Helm commands.

```sh
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm dependency build .
helm template monitoring . --namespace observability --is-upgrade \
  -f my-values.yaml -f grafana-12.yaml \
  --show-only charts/kube-prometheus-stack/charts/grafana/templates/deployment.yaml
```

To check the chart defaults and the restore example after building the
dependencies, run `bash tests/grafana-upgrade.sh` with Python 3 available.

Before replacing the pod, verify the rendered image. For the SQLite restore,
check that the Deployment mounts `storage` at `/var/lib/grafana`. Verify
that `storage.persistentVolumeClaim.claimName` identifies the restored PVC
in the Deployment's namespace. Stop if the volume still uses `emptyDir` or
the claim is missing. Apply the opt-in file last and keep the same values
on subsequent upgrades and in GitOps renders.

```sh
helm upgrade --install monitoring . --namespace observability \
  -f my-values.yaml -f grafana-12.yaml
```

Check that a locally saved dashboard survived the restore. Open the storage
latency dashboard and select an uncached range with data. Verify all three
dropdowns and, for indexed lookups, check the browser's network log for
`/api/v1/label/.../values` requests with `match[]` filters. Label metadata
may include pools without samples in the exact time range.

For a pool named `pool-$vdiskJob`, check both latency sections in Query
Inspector. The `storagePool` matcher must contain the literal pool name.
If a second pool has the job name in place of `$vdiskJob`, compare their
PutTabletLog rates with Prometheus to verify each selection independently.

## VDisk background latency during upgrades

Select the regular **VDisk job** before choosing a storage pool on the distributed
storage latency dashboard. Use distinct storage job names for clusters sharing
a Prometheus data source. The VDisk panels match the selected job and its
`_async` and `_extended` suffixes. Select the database and **DSProxy pool**
independently. Each section shows the pool it queries. Before sharing an old
link, add the DSProxy pool explicitly. For example, use
`var-storagePool=pool-b&var-dsProxyPool=pool-b` to select the same pool in both
sections. With only `var-storagePool`, Grafana can select a different DSProxy
pool. For names containing a backtick, see [Upgrading Grafana](#upgrading-grafana).

The default `vdisks` scrape covers foreground latency. On upgraded nodes,
`vdisks_extended` supplies PutAsyncBlob, GetDiscover and GetAsync latency
regardless of `ExtendedVDiskCounters`. Detailed counters such as
`LatencyCompletedCount` require that flag. It defaults to true and changing it
requires a storage node restart.

Before upgrading the first node, check `monitoring_config.database_labels.services`.
Keep existing entries during the rollout. Background metrics and detailed
foreground counters such as GetFast `LatencyCompletedCount` now share the
`database` and `slot` label policy of `vdisks_extended`.

* If neither old service had labels (the default), leave the list unchanged.
  If both had labels, add `vdisks_extended`.
* If only `vdisks` had labels, adding `vdisks_extended` preserves foreground
  labels and adds labels to background metrics. Otherwise, foreground details
  lose their labels.
* If only `vdisks_async` had labels, adding `vdisks_extended` preserves
  background labels and adds labels to foreground details. Otherwise,
  background metrics lose their labels.

Adapt rules for whichever metrics change labels. On storage nodes that are
unassigned or assigned only to the domain, emitting these labels also requires
`monitoring_config.force_database_labels: true` (default `false`).

**Keep both metric names in foreground rules during the rollout.** Check
which labels the old nodes emit before upgrading the first node.
This example calculates the GetFast completion rate per instance
for one cluster with `[vdisks]` and nonempty `database` and `slot` labels on
all old nodes. The new metric has neither label.

```promql
sum by (instance) (
  rate(vdisks_extended_LatencyCompletedCount{job="ydb/prod/store/counter/vdisks_extended",handleclass="GetFast"}[5m])
)
or
sum by (instance) (
  rate(vdisks_LatencyCompletedCount{job="ydb/prod/store/counter/vdisks",handleclass="GetFast",database!="",slot!=""}[5m])
)
```

Use the actual job names and omit the two old label filters if those labels
are absent. The left side takes precedence for each instance once it has
enough new samples. For per-database or per-slot rules, retain the foreground
labels on the new service and match them on both sides. Remove the old branch
only after verifying fresh extended samples and a working rate on every
upgraded node.

Each node hosting VDisks populates one background endpoint. An absent
counter group returns HTTP 204, which Prometheus 2.41 reports as `up=0`.
Explicit service labels can create an empty group that returns HTTP 200
and reports `up=1`.

1. Before enabling both jobs, set two time-limited Alertmanager silences to
   suppress `TargetDown` notifications during the rollout. Match
   `alertname="TargetDown"` and one exact job per silence. For example, for
   `ydb/prod/store/counter/vdisks`, use `job="ydb/prod/store/counter/vdisks_async"`
   and `job="ydb/prod/store/counter/vdisks_extended"` in separate silences.
2. Enable both optional entries in `ydb.counters` and deploy the updated chart
   before upgrading storage nodes. Keep the rest of the list because Helm
   replaces lists on override.
3. Keep the regular job monitored. Alerts can still fire, and the silences also
   suppress notifications for real failures. On each node expected to host VDisks,
   verify a fresh `vdisks_async_LatencyMs_bucket` or `vdisks_extended_LatencyMs_bucket`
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
