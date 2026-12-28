# admin cluster config generate

The `admin cluster config generate` command converts a static cluster configuration to a [dynamic configuration](../../../../../devops/configuration-management/configuration-v1/dynamic-config.md). It retrieves the startup YAML of the node that hosts the [Console](../../../../../concepts/glossary.md#console) system tablet.

The CLI places the original settings under `config`, adds a `metadata` section, and writes the resulting `MainConfig` to standard output without changing the cluster configuration.

{% include [experimental-command](../../_includes/experimental-command.md) %}

```bash
{{ ydb-cli }} [global options...] admin cluster config generate
```

Specify the cluster [connection parameters](../../../connect.md). You can omit the database path. If you use `-d`, specify the domain root, such as `/Root`.

If the startup YAML already contains a `metadata` section, the command prints `Startup config is already dynamic` instead of YAML. To retrieve the current cluster configuration, use [`admin cluster config fetch`](fetch.md).

## Example {#examples}

On the `mirror-3-dc-9nodes` tab of the [V1 deployment example](../../../../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#config), the static YAML starts with `static_erasure: mirror-3-dc`. This example assumes that the `cluster-admin` [profile](../../../profile/index.md) contains the connection settings and administrator credentials for this cluster.

```bash
{{ ydb-cli }} -p cluster-admin admin cluster config generate
```

The start of the output shows `static_erasure` under `config`:

```yaml
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  static_erasure: mirror-3-dc
```

When [migrating to V2](../../../../../devops/configuration-management/migration/migration-to-v2.md), use `generate` only if the cluster has no dynamic configuration. Follow the migration instructions to complete and apply the generated YAML.
