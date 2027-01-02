# Database configuration

Databases in the same cluster may need different settings. For example, a database that runs complex analytical queries may need a longer query compilation timeout.

A cluster administrator can use [selectors](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#selectors-example) in the cluster configuration (`MainConfig`) to specify settings for one database. In this case, the rules for that database are stored alongside the cluster-wide settings.

To back up and restore settings for one database independently of the cluster configuration, you can store them in a separate YAML document, `DatabaseConfig`. Use `admin database config` to [fetch](#fetch) or [replace](#replace) this document.

## Settings available through admin database config {#settings}

Examples of settings you can specify in `DatabaseConfig` include query execution service settings (`table_service_config`) and [feature flags](../../../configuration/feature_flags.md) (`feature_flags`).

The following settings are stored separately. Replacing `DatabaseConfig` does not change them:

Setting | How to change it
--- | ---
Data size quotas | The `AlterDatabase` method of the [CMS](../../../../concepts/glossary.md#cms) API or [`admin database quotas set`](../admin-database.md#quotas-set)
Number of storage groups | The `AlterDatabase` method of the CMS API or [`admin database storage-units add`](../admin-database.md#storage-units-add) and [`admin database storage-units remove`](../admin-database.md#storage-units-remove)
Limits on the number of schema objects, tablets, and child objects in a directory | The [`ALTER DATABASE ... SET`](../../../../yql/reference/syntax/alter_database/settings.md) YQL statement
Database owner | The [`ALTER DATABASE ... OWNER TO`](../../../../yql/reference/syntax/alter_database/owner.md) YQL statement

## Permissions {#access}

Cluster administrators can read the `DatabaseConfig` of any database. When `enable_database_admin` is enabled, the database owner has database administrator privileges and can read the configuration of that database. If a group owns the database, its members have these privileges.

Both cluster and database administrators need the `database_yaml_config_allowed` flag to replace `DatabaseConfig`. Both flags are disabled by default. [Check feature availability](../../../configuration/feature_flags.md#check-availability).

## How a database inherits cluster settings {#inheritance}

Suppose the cluster administrator sets a query compilation timeout of 60 seconds and a cache size of 5,000 queries in `MainConfig`. The following excerpt shows these settings:

```yaml
config:
  table_service_config:
    compile_timeout_ms: 60000
    compile_query_cache_size: 5000
```

The database administrator increases the timeout to 90 seconds for `/Root/analytics` and uses the [`!inherit`](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#inherit) tag to keep the other settings in the section. After the administrator saves the configuration for the first time, [`fetch`](#fetch) returns the following document:

```yaml
metadata:
  kind: DatabaseConfig
  database: /Root/analytics
  version: 1
config:
  table_service_config: !inherit
    compile_timeout_ms: 90000
```

Setting | In `MainConfig` | In `DatabaseConfig` | Result for `/Root/analytics`
--- | --- | --- | ---
Query compilation timeout | 60 s | 90 s | 90 s
Query cache size | 5,000 | Not set | 5,000

If the cluster administrator increases the cache size in `MainConfig` to 10,000 queries, the database inherits the new value. The timeout remains 90 seconds.

{% note warning %}

Without `!inherit`, the `table_service_config` section in `DatabaseConfig` replaces the entire section from `MainConfig`. The database inherits neither the current cache size nor subsequent changes to it in the cluster configuration.

{% endnote %}

Each node applies the cluster settings first, then the database settings. If `MainConfig` includes rules for specific nodes, for example, based on the hostname, nodes serving the same database can have different effective settings.

## Connection settings {#connection}

Specify the [connection parameters](../../connect.md): the endpoint and database path (`-e` and `-d`) or a [profile](../../profile/index.md) containing them (`-p`). These commands do not use the active profile by default.

## Fetch the configuration {#fetch}

When you connect to an individual database, `fetch` (aliases: `get`, `dump`) prints the stored `DatabaseConfig` without inherited settings and preserves `metadata.version`. In the [timeout example](#inheritance), the output shows the timeout but not the cache size.

If the database has no separate `DatabaseConfig` yet, the command exits with a nonzero status and prints the following message:

```text
No config returned.
```

Selectors in `MainConfig` can still specify settings for that database.

When you connect to the domain root, the command may print a `DatabaseConfig` for one of the databases alongside `MainConfig`. To fetch only the cluster configuration, use [`admin cluster config fetch`](cluster/fetch.md).

```bash
{{ ydb-cli }} [global options...] admin database config fetch
```

The command accepts the same options as `admin cluster config fetch`. The `--v2-internal-state` and `--v2-explicit-sections` options do not change the contents of `DatabaseConfig`. The `--output-directory` and `--strip-metadata` options only take effect when the CLI falls back to the legacy API. To save the database YAML to a file, redirect standard output.

## Replace the configuration {#replace}

{% include [database-yaml-config-experimental-warning](../../../../_includes/database-yaml-config-experimental-warning.md) %}

The `replace` command replaces the entire `DatabaseConfig` without changing `MainConfig`. To preserve other database settings, edit the output of [`fetch`](#fetch). With `!inherit`, the database inherits fields from the cluster configuration, not from the previous version of `DatabaseConfig`.

In the YAML document, set `metadata.kind` to `DatabaseConfig` and specify the database path in `metadata.database`. The path must match the database you connect to. Set `metadata.version` to `0` the first time you save the configuration. For subsequent changes, keep the version returned by `fetch`. The server checks this version to prevent overwriting concurrent changes.

The command asks for confirmation before replacing the database configuration. To skip the prompt, use the [global option](../global-options.md) `-y` (`--assume-yes`).

```bash
{{ ydb-cli }} [global options...] admin database config replace -f FILE [options...]
```

Option | Description
--- | ---
`-f`, `--filename` | Required path to the YAML file. Use `-` to read from standard input.
`--ignore-local-validation` | Skip CLI validation. The server still validates the configuration.
`--force` | Skip the version check and server-side validation of the configuration. This can overwrite other users’ changes or save an invalid configuration.

After replacing the configuration, run [`admin database config fetch`](#fetch) with the same connection options. In the returned YAML, check that `metadata.database` identifies the intended database and that the settings you changed have the expected values.

## Resolve the configuration {#resolve}

The `resolve` command applies label-based rules to the selected YAML and prints the result without changing the configuration. It does not merge `DatabaseConfig` with `MainConfig` or report a node’s active settings. Use `--node-id` to supply the node’s labels.

{% include [experimental-config](../_includes/experimental-config.md) %}

```bash
{{ ydb-cli }} [global options...] admin database config resolve [options...]
```

Select exactly one source: `-f FILE` (`--filename FILE`) for a YAML file, `--directory DIR` for a directory containing `dynconfig.yaml` and volatile configurations named `volatile_*.yaml`, or `--from-cluster` to fetch the configuration from the server.

Option | Description
--- | ---
`--label NAME=VALUE` | Specify a label. You can repeat this option.
`--node-id ID` | Use the node’s labels and ignore all labels supplied with `--label`. Even for a local file, the command requests labels from the server. This requires the `enable_get_node_labels` flag, which is off by default. If it is off, use `--label` without `--node-id`. [Check availability](../../../configuration/feature_flags.md#check-availability).
`--all` | Resolve all label combinations. Cannot be combined with `--label` or `--node-id`.
`--remote-resolve` | Resolve the configuration on the server instead of in the CLI.
`--skip-volatile` | Exclude volatile configurations when resolving locally.
`--output-directory DIR` | Write the results to files in the specified directory instead of standard output.

## Generate a cluster configuration {#generate}

The `generate` command produces a `MainConfig` for the entire cluster, even when you connect to an individual database. It uses the startup YAML of the node that hosts [Console](../../../../concepts/glossary.md#console). The output is the same as for [`admin cluster config generate`](cluster/generate.md#examples).

If the startup YAML already contains a `metadata` section, the command prints `Startup config is already dynamic` instead of YAML.

```bash
{{ ydb-cli }} [global options...] admin database config generate
```

To edit settings for an individual database, start with the output of [`admin database config fetch`](#fetch). [Replacing a database configuration](#replace) requires `DatabaseConfig`, not `MainConfig`.

## Configuration versions on nodes {#version}

The `version` command reports configuration versions for all nodes in the cluster. The database path does not filter the node list. For details about `--list-nodes`, `--format`, and the output, see [admin cluster config version](cluster/version.md).

```bash
{{ ydb-cli }} [global options...] admin database config version [--list-nodes] [--format FORMAT]
```
