# Database configuration

Administrators can use `admin database config` to override cluster settings for a single database. For example, they can shorten the query compilation timeout for one database without affecting the others. These overrides are stored in a separate YAML document, `DatabaseConfig`. You can [save it to a file](#fetch) and [restore it from a file](#replace) without changing the cluster configuration.

{% note info "Choosing the right command" %}

For routine administration, use dedicated commands. For example, use [`ALTER DATABASE`](../../../../yql/reference/syntax/alter_database/settings.md) to limit the number of schema objects and [`admin database quotas set`](../admin-database.md#quotas-set) to set data size quotas. Use the low-level `admin database config` commands when you need to work with the database’s entire YAML document.

{% endnote %}

## How a database inherits cluster settings {#inheritance}

Each node applies the cluster configuration (`MainConfig`) first, then the database configuration (`DatabaseConfig`). The cluster configuration can include [rules for specific nodes](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#selectors-example), for example, based on the hostname. As a result, nodes serving the same database can have different effective settings.

Suppose the cluster’s `table_service_config` section sets a query compilation timeout of 60 seconds and a cache size of 5,000 queries. To shorten only the timeout to 30 seconds, specify `compile_timeout_ms` in milliseconds and add the [`!inherit`](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#inherit) tag to the section as shown in this `DatabaseConfig` excerpt:

```yaml
config:
  table_service_config: !inherit
    compile_timeout_ms: 30000
```

With `!inherit`, the database inherits the other fields in the section. If the cluster administrator increases the cache size to 10,000 queries, the node’s effective configuration reflects the new cache size while the timeout remains 30 seconds.

Without `!inherit`, the `table_service_config` section in `DatabaseConfig` replaces the entire section from the cluster configuration. The database inherits neither the current cache size nor subsequent changes to it.

## Permissions and connection settings {#access}

Cluster administrators can read the `DatabaseConfig` of any database. If `enable_database_admin` is enabled, the database owner or members of the group that owns the database can also read their database’s configuration. In both cases, replacing `DatabaseConfig` also requires the `database_yaml_config_allowed` flag. [Check feature availability](../../../configuration/feature_flags.md#check-availability).

Specify the [connection parameters](../../connect.md): the endpoint and database path (`-e` and `-d`) or a [profile](../../profile/index.md) containing them (`-p`). These commands do not use the active profile by default.

## Fetch the configuration {#fetch}

When you connect to an individual database, `fetch` (aliases: `get`, `dump`) prints the stored `DatabaseConfig` without inherited settings and preserves `metadata.version`. In the [timeout example](#inheritance), the output shows the timeout but not the cache size. If the database has no separate configuration, the command fails even if `MainConfig` contains rules for that database.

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
