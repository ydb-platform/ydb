# Database configuration

Use `admin database config` to fetch and replace a database's YAML configuration. The `generate` and `version` subcommands return cluster information, not settings for an individual database.

{% include [experimental-config](../_includes/experimental-config.md) %}

Specify the [connection parameters](../../connect.md): the endpoint and database path (`-e` and `-d`) or a [profile](../../profile/index.md) containing them (`-p`). These commands do not use the active profile by default.

## Fetch the configuration {#fetch}

The `fetch` command (aliases: `get`, `dump`) prints the `DatabaseConfig` YAML document stored for the database, preserving `metadata.version`. It does not merge in settings inherited from the cluster. The command fails if the database has no separate configuration.

When you connect to the domain root, the command may print a `DatabaseConfig` for one of the databases alongside `MainConfig`. To fetch only the cluster configuration, use [`admin cluster config fetch`](cluster/fetch.md).

```bash
{{ ydb-cli }} [global options...] admin database config fetch
```

The command accepts the same options as `admin cluster config fetch`. The `--v2-internal-state` and `--v2-explicit-sections` options do not change the contents of `DatabaseConfig`. The `--output-directory` and `--strip-metadata` options only take effect when the CLI falls back to the legacy API. To save the database YAML to a file, redirect standard output.

## Replace the configuration {#replace}

{% include [database-yaml-config-experimental-warning](../../../../_includes/database-yaml-config-experimental-warning.md) %}

To replace a database configuration, the cluster must have the `database_yaml_config_allowed` flag enabled. [Check availability](../../../configuration/feature_flags.md#check-availability).

The `replace` command replaces the entire `DatabaseConfig` for this database. It does not change the cluster configuration (`MainConfig`). In the YAML document, set `metadata.kind` to `DatabaseConfig` and specify the database path in `metadata.database`. The path must match the database you connect to. When editing the output of [fetch](#fetch), leave `metadata.version` unchanged. The server checks this version to prevent overwriting concurrent changes.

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

The `resolve` command applies configuration rules based on labels and prints the resulting YAML. It does not modify the configuration.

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
