# Configuration Management

The YDB CLI provides commands for managing the [dynamic configuration](../../../../devops/configuration-management/configuration-v1/dynamic-config.md) at different levels of the system.

General command syntax:

```bash
{{ ydb-cli }} [global options...] admin [scope] config [subcommands...]
```

* `global options` — [Global parameters](../global-options.md).
* `scope` specifies the configuration scope (`cluster`, `database`, or `node`).
* `subcommands` — Subcommands for managing configuration.

View the command description:

```bash
{{ ydb-cli }} admin --help
```

## Available Configuration Scopes {#scopes}

### Cluster Configuration {#cluster}

Managing cluster-level configuration:

```bash
{{ ydb-cli }} admin cluster config [subcommands...]
```

Available subcommands:

* [fetch](cluster/fetch.md) - Fetches the current dynamic cluster configuration.
* [generate](cluster/generate.md) **[Experimental]** - Generates dynamic configuration based on the static configuration on the cluster.
* [replace](cluster/replace.md) - Replaces the dynamic configuration.
* [resolve](../../configs.md) - Resolves the configuration using labels.
* [version](cluster/version.md) **[Experimental]** - Shows the configuration version on nodes (V1/V2).

### Database Configuration {#database}

Use [admin database config](database.md) to fetch or replace a database's YAML configuration.

### Node Configuration {#node}

Managing node-level configuration:

```bash
{{ ydb-cli }} admin node config [subcommands...]
```

Available subcommands:

* [init](node/init.md) - Initializes the directory for node configuration.
