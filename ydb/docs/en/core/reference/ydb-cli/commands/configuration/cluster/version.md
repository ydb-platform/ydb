# admin cluster config version

The `admin cluster config version` command counts the nodes in the cluster running each [configuration version](../../../../../devops/configuration-management/compare-configs.md): V1 or V2. The `unknown` group includes nodes that did not respond in time or reported an unrecognized version. The command does not show the YAML revision from `metadata.version`.

{% include [experimental-command](../../_includes/experimental-command.md) %}

```bash
{{ ydb-cli }} [global options...] admin cluster config version [--list-nodes] [--format FORMAT]
```

Specify the endpoint using the [global options](../../global-options.md) or explicitly select a profile with `-p`. A database path is not required.

Option | Description
--- | ---
`--list-nodes` | Show each node's ID, hostname, port, and configuration version.
`--format FORMAT` | Output format: `pretty` (default), `json`, or `csv`.

In `pretty` and `json` formats, node lists supplement the counts. In `csv` format, `--list-nodes` replaces the `config_version,nodes_count` columns with `config_version,node_id,hostname,port`.

## Example {#example}

The cluster in this example runs one static node and two dynamic nodes on the same host. All three use V1 configuration.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin cluster config version --list-nodes --format csv
```

```text
config_version,node_id,hostname,port
v1,1,"localhost",19001
v1,50000,"localhost",31101
v1,50001,"localhost",31102
```
