# Cluster initialization

The `admin cluster bootstrap` command initializes cluster storage after the static nodes start. For prerequisites and an example using client certificates, see the [V2 deployment instructions](../../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#initialize-cluster).

```bash
{{ ydb-cli }} [global options] admin cluster bootstrap --uuid <id> [--allow-unknown-fields]
```

Specify [connection options](../connect.md) explicitly or select a profile with `-p`. You can omit the database path. If you use `-d`, specify the domain root, such as `/Root`, not an individual database.

| Option | Description |
| --- | --- |
| `--uuid <id>` | A nonempty string identifying the bootstrap operation. Reuse this identifier when retrying the request. An initialized cluster rejects a different identifier. |
| `--allow-unknown-fields` | Allow unknown fields when validating the cluster configuration. By default, validation rejects such fields. |

On success, the command prints no data and exits with code `0`.
