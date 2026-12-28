# Cluster initialization

Use `admin cluster bootstrap` to initialize storage when you first deploy a cluster with a V2 configuration. Run it after starting the static nodes and before creating the first database. You do not need to run it again when you restart the nodes.

For prerequisites and an example using client certificates, see the [cluster deployment instructions](../../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v2.md#initialize-cluster).

```bash
{{ ydb-cli }} [global options] admin cluster bootstrap --uuid <id> [--allow-unknown-fields]
```

Specify [connection options](../connect.md) explicitly or select a profile with `-p`. You can omit the database path. If you use `-d`, specify the domain root, such as `/Root`, not an individual database.

| Option | Description |
| --- | --- |
| `--uuid <id>` | A nonempty string identifying the bootstrap operation. Reuse this identifier when retrying the request. An initialized cluster rejects a different identifier. |
| `--allow-unknown-fields` | Allow unknown fields when validating the cluster configuration. By default, validation rejects such fields. |

On success, the command prints no data and exits with code `0`.
