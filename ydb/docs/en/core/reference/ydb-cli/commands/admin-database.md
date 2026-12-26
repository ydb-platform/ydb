# Managing databases

Use `admin database` to list, create, and remove databases in a cluster, change the number of [storage groups](../../../concepts/glossary.md#storage-group), and set data size quotas.

## Command options {#parameters}

Specify [connection parameters](../connect.md) explicitly or select a profile with `-p`. The CLI ignores the active profile by default. The global option `-d` selects the database to connect to. The command option `--database-path PATH` specifies the absolute path of the database to manage.

| Commands | How to select a database |
| --- | --- |
| `list`, `options` | These commands apply to the entire cluster. Omit the database path or specify the root domain, for example `-d /Root`. |
| `create`, `remove` | Specify `--database-path` even if you have set `-d`. |
| `status`, `storage-units`, `quotas`, [`attribute`](database-attribute.md) | If you omit `--database-path`, the command targets the database you connect to. |

Use `--timeout DURATION` to set the operation timeout, for example `30s` or `1m`. A value without a unit is in milliseconds. Read commands (`list`, `options`, `status`, and `quotas get`) accept `--format pretty` (default) or `--format json`.

Creating, modifying, or deleting a database requires [cluster administrator privileges](../../configuration/security_config.md#security-access-levels). Commands that change data or settings ask for confirmation. Use the [global option](global-options.md) `-y` (`--assume-yes`) to skip the prompt.

## Listing databases {#list}

The `list` command prints the paths of databases registered in the cluster. Example for a cluster with two databases:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database list
```

```text
Databases:
  /Root/orders
  /Root/sales
```

## Available resources {#options}

The `options` command lists supported storage unit kinds, availability zones, and compute unit kinds. Use the names under `Storage unit kinds` when creating a database or changing the number of storage groups.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database options
```

## Database status {#status}

The `status` command shows the database state (`State`), the version of its settings (`Generation`), resource information, and quotas. Requested and allocated resources may differ while the cluster applies changes.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root admin database status --database-path /Root/orders
```

Excerpt from the output for a database with seven requested `ssd` groups:

```text
Database: /Root/orders
State: RUNNING
Generation: 5
Required resources:
  Storage ssd: 7
```

To change storage group counts or quotas only if the settings have not changed since you checked them, pass `--expected-generation N` to `storage-units add`, `storage-units remove`, or `quotas set`. Replace `N` with the `Generation` value from `status`. If the generations differ, the command fails.

## Creating a database {#create}

All three `create` commands require `--database-path PATH`. They also accept:

- `--attribute KEY=VALUE`: a [database attribute](database-attribute.md). Repeat the option for different keys.
- `--data-size-hard-quota BYTES` and `--data-size-soft-quota BYTES`: [data size quotas](#quotas-set) in bytes.

Successful creation does not mean the database is ready to use. Check for the `RUNNING` state with [`status`](#status).

### Database with dedicated resources {#create-dedicated}

The `create dedicated` command creates a database with its own resources. The required `--storage-units KIND:COUNT` option specifies the [kind](#options) and a positive number of storage groups. Repeat the option for different kinds. Use `--no-tx` to skip transaction service initialization.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create dedicated --database-path /Root/test --storage-units ssd:5 --attribute stage=test
```

### Database with shared resources {#create-shared}

The `create shared` command creates a database that provides resources to serverless databases. As with `create dedicated`, specify `--storage-units KIND:COUNT` at least once.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create shared --database-path /Root/shared --storage-units ssd:3
```

### Serverless database {#create-serverless}

The `create serverless` command uses resources from a running shared database. Instead of specifying storage groups, pass the absolute path to that database in the required `--shared-database-path PATH` option.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database create serverless --database-path /Root/shop --shared-database-path /Root/shared
```

## Adding storage groups {#storage-units-add}

The `storage-units add` command adds groups to a dedicated or shared database. For a shared database, you can only expand an existing [storage pool](../../../concepts/glossary.md#storage-pool).

Pass one or more space-separated `KIND:COUNT` pairs, for example `ssd:2 hdd:1`. Specify the number of groups to add, not the new total. In this example, a database with five `ssd` groups gets two more:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database storage-units add --database-path /Root/test ssd:2
```

Check the result with [`status`](#status) for `/Root/test`. The `Required resources` section should show `Storage ssd: 7`. If the response was lost, check this value before retrying: running the command again could add two more groups.

## Removing storage groups {#storage-units-remove}

The `storage-units remove` command reduces the number of groups in a dedicated database. Pass one or more `KIND:COUNT` pairs specifying how many groups to remove. At least one group must remain in each pool.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database storage-units remove --database-path /Root/test ssd:1
```

The command verifies the change in the requested group count but does not wait for the groups to be physically released. If verification fails, check the [database status](#status) before retrying: running the command again may remove more groups.

## Viewing quotas {#quotas-get}

The `quotas get` command displays [data size quotas](#quotas-set). To print a single number in bytes, specify `--name data-size-hard-quota` or `--name data-size-soft-quota`. For example, for a database with a 10 GiB hard quota:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/orders admin database quotas get --name data-size-hard-quota
```

```text
10737418240
```

## Changing quotas {#quotas-set}

The `quotas set` command changes only the quotas you specify. Set at least one of the following options. Specify each value as a nonnegative integer in bytes.

| Option | Description |
| --- | --- |
| `--data-size-hard-quota BYTES` | The database stops accepting new data when the data size exceeds this limit. |
| `--data-size-soft-quota BYTES` | The database resumes accepting data when the data size falls below this threshold. |

If both values are nonzero, the soft quota must not exceed the hard quota. If only one value is nonzero, the database uses it for both thresholds.

For example, set a 10 GiB hard quota and a 9 GiB soft quota if the settings generation is still `5`:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/orders admin database quotas set --data-size-hard-quota 10737418240 --data-size-soft-quota 9663676416 --expected-generation 5
```

## Removing a database {#remove}

The `remove` command deletes the database **and all its data**. Check the path in the required `--database-path PATH` option before confirming.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin database remove --database-path /Root/test
```
