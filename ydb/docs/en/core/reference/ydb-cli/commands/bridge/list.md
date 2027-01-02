# admin cluster bridge list

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Use the `admin cluster bridge list` command to list pile states, cluster conversion and rollback progress, pending pile operations, and database and storage-group synchronization in [bridge mode](../../../../concepts/bridge.md). This command is read-only and does not ask for confirmation.

{% include [experimental-command](../_includes/experimental-command.md) %}

General command syntax:

```bash
{{ ydb-cli }} [global options...] admin cluster bridge list [piles|databases|groups] [options...]
```

- `global options` — [global parameters](../global-options.md) for the CLI;
- `piles|databases|groups` — [view](#views), defaulting to `piles`;
- `options` — [subcommand parameters](#options).

View command help:

```bash
{{ ydb-cli }} admin cluster bridge list --help
```

## Subcommand parameters {#options}

#|
|| Name | Description ||
|| `--format <pretty, json, csv>` | Output format. Valid values: `pretty`, `json`, `csv`. Default: `pretty`. ||
|| `--detailed` | Show additional information: database counts for `piles`, group counts and the last error for `databases`, and physical IDs, phases, and the last error for `groups`. The `databases` and `groups` JSON output includes available details by default. ||
|| `--pile <name>` | Show only the specified pile. An empty name is valid. ||
|| `--database-path <path>` | Only for `databases` and `groups`: select a database by its absolute path. A serverless database path selects its shared storage. ||
|| `--not-synced` | Only for `databases` and `groups`: show only incomplete required synchronization, including unknown states. ||
|| `--mode <mode>` | Only for `databases`: filter by the mode of all database pools: `bridged`, `non-bridged`, or `mixed`. The filter also accepts `ordinary` as an alias for `non-bridged`. ||
|| `--pool <name>` | Only for `groups`: select a uniquely named storage pool. Mutually exclusive with `--database-path` and `--pool-id`. ||
|| `--pool-id <box:pool>` | Only for `groups`: select a storage pool by its `BOX:POOL` IDs. Mutually exclusive with `--database-path` and `--pool`. ||
|#

## Views {#views}

### piles {#piles}

The state of each pile, conversion or rollback progress, and pending pile operations. This is the default view. Use `--detailed` for additional synchronization counters by pile.

### databases {#databases}

Storage mode and group synchronization summary for each database and pile. The `mixed` mode means that the database has both ordinary and bridged storage pools. With `--detailed`, the view shows synchronization counters and the last error. For output states and completion criteria, see [Verifying a database mode change](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

### groups {#groups}

Synchronization state of storage-group parts by pile. With `--detailed`, it shows physical group IDs, synchronization phases, and the last error. For output states and completion criteria, see [Verifying a database mode change](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

## Examples {#examples}

List piles in human-readable format:

```bash
{{ ydb-cli }} admin cluster bridge list
```

The table shows each pile's name and state (`Pile`, `PileState`), its type (`PileType`), and the number of synchronized databases out of those requiring synchronization (`DatabasesSync`). During provisioning or removal, `CurrentOperation` shows `provision-pile` or `destroy-pile`. The `LastError` column shows the error from the last attempt. Wait for a dash in `CurrentOperation` and a pile state of `DISCONNECTED` after provisioning or `NOT_PROVISIONED` after removal.

The cluster state generation appears below the table, for example `Generation: 4`. While the output contains `Conversion: storage in progress; piles cannot be provisioned yet`, do not change the pile list. During [rollback](rollback.md), the output includes `Rollback: storage in progress` and, if an attempt fails, `Rollback last error (being retried): <error>`.

Example JSON output with the synchronization summary omitted:

```bash
{{ ydb-cli }} admin cluster bridge list --format json
```

```json
{
  "generation": 4,
  "piles": [
    {
      "pile_name": "pile-a",
      "state": "PRIMARY",
      "type": "REGULAR"
    },
    {
      "pile_name": "pile-b",
      "state": "SYNCHRONIZED",
      "type": "REGULAR"
    }
  ],
  "conversion_in_progress": false
}
```

If a pile operation is pending, the JSON output additionally contains `pending_pile_operation` with `pile_name`, `kind`, and `error_reason` fields. Possible values of `kind` are `provision-pile`, `destroy-pile`, and `rollback`.

Show pile states in CSV format. Use `pretty` or `json` output to check conversion and rollback progress.

```bash
{{ ydb-cli }} admin cluster bridge list --format csv
```

```csv
Pile,PileState,PileType,DatabasesSync,CurrentOperation,LastError,Generation
pile-a,PRIMARY,REGULAR,2/2,,,4
pile-b,SYNCHRONIZED,REGULAR,2/2,,,4
```

Show a detailed synchronization summary for database `/Root/db1` by pile:

```bash
{{ ydb-cli }} admin cluster bridge list databases --database-path /Root/db1 --detailed
```

Show only this database's group parts with incomplete synchronization:

```bash
{{ ydb-cli }} admin cluster bridge list groups --database-path /Root/db1 --not-synced
```

An empty result with `--not-synced` means that the selected data has no incomplete required synchronization. To see all parts, including synchronized parts and those that do not require synchronization, omit this option.
