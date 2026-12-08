# admin cluster bridge list

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Use the `admin cluster bridge list` command to list pile states, cluster conversion and rollback progress, pending pile operations, and database and storage-group synchronization in [bridge mode](../../../../concepts/bridge.md). This command is read-only and does not ask for confirmation.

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
|| `-A`, `--all` | Show all columns, or node IDs before conversion and after storage rollback. ||
|| `--columns <name,...>` | Select columns in order for `pretty` or `csv`. Run `list -hh` for the column names. Mutually exclusive with `-A` and `--detailed`. ||
|| `--detailed` | Alias for `--all`. ||
|| `--pile <name>` | Show only the specified pile. An empty name is valid. ||
|| `--database-path <path>` | Only for `databases` and `groups`: select a database by its absolute path. A serverless database path selects its shared storage. ||
|| `--not-synced` | Only for `databases` and `groups`: show only incomplete required synchronization, including unknown states. ||
|| `--mode <mode>` | Only for `databases`: filter by storage mode (`bridged`, `non-bridged`, or `mixed`). `ordinary` is an alias for `non-bridged`. ||
|| `--pool <name>` | Only for `groups`: select a uniquely named storage pool. Mutually exclusive with `--database-path` and `--pool-id`. ||
|| `--pool-id <box:pool>` | Only for `groups`: select a storage pool by its `BOX:POOL` IDs. Mutually exclusive with `--database-path` and `--pool`. ||
|#

## Views {#views}

### piles {#piles}

The state of each pile, conversion or rollback progress, and pending pile operations. This is the default view. By default, the view requests database synchronization counts in every output format. Reading these counts requires administrator privileges. `DatabasesSync` shows the number of synchronized databases out of the reported total. If the summary cannot be read, the command prints the available pile state and returns a nonzero exit code. On a bridged cluster, use `--columns Pile,PileState` to read just the pile state with ordinary read access.

### databases {#databases}

Storage mode and group synchronization summary for each database and pile. The `mixed` mode means that the database has both ordinary and bridged storage pools. The table shows the last error. `-A` adds pools, synchronization counters, and the time of the error. For output states and completion criteria, see [Verifying a database mode change](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

### groups {#groups}

Synchronization state of storage-group parts by pile. The table shows the synchronization phase and last error. `-A` adds physical group IDs, pool IDs, and the time of the error. For output states and completion criteria, see [Verifying a database mode change](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

## Examples {#examples}

List piles in human-readable format:

```bash
{{ ydb-cli }} admin cluster bridge list
```

```text
┌────────┬──────────────┬───────────────┬──────────────────┬───────────┐
│ Pile   │ PileState    │ DatabasesSync │ CurrentOperation │ LastError │
├────────┼──────────────┼───────────────┼──────────────────┼───────────┤
│ pile-a │ PRIMARY      │ 3/3           │ —                │ —         │
│ pile-b │ SYNCHRONIZED │ 2/3           │ —                │ —         │
└────────┴──────────────┴───────────────┴──────────────────┴───────────┘

Generation: 4
```

During conversion, the table is followed by `Conversion: storage in progress; piles cannot be provisioned yet`. During [rollback](rollback.md), it shows `Rollback: storage in progress`. After storage rollback, the output shows `Cluster mode: non-bridged` and reports any nodes still running with `bridge_config`.

While a pile is being prepared or removed, `CurrentOperation` shows `provision-pile` or `destroy-pile`. `LastError` shows the error from the last failed attempt.

Output state in JSON format. The example shows the base fields. The full response also contains `synchronization_summary`.

```bash
{{ ydb-cli }} admin cluster bridge list --format json
```

```json
{
  "generation": 4,
  "piles": [
    {
      "pile_name": "pile-a",
      "state": "PRIMARY"
    },
    {
      "pile_name": "pile-b",
      "state": "SYNCHRONIZED"
    }
  ],
  "conversion_in_progress": false
}
```

If a pile operation is pending, the JSON output additionally contains `pending_pile_operation` with `pile_name`, `kind`, and `error_reason` fields. All formats use the same names for states, storage modes, and synchronization phases. CSV uses the table column names and includes `Generation` for `piles`. Full CSV includes `PileNamePresent` to distinguish a pile with an empty name from unknown placement.

Output state in CSV format:

```bash
{{ ydb-cli }} admin cluster bridge list --format csv
```

```csv
Pile,PileState,DatabasesSync,CurrentOperation,LastError,Generation
pile-a,PRIMARY,3/3,,,4
pile-b,SYNCHRONIZED,2/3,,,4
```

Show a detailed synchronization summary for database `/Root/db1` by pile:

```bash
{{ ydb-cli }} admin cluster bridge list databases --database-path /Root/db1 -A
```

Show only this database's group parts with incomplete synchronization:

```bash
{{ ydb-cli }} admin cluster bridge list groups --database-path /Root/db1 --not-synced
```

An empty result with `--not-synced` means that the selected data has no incomplete required synchronization. To see all parts, including synchronized parts and those that do not require synchronization, omit this option.
