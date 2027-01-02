# admin cluster bridge convert

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Use the `admin cluster bridge convert` command to convert a non-bridged cluster into a [bridge cluster](../../../../concepts/bridge.md) with one pile. Conversion preserves existing data. Subject to the rollback requirements, the cluster can be [returned to ordinary mode](rollback.md).

{% include [experimental-command](../_includes/experimental-command.md) %}

{% include [danger-warning](../_includes/danger-warning.md) %}

General command syntax:

```bash
{{ ydb-cli }} [global options...] admin cluster bridge convert [options...]
```

- `global options` — [global parameters](../global-options.md) for the CLI;
- `options` — [subcommand parameters](#options).

View command help:

```bash
{{ ydb-cli }} admin cluster bridge convert --help
```

## Subcommand parameters {#options}

| Name | Description |
| --- | --- |
| `--skip-storage-pool-conversion` | Leave existing database storage pools and groups ordinary. Static and system storage is still converted. Existing databases can later be switched separately with [`set-database-mode`](set-database-mode.md). This option requires `bridge_config.enable_non_uniform_storage: true`. |

## Requirements {#requirements}

- Configuration V2 and automatic configuration management (`self_management_config.enabled: true`) must be enabled.
- Every static and dynamic node must run a {{ ydb-short-name }} build that supports conversion to bridge mode and must have been restarted with a single-pile `bridge_config`.
- The configuration must contain exactly one pile.
- With `--skip-storage-pool-conversion`, `bridge_config.enable_non_uniform_storage` must be `true`. With default conversion, it must be unset until conversion completes.

For the complete procedure, see [Converting a cluster](../../../../devops/deployment-options/manual/bridge-management.md#convert).

## Examples {#examples}

Convert the cluster and make every existing database pool bridged:

```bash
{{ ydb-cli }} -y admin cluster bridge convert
```

Convert system storage and leave existing database pools ordinary:

```bash
{{ ydb-cli }} -y admin cluster bridge convert --skip-storage-pool-conversion
```

### Verifying the result {#verify}

Use [list piles](list.md#piles) to wait until conversion is complete. While the output contains `Conversion: storage in progress; piles cannot be provisioned yet`, the pile list cannot be changed. If you see `Rollback: storage in progress`, follow the [rollback procedure](rollback.md) instead. To diagnose synchronization of individual databases, use `admin cluster bridge list databases --not-synced`.

Run `admin cluster bridge list piles --format json`. If the command exits with code `1`, use the JSON output only if it contains the cluster state and `incomplete_reason` refers solely to the synchronization summary. For any other error, resolve the cause and retry. Proceed only if `conversion_in_progress` is `false`, the only pile is `PRIMARY`, and the `pending_pile_operation` field is absent. During rollback, the first two conditions can hold, but `pending_pile_operation.kind` is `rollback`.
