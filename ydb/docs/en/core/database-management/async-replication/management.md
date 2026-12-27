# Managing replication

The action depends on whether you want to pause change application, make the replicas writable, or delete the replication instance. Before changing the state, [check the replication status and lag](#replication-lag).

## Permissions {#replication-permissions}

{% note alert "Database Root and Directory Permissions Are Not Transferred" %}

**Access permissions on the source database root and its directories are not transferred to the target. Before migration, separately configure permissions on the target root and directories for users and applications.**

{% endnote %}

Identify the replication and secret owners. Grant them and the application the required permissions according to the table. Permission names use the [GRANT syntax](../../yql/reference/syntax/grant.md#permissions-list):

| Purpose | Principal | Object | Required permissions |
| --- | --- | --- | --- |
| Connect and inspect objects | Users connecting to the respective database | The database and its directories and objects | `CONNECT` on the database; `DESCRIBE SCHEMA` on directories and objects |
| Create, alter, and drop changefeeds | The account replication uses to connect to the source; also the `source` profile user for manual configuration | Source tables | `ALTER SCHEMA` |
| Configure consumers and read changefeeds | The account replication uses to connect to the source; also the `source` profile user for manual configuration | Changefeed topics | `ALTER SCHEMA` to configure consumers and retention; `SELECT ROW` to read changes |
| Create target objects | Users creating the secret, replication instance, and target tables | The target directory; the parent directory when creating subdirectories | `CREATE TABLE`; `CREATE DIRECTORY` when subdirectories are needed |
| Manage replication | The user changing the state or dropping the instance | `my_replication` | `ALTER SCHEMA` to change the state; `REMOVE SCHEMA` to drop the instance |
| Attach restored tables | The replication owner | Restored target tables | `ALTER SCHEMA` |
| Read the secret | The replication owner | `source_token` | `SELECT ROW`. Check secret permissions separately |
| Verify data | Users performing verification | Source and target tables | `SELECT ROW` |
| Application access to the target | The application account | Target tables | `SELECT ROW`, `UPDATE ROW`, and `ERASE ROW` as required by the application |

For the backup method, also prepare the export and import permissions described in the [initial synchronization guide](initial-sync.md#prerequisites).

## Check status and lag {#replication-lag}

After completing the selected initial synchronization method, get statistics on the target:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
```

Check the following fields:

| Field | What to check |
| --- | --- |
| `running.stats.lag` | Overall replication lag |
| `items[].stats.lag` | Lag for each transferred object |
| `error` | Must be absent |

Lag values use a duration format; for example, `5s` means five seconds. Repeat the command several times: after the initial transfer, lag should decrease and then remain small. Choose acceptable lag according to how long the application can stop writes. If lag grows or the description reports an error, resolve the cause before cutover.

A missing lag value does not mean zero lag. Even `0s` does not replace [final verification of applied changes and data](../../recipes/async-replication/migration.md#readiness).

## Pausing and resuming replication {#pause-and-resume}

To pause change application, set the replication state to `PAUSED`. The source continues to accumulate changes in its changefeeds, and connected replicas remain read-only. To resume replication, set the state to `STANDBY`. If change retention is limited, account for the age of pending records, the length of the pause, and the time needed to process them after resuming. See the [ALTER ASYNC REPLICATION examples](../../yql/reference/syntax/alter-async-replication.md#examples) for the commands. After resuming, check the status and verify that the lag is decreasing.

## Recover from an error {#replication-overload}

If the instance description contains `error`, read the message and resolve the cause. Error classes are described in the [conceptual article](../../concepts/async-replication.md#error-handling).

After fixing the cause of a critical error, you can resume asynchronous replication without dropping the instance. First pause it, then set its state to `STANDBY`:

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = 'PAUSED');
ALTER ASYNC REPLICATION my_replication SET (STATE = 'STANDBY');
```

Make sure the pause and processing of accumulated changes fit within the [change availability period](../../concepts/async-replication.md#availability-period). For details, see [ALTER ASYNC REPLICATION](../../yql/reference/syntax/alter-async-replication.md).

## Asynchronous Replication Completion {#done}

After replication is completed, replicas become available both for reading and writing. Before completion, stop writes to the source and verify that the remaining changes have been applied, as described in [Verifying readiness for cutover](../../recipes/async-replication/migration.md#readiness).

{% note info %}

You cannot resume completed asynchronous replication.

{% endnote %}

{% note warning %}

{{ ydb-short-name }} currently supports only **forced** completion of asynchronous replication, when no additional checks are performed for data consistency, replication lag, etc.

{% endnote %}

To complete asynchronous replication, use the [ALTER ASYNC REPLICATION](../../yql/reference/syntax/alter-async-replication.md) YQL expression. After running the command, wait for the `done` field to replace `running` in the replication description and verify writes using the application account. See the [application cutover step](../../recipes/async-replication/migration.md#cutover) for the checks.

Run the statement on the target and check the instance state.

```yql
ALTER ASYNC REPLICATION my_replication
SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');
```

```bash
{{ ydb-cli }} -p target scheme describe my_replication --format proto-json-base64
```

## Dropping an Asynchronous Replication Instance {#drop}

When you drop an asynchronous replication instance:

* By default, the operation removes the changefeeds created for replication on the source tables. Once the changefeeds are removed, you can add and delete columns in the source tables again.
* If you specify `FORCE`, the operation skips source cleanup. Manually remove any remaining changefeeds.
* Optionally, all replicas are deleted.
* Asynchronous replication instance is deleted.

{% note warning %}

If asynchronous replication is dropped without prior [completion](#done) and replica objects are not deleted, they will remain available only for reading. Do not use dropping as a substitute for completing replication. `DROP ASYNC REPLICATION ... CASCADE` also deletes the replica objects.

{% endnote %}

{% note warning %}

Before running `DROP ASYNC REPLICATION` with `FORCE`, [describe the replication instance](../../reference/ydb-cli/commands/scheme-describe.md) in the target database. For example, run the following command for an instance named `my_replication`.

```bash
{{ ydb-cli }} scheme describe my_replication
```

In the `Items` section, record the source object path from the `Source` column and the changefeed name from the `Changefeed` column for each changefeed. Use these values to remove the changefeeds manually when the source becomes available again. As long as a changefeed exists, restrictions on schema changes still apply to its source table.

{% endnote %}

To drop an asynchronous replication instance, use the [DROP ASYNC REPLICATION](../../yql/reference/syntax/drop-async-replication.md) YQL expression.

To keep the target tables after completing replication, run this statement on the target:

```yql
DROP ASYNC REPLICATION my_replication;
```
