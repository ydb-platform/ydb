# Managing replication

The action depends on whether you want to pause change application, make the replicas writable, or delete the replication instance. Before changing the state, [check the replication status and lag](../recipes/async-replication/migration.md#replication-lag).

## Pausing and resuming replication {#pause-and-resume}

To pause change application, set the replication state to `PAUSED`. The source continues to accumulate changes in its changefeeds, and connected replicas remain read-only. To resume replication, set the state to `STANDBY`. If change retention is limited, account for the age of pending records, the length of the pause, and the time needed to process them after resuming. See the [ALTER ASYNC REPLICATION examples](../yql/reference/syntax/alter-async-replication.md#examples) for the commands. After resuming, check the status and verify that the lag is decreasing.

## Asynchronous Replication Completion {#done}

After replication is completed, replicas become available both for reading and writing. Before completion, stop writes to the source and verify that the remaining changes have been applied, as described in [Verifying readiness for cutover](../recipes/async-replication/migration.md#readiness).

{% note info %}

You cannot resume completed asynchronous replication.

{% endnote %}

{% note warning %}

{{ ydb-short-name }} currently supports only **forced** completion of asynchronous replication, when no additional checks are performed for data consistency, replication lag, etc.

{% endnote %}

To complete asynchronous replication, use the [ALTER ASYNC REPLICATION](../yql/reference/syntax/alter-async-replication.md) YQL expression.

## Dropping an Asynchronous Replication Instance {#drop}

When you drop an asynchronous replication instance:

* Changefeeds are deleted in the source tables.
* The source tables are unlocked, and you can add and delete columns again.
* Optionally, all replicas are deleted.
* Asynchronous replication instance is deleted.

{% note warning %}

If asynchronous replication is dropped without prior [completion](#done) and replica objects are not deleted, they will remain available only for reading. Do not use dropping as a substitute for completing replication. `DROP ASYNC REPLICATION ... CASCADE` also deletes the replica objects.

{% endnote %}

To drop an asynchronous replication instance, use the [DROP ASYNC REPLICATION](../yql/reference/syntax/drop-async-replication.md) YQL expression.
