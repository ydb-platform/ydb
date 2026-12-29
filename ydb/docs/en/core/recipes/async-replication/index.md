# Choosing a Cross-Cluster Migration Method

This section provides an overview of methods for migrating a {{ ydb-short-name }} database between clusters.

## Introduction {#intro} {#vvedenie}

Migrating a database between clusters involves transferring data and switching the application to a new database. This article describes two migration methods that differ in write downtime:

* **[Backup and restore](#backup-restore).** Writes to the source database stop before copying begins and resume on the target after restoring data and switching the application.
* **[Asynchronous replication](#async-replication).** Most data is transferred while the application is running, significantly reducing downtime compared with backup and restore. Writes stop only to apply the remaining changes, verify data, complete replication, and switch the application.

For asynchronous replication, see the [DDL migration recipe](migration.md).

Database migration consists of the following stages:

* Develop a [migration plan](#plan):
  * Choose who will prepare and carry out the migration.
  * Decide which users and services must be informed.
  * [Choose an approach](#approach-to-downtime).
  * Choose a suitable migration window.
* Prepare for migration:
  * Prepare the source and target databases.
  * Test the migration.
  * Test rollback.
* Perform the migration.

## Migration Plan {#plan}

When planning a migration:

* Assess acceptable [write downtime](#approach-to-downtime).
* Prepare the source database: increase quotas and add resources.
* Prepare the target database: create it, ensure that it has sufficient resources, and verify that it works.
* Perform one or more test migrations.
* Test aborting or rolling back the migration.
* Choose a migration window.
* Agree on and document the plan.

## Choosing an Approach {#approach-to-downtime}

The main criteria for choosing a migration method are:

* Which operations can stop: reads, writes, or both?
* How long can each operation stop: seconds, minutes, or hours?

Depending on these requirements, migration can use different methods:

* If writes can stop for the entire backup, restore, and application cutover, use [migration through backup and restore](#backup-restore). Estimate the duration in a test migration; it depends, among other things, on data volume.
* If the application cannot tolerate long downtime, use [migration through asynchronous replication](#async-replication).

## Stopping Database Traffic {#stopping-traffic}

There are several ways to stop read or write traffic to a database:

1. Stop the application.
2. [Change access permissions](../../security/authorization.md). For example, leave the application with read-only access.
3. Modify the application so that it stops running particular types of queries on command or according to its configuration.

## Migration Through Backup and Restore {#backup-restore}

Migration stages:

1. [Stop write traffic](#stopping-traffic). **Start of write downtime.** Wait for active write queries and transactions to finish.
2. Create a [backup](../../devops/backup-and-recovery/index.md). For example, export source data to S3.
3. Restore the backup. For example, import data from S3 into the target database.
4. Switch the application to the new database.
5. Enable write traffic on the target database. **End of write downtime.**

## Migration Through Asynchronous Replication {#async-replication}

[Asynchronous replication](../../concepts/async-replication.md) transfers data from the source database to the target and applies subsequent changes. During replication:

* Target replica tables are read-only until replication completes.
* Changing the source tables' column set is blocked.
* Changefeeds are created automatically.
* Changes to each row are applied in their source order.

Migration stages:

1. [Create asynchronous replication](migration.md#create) on the target database.
2. For CDC, [wait for the initial scan to finish](../../database-management/async-replication/initial-scan.md#check-scan). For S3, after import, [start applying changes and wait for the `running` state](../../database-management/async-replication/initial-sync.md#start-replication). In both cases, wait for [replication lag to decrease](../../database-management/async-replication/management.md#replication-lag). From creation onward, monitor the load on the source and the progress of replication. If replication stops, [check its status and investigate the error](../../database-management/async-replication/management.md#replication-overload).
3. [Stop write traffic](#stopping-traffic). **Start of write downtime.** Wait for active write queries and transactions to finish.
4. Wait for [the remaining changes to be applied](migration.md#check-replication) and [verify data readiness](migration.md#check-data).
5. [Complete replication](migration.md#cutover) and verify that tables are writable.
6. Switch the application to the new database.
7. Enable write traffic on the target database. **End of write downtime.**

For step-by-step instructions, see [Migrating a Database Using Asynchronous Replication](migration.md).

## Choosing Initial Synchronization {#initial-sync}

For small tables, use an initial CDC scan (`INITIAL_SCAN = TRUE`). For tables **larger than 1 TB**, use initial synchronization through S3 backup and restore (`INITIAL_SCAN = FALSE`); S3 storage must be accessible to both databases. Choose a method **before creating replication**.

An initial scan is simpler to set up and suits small datasets. For large datasets, backup and restore can reduce the cost of processing the initial data through CDC, but require additional storage and S3 operations. Actual costs and duration depend on data volume, the rate of changes, cluster resources, compression, and the terms of S3 usage.

## Choosing Tables for Replication {#replication-scope}

First determine the application's read consistency requirements. If changes to multiple rows or tables must become visible atomically, include them in one replication instance with `CONSISTENCY_LEVEL = 'GLOBAL'`. The `ROW` mode preserves the order of changes to one key but does not provide atomic visibility of changes to multiple rows. For details, see [consistency levels](../../concepts/async-replication.md#consistency-levels).

When choosing replication contents:

* If a database stores tables for different applications, create a separate replication instance for each application. List one application's tables together in its `FOR` clause.
* Large tables belonging to one application can use separate instances if the application can read them independently. Atomic visibility of changes is not provided across different instances.

Monitor changefeed data volume and the source database's free storage quota to detect the risk of running out of space in time.
