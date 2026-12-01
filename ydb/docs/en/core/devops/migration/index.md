# Choosing a Cross-Cluster Migration Method

This section provides an overview of methods for migrating a {{ ydb-short-name }} database between clusters.

## Introduction {#vvedenie}

Migrating a database between clusters involves transferring data and switching the application to a new database. This article describes two migration methods that differ in write downtime:

* **Backup and restore.** Writes to the source database stop before copying begins and resume on the target after restoring data and switching the application.
* **Asynchronous replication.** Most data is transferred while the application is running, significantly reducing downtime compared with backup and restore. Writes stop only to apply the remaining changes, verify data, complete replication, and switch the application.

For asynchronous replication, see the [DDL migration recipe](../../recipes/async-replication/migration.md).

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
2. Create a [backup](../backup-and-recovery/index.md). For example, export source data to S3.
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

1. [Create asynchronous replication](../../recipes/async-replication/migration.md#create) on the target database.
2. Wait for [initial synchronization to finish](../../recipes/async-replication/migration.md#initial-sync) and [replication lag to decrease](../../recipes/async-replication/migration.md#replication-lag). From creation onward, [monitor source overload and replication progress](../../recipes/async-replication/migration.md#replication-overload).
3. [Stop write traffic](#stopping-traffic). **Start of write downtime.** Wait for active write queries and transactions to finish.
4. Wait for [the remaining changes to be applied](../../recipes/async-replication/migration.md#check-replication) and [verify data readiness](../../recipes/async-replication/migration.md#check-data).
5. [Complete replication](../../recipes/async-replication/migration.md#cutover) and verify that tables are writable.
6. Switch the application to the new database.
7. Enable write traffic on the target database. **End of write downtime.**

For step-by-step instructions, see [Migrating a Database Using Asynchronous Replication](../../recipes/async-replication/migration.md).

## Choosing Initial Synchronization {#initial-sync}

For small tables, use an initial CDC scan (`INITIAL_SCAN = TRUE`). For tables **larger than 1 TB**, use initial synchronization through S3 backup and restore (`INITIAL_SCAN = FALSE`); S3 storage must be accessible to both databases. Choose a method **before creating replication**.

An initial scan is simpler to set up and suits small datasets. For large datasets, backup and restore can reduce the cost of processing the initial data through CDC, but require additional storage and S3 operations. Actual costs and duration depend on data volume, the rate of changes, cluster resources, compression, and the terms of S3 usage.

## Choosing Tables for Replication {#replication-scope}

Use two principles when choosing replication contents:

* If a database stores tables for different applications, create a separate replication instance for each application. List one application's tables together in its `FOR` clause.
* Replicate large tables belonging to one application in separate instances.

Monitor changefeed data volume and the source database's free storage quota to detect the risk of running out of space in time.
