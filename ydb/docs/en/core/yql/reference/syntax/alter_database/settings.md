# Change database settings

Changes database settings. Only a database administrator can perform this operation.

## Syntax

```yql
ALTER DATABASE path SET (key = value, ...)
```

### Parameters

* `path` — path to the database.
* `key` — name of the setting to change:
  * `MAX_PATHS` — [maximum number of paths](../../../../concepts/limits-ydb.md#schema-object) (schema objects) in the database.
  * `MAX_SHARDS` — [maximum number of tablets](../../../../concepts/limits-ydb.md#schema-object) in the database.
  * `MAX_CHILDREN_IN_DIR` — [maximum number of objects in a directory](../../../../concepts/limits-ydb.md#schema-object).
  * `MAX_SHARDS_IN_PATH` — [maximum number of tablets associated with a single schema object](../../../../concepts/limits-ydb.md#schema-object). For example, the maximum number of partitions of one table.
* `value` — new value for the setting.

## Examples

Change the limit on the maximum number of paths (schema objects) for database `/Root/test`:

```yql
ALTER DATABASE `/Root/test` SET (MAX_PATHS = 20000);
```


## DATA_READ_ONLY mode

A cluster administrator can stop client modifications for an individual database, including a serverless database:

```yql
ALTER DATABASE `/Root/source` SET (DATA_READ_ONLY = TRUE);
ALTER DATABASE `/Root/source` SET (DATA_READ_ONLY = FALSE);
```

The setting requires a boolean literal and cannot be combined with other settings.
Successful `TRUE` waits for accepted schema changes, fences DataShard and PQ tablets,
finishes accepted updates and delivers outstanding CDC changes and final resolved records
to source topics. Reads, internal CDC delivery and mirroring continue. Topic API retains
the existing exceptions for asynchronous replication streams and replication consumers'
offset commits; Kafka and transactional offset updates have no such exceptions.

Successful `FALSE` waits for every participant to reopen. It does not override ACLs,
`EnableClientModifications` or table-level freezes. DDL and topology changes are blocked
while the database is fenced to preserve the participant set. Row tables and topics are
supported; column tables cause an error. A client timeout or disconnect stops waiting
without cancelling the accepted transition. Repeating the statement resumes waiting;
`FALSE` can supersede a stuck freeze. Success does not confirm that an external replica
has applied the changes.
