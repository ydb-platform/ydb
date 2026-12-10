# Change Data Capture (CDC)

{% include [olap_not_allow](../_includes/not_allow_for_olap_note.md) %}

Change Data Capture (CDC) captures changes to {{ ydb-short-name }} table rows, uses these changes to generate a _changefeed_, writes them to distributed storage, and provides access to these records for further processing. It uses a [topic](datamodel/topic.md) as distributed storage to efficiently store the table change log.

When adding, updating, or deleting a table row, CDC generates a change record by specifying the [primary key](datamodel/table.md) of the row and writes it to the topic partition corresponding to this key.

## Guarantees {#guarantees}

* Change records are sharded across topic partitions by primary key.
* Each change is only delivered once (exactly-once delivery).
* Changes by the same primary key are delivered to the same topic partition in the order they took place in the table.
* Change records are delivered to the topic partition only after the corresponding transaction in the table has been committed.

## Limitations {#restrictions}

* Changefeeds support records of the following types of operations:

  * Updates: overwriting the values of the specified columns. Query example: [UPDATE](../yql/reference/syntax/update.md).
  * Replacements: overwriting the values of the specified columns, the values of the unspecified columns are replaced by their default values. Query example: [REPLACE INTO](../yql/reference/syntax/replace_into.md).
  * Erases. Query example: [DELETE FROM](../yql/reference/syntax/delete.md).

Adding rows is a special update or replace case, and a record of adding a row in a changefeed will look similar to an update or replace record, depending on the original request that led to the change.

## Virtual Timestamps {#virtual-timestamps}

All changes in {{ ydb-short-name }} tables are arranged according to the order in which transactions are performed. Each change is marked with a virtual timestamp which consists of two elements:

1. Global [coordinator](../concepts/glossary.md#coordinator) time.
1. Unique [transaction ID](../concepts/glossary.md#txid).

Using these timestamps, you can arrange records from different partitions of the topic relative to each other or use them for filtering (for example, to exclude old change records).

For [single-shard transactions](../concepts/glossary.md#transactions), the timestamp of an existing distributed transaction in the execution queue can be used, which allows the timestamp to be non-unique. If there are no distributed transactions in the execution queue, the first element of the timestamp will be the time obtained from the coordinator, and the unique transaction ID will take the maximum possible value `18446744073709551615` (2<sup>64</sup>-1, the maximum value of `Uint64`).

{% note info %}

By default, virtual timestamps are not emitted to the changefeed. To enable them, use the [appropriate parameter](../yql/reference/syntax/alter_table/changefeed.md) when creating a changefeed.

{% endnote %}

## Barriers {#barriers}

Barriers are service records without data about modification or deletion with [virtual timestamps](#virtual-timestamps) that appear in each partition of a topic at a specified interval. A barrier guarantees that any change with a virtual timestamp earlier than the barrier's has been written to this topic partition.

Barriers can be used to ensure strict ordering and global data consistency by buffering data between them.

{% note info %}

By default, barriers are not emitted to the changefeed. To set the frequency at which barriers are emitted, use the [appropriate parameter](../yql/reference/syntax/alter_table/changefeed.md) when creating a changefeed.

{% endnote %}

## Initial Table Scan {#initial-scan}

By default, a changefeed only includes records about those table rows that changed after the changefeed was created. Initial table scan enables you to export, to the changefeed, the values of all the rows that existed at the time of changefeed creation.

The scan runs in the background mode on top of the table snapshot. The following situations are possible:

* A non-scanned row changes in the table. The changefeed will receive, one after another: a record with the source value and a record about the update. When the same record is changed again, only the update record is exported.
* A changed row is found during scanning. Nothing is exported to the changefeed because the source value has already been exported at the time of change (see the previous paragraph).
* A scanned row changes in the table. Only an update record exports to the changefeed.

This ensures that, for the same row (the same primary key), the source value is exported first, and then the updated value is exported.

{% note info %}

The record with the source row value is labeled as an [update](#restrictions) record. When using [virtual timestamps](#virtual-timestamps), records are marked by the snapshot's timestamp.

{% endnote %}

During the scanning process, depending on the table update frequency, you might see too many `OVERLOADED` errors. This is because, besides the update records, you also need to deliver records with the source row values. When the scan is complete, the changefeed switches to normal operation.

{% note warning %}

[Automatic partitioning](datamodel/table.md#partitioning_row_table) processes are suspended in the table and [barriers](#barriers) are not emitted to the changefeed during the initial scan.

{% endnote %}

## Record Structure {#record-structure}

Depending on the [changefeed parameters](../yql/reference/syntax/alter_table/changefeed.md), the structure of a record may differ.

### JSON Format {#json-record-structure}

A [JSON](https://en.wikipedia.org/wiki/JSON) record has the following structure:

```json
{
    "key": [<key components>],
    "update": {<columns>},
    "reset": {<columns>},
    "erase": {},
    "newImage": {<columns>},
    "oldImage": {<columns>},
    "ts": [<step>, <txId>],
    "user": "<user SID>",
    "traceId": "<Trace ID>"
}
```

* `key`: An array of primary key component values. Always present. The order of elements matches the order of the columns listed in the primary key of the table.
* `update`: Update flag. Present if a record matches the update operation. In `UPDATES` mode, it also contains the names and values of updated columns.
* `reset`: Replacement flag. Present if a record matches the replacement operation. In `UPDATES` mode, it also contains the names and values of the columns for which a value is set.
* `erase`: Erase flag. Present if a record matches the erase operation.
* `newImage`: Row snapshot that results from its being changed. Present in `NEW_IMAGE` and `NEW_AND_OLD_IMAGES` modes. Contains column names and values.
* `oldImage`: Row snapshot before the change. Present in `OLD_IMAGE` and `NEW_AND_OLD_IMAGES` modes. Contains column names and values.
* `ts`: [Virtual timestamp](#virtual-timestamps). Present if the `VIRTUAL_TIMESTAMPS` setting is enabled. Contains the value of the global coordinator time (`step`) and the unique transaction ID (`txId`).
* `user`: User identifier. Present if the `USER_SIDS` setting is enabled. Contains the user's [SID](glossary.md#access-sid) and is set to `ttl@system` if the record is deleted by the [TTL](ttl.md) process.
* `traceId`: OpenTelemetry [trace identifier](../reference/observability/tracing/external-traces.md). Present if the `TRACE_IDS` setting is enabled.

Sample record of an update in `UPDATES` mode:

```json
{
   "key": [1, "one"],
   "update": {
       "payload": "lorem ipsum",
       "date": "2022-02-22"
   }
}
```

Record of an erase:

```json
{
   "key": [2, "two"],
   "erase": {}
}
```

Record with row snapshots:

```json
{
   "key": [1, 2, 3],
   "update": {},
   "newImage": {
       "textColumn": "value1",
       "intColumn": 101,
       "boolColumn": true
   },
   "oldImage": {
       "textColumn": null,
       "intColumn": 100,
       "boolColumn": false
   }
}
```

Record with virtual timestamps:

```json
{
   "key": [1],
   "update": {
       "created": "2022-12-12T00:00:00.000000Z",
       "customer": "Name123"
   },
   "ts": [1670792400890, 562949953607163]
}
```

A barrier record contains a single field `resolved` with a virtual timestamp:

```json
{
    "resolved": [1670792500000, 0]
}
```

{% note info %}

* The same record may not contain the `update`, `reset` and `erase` fields simultaneously, since these fields are operation flags (you can't update and erase a table row at the same time). However, each record contains one of these fields (any operation is either an update, a replacement, or an erase).
* In `UPDATES` mode, the `update` or `reset` field for update or replacement operations is an operation flag and contains the names and values of updated columns.
* JSON object fields containing column names and values (`newImage`, `oldImage`, and `update` & `reset` in `UPDATES` mode), _do not include_ the columns that are primary key components.
* If a record contains the `erase` field (indicating that the record matches the erase operation), this is always an empty JSON object (`{}`).

{% endnote %}

### Interoperable JSON format {#json-interoperable}

Set `FORMAT = 'JSON_INTEROPERABLE'` to read typed column values with an ordinary JSON parser. Each row record in this format carries `"format":"JSON_INTEROPERABLE"`. The encoding applies to the primary key and to `update`, `reset`, `oldImage` and `newImage`. The consumer needs the table schema, including the scale of a decimal and the PostgreSQL column type.

The mapping follows the numeric interoperability guidance in [RFC 7493 §2.2](https://www.rfc-editor.org/rfc/rfc7493#section-2.2), the integer and binary conventions in [RFC 7951 §6](https://www.rfc-editor.org/rfc/rfc7951#section-6), and the [Spanner JSON representations](https://docs.cloud.google.com/spanner/docs/reference/rest/v1/Type#TypeCode).

| Column type | JSON representation | How to recover the value |
| --- | --- | --- |
| SQL `NULL` in any column | `null` | Set the column to SQL `NULL`. A column omitted from an update has no assignment. |
| `Bool` | `true` or `false` | Read the boolean. |
| `Int8`, `Uint8`, `Int16`, `Uint16`, `Int32`, `Uint32` | Integer number | Convert to the declared integer type. Every value in these ranges is exact in binary64. |
| `Int64`, `Uint64` | Decimal string, e.g. `"18446744073709551615"` | Parse in base 10 directly into the declared integer type. |
| `Date` | Calendar date string, e.g. `"1970-01-02"` | Read the UTC calendar date. |
| `Datetime`, `Timestamp` | UTC RFC 3339 string, e.g. `"1970-01-02T00:00:00.000001Z"` | Parse at second or microsecond precision, respectively. |
| `Date32` | Signed integer number | Read the exact number of days since the Unix epoch. |
| `Datetime64`, `Timestamp64` | Signed decimal string | Parse seconds or microseconds since the Unix epoch, respectively. |
| `Interval`, `Interval64` | Signed decimal string | Parse the duration in microseconds. |
| `Float`, `Double` | Finite number, `"NaN"`, `"Infinity"` or `"-Infinity"` | Parse finite numbers with correctly rounded binary64 conversion and convert to the column width. Negative zero is written as `-0.0`. All NaNs decode to a quiet NaN. Its sign, signalling bit and payload are discarded. |
| `Decimal(p,s)` | Decimal string, including `"inf"`, `"-inf"` and `"nan"` | Parse at the column scale to recover the integer coefficient or the corresponding special value. A stored coefficient outside the declared precision uses a base64 object containing the 16 little-endian bytes. |
| `DyNumber` | Decimal string or a base64 object | Parse the decimal string with the YDB DyNumber parser. The writer uses text only when parsing returns the original bytes. Accepted binary representations with redundant digits use a base64 object. |
| `String`, legacy `String4k` and `String2m` | Base64 string | Decode the original bytes. An empty value is `""`. |
| `Utf8` | JSON string | Encode the decoded string as UTF-8. JSON escapes preserve control characters. |
| `Uuid` | Hyphenated UUID string | Parse its 32 hexadecimal digits as a YDB UUID. |
| `Json` | JSON string containing the original document text | Read the string once to retain whitespace, duplicate keys and number spelling. A JSON document containing `null` is the string `"null"`. |
| `JsonDocument` | JSON-formatted string, e.g. `"null"` | Parse the inner text as a YDB JSON document. Binary layout and unused index entries may change. A base64 object preserves stored non-finite numbers, both signs of zero in one document, or object keys that repeat or are out of binary lookup order. YDB interns both signs of zero as one number when parsing JSON text. |
| `Yson` | Base64 string | Decode the original YSON bytes, including attributes, integer types and arbitrary byte strings. |
| PostgreSQL types | PostgreSQL text as a JSON string, or a base64 object | Read the text with the PostgreSQL input function for the declared type. The producer checks that the result matches the stored bytes. Floating-point NaNs share the spelling `"NaN"`. Other values that fail the check use the PostgreSQL binary representation. |

A base64 object has exactly one field, `{"base64":"…"}`. It also carries text whose code points cannot appear in an I-JSON string, including Unicode noncharacters. Decode its payload as bytes of the declared column type. Both forms of base64 use the standard alphabet with padding.

New table replications request `JSON_INTEROPERABLE`. If an older source rejects the changefeed format, replication repeats the request once with `JSON` and the original settings. The reader uses the row marker to select the decoder and uses the existing JSON rules for unmarked rows.

The interoperable representation covers column values. Consumers that use `ts`, `resolved` or `schemaVersion` for ordering or schema tracking should parse those numeric metadata fields with full integer precision.

{% if audience == "tech" %}

### Amazon DynamoDB-Compatible JSON Format {#dynamodb-streams-json-record-structure}

For [Amazon DynamoDB](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Introduction.html)-compatible document tables, {{ ydb-short-name }} can generate change records in the [Amazon DynamoDB Streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)-compatible format.

The record structure is the same as for [Amazon DynamoDB Streams](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_Record.html) records:

* `awsRegion`: Includes the string delivered in the `AWS_REGION` option when creating a changefeed.
* `dynamodb`: [StreamRecord](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_StreamRecord.html).
* `eventID`: Unique record ID.
* `eventName`: `INSERT`, `MODIFY`, or `REMOVE`. You can only use `INSERT` in the `NEW_AND_OLD_IMAGES` mode.
* `eventSource`: Includes the `ydb:document-table` string.
* `eventVersion`: Includes the `1.0` string.
* `userIdentity`: Includes user information. Present if the `USER_SIDS` setting is enabled. Contains `type` (`"User"` or `"Service"`) and `principalId` (user's [SID](glossary.md#access-sid)). If record is deleted by the [TTL](ttl.md) process, `type` is `"Service"` and `principalId` is `"dynamodb.amazonaws.com"`.

{% endif %}

### Debezium-Compatible JSON Format {#debezium-json-record-structure}

A [Debezium](https://debezium.io)-compatible JSON record structure has the following format:

```json
{
    "payload": {
        "op": <op>,
        "before": {<columns>},
        "after": {<columns>},
        "source": {
            "connector": <connector>,
            "version": <version>,
            "ts_ms": <ts_ms>,
            "step": <step>,
            "txId": <txId>,
            "snapshot": <bool>,
            "user": <user SID>,
            "traceId": <Trace ID>
        }
    }
}
```

* `op`: Operation that was performed on a row:

  * `c` — create. Applicable only in `NEW_AND_OLD_IMAGES` mode.
  * `u` — update.
  * `d` — delete.
  * `r` — read from [snapshot](#initial-scan).

* `before`: Row snapshot before the change. Present in `OLD_IMAGE` and `NEW_AND_OLD_IMAGES` modes. Contains column names and values.
* `after`: Row snapshot after the change. Present in `NEW_IMAGE` and `NEW_AND_OLD_IMAGES` modes. Contains column names and values.
* `source`: Source metadata for the event.

  * `connector`: Connector name. Current name is `ydb`.
  * `version`: Connector version that was used to generate the record. Current version is `1.0.0`.
  * `ts_ms`: Approximate time when the change was applied, in milliseconds.
  * `step`: Global coordinator time. Part of the [virtual timestamp](#virtual-timestamps).
  * `txId`: Unique transaction ID. Part of the [virtual timestamp](#virtual-timestamps).
  * `snapshot`: Whether the event is part of a snapshot.
  * `user`: User identifier. Present if the `USER_SIDS` setting is enabled. Contains the user's [SID](glossary.md#access-sid) and equals `ttl@system` if the record is deleted by the [TTL](ttl.md) process.
  * `traceId`: OpenTelemetry [trace identifier](../reference/observability/tracing/external-traces.md). Present if the `TRACE_IDS` setting is enabled.

When reading using Kafka API, the Debezium-compatible primary key of the modified row is specified as the message key:

```json
{
    "payload": {<columns>}
}
```

* `payload`: Key of a row that was changed. Contains names and values of the columns that are components of the primary key.

## Record Retention Period {#retention-period}

By default, records are stored in the changefeed for 24 hours from the time they are sent. Depending on usage scenarios, the retention period can be reduced or increased up to 30 days.

{% note warning %}

Records whose retention time has expired are deleted, regardless of whether they were processed (read) or not.

{% endnote %}

Deleting records before they are processed by the client will cause [offset](datamodel/topic.md#offset) skips, which means that the offsets of the last record read from the partition and the earliest available record will differ by more than one.

To set up the record retention period, specify the [RETENTION_PERIOD](../yql/reference/syntax/alter_table/changefeed.md) parameter when creating a changefeed.

## Topic Partitions {#topic-partitions}

By default, the initial number of [topic partitions](datamodel/topic.md#partitioning) is equal to the number of table partitions. You can redefine the initial number of topic partitions by specifying the [TOPIC_MIN_ACTIVE_PARTITIONS](../yql/reference/syntax/alter_table/changefeed.md) parameter when creating a changefeed. To create a changefeed with a dynamically changing number of partitions, set the [TOPIC_AUTO_PARTITIONING](../yql/reference/syntax/alter_table/changefeed.md) parameter when creating the changefeed.

{% note info %}

Currently, the ability to explicitly specify the number of topic partitions is available only for tables whose first primary key component is of type `Uint64` or `Uint32`.

{% endnote %}

## Creating and Deleting a Changefeed {#ddl}

You can add a changefeed to an existing table or erase it using the [ADD CHANGEFEED and DROP CHANGEFEED](../yql/reference/syntax/alter_table/changefeed.md) directives of the YQL `ALTER TABLE` statement. When erasing a table, the changefeed added to it is also deleted.

## Getting and Updating Topic Settings {#topic-settings}

You can get the settings using an [SDK](../reference/ydb-sdk/topic.md#describe-topic) or the [{{ ydb-short-name }} CLI](../reference/ydb-cli/commands/scheme-describe.md) by passing the path to the changefeed in the arguments, which has the following format:

```txt
path/to/table/changefeed_name
```

For example, if a table named `table` contains a changefeed named `updates_feed` in the `my` directory, its path looks as follows:

```text
my/table/updates_feed
```

The topic settings can be updated using the expression [ALTER TOPIC](../yql/reference/syntax/alter-topic.md). Supported actions:

* [updating settings](../yql/reference/syntax/alter-topic.md#alter-topic):

  * `retention_period`;
  * `retention_storage_mb`;
  * `partition_write_burst_bytes`;
  * `partition_write_speed_bytes_per_second`.

* [updating consumers](../yql/reference/syntax/alter-topic.md#consumer).

## CDC Purpose and Use {#best_practices}

For information about using CDC when developing apps, see [best practices](../dev/cdc.md).
