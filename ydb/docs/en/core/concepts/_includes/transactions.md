# {{ ydb-short-name }} transactions and queries

This section describes the specifics of YQL implementation for {{ ydb-short-name }} transactions.

## Query language {#query-language}

The main tool for creating, modifying, and managing data in {{ ydb-short-name }} is a declarative query language called YQL. YQL is an SQL dialect that can be considered a database interaction standard. {{ ydb-short-name }} also supports a set of special RPCs useful in managing a tree schema or a cluster, for instance.

## Transaction modes {#modes}

By default, {{ ydb-short-name }} transactions are executed in *Serializable* mode. It provides the strictest [isolation level](https://en.wikipedia.org/wiki/Isolation_(database_systems)#Serializable) for custom transactions. This mode guarantees that the result of successful parallel transactions is equivalent to their serial execution, and there are no [read anomalies](https://en.wikipedia.org/wiki/Isolation_(database_systems)#Read_phenomena) for successful transactions.

If consistency or freshness requirement for data read by a transaction can be relaxed, a user can take advantage of execution modes with lower guarantees:

* *Snapshot Read-Only*: All the read operations within a transaction access the database snapshot. All the data reads are consistent. The snapshot is taken when the transaction begins, meaning the transaction sees all changes committed before it began.
* *Stale Read-Only*: Read operations within a transaction may return results that are slightly out-of-date (lagging by fractions of a second). Each individual read returns consistent data, but no consistency between different reads is guaranteed.
* *Online Read-Only*: Each read operation in the transaction is reading the data that is most recent at execution time. The consistency of retrieved data depends on the *allow_inconsistent_reads* setting:
  * *false* (consistent reads): Each individual read operation returns consistent data, but no consistency is guaranteed between reads. Reading the same table range twice may return different results.
  * *true* (inconsistent reads): Even the data fetched by a particular read operation may contain inconsistent results.

{% note warning "Limitation for Online Read-Only and Stale Read-Only" %}

Reading from [column-oriented tables](../datamodel/table.md#column-oriented-tables) is not supported in these modes. Attempts fail with the following error:

`Read from column tables is not supported in Online Read-Only or Stale Read-Only transaction modes. Use Serializable or Snapshot Read-Only mode instead.`

For transactions that read column-oriented tables, use:

* Serializable — the default mode.
* Snapshot Read-Only — provides a read from a consistent snapshot.

{% endnote %}

### Implicit Transactions {#implicit}

If no [transaction mode](../transactions.md#modes) is specified for a query, {{ ydb-short-name }} automatically manages its behavior. This mode is called an **implicit transaction**.

In this mode, based on the query, {{ ydb-short-name }} decides whether to execute it outside a transaction or wrap it in a transaction with *Serializable* mode. Implicit transactions are a universal way to execute queries, as they support statements of any kind with a certain behavior described below.

#### Behavior for Different Types of Statements

<<<<<<< HEAD
- **[Data Definition Language](https://en.wikipedia.org/wiki/Data_definition_language) (DDL) Statements**
  DDL statements (such as [`CREATE TABLE`](../../yql/reference/syntax/create_table/index.md), [`DROP TABLE`](../../yql/reference/syntax/drop_table.md), etc.) are executed outside a transaction. A query can consist only of DDL statements. If an error occurs, changes made by previous statements in the query are not rolled back.
=======
In this mode, {{ ydb-short-name }} determines based on the query whether to execute it outside a transaction or wrap it in a transaction with *Serializable* mode. The implicit transaction mode is universal for query execution, as it supports statements of any kind with the specific behavior described below.

#### Behavior for different types of statements

- **[Data Definition Language](https://en.wikipedia.org/wiki/Data_definition_language) (DDL) statements**
  DDL statements (such as [`CREATE TABLE`](../../yql/reference/syntax/create_table/index.md), [`DROP TABLE`](../../yql/reference/syntax/drop_table.md), etc.) are executed outside a transaction. A query can consist only of DDL statements. If an error occurs after execution has started, changes from statements that already ran persist. If the script is rejected before execution starts, the schema remains unchanged. For an example of a table name conflict, see [Running a DDL script from a file](../../reference/ydb-cli/sql.md#schema-scripts).
>>>>>>> 617097a4a82 (Clarify DDL script failures on table name conflicts (#63160))

- **[Data Manipulation Language](https://en.wikipedia.org/wiki/Data_manipulation_language) (DML) Statements**
  DML statements (such as [`SELECT`](../../yql/reference/syntax/select/index.md), [`UPSERT`](../../yql/reference/syntax/upsert_into.md), [`UPDATE`](../../yql/reference/syntax/update.md), etc.) are wrapped in a transaction with *Serializable* mode. A query can consist only of DML statements. On success, changes are committed. If an error occurs, all changes are rolled back.

#### Summary Table

| Statement Type | Implicit Transaction Handling                     | Multistatement Support | Rollback on Error     |
|----------------|---------------------------------------------------|------------------------|-----------------------|
| DDL            | Outside a transaction                             | Yes (DDL-only)         | No                    |
| DML            | Auto transaction (Serializable)                   | Yes (DML-only)         | Yes                   |

<<<<<<< HEAD
The transaction execution mode is specified in its settings when creating the transaction. See the examples for the {{ ydb-short-name }} SDK in the [{#T}](../../recipes/ydb-sdk/tx-control.md).
=======
| Statement type | Implicit transaction handling                      | Support for multiple statements | Rollback on error      |
|----------------|---------------------------------------------------|---------------------------------|-----------------------|
| DDL            | Outside a transaction                             | Yes (DDL only)                  | Statements that already ran are not rolled back |
| DML            | Automatic transaction (Serializable)              | Yes (DML only)                  | Yes                   |
| Batch modification statements | Outside a transaction             | No                              | No                    |

To explicitly set a transaction mode, use the appropriate settings at each entry point:

* [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md) — select a transaction mode in the execution settings on the **Query** tab.
* [{{ ydb-short-name }} CLI](../../reference/ydb-cli/index.md) — for the subcommand [`table query execute`](../../reference/ydb-cli/table-query-execute.md) for queries of type `data` set the parameter [`--tx-mode`](../../reference/ydb-cli/table-query-execute.md#options) (default `serializable-rw`, which corresponds to *Serializable* mode).
* [{{ ydb-short-name }} SDK](../../reference/ydb-sdk/index.md) — see [setting the mode in the {{ ydb-short-name }} SDK](../../recipes/ydb-sdk/tx-control.md).
>>>>>>> 617097a4a82 (Clarify DDL script failures on table name conflicts (#63160))

## YQL language {#language-yql}

Statements implemented in YQL can be divided into two classes: [Data Definition Language (DDL)](https://en.wikipedia.org/wiki/Data_definition_language) and [Data Manipulation Language (DML)](https://en.wikipedia.org/wiki/Data_manipulation_language).

For more information about supported YQL constructs, see the [YQL documentation](../../yql/reference/index.md).

Listed below are the features and limitations of YQL support in {{ ydb-short-name }}, which might not be obvious at first glance and are worth noting:

* Multi-statement transactions (transactions made up of a sequence of YQL statements) are supported. Transactions may interact with client software, or in other words, client interactions with the database might look as follows: `BEGIN; make a SELECT; analyze the SELECT results on the client side; ...; make an UPDATE; COMMIT`. We should note that if the transaction body is fully formed before accessing the database, it will be processed more efficiently.
* {{ ydb-short-name }} does not support transactions that combine DDL and DML queries. The conventional [ACID]{% if lang == "en" %}(https://en.wikipedia.org/wiki/ACID){% endif %}{% if lang == "ru" %}(https://ru.wikipedia.org/wiki/ACID){% endif %}  notion of a transactions is applicable specifically to DML queries, that is, queries that change data. DDL queries must be idempotent, meaning repeatable if an error occurs. If you need to manipulate a schema, each manipulation is transactional, while a set of manipulations is not.
* YQL implementation used in {{ ydb-short-name }} employs the [Optimistic Concurrency Control](https://en.wikipedia.org/wiki/Optimistic_concurrency_control) mechanism. If an entity is affected during a transaction, optimistic blocking is applied. When the transaction is complete, the mechanism verifies that the locks have not been invalidated. For the user, locking optimism means that when transactions are competing with one another, the one that finishes first wins. Competing transactions fail with the `Transaction locks invalidated` error.
* All changes made during the transaction accumulate in the database server memory and are applied when the transaction completes. If the locks are not invalidated, all the changes accumulated are committed atomically; if at least one lock is invalidated, none of the changes are committed. The above model involves certain restrictions: changes made by a single transaction must fit inside the available memory.

For efficient execution, a transaction should be formed so that the first part of the transaction only reads data, while the second part of the transaction only changes data. The query structure then looks as follows:

```yql
       SELECT ...;
       ....
       SELECT ...;
       UPDATE/REPLACE/DELETE ...;
       COMMIT;
```

For more information about YQL support in {{ ydb-short-name }}, see the [YQL documentation](../../yql/reference/index.md).

## Distributed transactions {#distributed-tx}

A database [table](../datamodel/table.md) in {{ ydb-short-name }} can be sharded by the range of the primary key values. Different table shards can be served by different distributed database servers (including ones in different locations). They can also move independently between servers to enable rebalancing or ensure shard operability if servers or network equipment goes offline.

A [topic](../datamodel/topic.md) in {{ ydb-short-name }} can be sharded into several partitions. Different topic partitions, similar to table shards, can be served by different distributed database servers.

{{ ydb-short-name }} supports distributed transactions. Distributed transactions are transactions that affect more than one shard of one or more tables and topics. They require more resources and take more time. While point reads and writes may take up to 10 ms in the 99th percentile, distributed transactions typically take from 20 to 500 ms.

## Transactions with topics and tables {#topic-table-transactions}

{% note warning %}

{% include [not_allow_for_olap](../../_includes/not_allow_for_olap_text.md) %}

{% endnote %}

{{ ydb-short-name }} supports transactions involving [row-oriented tables](../glossary.md#row-oriented-table) and/or [topics](../glossary.md#topic). This makes it possible to transactionally transfer data from tables to topics and vice versa, as well as between topics. This ensures that data is neither lost nor duplicated in case of a network outage or other issues. This enables the implementation of the transactional outbox pattern within {{ ydb-short-name }}.

For more information about transactions with tables and topics in {{ ydb-short-name }}, see [{#T}](../datamodel/topic.md#topic-transactions) and [Working with topics](../../reference/ydb-sdk/topic.md).

## Transactions with Column and Row Tables {#mixed-transactions}

{% include [limitation](../../_includes/limitation-column-row-in-read-only-tx.md) %}
