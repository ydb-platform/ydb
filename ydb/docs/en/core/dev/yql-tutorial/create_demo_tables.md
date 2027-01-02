# Creating a table

Create row-oriented tables for OLTP operations or column-oriented tables for OLAP workloads and set the data schemas for them using the [`CREATE TABLE`](../../yql/reference/syntax/create_table/index.md) statement. For more information about table types in {{ ydb-short-name }} and their use cases, see [{#T}](../../concepts/datamodel/table.md).

{% note info %}

Keywords are case-insensitive and written in capital letters for clarity only.

{% endnote %}

{% list tabs %}

- Creating row-oriented tables

    ```yql
    CREATE TABLE series         -- series is the table name.
    (                           -- Must be unique within the folder.
        series_id Uint64,
        title Utf8,
        series_info Utf8,
        release_date Uint64,
        PRIMARY KEY (series_id) -- The primary key is a column or
                                -- combination of columns that uniquely identifies
                                -- each table row (contains only
                                -- non-repeating values). A table can have
                                -- only one primary key. For every table
                                -- in YDB, the primary key is required.
    );

    CREATE TABLE seasons
    (
        series_id Uint64,
        season_id Uint64,
        title Utf8,
        first_aired Uint64,
        last_aired Uint64,
        PRIMARY KEY (series_id, season_id)
    );

    CREATE TABLE episodes
    (
        series_id Uint64,
        season_id Uint64,
        episode_id Uint64,
        title Utf8,
        air_date Uint64,
        PRIMARY KEY (series_id, season_id, episode_id)
    );
    ```

- Creating column-oriented tables

    To create a column-oriented table in YQL, add the `WITH` clause with the `STORE = COLUMN` parameter to the `CREATE TABLE` statement.

    ```yql
    CREATE TABLE series         -- series is the table name.
    (                           -- Must be unique within the folder.
        series_id Uint64 NOT NULL, -- NOT NULL forbids NULL in the primary key column
        title Utf8,
        series_info Utf8,
        release_date Uint64,
        PRIMARY KEY (series_id) -- The primary key is a column or
                                -- combination of columns that uniquely identifies
                                -- each table row (contains only
                                -- non-repeating values). A table can have
                                -- only one primary key. For every table
                                -- in YDB, the primary key is required.
    )
    PARTITION BY HASH(series_id) -- Partitions the table by the hash of a set of columns
    WITH (
        STORE = COLUMN         -- STORE specifies the table type:
                               -- COLUMN creates a column-oriented table
    );

    CREATE TABLE seasons
    (
        series_id Uint64 NOT NULL,
        season_id Uint64 NOT NULL,
        title Utf8,
        first_aired Uint64,
        last_aired Uint64,
        PRIMARY KEY (series_id, season_id)
    )
    WITH (
        STORE = COLUMN
    );

    CREATE TABLE episodes
    (
        series_id Uint64 NOT NULL,
        season_id Uint64 NOT NULL,
        episode_id Uint64 NOT NULL,
        title Utf8,
        air_date Uint64,
        PRIMARY KEY (series_id, season_id, episode_id)
    )
    WITH (
        STORE = COLUMN
    );
    ```

{% endlist %}
