# Managing Indexes

## Adding an index {#add-index}

`ADD INDEX` — adds an index with the specified name and type for the given set of columns in {% if backend_name == "YDB" and oss == true %}row tables.{% else %}tables.{% endif %} Grammar:


```yql
ALTER TABLE `<table_name>`
  ADD INDEX `<index_name>`
    { GLOBAL [SYNC | ASYNC]
    | GLOBAL UNIQUE [SYNC]
    | GLOBAL [SYNC] USING <index_type>
    | LOCAL USING <index_type> }
    ON ( <index_columns> )
    [COVER ( <cover_columns> )]
    [WITH ( <parameter_name> = <parameter_value>[, ...])]
  [,   ...]
```


{% include [index_grammar_explanation.md](../_includes/index_grammar_explanation.md) %}

{% if backend_name == "YDB" and oss == true %}

You can also add a secondary index using the [table index](../../../../reference/ydb-cli/commands/secondary_index.md#add) {{ ydb-short-name }} CLI command.

{% endif %}

Parameters for all index types:

* maximum number of `parallel` handlers based on [partitions](../../../../concepts/glossary.md#partition) involved in index building (an integer between `1` and `MaxBuildIndexShardsInFlight` from `SchemeShardConfig`).

  - If the parameter is not specified, the default value `32` or `MaxBuildIndexShardsInFlight` is currently used, whichever is smaller. `MaxBuildIndexShardsInFlight` defaults to `1000`. In future versions, the default parallelism selection logic may change.
  - You can set a lower limit to reduce the impact of index building on database performance.
  - You can also set a higher limit to speed up index building if you have enough hardware resources.

Parameters specific to vector indexes:

{% include [vector_index_parameters.md](../_includes/vector_index_parameters.md) %}

{% note info %}

For vector indexes, the `vector_type` and `vector_dimension` parameters can be omitted if the table is not empty — they are determined automatically from the row contents. The `levels` and `clusters` parameters are also determined automatically, and for them the table can be empty, but doing so is strongly not recommended because the default values in this case are `levels`=1, `clusters`=2; it is much better to create the index on a table that already has data loaded, so that the values can be correctly determined.

{% endnote %}

Parameters specific to full-text indexes:

{% include [fulltext_index_parameters.md](../_includes/fulltext_index_parameters.md) %}

### Parameters of local bloom indexes {#local-bloom}

{% include [bloom_skip_index_parameters.md](../_includes/bloom_skip_index_parameters.md) %}

### Parameters of the local min_max index {#local-min-max}

{% include [min_max_index_parameters.md](../_includes/min_max_index_parameters.md) %}

### Limitations

The `ADD INDEX` operation for creating global secondary (`GLOBAL`, `UNIQUE`, etc.) and vector indexes is supported only for row tables. For [columnar tables](../../../../concepts/datamodel/table.md#column-oriented-tables), only local indexes are supported via `ADD INDEX`: [bloom index](#local-bloom) and [min_max index](#local-min-max).

Features of local bloom indexes:

{% include [bloom_skip_index_features.md](../_includes/bloom_skip_index_features.md) %}

{% note info "Limitations" %}

{% include [bloom_skip_index_limitations.md](../_includes/bloom_skip_index_limitations.md) %}

{% endnote %}

Features of the local min_max index:

{% include [min_max_index_features.md](../_includes/min_max_index_features.md) %}

{% note info "Limitations" %}

{% include [min_max_index_limitations.md](../_includes/min_max_index_limitations.md) %}

{% endnote %}

### Examples

Secondary index:


```yql
ALTER TABLE `series`
  ADD INDEX `title_index`
  GLOBAL ON (`title`);
```


[Vector index](../../../../dev/vector-indexes.md):


```yql
ALTER TABLE `series`
  ADD INDEX emb_cosine_idx GLOBAL SYNC USING vector_kmeans_tree
  ON (embedding) COVER (title)
  WITH (
    distance="cosine", vector_type="float", vector_dimension=512
  );
```


Full-text index:


```yql
ALTER TABLE `series`
  ADD INDEX ft_idx GLOBAL USING fulltext_plain
  ON (title)
  WITH (tokenizer=standard, use_filter_lowercase=true);
```


[JSON index](../../../../dev/json-indexes.md):


```yql
ALTER TABLE `series`
  ADD INDEX json_idx GLOBAL USING json
  ON (metadata);
```


[Bloom index](../../../../dev/bloom-skip-indexes.md):


```yql
ALTER TABLE `/Root/Table`
  ADD INDEX idx_bloom LOCAL USING bloom_filter
  ON (resource_id)
  WITH (false_positive_probability = 0.01);
```


Bloom n-gram index:


```yql
ALTER TABLE `/Root/Table`
  ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
  ON (message)
  WITH (
    ngram_size = 3,
    false_positive_probability = 0.01,
    case_sensitive = true
  );
```


min_max index:


```yql
ALTER TABLE `/Root/Table`
  ADD INDEX idx_created_at LOCAL USING min_max
  ON (created_at);
```


## Changing index parameters {#alter-index}

Indexes have type-dependent parameters that you can configure. Global indexes, [synchronous]({{ concept_secondary_index }}#sync) or [asynchronous]({{ concept_secondary_index }}#async), are implemented as hidden tables, and their automatic partitioning and replica parameters can be adjusted in the same way as regular table settings.

{% note info %}

Currently, setting partitioning parameters for secondary indexes when creating an index is not supported either in the [`ALTER TABLE ADD INDEX`](#add-index) statement or in the [`CREATE TABLE INDEX`](../create_table/secondary_index.md) statement.

{% endnote %}


```yql
ALTER TABLE <table_name> ALTER INDEX <index_name> SET <setting_name> <value>;
ALTER TABLE <table_name> ALTER INDEX <index_name> SET (<setting_name_1> = <value_1>, ...);
```


* `<table_name>` - name of the table whose index needs to be changed.
* `<index_name>` - name of the index to change.
* `<setting_name>` - name of the parameter to change. The set of allowed parameters depends on the index type:

  * for global secondary indexes:

    * [AUTO_PARTITIONING_BY_SIZE]({{ concept_table }}#auto_partitioning_by_size)
    * [AUTO_PARTITIONING_BY_LOAD]({{ concept_table }}#auto_partitioning_by_load)
    * [AUTO_PARTITIONING_PARTITION_SIZE_MB]({{ concept_table }}#auto_partitioning_partition_size_mb)
    * [AUTO_PARTITIONING_MIN_PARTITIONS_COUNT]({{ concept_table }}#auto_partitioning_min_partitions_count)
    * [AUTO_PARTITIONING_MAX_PARTITIONS_COUNT]({{ concept_table }}#auto_partitioning_max_partitions_count)
    * [READ_REPLICAS_SETTINGS]({{ concept_table }}#read_only_replicas)
  * for local bloom indexes (see [Parameters of local bloom indexes](#local-bloom)):

    * `FALSE_POSITIVE_PROBABILITY`
    * `NGRAM_SIZE` and `CASE_SENSITIVE` (only for `bloom_ngram_filter`)
  * The min_max index does not support `ALTER INDEX`.

{% note info %}

The `RESET` operation for `ALTER INDEX` is not supported.

{% endnote %}

* `<value>` - new parameter value. Possible values include:

  * `ENABLED` or `DISABLED` for the `AUTO_PARTITIONING_BY_SIZE` and `AUTO_PARTITIONING_BY_LOAD` parameters
  * `"PER_AZ:<count>"` or `"ANY_AZ:<count>"` where `<count>` is the number of replicas for `READ_REPLICAS_SETTINGS`
  * for other parameters — an integer of type `Uint64`
  * for `FALSE_POSITIVE_PROBABILITY` — a floating-point number in the range `(0, 1)`; a smaller value usually reduces the number of false positives but increases the index size
  * for `NGRAM_SIZE` — an integer in the range from `3` to `8` (usually recommended to start with `3`)
  * for `CASE_SENSITIVE` — `true` or `false`

### Example

The code in the following example enables automatic partitioning by load for the index named `title_index` in the table `series`, sets the minimum number of partitions to 5, and starts one replica in each availability zone (AZ) for each partition:


```yql
ALTER TABLE `series` ALTER INDEX `title_index` SET (
    AUTO_PARTITIONING_BY_LOAD = ENABLED,
    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 5,
    READ_REPLICAS_SETTINGS = "PER_AZ:1"
);
```


For local bloom indexes, you can also change their specific parameters, for example:


```yql
ALTER TABLE `/Root/Table` ALTER INDEX idx_ngram SET (
    ngram_size = 4,
    false_positive_probability = 0.005,
    case_sensitive = false
);
```


## Rebuilding a Vector Index {#rebuild-index}

`REBUILD INDEX` builds a replacement for an existing [vector index](../../../../dev/vector-indexes.md) from the table data and atomically replaces the old index under the same name. Use it to recalculate clusters after the data distribution changes or to change clustering parameters.

Vector index rebuilds support `vector_kmeans_tree` indexes, including filtered and covering indexes. The index must already exist and be in the `Ready` state, which means its previous build has completed. You can check that the index exists and verify its type with [scheme describe](../../../../reference/ydb-cli/commands/scheme-describe.md).

To rebuild an index with its current settings:

```yql
ALTER TABLE `my_table` REBUILD INDEX `my_vector_index`;
```

To change clustering parameters during the rebuild, add `WITH`:

```yql
ALTER TABLE `my_table` REBUILD INDEX `my_vector_index`
WITH (clusters = 128, levels = 2);
```

The `WITH` clause accepts the following parameters:

| Parameter | Description |
| --- | --- |
| `clusters` | Number of clusters. An integer from `2` to `2048`. |
| `levels` | Number of tree levels. An integer from `1` to `16`. |
| `overlap_clusters` | Number of nearest leaf clusters to which each vector is added. When specified, an integer from `2` to `2048` and no greater than `clusters`. When omitted, retains the existing setting; if the existing index has no value, the effective default is `1`. |
| `overlap_ratio` | Non-negative distance ratio threshold for adding a vector to additional clusters; `0` disables the threshold. |
| `adaptive_clusters` | Whether to select the number of clusters automatically for each filtering-column value in a filtered index. Accepts `true` or `false`. |
| `autoupdate` | Whether subsequent table writes maintain the rebuilt index. Accepts `true` or `false`; when omitted, preserves the existing setting. See [Disabling automatic updates](../../../../dev/vector-indexes.md#autoupdate). |
| `parallel` | Maximum number of partition handlers involved in rebuilding. Uses the same limits and default as [`ADD INDEX`](#add-index). |

Clustering parameters omitted from `WITH` retain their existing values. In particular, omitting `clusters` and `levels` does not automatically select new values for the current table size. The [vector index parameter constraints](#add-index) also apply when rebuilding.

The index keeps its indexed and covered columns. Its distance or similarity function, vector value type, and vector dimensionality are inherited from the existing index. Do not specify `distance`, `similarity`, `vector_type`, or `vector_dimension` in `WITH`: the statement rejects these parameters, even if their values match the existing settings. To change them, create a separate index.

The existing index remains available for queries while the replacement is built and continues to receive table updates if its `autoupdate` setting is enabled. After a successful build, {{ ydb-short-name }} atomically switches to the replacement. Queries continue to use the same index name. If rebuilding fails or is cancelled before replacement, the old index remains available. Rebuilding can resume after a restart of the schema management tablet.

Replacing the index can invalidate cached query plans. A query using the index may return a transient `ABORTED` status during the switch. If this happens while the [rebuild operation](../../../../reference/ydb-cli/operation-list.md) is completing, retry the entire query using the standard [SDK retry mechanism](../../../../recipes/ydb-sdk/retry.md).

{% note warning %}

The replacement is built from a snapshot and inherits the [consistency limitation of vector index builds](../../../../dev/vector-indexes.md#build-consistency). Concurrent table updates may not be reflected in the rebuilt index. If full consistency is required, [pause application writes and wait for the rebuild to succeed](../../../../dev/vector-indexes.md#rebuild). This temporary limitation is planned to be removed in a future {{ ydb-short-name }} release.

{% endnote %}

## Rebuilding a GLOBAL SYNC index {#rebuild-global-sync-index}

`REBUILD INDEX` rebuilds an existing `GLOBAL SYNC` index from table data using the index's current definition. The existing index must be in the `Ready` state. It remains available for reads and receives table updates until {{ ydb-short-name }} atomically replaces it under the same name.

```yql
ALTER TABLE `my_table` REBUILD INDEX `my_sync_index`;
```

### Upgrade and rollback {#rebuild-global-sync-rollout}

The [feature flag](../../../../reference/configuration/feature_flags.md#configuration) `enable_rebuild_global_sync_indexes` defaults to `false`. It controls whether the cluster accepts new `GLOBAL SYNC` rebuilds. An admitted rebuild can finish after the flag is disabled, including after a restart.

1. Keep the flag set to `false` throughout the [rolling upgrade](../../../../devops/deployment-options/manual/update-executable.md#upgrade-order). Upgrade every node that can host a SchemeShard or DataShard tablet to a version that supports `GLOBAL SYNC` rebuild publication. Older DataShard binaries can apply the index path remap while leaving the replacement index in the `WriteOnly` state.
2. Wait for any S3 and filesystem exports with index data that started before the cluster supported export schema snapshots to finish. Set the flag to `true` after the upgrade and these exports are complete.
3. Before rolling back to a version without this support, set the flag to `false` in the cluster configuration and its overrides, and verify that the effective configuration disables it across the cluster. Keep the upgraded binaries running until every admitted `GLOBAL SYNC` rebuild reaches a terminal state. Use [`operation list buildindex`](../../../../reference/ydb-cli/operation-list.md) in each database and check all pages. The list includes other index builds. If you cannot identify the rebuilds by operation ID, wait until every listed operation has `ready: true`. Keep the flag disabled throughout the rollback.

## Deleting an index {#drop-index}

`DROP INDEX` — deletes the index with the specified name. The code below will delete the index named `title_index`.


```yql
ALTER TABLE `series` DROP INDEX `title_index`;
```


{% if backend_name == "YDB" and oss == true %}

You can also delete an index using the [table index](../../../../reference/ydb-cli/commands/secondary_index.md#drop) {{ ydb-short-name }} CLI command.

{% endif %}

## Renaming a secondary index {#rename-secondary-index}

`RENAME INDEX` — renames the index with the specified name. If an index with the new name already exists, an error will be returned.

{% if backend_name == "YDB" and oss == true %}

The ability to atomically replace an index under load is supported by the [{{ ydb-cli }} table index rename](../../../../reference/ydb-cli/commands/secondary_index.md#rename) {{ ydb-short-name }} CLI command and specialized {{ ydb-short-name }} SDK methods.

This applies to global secondary indexes (hidden index table and `--replace` mode). Local bloom indexes are not applicable to such atomic replacement under load.

{% endif %}

Example of renaming an index:


```yql
ALTER TABLE `series` RENAME INDEX `title_index` TO `title_index_new`;
```
