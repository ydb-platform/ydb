# LocalDB B-tree indexes

{% include [localdb-btree-v2-experimental-warning](../../_includes/localdb-btree-v2-experimental-warning.md) %}

[LocalDB](../../concepts/glossary.md#local-database) uses internal B-tree indexes to find data in [sorted string tables (SSTs)](../../concepts/glossary.md#sst). Switching to version 2 (V2) requires no changes to application code.

For SSTs written with V2 alone, LocalDB uses less memory for page metadata than it does for SSTs with a V1 index. When LocalDB writes both indexes, it retains all the metadata that V1 needs.

{% note warning "On-disk format compatibility" %}

Test the rollout on a separate cluster and check the [rollback conditions](#localdb-btree-index-rollback) before changing the flags.

{% endnote %}

These [feature flags](feature_flags.md#functional-flags) control the B-tree indexes that LocalDB writes to new SSTs, including the output of [compaction](../../concepts/glossary.md#compaction):

| `enable_local_dbbtree_index` | `enable_local_dbbtree_index_v2` | B-tree indexes written |
| --- | --- | --- |
| `true` | `false` | V1. |
| `true` | `true` | Both V1 and V2. Use dual writes to test V2 while keeping the V1 index as a fallback. |
| `false` | `true` | V2 only. Older binaries without V2 support cannot read these SSTs. Rewrite the SSTs before [rolling back](#localdb-btree-index-rollback) to such a binary. |

Dual writes increase index storage because LocalDB stores both trees for the same data. LocalDB keeps individual page metadata entries so that V1 can locate data pages by ID.

## Test V2 with dual writes {#localdb-btree-index-dual-write}

Use a YDB version that supports V2 on every node that can host the affected tablets. To try the V2 read path with a V1 fallback, use this configuration fragment on a test cluster:

```yaml
feature_flags:
  enable_local_dbbtree_index: true
  enable_local_dbbtree_index_v2: true
```

[Check the effective configuration](feature_flags.md#check-availability) for the nodes that run the affected tablets.

Changing the flags leaves the on-disk format of existing SSTs unchanged. During [compaction](../../concepts/glossary.md#compaction), LocalDB merges data from the selected SSTs into new SSTs and builds their indexes according to the current flag settings.

When LocalDB loads an SST, it selects an index for reads based on which indexes the SST contains:

- If the SST contains both indexes, LocalDB selects V2 when `enable_local_dbbtree_index_v2` is enabled and V1 when it is disabled.
- If the SST contains only one index, LocalDB uses that index regardless of the `enable_local_dbbtree_index_v2` setting.

## Rollback {#localdb-btree-index-rollback}

To return to the V1 read path for SSTs written with both indexes, set `enable_local_dbbtree_index_v2` to `false` and `enable_local_dbbtree_index` to `true`. LocalDB selects V1 when it next loads those SSTs, including after a tablet restart.

A V1-only YDB binary can read SSTs with V1 indexes, including dual-written SSTs.

If any V2-only SSTs remain, keep running a YDB version that supports V2. With the settings above, LocalDB reads those SSTs through V2 and writes new SSTs with V1 indexes during compaction. You can roll back to a version without V2 support only after all V2-only SSTs are gone.
