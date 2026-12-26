# LocalDB B-tree indexes

{% if feature_flags.enable_local_db_btree_index_v2 %}

[LocalDB](../../concepts/glossary.md#local-database) stores data and indexes in the pages of [sorted string tables (SSTs)](../../concepts/glossary.md#sst). In V1, the index stores page IDs. LocalDB uses these IDs to look up each page’s offset and size in memory. In V2, the index stores the offset and size of each child page directly. The SST metadata records the V2 root page’s location.

V2-only SSTs use less memory for page metadata because the index already stores page offsets and sizes.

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

[Check the effective configuration](feature_flags.md#check-availability) for the nodes that run the affected tablets. Existing SSTs keep their on-disk format until rewritten. When LocalDB loads an SST containing both indexes, it selects V2 while the V2 flag is enabled and selects V1 while the flag is disabled.

## Rollback {#localdb-btree-index-rollback}

To return to the V1 read path for SSTs written with both indexes, set `enable_local_dbbtree_index_v2` to `false` and `enable_local_dbbtree_index` to `true`. LocalDB selects V1 when it next loads those SSTs, including after a tablet restart.

A V1-only YDB binary can read SSTs with V1 indexes, including dual-written SSTs.

A rollback to a binary without V2 support is blocked as long as any V2-only SSTs remain. The current binary continues to read those SSTs through V2 after the flag is disabled. Before downgrading, use the settings above to rewrite all V2-only SSTs with V1 indexes while still running a V2-capable binary.

{% endif %}
