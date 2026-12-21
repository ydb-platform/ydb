#pragma once

#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>

#include <util/generic/string.h>

// The per-shard CreateTable description fill pipeline, shared by the live
// SchemeShard path and tablet-free proposal builders (copy-table staging, the
// equivalence ut and the benchmark). The SchemeShard members are thin
// context-collectors that precompute the SS-dependent enrichments and delegate
// here — keep this pipeline in sync with them, not the other way around.
namespace NKikimr::NSchemeShard {

// Projects the tier-model `tiers` entries of a partition config into
// datashard-visible column families (tier names belong to SchemeShard's
// namespace) and clears the tier list.
void ProjectTierFamilies(NKikimrSchemeOp::TPartitionConfig& config);

// Rewrites column family rooms per the per-shard patch; storage rooms are
// replaced wholesale.
void ApplyPartitionConfigStoragePatch(
    NKikimrSchemeOp::TPartitionConfig& config,
    const NKikimrSchemeOp::TPartitionConfig& patch
);

// Fills a standalone partition config from the table's description cache:
// CopyFrom + ProjectTierFamilies + per-shard patch. Used by the staged
// proposal delta, which ships the config separately from the description.
void FillPartitionConfigFromCache(
    NKikimrSchemeOp::TPartitionConfig* config,
    const TTableInfo& tableInfo,
    TShardIdx shardIdx
);

// Optional SS-derived enrichments; nullptr = skip.
struct TFillDescriptionParams {
    TTableInfo& TableInfo;             // description cache, PerShardPartitionConfig, backup/restore/replication flags

    TShardIdx ShardIdx;                // selects the per-shard config patch

    TString RangeBegin;
    TString RangeEnd;
    bool RangeBeginInclusive = false;
    bool RangeEndInclusive = false;

    // Destination-specific fields (e.g. the HNSW posting-table identity
    // computed by FillHnswPostingTableDescription against the live context).
    const NKikimrSchemeOp::TTableDescription* DescriptionPatch = nullptr;
    // Child index/cdc/sequence descriptions to merge (the member's rich
    // description section).
    const NKikimrSchemeOp::TTableDescription* ChildrenTemplate = nullptr;

    // Description cache naming.
    TString Path;
    TString Name;
    TPathId PathId;
};

// Fills tableDescr from the table's description cache plus the per-partition
// and destination-specific fields. Does not set the schema version — callers
// do.
void FillTableDescriptionForShardIdx(
    TFillDescriptionParams params,
    NKikimrSchemeOp::TTableDescription* tableDescr
);

// Serializes the <NULL, NULL, ...> key prefix opening the first partition's
// range.
TString SerializeNullKey(size_t keyColumnCount);

}
