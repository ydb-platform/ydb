#pragma once

#include "schemeshard_impl.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NKikimr {
namespace NSchemeShard {

// Entries per describe cache chunk (see the PreserializedTable*Chunks members
// on TTableInfo). Settable for tests; ~1000 keeps the per-string overhead
// negligible while a dirty chunk rebuild stays sub-millisecond.
extern ui32 DescribeChunkEntries;

struct TTableDescribeOptions {
    // Whether the described path element reports IsCreateFinished(); controls the
    // KIKIMR-4337 self-clearing of per-table pre-serialization caches
    bool CreateFinished = false;

    bool ReturnBoundaries = false;
    bool ReturnPartitioning = false;
    bool ReturnPartitionStats = false;
    bool ReturnRangeKey = true;
};

// Builds the partitions/boundaries/stats sections of a table describe into
// the result builder, updating the per-table pre-serialization caches on
// TTableInfo. Returns how many stats/metrics elements were served for
// shards without any stats report.
size_t BuildTableDescribe(
    TEvSchemeShard::TEvDescribeSchemeResultBuilder& result,
    TTableInfo& tableInfo,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    const TTableDescribeOptions& opts
);

void FillTablePartitions(
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TTablePartition>* result,
    const TTableInfo& tableInfo,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    bool includeKeys,
    bool allowMissingTabletId
);

// Split chunks[i] (grown past 2K entries by repeated split/merge operations
// concentrated on the same positions) at
// entry boundaries: pieces of DescribeChunkEntries entries each, bytes
// preserved verbatim. Directly unit-testable: the cut positions only shape
// the per-piece Counts, which end-to-end response comparisons cannot see.
void SplitOversizedChunk(TVector<TDescribeChunk>& chunks, size_t idx);
void FillTableBoundaries(
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TSplitBoundary>* result,
    const TTableInfo& tableInfo
);

class TPathDescriber {
    void FillPathDescr(NKikimrSchemeOp::TDirEntry* descr, TPathElement::TPtr pathEl,
        TPathElement::EPathSubType subType = TPathElement::EPathSubType::EPathSubTypeEmpty);
    void FillPathDescr(NKikimrSchemeOp::TDirEntry* descr, const TPath& path);
    void FillChildDescr(NKikimrSchemeOp::TDirEntry* descr, TPathElement::TPtr pathEl);
    TPathElement::EPathSubType CalcPathSubType(const TPath& path);

    void BuildEffectiveACL(NKikimrSchemeOp::TDirEntry* descr, const TPath& pathEl);
    void FillLastExistedPrefixDescr(const TPath& path);

    void DescribeChildren(const TPath& path);
    void DescribeDir(const TPath& path);
    void DescribeTable(const TActorContext& ctx, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeOlapStore(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeColumnTable(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribePersQueueGroup(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeSoleTopicReplication(TPathId topicId);
    void DescribeRtmrVolume(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeTableIndex(const TPath& path);
    void DescribeCdcStream(const TPath& path);
    void DescribeSolomonVolume(TPathId pathId, TPathElement::TPtr pathEl, bool returnChannelsBinding);
    void DescribeUserAttributes(TPathElement::TPtr pathEl);
    void DescribePathVersion(const TPath& path);
    void DescribeDomain(TPathElement::TPtr pathEl);
    void DescribeDomainRoot(TPathElement::TPtr pathEl);
    void DescribeDomainExtra(TPathElement::TPtr pathEl);
    void DescribeRevertedMigrations(TPathElement::TPtr pathEl);

    void DescribeBlockStoreVolume(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeFileStore(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeKesus(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeSequence(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeReplication(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeBlobDepot(const TPath& path);
    void DescribeExternalTable(const TActorContext& ctx, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeExternalDataSource(const TActorContext& ctx, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeView(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeResourcePool(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeBackupCollection(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeSysView(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeSecret(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeStreamingQuery(TPathId pathId, TPathElement::TPtr pathEl);
    void DescribeTestShardSet(TPathId pathId, TPathElement::TPtr pathEl);

public:
    explicit TPathDescriber(TSchemeShard* self, NKikimrSchemeOp::TDescribePath&& params)
        : Self(self)
        , Params(std::move(params))
    {
    }

    const NKikimrSchemeOp::TDescribePath& GetParams() const {
        return Params;
    }

    THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> Describe(const TActorContext& ctx);

private:
    TSchemeShard* Self;
    NKikimrSchemeOp::TDescribePath Params;

    THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> Result;

}; // TPathDescriber

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    TPathId pathId,
    const NKikimrSchemeOp::TDescribeOptions& opts
);

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    TPathId pathId
);

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    const TString& path,
    const NKikimrSchemeOp::TDescribeOptions& opts
);

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    const TString& path
);

} // NSchemeShard
} // NKikimr
