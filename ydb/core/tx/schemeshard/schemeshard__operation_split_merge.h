#pragma once

#include "schemeshard__pipe_messages.h"

#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>

#include <util/generic/array_ref.h>
#include <util/generic/vector.h>

// Proto types appear here only as references; the generated headers come with
// the consumers.
namespace NKikimrSchemeOp {
    class TTableDescription;
}

namespace NKikimrSubDomains {
    class TProcessingParams;
}

namespace NKikimrTxDataShard {
    class TSplitMergeDescription;
}

// Tablet-free staging of the split/merge proposal wire forms, shared by the
// live SchemeShard path, the equivalence ut and the benchmark (the copy-table
// staging in schemeshard__operation_copy_table.h follows the same pattern;
// `TShardProposal` is shared — see schemeshard__pipe_messages.h).
namespace NKikimr::NSchemeShard::NSplitMerge {

// The per-src TEvSplit wire forms of one TTransferData round, one per source
// range. Every event shares the round-invariant part - the operation cookie
// plus all destination ranges, serialized once - and owns only a delta: a
// duplicated SplitDescription field carrying the shard's own source range.
// Protobuf merges duplicated message fields on parse, so the datashard decodes
// the same description shape the old full-copy form carried.
//
// The other sources' ranges are dropped: no src-side consumer reads them (the
// datashard split/restore paths and the change-exchange split read only
// DestinationRanges or the shard's own range), and the old full-copy form
// materialized N x (N+1) TKeyRangeToTablet per merge of N srcs - O(N^2) heap,
// the merge-wave OOM. The authoritative full description is untouched: it
// stays in txState->SplitDescription, persisted to TxInFlightV2.ExtraBytes.
//
// No shard idx is resolved: the bind cookie rides on the tablet id the
// range already carries, and the ack returns the same tablet id - so bind
// and unbind agree even for shards migrated from an older schemeshard,
// whose owner must not be reconstructed. Src proposals leave
// TShardProposal::ShardIdx invalid.
TVector<TShardProposal> BuildSrcTEvSplitProposals(
    ui64 operationCookie,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription
);

// The per-dst TEvInitSplitMergeDestination wire forms of one TConfigureParts
// round, one per destination range. The builder owns the whole wire form: it
// fills the shard-independent CreateTable schema once (one description fill
// against the first destination range) and strips the per-dst fields, then
// stages every event as [round-invariant common][per-dst delta]. The delta
// carries the dst's own destination range plus its per-dst CreateTable fields.
// The partition config is emitted by the delta only: a duplicated message
// field merges on parse instead of being overridden; duplicated scalars are
// overridden by the delta. The datashard decodes the same shape the old
// full-copy form carried.
//
// `descriptionPatch`/`childrenTemplate` are the SS-derived CreateTable
// enrichments (HNSW posting-table identity, rich child descriptions),
// pre-collected by the caller as plain data; null skips them. `tableInfo` is
// non-const: the fill primes the description cache.
//
// `schemeshardTabletId` reconstructs the dst idx: dst shards are always
// created by this schemeshard (the idx feeds the per-shard config fill).
TVector<TShardProposal> BuildDstTEvInitSplitMergeDestinationProposals(
    ui64 operationCookie,
    ui64 schemeshardTabletId,
    ui64 subDomainPathId,
    const NKikimrSubDomains::TProcessingParams& processingParams,
    TTableInfo& tableInfo,
    const NKikimrSchemeOp::TTableDescription* descriptionPatch,
    const NKikimrSchemeOp::TTableDescription* childrenTemplate,
    const TString& path,
    const TString& name,
    TPathId pathId,
    ui64 alterVersion,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription
);

} // namespace NKikimr::NSchemeShard::NSplitMerge
