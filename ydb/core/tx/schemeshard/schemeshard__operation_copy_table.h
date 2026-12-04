#pragma once

#include "schemeshard__pipe_messages.h"

#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/message_seqno.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/subdomains.pb.h>

#include <util/generic/vector.h>
#include <util/generic/ptr.h>

#include <functional>

// SchemeShard-independent building blocks for the CopyTable ConfigureParts phase:
// they take every input explicitly, so they run without a live tablet/actor
// (see the benchmark and the equivalence ut).
namespace NKikimr::NSchemeShard::NCopyTable {

// A staged datashard proposal plus its pipe routing (destination tablet and
// shard): wire fragments composing one TEvProposeTransaction, with the
// pass-invariant parts shared by refcount.
struct TShardProposal {
    TTabletId TabletId;
    TShardIdx ShardIdx;
    TPipeMessageFragments Fragments;
};

// Plain-data inputs for the ConfigureParts proposal builders, extracted from the
// SchemeShard so building needs no live tablet/actor/txc. Reference members must
// outlive the BuildConfigurePartsProposals call.
struct TShardProposalInputs {
    const TTableInfo& SrcTable;
    TTableInfo& DstTable;  // non-const: FillTableDescription fills the description cache
    std::function<TTabletId(TShardIdx)> ShardToTablet;

    TPathId SourcePathId;
    TPathId TargetPathId;
    TPathId CdcPathId;

    ui64 DstSubDomainPathId = 0;
    const NKikimrSubDomains::TProcessingParams& DstProcessingParams;

    ui64 SelfTabletId = 0;
    TActorId SelfId;
    TMessageSeqNo SeqNo;
    ui64 DstSchemaVersion = 0;
    TTxId TxId;

    TString DstPath;
    TString DstName;
    // Pre-resolved child index/cdc/sequence descriptions to merge into the dst
    // CreateTable (empty when the table has no children).
    const NKikimrSchemeOp::TTableDescription& DstChildrenTemplate;

    bool UseIncrementalBackup = false;
    const TVector<TPathId>& StreamsToDrop;
    ui64 CoordVersion = 0;
    const NKikimrTxDataShard::TCreateCdcStreamNotice& CreateCdcNotice;
};

void ApplyPartitionConfigStoragePatch(
    NKikimrSchemeOp::TPartitionConfig& config,
    const NKikimrSchemeOp::TPartitionConfig& patch
);

void FillTableDescription(
    TTableInfo& tableInfo, ui32 partitionIdx, ui64 schemaVersion,
    const TString& path, const TString& name, TPathId pathId,
    NKikimrSchemeOp::TTableDescription* tableDescr
);

// The TxBody field header (tag 3, wire type LEN) plus the body size: the wire
// fragments that follow are the TxBody payload. Composed by hand because a
// proto serializer cannot emit a length-delimited header without its payload.
TRcBuf MakeTxBodyOpener(ui64 bodySize);

TVector<TShardProposal> BuildConfigurePartsProposals(const TShardProposalInputs& in);

} // namespace NKikimr::NSchemeShard::NCopyTable
