#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <ydb/library/actors/core/actorid.h>
#include <ydb/core/base/tablet_types.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/message_seqno.h>
#include <ydb/library/table_digest/aggregate.h>

#include "schemeshard_identificators.h"  // for TStepId, TTxId, TShardIdx
#include "schemeshard_path_db_ref.h"  // for TPathDbRef
#include "schemeshard_subop_types.h"  // for ETxType
#include "schemeshard_subop_state_types.h"  // for ETxState


namespace NKikimrSchemeOp {
    enum EPathState : int;
    class TBuildIndexOutcome;
}

namespace NKikimrScheme {
    class TExportDropPlan;
}

namespace NKikimrTxDataShard {
    class TSplitMergeDescription;
}

namespace NKikimr::NSchemeShard {

// Describes in-progress operation
struct TTxState {
    struct TShardOperation {
        TShardIdx Idx;                   // shard's internal index
        TTabletTypes::EType TabletType;
        ETxState Operation;         // (first) TxState, that affects on shard

        TString RangeEnd;            // For datashard split

        TShardOperation(TShardIdx idx, TTabletTypes::EType type, ETxState op)
            : Idx(idx), TabletType(type), Operation(op)
        {}
    };

    struct TShardStatus {
        bool Success = false;
        TString Error;
        ui64 BytesProcessed = 0;
        ui64 RowsProcessed = 0;
        TString DataDigest;

        TShardStatus() = default;

        explicit TShardStatus(
                bool success,
                TString error,
                ui64 bytes,
                ui64 rows,
                TString dataDigest = {})
            : Success(success)
            , Error(std::move(error))
            , BytesProcessed(bytes)
            , RowsProcessed(rows)
            , DataDigest(std::move(dataDigest))
        {
        }

        explicit TShardStatus(const TString& error)
            : TShardStatus(false, error, 0, 0)
        {
        }

        NYql::NDigest::TState GetValidatedDataDigest(
            TStringBuf algorithm,
            bool validateRowCount) const;
    };

    using ETxType = NKikimr::NSchemeShard::ETxType;
    using enum ETxType;
    using ETxState = NKikimr::NSchemeShard::ETxState;
    using enum ETxState;

    static TString TypeName(ETxType t) {
        return NKikimr::NSchemeShard::TxTypeName(t);
    }
    static TString StateName(ETxState t) {
        return NKikimr::NSchemeShard::TxStateName(t);
    }

    // persist - TxInFlight:
    ETxType TxType = TxInvalid;
    TPathId TargetPathId = InvalidPathId;           // path (dir or table) being modified
    TPathId SourcePathId = InvalidPathId;           // path (dir or table) being modified
    ETxState State = Invalid;
    TStepId MinStep = InvalidStepId;
    TStepId PlanStep = InvalidStepId;

    // TxCopy or TxRotateCdcStreamAtTable: Stores path for cdc stream to create in case of ContinuousBackup;
    // uses ExtraData through proto
    TPathId CdcPathId = InvalidPathId;
    TMaybe<NKikimrSchemeOp::EPathState> TargetPathTargetState;
    // Persisted in TxInFlightV2::ExtraBytes for DROP replay.
    NKikimrReplication::ESourceCleanupPolicy ReplicationSourceCleanup = NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP;

    // A grouped export DROP is a single operation in SchemeShard. Each group
    // of DataShards uses its own globally unique id for prepare / plan / ack.
    std::shared_ptr<NKikimrScheme::TExportDropPlan> ExportDropPlan;
    void SortExportDropShards();
    TTxId ExportDropTxId(TShardIdx shard) const;

    // persist - TxShards:
    TVector<TShardOperation> Shards; // shards + operations on them
    bool NeedUpdateObject = false;
    bool NeedSyncHive = false;
    // not persist:
    // DbRefCount references on TargetPathId/SourcePathId. Holding the handle
    // is holding the reference: acquired via AcquirePathRefs by both
    // TSchemeShard::CreateTx and TTxInit restore, released automatically when
    // the tx state is erased from TxInFlight, wherever that happens.
    TPathDbRef TargetPathRef;
    TPathDbRef SourcePathRef;
    THashSet<TShardIdx> ShardsInProgress; // indexes of datashards or pqs that operation waits for
    THashMap<TShardIdx, std::pair<TActorId, ui32>> SchemeChangeNotificationReceived;
    bool ReadyForNotifications = false;
    std::shared_ptr<NKikimrTxDataShard::TSplitMergeDescription> SplitDescription;
    // Split/merge ops only: whether this op deepens the by-load split lineage
    // (propagates LoadSplitLineageDepth at op completion). Set once at Propose from
    // the request; persisted in TxInFlightV2 so it survives schemeshard restarts.
    bool LoadSplitLineage = false;
    bool TxShardsListFinalized = false;
    TTxId BuildIndexId;
    std::shared_ptr<NKikimrSchemeOp::TBuildIndexOutcome> BuildIndexOutcome;
    // fields below used for backup/restore
    bool Cancel = false;
    THashMap<TShardIdx, TShardStatus> ShardStatuses;
    ui64 DataTotalSize = 0;

    TMessageSeqNo SchemeOpSeqNo;       // For SS -> DS propose events

    TInstant StartTime = TInstant::Zero();

    TTxState()
        : StartTime(::Now())
    {}

    TTxState(ETxType txType, TPathId targetPath, TPathId sourcePath = InvalidPathId)
        : TxType(txType)
        , TargetPathId(targetPath)
        , SourcePathId(sourcePath)
        , State(Waiting)
        , StartTime(::Now())
    {}

    void AcquirePathRefs(TSchemeShard* ss) {
        Y_ABORT_UNLESS(!TargetPathRef && !SourcePathRef);
        TargetPathRef.Reset(ss, TargetPathId, "transaction target path");
        if (SourcePathId) {
            SourcePathRef.Reset(ss, SourcePathId, "transaction source path");
        }
    }

    void DisarmPathRefs() {
        TargetPathRef.DetachWithoutRelease();
        SourcePathRef.DetachWithoutRelease();
    }

    void AcceptPendingSchemeNotification() {
        ReadyForNotifications = true;
        for (const auto& shard : SchemeChangeNotificationReceived) {
            ShardsInProgress.erase(shard.first);
        }
    }

    void ClearShardsInProgress() {
        ShardsInProgress.clear();
    }

    void UpdateShardsInProgress(ETxState operation = Invalid) {
        for (auto shard : Shards) {
            if (!operation || operation == shard.Operation) {
                ShardsInProgress.insert(shard.Idx);
            }
        }
    }

    bool IsItActuallyMerge() const;

    bool IsCreate() const {
        return NKikimr::NSchemeShard::IsCreate(TxType);
    }

    bool IsDrop() const {
        return NKikimr::NSchemeShard::IsDrop(TxType);
    }

    bool CanDeleteParts() const {
        return NKikimr::NSchemeShard::CanDeleteParts(TxType);
    }
};

// Non-copyable via the TPathDbRef members: assigning over a live tx state drops its refs.
static_assert(!std::is_copy_assignable_v<TTxState>);
static_assert(std::is_move_assignable_v<TTxState>);

}  // namespace NKikimr::NSchemeShard
