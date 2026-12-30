#pragma once

#include "schemeshard__operation_part.h"
#include "schemeshard__pipe_messages.h"
#include "schemeshard_tx_infly.h"

#include <optional>
#include <util/generic/set.h>

namespace NKikimr::NSchemeShard {

struct TOperation: TSimpleRefCount<TOperation> {
    using TPtr = TIntrusivePtr<TOperation>;

    const TTxId TxId;
    ui32 PreparedParts = 0;
    TVector<ISubOperation::TPtr> Parts;

    // EnableMergedCreatePartsStep captured at the propose commit: the
    // operation keeps the policy it was proposed under for its whole lifetime,
    // so a live feature-flag flip cannot change the behavior of an in-flight
    // operation. Re-captured from the live flag on schemeshard restart.
    bool MergedCreatePartsStep = false;

    // Set when the merged CreateParts gate opens: the last Hive create
    // reply in the operation is processed and the parked siblings are
    // activated just once. After the gate opens no part can park again,
    // and siblings that reached ConfigureParts must not be re-run by a
    // later part's transition (fresh proposals, new seqNo round).
    // In-memory like DoneParts: a restart re-derives the gate from the
    // persisted shards, and the re-driven first opener wakes again.
    bool CreatePartsGateOpened = false;

    THashSet<TActorId> Subscribers;
    THashSet<TTxId> DependentOperations;
    THashSet<TTxId> WaitOperations;

    struct TPreSerializedMessage {
        ui32 Type = 0;
        TIntrusivePtr<TEventSerializedData> Data; // set once materialized
        std::optional<TPipeMessageFragments> Deferred; // set until materialized
        TOperationId OpId;

        TPreSerializedMessage() = default;

        TPreSerializedMessage(ui32 type, TIntrusivePtr<TEventSerializedData> data, TOperationId opId)
            : Type(type)
            , Data(std::move(data))
            , OpId(opId)
        { }

        TPreSerializedMessage(ui32 type, TPipeMessageFragments&& fragments, TOperationId opId)
            : Type(type)
            , Deferred(std::move(fragments))
            , OpId(opId)
        { }

        bool IsMaterialized() const {
            return static_cast<bool>(Data);
        }

        // implemented in schemeshard__pipe_messages.cpp: composes the wire form
        // from the deferred fragments on first use and drops them afterwards;
        // returns by value on purpose — a reference would be a reference into
        // this message and could dangle if the message is moved afterwards
        TIntrusivePtr<TEventSerializedData> Materialize();
    };

    THashMap<TTabletId, TMap<TPipeMessageId, TPreSerializedMessage>> PipeBindedMessages; // std::pair<ui64, ui64> it's a cookie

    THashMap<TTabletId, TSubTxId> RelationsByTabletId;
    THashMap<TShardIdx, TSubTxId> RelationsByShardIdx;

    using TProposeRec = std::tuple<TSubTxId, TPathId, TStepId>;
    TDeque<TProposeRec> Proposes;

    using TProposeShards = std::tuple<TSubTxId, TTabletId>;
    TDeque<TProposeShards> ShardsProposes;

    using TPublishPath = std::pair<TPathId, ui64>;
    using TPublicationPaths = TMap<TPublishPath, TPathDbRef>;
    TPublicationPaths Publications;

    TSet<TSubTxId> ReadyToProposeParts;
    THashSet<TSubTxId> ReadyToNotifyParts;
    THashSet<TSubTxId> DoneParts;
    THashMap<TPathId, NKikimrSchemeOp::EPathState> ReleasePathAtDone;

    THashMap<TShardIdx, THashSet<TSubTxId>> WaitingShardCreatedByShard;
    THashMap<TSubTxId, THashSet<TShardIdx>> WaitingShardCreatedByPart;

    TMap<TSubTxId, TSet<TPublishPath>> WaitingPublicationsByPart;
    TMap<TPublishPath, TSet<TSubTxId>> WaitingPublicationsByPath;

    TMap<TString, TSet<TSubTxId>> Barriers;

    struct TConsumeQuotaResult {
        NKikimrScheme::EStatus Status = NKikimrScheme::StatusSuccess;
        TString Reason;
    };

    struct TSplitTransactionsResult {
        NKikimrScheme::EStatus Status = NKikimrScheme::StatusSuccess;
        TString Reason;
        TVector<TTxTransaction> Transactions;
        std::optional<TTxTransaction> Transaction;
    };

    TOperation(TTxId txId)
        : TxId(txId)
    {}
    ~TOperation() = default;

    TTxId GetTxId() const { return TxId; }

    static TConsumeQuotaResult ConsumeQuota(const TTxTransaction& tx, TOperationContext& context);
    static TSplitTransactionsResult SplitIntoTransactions(const TTxTransaction& tx, const TOperationContext& context);

    ISubOperation::TPtr RestorePart(TTxState::ETxType opType, TTxState::ETxState opState, TOperationContext& context) const;
    TVector<ISubOperation::TPtr> ConstructParts(const TTxTransaction& tx, TOperationContext& context) const;
    void AddPart(ISubOperation::TPtr part);

    bool AddPublishingPath(TSchemeShard* ss, TPathId pathId, ui64 version);
    bool IsPublished() const;

    void ReadyToNotifyPart(TSubTxId partId);
    bool IsReadyToNotify(const TActorContext& ctx) const;
    bool IsReadyToNotify() const;
    void AddNotifySubscriber(const TActorId& actorId);
    void DoNotify(TSchemeShard* ss, TSideEffects& sideEffects, const TActorContext& ctx);

    bool IsReadyToDone(const TActorContext& ctx) const;

    // True while some non-done part of the operation is in TTxState::CreateParts
    // or TTxState::Waiting (the pre-CreateParts park some create ops start in,
    // e.g. TCreatePQ) and still has a tablet not yet mapped by Hive (create or
    // adopt reply pending). Computed from persisted state only, so it survives
    // restarts.
    // Used by the EnableMergedCreatePartsStep gate.
    //
    // Limitation: shards marked CreateParts while already mapped (tablet
    // re-creation flows: ALTER TABLE follower/binding changes, ALTER PQ GROUP,
    // ALTER SOLOMON VOLUME) are treated as processed by this predicate. Such
    // parts are still drained by their own ShardsInProgress before they may
    // leave CreateParts, so this is never worse than the legacy behavior.
    bool HasPendingShardCreation(TSchemeShard* ss) const;

    // propose operation to coordinator
    bool IsReadyToPropose(const TActorContext& ctx) const;
    bool IsReadyToPropose() const;
    void ProposePart(TSubTxId partId, TPathId pathId, TStepId minStep);
    void ProposePart(TSubTxId partId, TTabletId tableId);
    void DoPropose(TSchemeShard* ss, TSideEffects& sideEffects, const TActorContext& ctx) const;

    // route incoming messages to suboperations (parts)
    void RegisterRelationByTabletId(TSubTxId partId, TTabletId tablet, const TActorContext& ctx);
    void RegisterRelationByShardIdx(TSubTxId partId, TShardIdx shardIdx, const TActorContext& ctx);
    TSubTxId FindRelatedPartByTabletId(TTabletId tablet, const TActorContext& ctx) const;
    TSubTxId FindRelatedPartByShardIdx(TShardIdx shardIdx, const TActorContext& ctx) const;

    void WaitShardCreated(TShardIdx shardIdx, TSubTxId partId);
    TVector<TSubTxId> ActivateShardCreated(TShardIdx shardIdx);

    void RegisterWaitPublication(TSubTxId partId, TPathId pathId, ui64 pathVersion);
    TSet<TOperationId> ActivatePartsWaitPublication(TPathId pathId, ui64 pathVersion);
    ui64 CountWaitPublication(TOperationId opId) const;

    void RegisterBarrier(TSubTxId partId, const TString& name) {
        Barriers[name].insert(partId);
        Y_ABORT_UNLESS(Barriers.size() == 1);
    }

    bool HasBarrier() const {
        Y_ABORT_UNLESS(Barriers.size() <= 1);
        return Barriers.size() == 1;
    }

    bool IsDoneBarrier() const {
        Y_ABORT_UNLESS(Barriers.size() <= 1);

        for (const auto& [_, subTxIds] : Barriers) {
            for (const auto blocked : subTxIds) {
                Y_VERIFY_S(!DoneParts.contains(blocked), "part is blocked and done: " << blocked);
            }
            return subTxIds.size() + DoneParts.size() == Parts.size();
        }

        return false;
    }

    void DropBarrier(const TString& name) {
        Y_ABORT_UNLESS(IsDoneBarrier());
        Y_ABORT_UNLESS(Barriers.begin()->first == name);
        Barriers.erase(name);
    }

    void ForceClearBarriers() {
        Barriers.clear();
    }

    TOperationId NextPartId() const {
        return TOperationId(TxId, TSubTxId(PreparedParts));
    }
};

inline TOperationId NextPartId(const TOperationId& opId, const TVector<ISubOperation::TPtr>& parts) {
    return TOperationId(opId.GetTxId(), opId.GetSubTxId() + parts.size());
}

}
