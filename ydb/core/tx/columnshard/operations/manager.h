#pragma once
#include "write.h"

#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/portions/meta.h>
#include <ydb/core/tx/columnshard/transactions/locks/abstract.h>
#include <ydb/core/tx/locks/sys_tables.h>

namespace NKikimr::NOlap::NTxInteractions {
class TManager;
class TTxEventContainer;
class TInteractionsContext;
class ITxEventWriter;
}   // namespace NKikimr::NOlap::NTxInteractions

namespace NKikimr::NColumnShard {

class TColumnShard;
class TLockFeatures;

class TLockSharingInfo: TMoveOnly {
private:
    enum class LockState {
        Created,
        TxIdAssigned,
        Deleted,
        Aborted
    };

    const ui64 LockId;
    const ui64 Generation;
    std::atomic<bool> Broken = false;
    std::atomic<bool> Writes = false;
    friend class TLockFeatures;

public:
    ui64 GetLockId() const {
        return LockId;
    }

    ui64 GetGeneration() const {
        return Generation;
    }

    TLockSharingInfo(const ui64 lockId, const ui64 generation)
        : LockId(lockId)
        , Generation(generation)
    {
    }

    bool HasWrites() const {
        return Writes;
    }

    bool IsBroken() const {
        return Broken;
    }

    void SetBroken() {
        Broken = true;
    }

    ui64 GetInternalGenerationCounter() const {
        return IsBroken() ? TSysTables::TLocksTable::TLock::ESetErrors::ErrorBroken : 0;
    }
};

class TLockFeatures: TMoveOnly {
private:
    YDB_READONLY_DEF(std::vector<TWriteOperation::TPtr>, WriteOperations);
    YDB_READONLY_DEF(std::vector<NOlap::NTxInteractions::TTxEventContainer>, Events);
    std::shared_ptr<TLockSharingInfo> SharingInfo;

    YDB_READONLY_DEF(THashSet<ui64>, BreakOnCommit);
    YDB_READONLY_DEF(THashSet<ui64>, NotifyOnCommit);
    YDB_READONLY_DEF(THashSet<ui64>, Committed);

    ui64 OperationsInProgress = 0;

    bool Subscribed = false;
    bool needsAborting = false;
    bool Aborting = false;
    bool Aborted = false;
    ui64 TxId = 0;

    void SetTxId(const ui64 txId);

public:
    ui64 GetLockId() const {
        return SharingInfo->GetLockId();
    }

    ui64 GetGeneration() const {
        return SharingInfo->GetGeneration();
    }

    const std::shared_ptr<TLockSharingInfo>& GetSharingInfo() const {
        return SharingInfo;
    }

    ui64 GetInternalGenerationCounter() const {
        return SharingInfo->GetInternalGenerationCounter();
    }

    void AddWriteOperation(const TWriteOperation::TPtr op) {
        WriteOperations.push_back(op);
        SharingInfo->Writes = true;
        ++OperationsInProgress;
    }

    void OnWriteOperationFinished() {
        AFL_VERIFY(OperationsInProgress > 0)("operations_in_progress", OperationsInProgress);
        --OperationsInProgress;
    }

    void AddTxEvent(NOlap::NTxInteractions::TTxEventContainer&& container) {
        Events.emplace_back(std::move(container));
    }

    void SetBroken() {
        SharingInfo->SetBroken();
    }

    bool IsBroken() const {
        return SharingInfo->IsBroken();
    }

    void SetSubscribed() {
        Subscribed = true;
    }

    bool IsSubscribed() const {
        return Subscribed;
    }

    void SetNeedsAborting() {
        needsAborting = true;
    }

    bool NeedsAborting() const {
        return needsAborting;
    }

    bool ReadyForAborting() const {
        return NeedsAborting() && !IsAborting() && OperationsInProgress == 0;
    }

    void SetAborting() {
        AFL_VERIFY(ReadyForAborting())("lock_id", GetLockId())("needs_aborting", NeedsAborting())(
            "operations_in_progress", OperationsInProgress)("aborting", Aborting);
        Aborting = true;
    }

    bool IsAborting() const {
        return Aborting;
    }

    void SetAborted(const ui64 txId) {
        AFL_VERIFY(IsAborting() && !Aborted && TxId == txId)("arg_tx_id", txId)("assigned_tx_id", TxId)("lock_id", GetLockId())("aborting",
                                               IsAborting())("aborted", Aborted);
        Aborted = true;
    }

    bool IsAborted() const {
        return Aborted;
    }

    bool TryProposeTransaction(const ui64 txId);
    bool IsTxIdAssigned() const;
    ui64 GetTxId() const;

    bool IsCommitted(const ui64 lockId) const {
        return Committed.contains(lockId);
    }

    /*
    Let the given `TLockFeatures` know that the transaction with `lockId` has committed
    */
    void NotifyAboutCommit(const ui64 lockId) {
        Committed.emplace(lockId);
    }

    void AddBreakOnCommit(const THashSet<ui64>& lockIds) {
        BreakOnCommit.insert(lockIds.begin(), lockIds.end());
    }

    void AddNotifyOnCommit(const THashSet<ui64>& lockIds) {
        NotifyOnCommit.insert(lockIds.begin(), lockIds.end());
    }

    void RemoveInteractions(NOlap::NTxInteractions::TInteractionsContext& context) const {
        for (auto&& i : Events) {
            i.RemoveFromInteraction(context);
        }
    }

    TLockFeatures(const ui64 lockId, const ui64 gen) {
        SharingInfo = std::make_shared<TLockSharingInfo>(lockId, gen);
    }
};

class TOperationsManager {
    NOlap::NTxInteractions::TInteractionsContext InteractionsContext;

    THashMap<ui64, ui64> Tx2Lock;
    THashMap<TInsertWriteId, TOperationWriteId> InsertWriteIdToOpWriteId;
    THashMap<ui64, TLockFeatures> LockFeatures;
    THashMap<TOperationWriteId, TWriteOperation::TPtr> Operations;
    TOperationWriteId LastWriteId = TOperationWriteId(0);
    ui64 LastNoTxLockId = ui64{ 1 } << 47;

public:
    void StopWriting(const TString& errorMessage) {
        for (auto&& i : Operations) {
            i.second->StopWriting(errorMessage);
        }
    }

    TWriteOperation::TPtr GetOperationByInsertWriteIdVerified(const TInsertWriteId insertWriteId) const {
        auto it = InsertWriteIdToOpWriteId.find(insertWriteId);
        AFL_VERIFY(it != InsertWriteIdToOpWriteId.end())("write_id", insertWriteId);
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "ask_by_insert_id"},
            {"writeId", insertWriteId},
            {"operationId", it->second});
        return GetOperationVerified(it->second);
    }

<<<<<<< HEAD
    void LinkInsertWriteIdToOperationWriteId(const std::vector<TInsertWriteId>& insertions, const TOperationWriteId operationId) {
        const auto op = GetOperationVerified(operationId);
        AFL_VERIFY(op->GetInsertWriteIds() == insertions)("operation_data", JoinSeq(", ", op->GetInsertWriteIds()))(
            "expected", JoinSeq(", ", insertions));
        for (auto&& i : insertions) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
                {"event", "add_write_id_to_operation_id"},
                {"writeId", i},
                {"operationId", operationId});
            InsertWriteIdToOpWriteId.emplace(i, operationId);
        }
    }

=======
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    bool Load(NTabletFlatExecutor::TTransactionContext& txc);
    std::vector<NOlap::TPortionAddress> GetUncommittedPortionAddresses() const;

    std::vector<ui64> GetLockIdsOfNotProposedTransactions() const;
    bool HasWriteOperations(const TInternalPathId pathId) const;

    void AddEventForLock(ui64 lockId, const std::shared_ptr<NOlap::NTxInteractions::ITxEventWriter>& writer);
    void SetOperationFinished(const TOperationWriteId writeId);

    TWriteOperation::TPtr GetOperationVerified(const TOperationWriteId writeId) const {
        auto result = GetOperationOptional(writeId);
        AFL_VERIFY(!!result)("op_id", writeId);
        return result;
    }

    TWriteOperation::TPtr GetOperationOptional(const TOperationWriteId writeId) const {
        auto it = Operations.find(writeId);
        if (it == Operations.end()) {
            return nullptr;
        }
        return it->second;
    }

    void CommitTransactionOnExecute(
        TColumnShard& owner, ui64 txId, ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc, const NOlap::TSnapshot& snapshot);
    void CommitTransactionOnComplete(TColumnShard& owner, const ui64 txId, const ui64 lockId);
    void LinkTransactionOnExecute(TLockFeatures& lock, NTabletFlatExecutor::TTransactionContext& txc);
    void LinkTransactionOnComplete(const ui64 lockId, const ui64 txId);
    void AbortTransactionOnExecute(TColumnShard& owner, ui64 txId, ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc);
    // The caller must have already transitioned the lock to Aborting.
    void DoAbortTransactionOnExecute(TColumnShard& owner, const ui64 txId, const ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc);
    void AbortTransactionOnComplete(TColumnShard& owner, const ui64 txId, const ui64 lockId);

    void BreakConflictingTxs(const TLockFeatures& lock);
    void BreakConflictingTxs(const ui64 lockId);

    void BreakUnplannedLocksForTable(TColumnShard& owner, const TSchemeShardLocalPathId pathId);

    std::optional<ui64> GetLockForTx(const ui64 txId) const;

    std::optional<ui64> GetLockForTxOptional(const ui64 txId) const {
        return GetLockForTx(txId);
    }

    TLockFeatures* GetLockFeaturesForTxOptional(const ui64 txId) {
        auto lockId = GetLockForTxOptional(txId);
        if (!lockId) {
            return nullptr;
        }
        return &GetLockVerified(*lockId);
    }

    TLockFeatures& GetLockFeaturesForTxVerified(const ui64 txId) {
        auto lockId = GetLockForTxOptional(txId);
        AFL_VERIFY(lockId)("tx_id", txId);
        return GetLockVerified(*lockId);
    }

    ui64 GetLockForTxVerified(const ui64 txId) const {
        auto result = GetLockForTxOptional(txId);
        AFL_VERIFY(result)("tx_id", txId);
        return *result;
    }

    TWriteOperation::TPtr CreateWriteOperation(const TUnifiedPathId& pathId, const ui64 lockId, const ui64 cookie,
        const std::optional<ui32> granuleShardingVersionId, const NEvWrite::EModificationType mType, const bool isBulk);
    void PrepareAndPersistOperation(NTabletFlatExecutor::TTransactionContext& txc, TWriteOperation& owner,
        const std::vector<TInsertWriteId>& insertWriteIds, const std::vector<ui64>& portionIds);

    ui64 AllocateNoTxLockId();

    TLockFeatures& GetOrCreateLock(const ui64 lockId, const ui64 generationId) {
        return LockFeatures.try_emplace(lockId, lockId, generationId).first->second;
    }

    static TConclusion<EOperationBehaviour> GetBehaviour(const NEvents::TDataEvents::TEvWrite& evWrite);

    TLockFeatures& GetLockVerified(const ui64 lockId) {
        auto result = GetLockOptional(lockId);
        AFL_VERIFY(result)("lock_id", lockId);
        return *result;
    }

    TLockFeatures* GetLockOptional(const ui64 lockId) {
        return LockFeatures.FindPtr(lockId);
    }

    const TLockFeatures* GetLockOptional(const ui64 lockId) const {
        return LockFeatures.FindPtr(lockId);
    }

    bool HasReadLocks(const TInternalPathId pathId) const {
        return InteractionsContext.HasReadIntervals(pathId);
    }

    TOperationsManager();

private:
    TOperationWriteId BuildNextOperationWriteId();
    void RegisterInsertWriteIds(const TWriteOperation& owner);
    void RemoveOperationOnExecute(const TWriteOperation::TPtr& op, NTabletFlatExecutor::TTransactionContext& txc);
    void RemoveOperationOnComplete(const TWriteOperation::TPtr& op);
    void OnTransactionFinishOnExecute(const TVector<TWriteOperation::TPtr>& operations, const TLockFeatures& lock, const ui64 txId,
        NTabletFlatExecutor::TTransactionContext& txc);
    void OnTransactionFinishOnComplete(const TVector<TWriteOperation::TPtr>& operations, const TLockFeatures& lock, const ui64 txId);
};
}   // namespace NKikimr::NColumnShard
