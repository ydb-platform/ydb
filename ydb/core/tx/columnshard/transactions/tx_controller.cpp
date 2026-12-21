#include "tx_controller.h"

#include "transactions/tx_finish_async.h"

#include <ydb/core/tx/columnshard/blobs_action/transaction/tx_blobs_written.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_TX

namespace NKikimr::NColumnShard {

TTxController::TTxController(TColumnShard& owner)
    : Owner(owner)
    , SnapshotOrdering(owner.GetSnapshotOrdering())
    , Counters(owner.Counters.GetCSCounters().TxProgress)
{
}

TTxController::~TTxController() = default;

bool TTxController::HaveOutdatedTxs() const {
    if (DeadlineQueue.empty()) {
        return false;
    }
    ui64 step = SnapshotOrdering.GetMaxObservedStep();
    auto it = DeadlineQueue.begin();
    // Return true if the first transaction has no chance to be planned
    return it->Step <= step;
}

ui64 TTxController::GetMemoryUsage() const {
    return (Operators.size() + CompletingOperators.size()) * (sizeof(TTxController::ITransactionOperator) + 24) +
           (PlanQueue.size() + RunningPlannedTxs.size()) * sizeof(NOlap::TSnapshot) +
           RunningNoTxWrites.size() * sizeof(decltype(RunningNoTxWrites)::value_type) +
           NoTxQueue.size() * sizeof(decltype(NoTxQueue)::value_type) + DeadlineQueue.size() * sizeof(TPlanQueueItem);
}

std::optional<NOlap::TSnapshot> TTxController::GetFirstPendingSnapshot() const {
    const auto planned = GetFirstPlannedSnapshot();
    const auto noTx = GetFirstPendingNoTxSnapshot();
    if (!planned) {
        return noTx;
    }
    if (!noTx) {
        return planned;
    }
    return std::min(*planned, *noTx);
}

std::optional<NOlap::TSnapshot> TTxController::GetFirstPlannedSnapshot() const {
    if (!RunningPlannedTxs.empty()) {
        return *RunningPlannedTxs.begin();
    }
    if (!PlanQueue.empty()) {
        return *PlanQueue.begin();
    }
    return std::nullopt;
}

std::optional<NOlap::TSnapshot> TTxController::GetFirstPendingNoTxSnapshot() const {
    if (!RunningNoTxWrites.empty()) {
        return RunningNoTxWrites.begin()->first;
    }
    if (!NoTxQueue.empty()) {
        return NoTxQueue.begin()->first;
    }
    return std::nullopt;
}

std::optional<NOlap::TSnapshot> TTxController::GetLastPendingNoTxSnapshot() const {
    if (!NoTxQueue.empty()) {
        return NoTxQueue.rbegin()->first;
    }
    if (!RunningNoTxWrites.empty()) {
        return RunningNoTxWrites.rbegin()->first;
    }
    return std::nullopt;
}

bool TTxController::Load(NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    auto rowset = db.Table<Schema::TxInfo>().GreaterOrEqual(0).Select();
    if (!rowset.IsReady()) {
        return false;
    }

    ui32 countWithDeadline = 0;
    ui32 countOverrideDeadline = 0;
    ui32 countNoDeadline = 0;
    while (!rowset.EndOfSet()) {
        const ui64 txId = rowset.GetValue<Schema::TxInfo::TxId>();
        const NKikimrTxColumnShard::ETransactionKind txKind = rowset.GetValue<Schema::TxInfo::TxKind>();
        ITransactionOperator::TPtr txOperator(ITransactionOperator::TFactory::Construct(txKind, TTxInfo(txKind, txId)));
        AFL_VERIFY(!!txOperator)("kind", txKind);
        const TString txBody = rowset.GetValue<Schema::TxInfo::TxBody>();
        AFL_VERIFY(txOperator->Parse(Owner, txBody, true));

        auto& txInfo = txOperator->MutableTxInfo();
        txInfo.MaxStep = rowset.GetValue<Schema::TxInfo::MaxStep>();
        if (txInfo.MaxStep != Max<ui64>()) {
            txInfo.MinStep = txInfo.MaxStep - MaxCommitTxDelay.MilliSeconds();
            ++countWithDeadline;
        } else if (txOperator->TxWithDeadline()) {
            txInfo.MinStep = SnapshotOrdering.GetMinStepForTxProposal();
            txInfo.MaxStep = txInfo.MinStep + MaxCommitTxDelay.MilliSeconds();
            ++countOverrideDeadline;
        } else {
            txInfo.MinStep = SnapshotOrdering.GetMinStepForTxProposal();
            ++countNoDeadline;
        }
        txInfo.PlanStep = rowset.GetValueOrDefault<Schema::TxInfo::PlanStep>(0);
        YDB_LOG_INFO("",
            {"event", "Load"},
            {"txId", txInfo.TxId},
            {"planStep", txInfo.PlanStep});
        txInfo.Source = rowset.GetValue<Schema::TxInfo::Source>();
        txInfo.Cookie = rowset.GetValue<Schema::TxInfo::Cookie>();
        txInfo.DeserializeSeqNoFromString(rowset.GetValue<Schema::TxInfo::SeqNo>());

        if (txInfo.PlanStep != 0) {
            QueuePlannedTx({ txInfo.PlanStep, txInfo.TxId });
        } else if (txInfo.MaxStep != Max<ui64>()) {
            DeadlineQueue.emplace(txInfo.MaxStep, txInfo.TxId);
        }
        AFL_VERIFY(Operators.emplace(txId, txOperator).second);

        if (!rowset.Next()) {
            return false;
        }
    }
    YDB_LOG_INFO("",
        {"override", countOverrideDeadline},
        {"noDl", countNoDeadline},
        {"dl", countWithDeadline},
        {"operators", Operators.size()},
        {"plan", PlanQueue.size()},
        {"dlQueue", DeadlineQueue.size()});
    return true;
}

std::shared_ptr<TTxController::ITransactionOperator> TTxController::UpdateTxSourceInfo(
    const TFullTxInfo& tx, NTabletFlatExecutor::TTransactionContext& txc) {
    auto op = GetTxOperator(tx.GetTxId(), ETxOperatorStatus::InProgress);
    op->ResetStatusOnUpdate();
    auto& txInfo = op->MutableTxInfo();
    txInfo.Source = tx.Source;
    txInfo.MinStep = tx.MinStep;
    txInfo.MaxStep = tx.MaxStep;
    txInfo.Cookie = tx.Cookie;
    txInfo.SeqNo = tx.SeqNo;

    NIceDb::TNiceDb db(txc.DB);
    Schema::UpdateTxInfoSource(db, txInfo);
    return op;
}

TTxController::TTxInfo TTxController::RegisterTx(const std::shared_ptr<TTxController::ITransactionOperator>& txOperator, const TString& txBody,
    NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    auto& txInfo = txOperator->GetTxInfo();
    AFL_VERIFY(txInfo.MaxStep == Max<ui64>());
    AFL_VERIFY(Operators.emplace(txInfo.TxId, txOperator).second);
    YDB_LOG_INFO("",
        {"event", "RegisterTx"},
        {"txId", txInfo.TxId},
        {"planStep", txInfo.PlanStep});
    Schema::SaveTxInfo(db, txInfo, txBody);
    Counters.OnRegisterTx(txOperator->GetOpType());
    return txInfo;
}

TTxController::TTxInfo TTxController::RegisterTxWithDeadline(const std::shared_ptr<TTxController::ITransactionOperator>& txOperator,
    const TString& txBody, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    auto& txInfo = txOperator->MutableTxInfo();
    txInfo.MinStep = SnapshotOrdering.GetMinStepForTxProposal();
    txInfo.MaxStep = txInfo.MinStep + MaxCommitTxDelay.MilliSeconds();

    AFL_VERIFY(Operators.emplace(txOperator->GetTxId(), txOperator).second);
    YDB_LOG_INFO("",
        {"event", "RegisterTxWithDeadline"},
        {"txId", txInfo.TxId},
        {"planStep", txInfo.PlanStep});
    Schema::SaveTxInfo(db, txInfo, txBody);
    DeadlineQueue.emplace(txInfo.MaxStep, txOperator->GetTxId());
    Counters.OnRegisterTx(txOperator->GetOpType());
    return txInfo;
}

bool TTxController::AbortTx(const TPlanQueueItem planQueueItem) {
    auto opIt = Operators.find(planQueueItem.TxId);
    AFL_VERIFY(opIt != Operators.end())("tx_id", planQueueItem.TxId);
    AFL_VERIFY(!opIt->second->IsPlanned())("tx_id", planQueueItem.TxId)("plan_step", opIt->second->GetTxInfo().PlanStep);
    AFL_VERIFY(DeadlineQueue.erase(planQueueItem))("tx_id", planQueueItem.TxId);
    Owner.CancelTransaction(planQueueItem.TxId);
    YDB_LOG_WARN("",
        {"event", "abort_tx"},
        {"txId", planQueueItem.TxId});
    return true;
}

bool TTxController::ExecuteOnCancel(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc) {
    ITransactionOperator::TPtr op = MoveOperatorToCompleting(txId);
    AFL_VERIFY(!op->IsPlanned())("tx_id", txId)("plan_step", op->GetStep());

    if (op->GetTxInfo().MaxStep != Max<ui64>()) {
        DeadlineQueue.erase(TPlanQueueItem(op->GetTxInfo().MaxStep, txId));
    }
    op->ExecuteOnAbort(Owner, txc);

    Counters.OnAbortTx(op->GetOpType());
    NIceDb::TNiceDb db(txc.DB);
    Schema::EraseTxInfo(db, txId);
    return true;
}

bool TTxController::CompleteOnCancel(const ui64 txId, const TActorContext& ctx) {
    auto opIt = CompletingOperators.find(txId);
    AFL_VERIFY(opIt != CompletingOperators.end())("tx_id", txId);
    AFL_VERIFY(!opIt->second->IsPlanned())("tx_id", txId)("plan_step", opIt->second->GetTxInfo().PlanStep);

    opIt->second->CompleteOnAbort(Owner, ctx);

    YDB_LOG_WARN("",
        {"event", "cancel_tx"},
        {"txId", txId});
    FinishTxOperator(txId);
    return true;
}

void TTxController::QueuePlannedTx(const NOlap::TSnapshot& snapshot) {
    YDB_LOG_ENSURE(!NoTxQueue.contains(snapshot), {"snapshot", snapshot});
    const auto [_, inserted] = PlanQueue.insert(snapshot);
    YDB_LOG_ENSURE(inserted, {"snapshot", snapshot});
}

bool TTxController::MustQueueNoTxWrite(const NOlap::TSnapshot& snapshot, NEvWrite::EModificationType modificationType) const {
    // Letting a DELETE bypass an older write can make a deleted row reappear:
    // 1. An UPSERT of K at (10, 50) waits for a peer vote. DELETE K commits at (10, 51).
    // 2. Compaction sees no committed row for K and decides to discard the DELETE.
    // 3. The UPSERT commits. The newer DELETE still hides K from readers.
    // 4. Compaction publishes its result without the DELETE. Readers see K again.
    if (modificationType == NEvWrite::EModificationType::Delete) {
        return GetFirstPendingSnapshot().has_value();
    }

    // An earlier schema change can still invalidate the write until it completes.
    for (const auto* queue : { &RunningPlannedTxs, &PlanQueue }) {
        for (const auto& planned : *queue) {
            if (planned >= snapshot) {
                break;
            }
            const auto tx = GetTxOperator(planned.GetTxId(), ETxOperatorStatus::Any);
            if (tx->GetTxInfo().TxKind == NKikimrTxColumnShard::TX_KIND_SCHEMA) {
                return true;
            }
        }
    }
    return false;
}

void TTxController::ReserveNoTxSnapshot(const NOlap::TSnapshot& snapshot) {
    YDB_LOG_ENSURE(!PlanQueue.contains(snapshot), {"snapshot", snapshot});
    const auto [_, inserted] = NoTxQueue.emplace(snapshot, nullptr);
    YDB_LOG_ENSURE(inserted, {"snapshot", snapshot});
}

void TTxController::QueueNoTxWrite(const NOlap::TSnapshot& snapshot, std::shared_ptr<TQueuedNoTxWrite> write) {
    auto& slot = NoTxQueue.at(snapshot);
    YDB_LOG_ENSURE(!slot && write, {"snapshot", snapshot});
    slot = std::move(write);
}

void TTxController::StartPlannedTx(const NOlap::TSnapshot& snapshot) {
    YDB_LOG_ENSURE(!PlanQueue.empty() && *PlanQueue.begin() == snapshot, {"snapshot", snapshot});
    const auto result = RunningPlannedTxs.insert(PlanQueue.extract(PlanQueue.begin()));
    YDB_LOG_ENSURE(result.inserted, {"snapshot", snapshot});
}

std::shared_ptr<TQueuedNoTxWrite> TTxController::TryStartNoTxWrite(const NOlap::TSnapshot& snapshot) {
    const auto next = NoTxQueue.begin();
    YDB_LOG_ENSURE(next != NoTxQueue.end(), {"snapshot", snapshot});
    const auto& [nextSnapshot, write] = *next;
    YDB_LOG_ENSURE(nextSnapshot == snapshot, {"expected", snapshot}, {"actual", nextSnapshot});
    if (!write) {
        return nullptr;
    }

    const auto [_, inserted] = RunningNoTxWrites.emplace(snapshot, write->GetEnqueuedAt());
    YDB_LOG_ENSURE(inserted, {"snapshot", snapshot});
    return std::move(NoTxQueue.extract(next).mapped());
}

void TTxController::ProgressOnExecute(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc) {
    ITransactionOperator::TPtr op = MoveOperatorToCompleting(txId);
    NIceDb::TNiceDb db(txc.DB);
    Counters.OnFinishPlannedTx(op->GetOpType());
    YDB_LOG_NOTICE("",
        {"event", "finished_tx"},
        {"txId", txId});
    Schema::EraseTxInfo(db, txId);
}

<<<<<<< HEAD
void TTxController::ProgressOnComplete(const TPlanQueueItem& txItem) {
    OnTxCompleted(txItem.TxId);
    AFL_VERIFY(RunningQueue.erase(txItem))("info", txItem.DebugString());
=======
void TTxController::CompletePlannedTx(const NOlap::TSnapshot& snapshot) {
    FinishTxOperator(snapshot.GetTxId());
    const auto erased = RunningPlannedTxs.erase(snapshot);
    YDB_LOG_ENSURE(erased, {"snapshot", snapshot});
}

void TTxController::CompleteNoTxWrite(const NOlap::TSnapshot& snapshot) {
    const auto erased = RunningNoTxWrites.erase(snapshot);
    YDB_LOG_ENSURE(erased, {"snapshot", snapshot});
}

void TTxController::OnWakeup(TMonotonic now) {
    PingTimeouts(now);
    UpdateNoTxWaitTimes(now);
}

void TTxController::PingTimeouts(TMonotonic now) {
    if (const auto next = GetNextTxToExecute(); next && next->Kind == EQueueEntryKind::PlannedTx) {
        GetTxOperator(next->Snapshot.GetTxId(), ETxOperatorStatus::InProgress)->PingTimeout(Owner, now);
    }
}

void TTxController::UpdateNoTxWaitTimes(TMonotonic now) const {
    const auto& counters = Owner.GetTabletCounters();
    if (!RunningNoTxWrites.empty()) {
        const auto& [_, enqueuedAt] = *RunningNoTxWrites.begin();
        counters.SetCounter(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS, (now - enqueuedAt).MilliSeconds());
    } else if (!NoTxQueue.empty()) {
        const auto& [_, write] = *NoTxQueue.begin();
        if (write) {
            counters.SetCounter(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS, (now - write->GetEnqueuedAt()).MilliSeconds());
        }
    }

    if (!NoTxRepliesByStep.empty()) {
        const auto& [_, batches] = *NoTxRepliesByStep.begin();
        counters.SetCounter(COUNTER_NO_TX_OLDEST_REPLY_WAIT_MS, (now - batches.front().DelayedAt).MilliSeconds());
    }
}

void TTxController::DelayNoTxReplies(ui64 step, TWriteReplies&& replies) {
    replies.DelayedAt = TActivationContext::Monotonic();
    Owner.Counters.GetTabletCounters()->OnNoTxRepliesDelayed(replies.GetCount());
    NoTxRepliesByStep[step].push_back(std::move(replies));
}

void TTxController::SendReadyNoTxReplies(const TActorContext& ctx) {
    if (NoTxRepliesByStep.empty()) {
        return;
    }
    const ui64 observedStep = SnapshotOrdering.GetMaxObservedStep();
    auto it = NoTxRepliesByStep.begin();
    while (it != NoTxRepliesByStep.end()) {
        auto& [step, batches] = *it;
        if (step > observedStep) {
            Owner.MediatorTime.WaitStep(step, ctx);
            return;
        }
        for (auto& replies : batches) {
            Owner.Counters.GetTabletCounters()->OnDelayedNoTxRepliesSent(replies.GetCount(), ctx.Monotonic() - replies.DelayedAt);
            Owner.Counters.GetWritesMonitor()->OnFinishWrite(/*dataSize=*/0, replies.GetCount());
            replies.Send(Owner.Counters, EOperationBehaviour::NoTxWrite, ctx);
        }
        it = NoTxRepliesByStep.erase(it);
    }
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

TTxController::ITransactionOperator::TPtr TTxController::MoveOperatorToCompleting(const ui64 txId) {
    auto opIt = Operators.find(txId);
    AFL_VERIFY(opIt != Operators.end())("tx_id", txId);

    ITransactionOperator::TPtr op = std::move(opIt->second);
    Operators.erase(opIt);

    AFL_VERIFY(CompletingOperators.emplace(txId, op).second)("tx_id", txId);
    return op;
}

<<<<<<< HEAD
void TTxController::OnTxCompleted(const ui64 txId) {
    AFL_VERIFY(CompletingOperators.erase(txId))("tx_id", txId);
=======
void TTxController::FinishTxOperator(const ui64 txId) {
    YDB_LOG_VERIFY(CompletingOperators.erase(txId),
        {"txId", txId});
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

void TTxController::WriteTxOperatorInfo(NTabletFlatExecutor::TTransactionContext& txc, const ui64 txId, const TString& data) {
    AFL_VERIFY(GetTxOperator(txId, ETxOperatorStatus::InProgress))("tx_id", txId);
    NIceDb::TNiceDb db(txc.DB);
    NColumnShard::Schema::UpdateTxInfoBody(db, txId, data);
}

THashSet<ui64> TTxController::GetTxs() const {
    THashSet<ui64> result;
    for (const auto& [txId, _] : Operators) {
        result.emplace(txId);
    }
    return result;
}

std::optional<IPlannedTxs::TNextTx> TTxController::GetNextTxToExecute() const {
    const auto planned = PlanQueue.begin();
    const auto noTx = NoTxQueue.begin();
    if (planned == PlanQueue.end() && noTx == NoTxQueue.end()) {
        return std::nullopt;
    }
    if (planned == PlanQueue.end()) {
        return TNextTx{ noTx->first, EQueueEntryKind::NoTxWrite };
    }
    if (noTx == NoTxQueue.end()) {
        return TNextTx{ *planned, EQueueEntryKind::PlannedTx };
    }
    if (noTx->first < *planned) {
        return TNextTx{ noTx->first, EQueueEntryKind::NoTxWrite };
    }
    return TNextTx{ *planned, EQueueEntryKind::PlannedTx };
}

TTxController::ITransactionOperator::TPtr TTxController::GetTxOperator(const ui64 txId, ETxOperatorStatus status, const bool optional) const {
    ITransactionOperator::TPtr result;
    switch (status) {
        case ETxOperatorStatus::InProgress: {
            auto it = Operators.find(txId);
            if (it != Operators.end()) {
                result = it->second;
            }
            break;
        }
        case ETxOperatorStatus::Completing: {
            auto it = CompletingOperators.find(txId);
            if (it != CompletingOperators.end()) {
                result = it->second;
            }
            break;
        }
        case ETxOperatorStatus::Any: {
            auto it = Operators.find(txId);
            if (it != Operators.end()) {
                result = it->second;
            }
            if (result == nullptr) {
                auto it = CompletingOperators.find(txId);
                if (it != CompletingOperators.end()) {
                    result = it->second;
                }
            }
            break;
        }
        default:
            AFL_VERIFY(false)("status", status);
    }
    AFL_VERIFY(optional || result)("tx_id", txId)("status", status);
    return result;
}

std::optional<TTxController::TTxInfo> TTxController::GetTxInfo(const ui64 txId, ETxOperatorStatus status) const {
    auto op = GetTxOperator(txId, status, /*optional*/ true);
    if (!op) {
        return std::nullopt;
    }
    return op->GetTxInfo();
}

TTxController::TTxInfo TTxController::GetTxInfoVerified(const ui64 txId, ETxOperatorStatus status) const {
    return GetTxOperator(txId, status)->GetTxInfo();
}

NEvents::TDataEvents::TCoordinatorInfo TTxController::BuildCoordinatorInfo(const TTxInfo& txInfo) const {
    if (Owner.ProcessingParams) {
        return NEvents::TDataEvents::TCoordinatorInfo(txInfo.MinStep, txInfo.MaxStep, Owner.ProcessingParams->GetCoordinators());
    }
    return NEvents::TDataEvents::TCoordinatorInfo(txInfo.MinStep, txInfo.MaxStep, {});
}

size_t TTxController::CleanExpiredTxs() {
    size_t removedCount = 0;
    if (HaveOutdatedTxs()) {
        ui64 outdatedStep = SnapshotOrdering.GetMaxObservedStep();
        while (DeadlineQueue.size()) {
            auto it = DeadlineQueue.begin();
            if (outdatedStep < it->Step) {
                // This transaction has a chance to be planned
                break;
            }
            ui64 txId = it->TxId;
            YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "Removing otdated step",
                {"txId", txId},
                {"maxStep", it->Step});
            AbortTx(*it);
            ++removedCount;
        }
    }
    return removedCount;
}

TDuration TTxController::GetTxCompleteLag(ui64 timecastStep) const {
    const auto next = GetNextTxToExecute();
    if (!next) {
        return TDuration::Zero();
    }

    ui64 currentStep = next->Snapshot.GetPlanStep();
    if (timecastStep > currentStep) {
        return TDuration::MilliSeconds(timecastStep - currentStep);
    }

    return TDuration::Zero();
}

TTxController::EPlanResult TTxController::PlanTx(const ui64 planStep, const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc) {
    auto it = Operators.find(txId);
    if (it == Operators.end()) {
        YDB_LOG_WARN("",
            {"event", "skip_plan_tx"},
            {"txId", txId});
        return EPlanResult::Skipped;
    } else {
        YDB_LOG_TRACE("",
            {"event", "plan_tx"},
            {"txId", txId},
            {"planStep", it->second->MutableTxInfo().PlanStep});
    }
    auto& txInfo = it->second->MutableTxInfo();
    if (txInfo.PlanStep == 0) {
        txInfo.PlanStep = planStep;
        NIceDb::TNiceDb db(txc.DB);
        Schema::UpdateTxInfoPlanStep(db, txId, planStep);
        QueuePlannedTx({ planStep, txId });
        if (txInfo.MaxStep != Max<ui64>()) {
            DeadlineQueue.erase(TPlanQueueItem(txInfo.MaxStep, txId));
        }
        it->second->OnPlanStep(Owner, planStep, txc);
        return EPlanResult::Planned;
    } else {
        YDB_LOG_INFO("",
            {"event", "skip_plan_tx_plan_step_is_not_zero"},
            {"txId", txId},
            {"planStep", txInfo.PlanStep},
            {"schemeshardPlanStep", planStep});
    }
    return EPlanResult::AlreadyPlanned;
}

void TTxController::OnTabletInit() {
    AFL_VERIFY(!StartedFlag);
    StartedFlag = true;
    for (auto&& txOperator : Operators) {
        txOperator.second->OnTabletInit(Owner);
    }
}

std::shared_ptr<TTxController::ITransactionOperator> TTxController::StartProposeOnExecute(
    const TTxController::TTxInfo& txInfo, const TString& txBody, NTabletFlatExecutor::TTransactionContext& txc) {
    YDB_LOG_CREATE_CONTEXT(
        {"method", "TTxController::StartProposeOnExecute"},
        {"txInfo", txInfo.DebugString()});
    YDB_LOG_DEBUG("",
        {"event", "start"});
    std::shared_ptr<TTxController::ITransactionOperator> txOperator(
        TTxController::ITransactionOperator::TFactory::Construct(txInfo.TxKind, txInfo));
    AFL_VERIFY(!!txOperator);
    if (!txOperator->Parse(Owner, txBody)) {
        YDB_LOG_ERROR("",
            {"error", "cannot parse txOperator"});
        return txOperator;
    }
    Counters.OnStartProposeOnExecute(txOperator->GetOpType());

    auto txInfoPtr = GetTxInfo(txInfo.TxId, ETxOperatorStatus::Any);
    if (txInfoPtr.has_value()) {
        if (IsTxCompleting(txInfo.TxId) || !txOperator->CheckAllowUpdate(*txInfoPtr)) {
            YDB_LOG_WARN("",
                {"error", "incorrect duplication"},
                {"actualTx", txInfoPtr->DebugString()});
            TTxController::TProposeResult proposeResult(NKikimrTxColumnShard::EResultStatus::ERROR,
                TStringBuilder() << "Another commit TxId# " << txInfo.TxId << " has already been proposed");
            txOperator->SetProposeStartInfo(proposeResult);
            return txOperator;
        } else {
            YDB_LOG_WARN("",
                {"error", "update duplication data"},
                {"deprecatedTx", txInfoPtr->DebugString()});
            return UpdateTxSourceInfo(txOperator->GetTxInfo(), txc);
        }
    } else {
        if (txOperator->StartProposeOnExecute(Owner, txc)) {
            if (txOperator->TxWithDeadline()) {
                RegisterTxWithDeadline(txOperator, txBody, txc);
            } else {
                RegisterTx(txOperator, txBody, txc);
            }
            YDB_LOG_DEBUG("",
                {"event", "registered"},
                {"txOperator", txOperator->GetOpType()});
        } else {
            YDB_LOG_ERROR("",
                {"error", "problem on start"},
                {"message", txOperator->GetProposeStartInfoVerified().GetStatusMessage()});
        }
        return txOperator;
    }
}

void TTxController::StartProposeOnComplete(ITransactionOperator& txOperator, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(
        {"method", "TTxController::StartProposeOnComplete"},
        {"txId", txOperator.GetTxId()});
    YDB_LOG_DEBUG("",
        {"event", "start"});
    txOperator.StartProposeOnComplete(Owner, ctx);
    Counters.OnStartProposeOnComplete(txOperator.GetOpType());
}

void TTxController::FinishProposeOnExecute(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc) {
    YDB_LOG_CREATE_CONTEXT(
        {"method", "TTxController::FinishProposeOnExecute"},
        {"txId", txId});
    if (auto txOperator = GetTxOperator(txId, ETxOperatorStatus::InProgress, /*optional*/ true)) {
        YDB_LOG_DEBUG("",
            {"event", "start"});
        txOperator->FinishProposeOnExecute(Owner, txc);
        Counters.OnFinishProposeOnExecute(txOperator->GetOpType());
    } else {
        YDB_LOG_WARN("",
            {"error", "cannot found txOperator in propose transaction base"},
            {"txId", txId});
    }
}

void TTxController::FinishProposeOnComplete(ITransactionOperator& txOperator, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(
        {"method", "TTxController::FinishProposeOnComplete"},
        {"txId", txOperator.GetTxId()});
    YDB_LOG_DEBUG("",
        {"event", "start"},
        {"txInfo", txOperator.GetTxInfo().DebugString()});
    AFL_VERIFY(!txOperator.IsFail());
    txOperator.FinishProposeOnComplete(Owner, ctx);
    txOperator.SendReply(Owner, ctx);
    Counters.OnFinishProposeOnComplete(txOperator.GetOpType());
}

void TTxController::FinishProposeOnComplete(const ui64 txId, const TActorContext& ctx) {
    auto txOperator = GetTxOperator(txId, ETxOperatorStatus::InProgress, /*optional*/ true);
    if (!txOperator) {
        YDB_LOG_WARN("",
            {"error", "cannot found txOperator in propose transaction finish"},
            {"txId", txId});
        return;
    }
    return FinishProposeOnComplete(*txOperator, ctx);
}

void TTxController::ITransactionOperator::SwitchStateVerified(const EStatus from, const EStatus to) {
    AFL_VERIFY(!Status || *Status == from)("error", "incorrect expected status")("real_state", *Status)("expected", from)("details", DebugString());
    Status = to;
}

}   // namespace NKikimr::NColumnShard

template <>
void Out<NKikimrTxColumnShard::ETransactionKind>(IOutputStream& out, TTypeTraits<NKikimrTxColumnShard::ETransactionKind>::TFuncParam txKind) {
    out << (ui64)txKind;
}
