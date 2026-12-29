#pragma once

#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/common/snapshot.h>
#include <ydb/core/tx/columnshard/counters/columnshard.h>
#include <ydb/core/tx/data_events/common/modification_type.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/message_seqno.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#include <map>
#include <optional>
#include <set>
#include <vector>

namespace NKikimr::NOlap::NTxInteractions {
class TManager;
}

namespace NKikimr::NColumnShard {

class TColumnShard;
class TSnapshotOrdering;
class TQueuedNoTxWrite;
struct TWriteReplies;

struct TBasicTxInfo {
    const NKikimrTxColumnShard::ETransactionKind TxKind;
    const ui64 TxId;

public:
    TBasicTxInfo(const NKikimrTxColumnShard::ETransactionKind& txKind, const ui64 txId)
        : TxKind(txKind)
        , TxId(txId)
    {
        YDB_LOG_VERIFY(txKind != NKikimrTxColumnShard::TX_KIND_NONE);
    }

    bool operator==(const TBasicTxInfo& item) const = default;

    ui64 GetTxId() const {
        return TxId;
    }

    TString DebugString() const {
        return TStringBuilder() << TxId << ":" << NKikimrTxColumnShard::ETransactionKind_Name(TxKind);
    }
};

struct TFullTxInfo: public TBasicTxInfo {
private:
    using TBase = TBasicTxInfo;

public:
    ui64 MaxStep = Max<ui64>();
    ui64 MinStep = 0;
    ui64 PlanStep = 0;
    TActorId Source;
    ui64 Cookie = 0;
    std::optional<TMessageSeqNo> SeqNo;

public:
    static TFullTxInfo BuildFake(const NKikimrTxColumnShard::ETransactionKind kind) {
        return TFullTxInfo(kind, 0, NActors::TActorId(), 0, 0, {});
    }

    bool operator==(const TFullTxInfo& item) const = default;

    TString DebugString() const {
        TStringBuilder sb;
        sb << TBase::DebugString() << ";min=" << MinStep << ";max=" << MaxStep << ";plan=" << PlanStep << ";src=" << Source
           << ";cookie=" << Cookie;
        if (SeqNo) {
            sb << *SeqNo << ";";
        }
        return sb;
    }

    TString SerializeSeqNoAsString() const {
        if (!SeqNo) {
            return "";
        }
        return SeqNo->SerializeToString();
    }

    void DeserializeSeqNoFromString(const TString& data) {
        if (!data) {
            SeqNo = std::nullopt;
        } else {
            TMessageSeqNo seqNo;
            seqNo.DeserializeFromString(data).Validate();
            SeqNo = seqNo;
        }
    }

    TFullTxInfo(const NKikimrTxColumnShard::ETransactionKind& txKind, const ui64 txId)
        : TBasicTxInfo(txKind, txId)
    {
    }

    TFullTxInfo(const NKikimrTxColumnShard::ETransactionKind& txKind, const ui64 txId, const TActorId& source, const ui64 minAllowedPlanStep,
        const ui64 cookie, const std::optional<TMessageSeqNo>& seqNo)
        : TBasicTxInfo(txKind, txId)
        , MinStep(minAllowedPlanStep)
        , Source(source)
        , Cookie(cookie)
        , SeqNo(seqNo)
    {
    }
};

class TTxProposeResult {
public:
    class TProposeResult {
        YDB_READONLY(NKikimrTxColumnShard::EResultStatus, Status, NKikimrTxColumnShard::EResultStatus::PREPARED);
        YDB_READONLY_DEF(TString, StatusMessage);

    public:
        TProposeResult() = default;

        TProposeResult(NKikimrTxColumnShard::EResultStatus status, const TString& statusMessage)
            : Status(status)
            , StatusMessage(statusMessage)
        {
        }

        bool IsFail() const {
            return Status != NKikimrTxColumnShard::EResultStatus::PREPARED && Status != NKikimrTxColumnShard::EResultStatus::SUCCESS;
        }

        TString DebugString() const {
            return TStringBuilder() << "status=" << (ui64)Status << ";message=" << StatusMessage;
        }
    };

private:
    std::optional<TBasicTxInfo> BaseTxInfo;
    std::optional<TFullTxInfo> FullTxInfo;
    TProposeResult ProposeResult;

public:
    TTxProposeResult(const TBasicTxInfo& txInfo, TProposeResult&& result)
        : BaseTxInfo(txInfo)
        , ProposeResult(std::move(result))
    {
    }

    TTxProposeResult(const TFullTxInfo& txInfo, TProposeResult&& result)
        : FullTxInfo(txInfo)
        , ProposeResult(std::move(result))
    {
    }

    ui64 GetTxId() const noexcept {
        return FullTxInfo ? FullTxInfo->TxId : BaseTxInfo->TxId;
    }

    bool IsError() const {
        return !!BaseTxInfo;
    }

    const TProposeResult& GetProposeResult() const {
        return ProposeResult;
    }

    const TFullTxInfo& GetFullTxInfoVerified() const {
        YDB_LOG_VERIFY(!!FullTxInfo);
        return *FullTxInfo;
    }

    const TBasicTxInfo& GetBaseTxInfoVerified() const {
        YDB_LOG_VERIFY(!!BaseTxInfo);
        return *BaseTxInfo;
    }
};

enum class ETxOperatorStatus {
    InProgress,
    Completing,
    Any
};

class IPlannedTxs {
public:
    enum class EQueueEntryKind {
        PlannedTx,
        NoTxWrite
    };

    struct TNextTx {
        NOlap::TSnapshot Snapshot;
        EQueueEntryKind Kind;
    };

    virtual ~IPlannedTxs() = default;

    bool HasPendingTx() const {
        return GetFirstPlannedSnapshot() || GetFirstPendingNoTxSnapshot();
    }

    // Both queues include transactions that have executed and are waiting for Complete().
    virtual std::optional<NOlap::TSnapshot> GetFirstPendingNoTxSnapshot() const = 0;
    virtual std::optional<NOlap::TSnapshot> GetLastPendingNoTxSnapshot() const = 0;
    virtual std::optional<NOlap::TSnapshot> GetFirstPlannedSnapshot() const = 0;
    virtual const std::set<NOlap::TSnapshot>& GetQueuedPlannedTxs() const = 0;
    virtual std::optional<TNextTx> GetNextTxToExecute() const = 0;
};

class TTxController: public IPlannedTxs {
public:
    struct TPlanQueueItem {
        const ui64 Step = 0;
        const ui64 TxId = 0;

        TPlanQueueItem(const ui64 step, const ui64 txId)
            : Step(step)
            , TxId(txId)
        {
        }

        inline bool operator<(const TPlanQueueItem& rhs) const {
            return Step < rhs.Step || (Step == rhs.Step && TxId < rhs.TxId);
        }

        TString DebugString() const {
            return TStringBuilder() << "step=" << Step << ";txId=" << TxId << ";";
        }
    };

    using TBasicTxInfo = TBasicTxInfo;
    using TTxInfo = TFullTxInfo;
    using TProposeResult = TTxProposeResult::TProposeResult;

    class ITransactionOperator {
    public:
        enum class EStatus {
            Created,
            Parsed,
            ProposeStartedOnExecute,
            ProposeStartedOnComplete,
            ProposeFinishedOnExecute,
            ProposeFinishedOnComplete,
            ReplySent,
            Failed
        };

    protected:
        TTxInfo TxInfo;
        YDB_READONLY_DEF(std::optional<TTxController::TProposeResult>, ProposeStartInfo);
        std::optional<EStatus> Status = EStatus::Created;

    private:
        mutable TAtomicCounter PreparationsStarted = 0;
        std::optional<bool> StartedAsync;

        friend class TTxController;
        virtual bool DoParse(TColumnShard& owner, const TString& data) = 0;
        virtual TTxController::TProposeResult DoStartProposeOnExecute(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) = 0;
        virtual void DoStartProposeOnComplete(TColumnShard& owner, const TActorContext& ctx) = 0;
        virtual void DoFinishProposeOnExecute(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) = 0;
        virtual void DoFinishProposeOnComplete(TColumnShard& owner, const TActorContext& ctx) = 0;
        virtual TString DoGetOpType() const = 0;
        virtual bool DoIsAsync() const = 0;
        virtual void DoSendReply(TColumnShard& owner, const TActorContext& ctx) = 0;
        virtual bool DoCheckAllowUpdate(const TFullTxInfo& currentTxInfo) const = 0;

        // After a tablet restart: whether something is going to finish the propose of this tx and send the reply.
        // Otherwise the reply could have been sent before the restart and is sent again on a repeated propose.
        virtual bool DoIsProposeFinishPendingOnTabletInit(TColumnShard& /*owner*/) const {
            return DoIsAsync();
        }

        virtual bool DoPingTimeout(TColumnShard& /*owner*/, const TMonotonic /*now*/) {
            return false;
        }

        virtual bool DoIsInProgress() const {
            return false;
        }

        virtual std::unique_ptr<NTabletFlatExecutor::ITransaction> DoBuildTxPrepareForProgress(TColumnShard* /*owner*/) const {
            return nullptr;
        }

        void SwitchStateVerified(const EStatus from, const EStatus to);

        TTxInfo& MutableTxInfo() {
            return TxInfo;
        }

        virtual void DoOnTabletInit(TColumnShard& /*owner*/) {
        }

        virtual TString DoDebugString() const = 0;

    public:
        using TPtr = std::shared_ptr<ITransactionOperator>;
        using TFactory = NObjectFactory::TParametrizedObjectFactory<ITransactionOperator, NKikimrTxColumnShard::ETransactionKind, TTxInfo>;
        using OpType = TString;

        bool IsInProgress() const {
            return DoIsInProgress();
        }

        bool PingTimeout(TColumnShard& owner, const TMonotonic now) {
            return DoPingTimeout(owner, now);
        }

        bool IsReplySent() const {
            return Status == EStatus::ReplySent;
        }

        TString DebugString() const {
            return DoDebugString();
        }

        bool CheckAllowUpdate(const TFullTxInfo& currentTxInfo) const {
            return DoCheckAllowUpdate(currentTxInfo);
        }

        std::unique_ptr<NTabletFlatExecutor::ITransaction> BuildTxPrepareForProgress(TColumnShard* owner) const {
            YDB_LOG_CREATE_CONTEXT(
                {"txId", GetTxId()});
            if (!IsInProgress()) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                    {"event", "not_in_progress"});
                return nullptr;
            }
            if (PreparationsStarted.Val()) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                    {"event", "prepared_already"});
                return nullptr;
            }
            PreparationsStarted.Inc();
            return DoBuildTxPrepareForProgress(owner);
        }

        bool IsFail() const {
            return ProposeStartInfo && ProposeStartInfo->IsFail();
        }

        const TTxController::TProposeResult& GetProposeStartInfoVerified() const {
            YDB_LOG_VERIFY(!!ProposeStartInfo);
            return *ProposeStartInfo;
        }

        void SetProposeStartInfo(const TTxController::TProposeResult& info) {
            YDB_LOG_VERIFY(!ProposeStartInfo);
            ProposeStartInfo = info;
            if (IsFail()) {
                Status = EStatus::Failed;
            }
        }

        const TTxInfo& GetTxInfo() const {
            return TxInfo;
        }

        ITransactionOperator(const TTxInfo& txInfo)
            : TxInfo(txInfo)
        {
        }

        ui64 GetTxId() const {
            return TxInfo.TxId;
        }

        ui64 GetStep() const {
            return TxInfo.PlanStep;
        }

        bool IsPlanned() const {
            return TxInfo.PlanStep != 0;
        }

        OpType GetOpType() const {
            return DoGetOpType();
        }

        bool IsAsync() const {
            return DoIsAsync() && Status != EStatus::Failed && Status != EStatus::ReplySent;
        }

        virtual ~ITransactionOperator() {
        }

        virtual bool TxWithDeadline() const {
            return true;
        }

        bool Parse(TColumnShard& owner, const TString& data, const bool onLoad = false) {
            const bool result = DoParse(owner, data);
            if (!result) {
                YDB_LOG_VERIFY(!onLoad);
                ProposeStartInfo = TTxController::TProposeResult(NKikimrTxColumnShard::EResultStatus::ERROR,
                    TStringBuilder() << "Error processing commit TxId# " << TxInfo.TxId << ". Parsing error");
                SwitchStateVerified(EStatus::Created, EStatus::Failed);
            } else {
                SwitchStateVerified(EStatus::Created, EStatus::Parsed);
            }
            if (onLoad) {
                ProposeStartInfo =
                    TTxController::TProposeResult(NKikimrTxColumnShard::EResultStatus::PREPARED, "success on iteration before restart");
                Status = {};
            }
            return result;
        }

        void SendReply(TColumnShard& owner, const TActorContext& ctx) {
            // It means that we had already processed this event
            if (Status == EStatus::ReplySent) {
                return DoSendReply(owner, ctx);
            }
            YDB_LOG_VERIFY(!!ProposeStartInfo);
            if (ProposeStartInfo->IsFail()) {
                SwitchStateVerified(EStatus::Failed, EStatus::ReplySent);
            } else {
                SwitchStateVerified(EStatus::ProposeFinishedOnComplete, EStatus::ReplySent);
            }
            return DoSendReply(owner, ctx);
        }

        bool StartProposeOnExecute(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) {
            YDB_LOG_VERIFY(!ProposeStartInfo);
            YDB_LOG_VERIFY(!IsFail());
            ProposeStartInfo = DoStartProposeOnExecute(owner, txc);
            if (ProposeStartInfo->IsFail()) {
                SwitchStateVerified(EStatus::Parsed, EStatus::Failed);
            } else {
                SwitchStateVerified(EStatus::Parsed, EStatus::ProposeStartedOnExecute);
            }
            return !GetProposeStartInfoVerified().IsFail();
        }

        void StartProposeOnComplete(TColumnShard& owner, const TActorContext& ctx) {
            YDB_LOG_VERIFY(!IsFail());
            YDB_LOG_VERIFY(IsAsync());
            return DoStartProposeOnComplete(owner, ctx);
        }

        void FinishProposeOnExecute(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) {
            // It means that we had already processed this event (e.g. after tablet restart)
            if (Status == EStatus::ReplySent) {
                return;
            }
            YDB_LOG_VERIFY(!IsFail());
            SwitchStateVerified(EStatus::ProposeStartedOnExecute, EStatus::ProposeFinishedOnExecute);
            YDB_LOG_VERIFY(IsAsync() || StartedAsync);
            return DoFinishProposeOnExecute(owner, txc);
        }

        void FinishProposeOnComplete(TColumnShard& owner, const TActorContext& ctx) {
            // It means that we had already processed this event
            if (Status == EStatus::ReplySent) {
                return;
            }
            if (IsFail()) {
                YDB_LOG_VERIFY(Status == EStatus::Failed);
            } else if (IsAsync() || StartedAsync) {
                SwitchStateVerified(EStatus::ProposeFinishedOnExecute, EStatus::ProposeFinishedOnComplete);
            } else {
                SwitchStateVerified(EStatus::ProposeStartedOnExecute, EStatus::ProposeFinishedOnComplete);
            }
            return DoFinishProposeOnComplete(owner, ctx);
        }

        virtual bool ProgressOnExecute(TColumnShard& owner, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) = 0;

        virtual void OnPlanStep(TColumnShard& /*owner*/, const ui64 /*planStep*/, NTabletFlatExecutor::TTransactionContext& /*txc*/) {
        }

        virtual bool ProgressOnComplete(TColumnShard& owner, const TActorContext& ctx) = 0;

        virtual bool ExecuteOnAbort(TColumnShard& owner, NTabletFlatExecutor::TTransactionContext& txc) = 0;
        virtual bool CompleteOnAbort(TColumnShard& owner, const TActorContext& ctx) = 0;

        virtual void RegisterSubscriber(const TActorId&) {
            YDB_LOG_VERIFY(false,
                {"message", "Not implemented"});
        };

        void OnTabletInit(TColumnShard& owner) {
            YDB_LOG_VERIFY(!StartedAsync);
            StartedAsync = true;
            DoOnTabletInit(owner);
            YDB_LOG_VERIFY(!Status);
            Status = DoIsProposeFinishPendingOnTabletInit(owner) ? EStatus::ProposeStartedOnExecute : EStatus::ReplySent;
        }
    };

    TTxProgressCounters& GetCounters() {
        return Counters;
    }

private:
    const TDuration MaxCommitTxDelay = TDuration::Seconds(30);
    TColumnShard& Owner;
    const TSnapshotOrdering& SnapshotOrdering;
    std::set<TPlanQueueItem> DeadlineQueue;
    std::set<NOlap::TSnapshot> PlanQueue;
    // A reserved snapshot blocks later transactions until CompleteEnqueue() installs the portions.
    std::map<NOlap::TSnapshot, std::shared_ptr<TQueuedNoTxWrite>> NoTxQueue;
    std::set<NOlap::TSnapshot> RunningPlannedTxs;
    std::map<NOlap::TSnapshot, TMonotonic> RunningNoTxWrites;
    std::map<ui64, std::vector<TWriteReplies>> NoTxRepliesByStep;
    TTxProgressCounters Counters;

    THashMap<ui64, ITransactionOperator::TPtr> Operators;
    THashMap<ui64, ITransactionOperator::TPtr> CompletingOperators;

private:
    void PingTimeouts(TMonotonic now);
    void UpdateNoTxWaitTimes(TMonotonic now) const;
    void QueuePlannedTx(const NOlap::TSnapshot& snapshot);
    bool AbortTx(const TPlanQueueItem planQueueItem);
    ITransactionOperator::TPtr MoveOperatorToCompleting(const ui64 txId);

    TTxInfo RegisterTx(const std::shared_ptr<TTxController::ITransactionOperator>& txOperator, const TString& txBody,
        NTabletFlatExecutor::TTransactionContext& txc);
    TTxInfo RegisterTxWithDeadline(const std::shared_ptr<TTxController::ITransactionOperator>& txOperator, const TString& txBody,
        NTabletFlatExecutor::TTransactionContext& txc);
    bool StartedFlag = false;
    void FinishTxOperator(const ui64 txId);

public:
    TTxController(TColumnShard& owner);
    ~TTxController() override;

    bool IsTxCompleting(const ui64 txId) const {
        return CompletingOperators.contains(txId);
    }

    ITransactionOperator::TPtr GetTxOperator(const ui64 txId, ETxOperatorStatus status, const bool optional = false) const;

    template <class TExpectedTransactionOperator>
    std::shared_ptr<TExpectedTransactionOperator> GetTxOperatorAs(const ui64 txId, ETxOperatorStatus status, const bool optional = false) const {
        auto result = GetTxOperator(txId, status, optional);
        if (!result) {
            return nullptr;
        }
        auto resultClass = dynamic_pointer_cast<TExpectedTransactionOperator>(result);
        YDB_LOG_VERIFY(resultClass,
            {"txId", txId});
        return resultClass;
    }

    void OnWakeup(TMonotonic now);

    ui64 GetMemoryUsage() const;
    bool HaveOutdatedTxs() const;

    bool Load(NTabletFlatExecutor::TTransactionContext& txc);

    [[nodiscard]] std::shared_ptr<TTxController::ITransactionOperator> UpdateTxSourceInfo(
        const TFullTxInfo& tx, NTabletFlatExecutor::TTransactionContext& txc);

    [[nodiscard]] std::shared_ptr<TTxController::ITransactionOperator> StartProposeOnExecute(
        const TTxController::TTxInfo& txInfo, const TString& txBody, NTabletFlatExecutor::TTransactionContext& txc);
    void StartProposeOnComplete(ITransactionOperator& txOperator, const TActorContext& ctx);
    void FinishProposeOnExecute(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc);
    void FinishProposeOnComplete(ITransactionOperator& txOperator, const TActorContext& ctx);
    void FinishProposeOnComplete(const ui64 txId, const TActorContext& ctx);

    void WriteTxOperatorInfo(NTabletFlatExecutor::TTransactionContext& txc, const ui64 txId, const TString& data);

    bool ExecuteOnCancel(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc);
    bool CompleteOnCancel(const ui64 txId, const TActorContext& ctx);

    std::optional<TNextTx> GetNextTxToExecute() const override;
    bool MustQueueNoTxWrite(const NOlap::TSnapshot& snapshot, NEvWrite::EModificationType modificationType) const;
    void ReserveNoTxSnapshot(const NOlap::TSnapshot& snapshot);
    void QueueNoTxWrite(const NOlap::TSnapshot& snapshot, std::shared_ptr<TQueuedNoTxWrite> write);

    void StartPlannedTx(const NOlap::TSnapshot& snapshot);
    std::shared_ptr<TQueuedNoTxWrite> TryStartNoTxWrite(const NOlap::TSnapshot& snapshot);
    void CompletePlannedTx(const NOlap::TSnapshot& snapshot);
    void CompleteNoTxWrite(const NOlap::TSnapshot& snapshot);
    void DelayNoTxReplies(ui64 step, TWriteReplies&& replies);
    void SendReadyNoTxReplies(const TActorContext& ctx);

    void ProgressOnExecute(const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc);
    THashSet<ui64> GetTxs() const;

    std::optional<NOlap::TSnapshot> GetFirstPendingNoTxSnapshot() const override;
    std::optional<NOlap::TSnapshot> GetLastPendingNoTxSnapshot() const override;
    std::optional<NOlap::TSnapshot> GetFirstPlannedSnapshot() const override;

    const std::set<NOlap::TSnapshot>& GetQueuedPlannedTxs() const override {
        return PlanQueue;
    }

    std::optional<TTxInfo> GetTxInfo(const ui64 txId, ETxOperatorStatus status) const;
    TTxInfo GetTxInfoVerified(const ui64 txId, ETxOperatorStatus status) const;
    NEvents::TDataEvents::TCoordinatorInfo BuildCoordinatorInfo(const TTxInfo& txInfo) const;

    size_t CleanExpiredTxs();
    TDuration GetTxCompleteLag(ui64 timecastStep) const;

    enum class EPlanResult {
        Skipped,
        Planned,
        AlreadyPlanned
    };

    EPlanResult PlanTx(const ui64 planStep, const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc);
    void OnTabletInit();
};

}   // namespace NKikimr::NColumnShard
