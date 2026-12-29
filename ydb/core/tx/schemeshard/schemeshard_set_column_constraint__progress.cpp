#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/index/build_index_helpers.h>
#include <ydb/core/tx/schemeshard/index/build_index_tx_base.h>
#include <ydb/core/tx/schemeshard/index/common.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/tx/schemeshard/schemeshard_xxport__helpers.h>

#include <ydb/core/protos/set_column_constraint.pb.h>

#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD


namespace NKikimr {
namespace NSchemeShard {

namespace NSetColumnConstraint {

THolder<TEvSchemeShard::TEvModifySchemeTransaction> AlterMainTableLockNullWritesPropose(
    TSchemeShard* ss, const TSetColumnConstraintOperationInfo& operationInfo)
{
    Y_ENSURE(operationInfo.IsSetColumnConstraint(), "Unknown operation kind while building AlterMainTableLockPropose");

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(operationInfo.LockNullWritesTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    auto modifyScheme = AlterMainTableTemplate(ss, operationInfo);

    for (const auto& columnName : operationInfo.SetNotNullColumns) {
        auto col = modifyScheme.MutableAlterTable()->AddColumns();
        col->SetName(TString(columnName));
        col->SetSetNotNullInProgress(true);
    }

    *propose->Record.AddTransaction() = modifyScheme;

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> AlterMainTableUnlockNullWritesPropose(
    TSchemeShard* ss, const TSetColumnConstraintOperationInfo& operationInfo)
{
    Y_ENSURE(operationInfo.IsSetColumnConstraint(), "Unknown operation kind while building AlterMainTableUnlockPropose");

    auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(operationInfo.UnlockNullWritesTxId), ss->TabletID());
    propose->Record.SetFailOnExist(true);

    auto modifyScheme = AlterMainTableTemplate(ss, operationInfo);

    for (const auto& columnName : operationInfo.SetNotNullColumns) {
        auto col = modifyScheme.MutableAlterTable()->AddColumns();
        col->SetName(TString(columnName));
        col->SetSetNotNullInProgress(false);

        if (!operationInfo.ValidationFailed && !operationInfo.IsCancelled) {
            col->SetNotNull(true);
        }
    }

    *propose->Record.AddTransaction() = modifyScheme;

    return propose;
}

struct TTxReplyAllocate : public TSchemeShard::TIndexBuilder::TTxBase {
private:
    TEvTxAllocatorClient::TEvAllocateResult::TPtr AllocateResult;

public:
    explicit TTxReplyAllocate(
        TSchemeShard* self,
        TEvTxAllocatorClient::TEvAllocateResult::TPtr& allocateResult)
        : TTxBase(self, TIndexBuildId(allocateResult->Cookie), TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
        , AllocateResult(allocateResult)
    {}

    bool DoExecute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        const auto txId = TTxId(AllocateResult->Get()->TxIds.front());

        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        if (!operationInfoPtr) {
            YDB_LOG_INFO("TTxReplyAllocate: operation not found",
                {"cookie", AllocateResult->Cookie},
                {"txId", txId},
            );
            return true;
        }

        auto& operationInfo = *operationInfoPtr->get();
        YDB_LOG_INFO("TTxReplyAllocate",
            {"buildId", BuildId},
            {"txId", txId},
        );

        NIceDb::TNiceDb db(txc.DB);
        switch (operationInfo.OperationState) {
            case TSetColumnConstraintOperationInfo::EOperationState::Locking: {
                if (!operationInfo.LockTxId) {
                    operationInfo.LockTxId = txId;
                    Self->PersistSetColumnConstraintLockTxId(db, operationInfo);
                    Self->TxIdToSetColumnConstraintOperations[txId] = BuildId;
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites: {
                if (!operationInfo.LockNullWritesTxId) {
                    operationInfo.LockNullWritesTxId = txId;
                    Self->PersistSetColumnConstraintLockNullWritesTxId(db, operationInfo);
                    Self->TxIdToSetColumnConstraintOperations[txId] = BuildId;
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Finishing: {
                if (!operationInfo.UnlockNullWritesTxId) {
                    operationInfo.UnlockNullWritesTxId = txId;
                    Self->PersistSetColumnConstraintUnlockNullWritesTxId(db, operationInfo);
                    Self->TxIdToSetColumnConstraintOperations[txId] = BuildId;
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Unlocking: {
                if (!operationInfo.UnlockTxId) {
                    operationInfo.UnlockTxId = txId;
                    Self->PersistSetColumnConstraintUnlockTxId(db, operationInfo);
                    Self->TxIdToSetColumnConstraintOperations[txId] = BuildId;
                }

                break;
            }

            case TSetColumnConstraintOperationInfo::EOperationState::Invalid:
            case TSetColumnConstraintOperationInfo::EOperationState::Validating:
            case TSetColumnConstraintOperationInfo::EOperationState::Done: {
                // We dont need to get TxId on these states
                Y_UNREACHABLE();
            }
        }

        Progress(BuildId);
        return true;
    }

    void DoComplete(const TActorContext& /*ctx*/) override {}

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* /*operationInfo*/, const std::exception& exc) override
    {
        YDB_LOG_ERROR("TTxReplyAllocate: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

struct TTxReplyModify : public TSchemeShard::TIndexBuilder::TTxBase {
private:
    TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr ModifyResult;
    THolder<TEvSchemeShard::TEvModifySchemeTransaction> DelayedPropose;

public:
    explicit TTxReplyModify(
        TSchemeShard* self,
        TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& modifyResult)
        : TTxBase(self, InvalidIndexBuildId, TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
        , ModifyResult(modifyResult)
    {}

    void ReplyOnCreation(const TSetColumnConstraintOperationInfo& operationInfo,
                         const Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        auto responseEv = MakeHolder<TEvSetColumnConstraint::TEvCreateResponse>(ui64(operationInfo.Id));

        auto& response = responseEv->Record;
        response.SetStatus(status);

        if (operationInfo.GetIssue()) {
            AddIssue(response.MutableIssues(), operationInfo.GetIssue());
        }

        YDB_LOG_NOTICE("TTxReplyModify: ReplyOnCreation",
            {"id", operationInfo.Id},
            {"status", Ydb::StatusIds::StatusCode_Name(status)},
            {"error", operationInfo.GetIssue()},
            {"replyTo", operationInfo.CreateSender.ToString()},
        );

        Send(operationInfo.CreateSender, std::move(responseEv), 0, operationInfo.SenderCookie);
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        const auto& record = ModifyResult->Get()->Record;
        const auto txId = TTxId(record.GetTxId());

        auto* operationIdPtr = Self->TxIdToSetColumnConstraintOperations.FindPtr(txId);
        if (!operationIdPtr) {
            YDB_LOG_INFO("TTxReplyModify: operation not found",
                {"txId", txId},
            );
            return true;
        }

        BuildId = *operationIdPtr;
        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        if (!operationInfoPtr) {
            YDB_LOG_INFO("TTxReplyModify: operation not found by BuildId",
                {"buildId", BuildId},
                {"txId", txId},
            );
            return true;
        }

        auto& operationInfo = *operationInfoPtr->get();
        YDB_LOG_INFO("TTxReplyModify",
            {"buildId", BuildId},
            {"txId", txId},
            {"status", NKikimrScheme::EStatus_Name(record.GetStatus())},
        );

        NIceDb::TNiceDb db(txc.DB);
        bool shouldForget = false;
        auto replyOnCreation = [&]() -> void {
            auto statusCode = TranslateStatusCode(record.GetStatus());

            if (statusCode != Ydb::StatusIds::SUCCESS) {
                shouldForget = true;
            }

            ReplyOnCreation(operationInfo, statusCode);
        };

        // Most modifications of the main table are forbidden while SetColumnConstraint
        // holds its lock, however copying the table (e.g. for a backup) is allowed to
        // proceed concurrently (see TCopyTable::Propose: CheckLocks is skipped for
        // IsBackup copies). While such a copy is in flight the table has
        // PathStateCopying, and our own internal sub-transactions (which are gated by
        // NotUnderOperation()) may transiently fail with StatusMultipleModifications.
        // Just like build_index does, retry the very same proposal once the copy is
        // done instead of failing the whole operation.
        // Waiting for the conflicting operation's completion notification, not for
        // an immediate self-retry - see the comment on shouldRetry() below for why.
        bool waitingForDependency = false;

        auto shouldRetry = [&]() {
            if (record.GetStatus() != NKikimrScheme::StatusMultipleModifications) {
                return false;
            }

            auto it = Self->PathsById.find(operationInfo.TablePathId);
            if (it == Self->PathsById.end()
                || Self->TxIdToSetColumnConstraintOperations.contains(it->second->LastTxId)
                || !Self->Operations.contains(it->second->LastTxId))
            {
                return false;
            }

            auto copyTxId = it->second->LastTxId;
            YDB_LOG_INFO("TTxReplyModify: waiting for tx to retry SetColumnConstraint",
                {"txId", copyTxId},
                {"buildId", BuildId},
            );
            Self->TxIdToSetColumnConstraintOperations.erase(txId);
            operationInfo.DependencyTxIds.insert(copyTxId);
            Self->TxIdToDependentSetColumnConstraint[copyTxId].insert(BuildId);
            Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(copyTxId)));
            return true;
        };

        const bool shouldRetryLater = record.GetStatus() == NKikimrScheme::StatusResourceExhausted
            || record.GetStatus() == NKikimrScheme::StatusMultipleModifications;

        switch (operationInfo.OperationState) {
            case TSetColumnConstraintOperationInfo::EOperationState::Locking: {
                Y_ENSURE(txId == operationInfo.LockTxId);
                operationInfo.LockTxStatus = record.GetStatus();
                Self->PersistSetColumnConstraintLockTxStatus(db, operationInfo);
                replyOnCreation();
                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites: {
                Y_ENSURE(txId == operationInfo.LockNullWritesTxId);
                if (shouldRetry()) {
                    operationInfo.LockNullWritesTxId = InvalidTxId;
                    Self->PersistSetColumnConstraintResetSubState(db, operationInfo);
                    waitingForDependency = true;
                } else if (shouldRetryLater) {
                    DelayedPropose = NSetColumnConstraint::AlterMainTableLockNullWritesPropose(Self, operationInfo);
                } else if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
                    operationInfo.LockNullWritesTxStatus = record.GetStatus();
                    Self->PersistSetColumnConstraintLockNullWritesTxStatus(db, operationInfo);
                } else {
                    Self->TxIdToSetColumnConstraintOperations.erase(txId);
                    operationInfo.MarkAsCancelled(TString(record.GetReason()));
                    Self->PersistSetColumnConstraintCancellation(db, operationInfo);
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Unlocking);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Finishing: {
                Y_ENSURE(txId == operationInfo.UnlockNullWritesTxId);
                if (shouldRetry()) {
                    operationInfo.UnlockNullWritesTxId = InvalidTxId;
                    Self->PersistSetColumnConstraintResetSubState(db, operationInfo);
                    waitingForDependency = true;
                } else if (shouldRetryLater) {
                    DelayedPropose = NSetColumnConstraint::AlterMainTableUnlockNullWritesPropose(Self, operationInfo);
                } else {
                    operationInfo.UnlockNullWritesTxStatus = record.GetStatus();
                    Self->PersistSetColumnConstraintUnlockNullWritesTxStatus(db, operationInfo);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Unlocking: {
                Y_ENSURE(txId == operationInfo.UnlockTxId);
                if (shouldRetry()) {
                    operationInfo.UnlockTxId = InvalidTxId;
                    Self->PersistSetColumnConstraintResetSubState(db, operationInfo);
                    waitingForDependency = true;
                } else if (shouldRetryLater) {
                    DelayedPropose = UnlockPropose(Self, operationInfo);
                } else {
                    operationInfo.UnlockTxStatus = record.GetStatus();
                    Self->PersistSetColumnConstraintUnlockTxStatus(db, operationInfo);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Invalid:
            case TSetColumnConstraintOperationInfo::EOperationState::Validating:
            case TSetColumnConstraintOperationInfo::EOperationState::Done: {
                Y_UNREACHABLE();
            }
        }

        if (!waitingForDependency && !DelayedPropose) {
            Progress(BuildId);
        }

        if (shouldForget) {
            Self->ForgetSetColumnConstraint(db, operationInfo);
        }

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        if (DelayedPropose) {
            ctx.TActivationContext::Schedule(TDuration::Seconds(5),
                new IEventHandle(Self->SelfId(), Self->SelfId(), DelayedPropose.Release(), 0, ui64(BuildId)));
        }
    }

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* /*operationInfo*/, const std::exception& exc) override
    {
        YDB_LOG_ERROR("TTxReplyModify: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

struct TTxReplyCompleted : public TSchemeShard::TIndexBuilder::TTxBase {
private:
    TTxId CompletedTxId;

public:
    explicit TTxReplyCompleted(TSchemeShard* self, TTxId completedTxId)
        : TTxBase(self, InvalidIndexBuildId, TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
        , CompletedTxId(completedTxId)
    {}

    bool DoExecute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        const auto txId = CompletedTxId;

        auto* operationIdPtr = Self->TxIdToSetColumnConstraintOperations.FindPtr(txId);

        if (Self->TxIdToDependentSetColumnConstraint.contains(txId)) {
            THashSet<TIndexBuildId> deps = std::move(Self->TxIdToDependentSetColumnConstraint.at(txId));
            Self->TxIdToDependentSetColumnConstraint.erase(txId);
            for (auto& dependentBuildId : deps) {
                YDB_LOG_INFO("TTxReplyCompleted: trying to resume dependent SetColumnConstraint",
                    {"txId", txId},
                    {"dependentBuildId", dependentBuildId},
                );
                if (auto* dependentOperationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(dependentBuildId)) {
                    auto& dependentOperationInfo = **dependentOperationInfoPtr;
                    dependentOperationInfo.DependencyTxIds.erase(txId);
                    Progress(dependentBuildId);
                }
            }
            if (!operationIdPtr) {
                return true;
            }
        }

        if (!operationIdPtr) {
            YDB_LOG_INFO("TTxReplyCompleted: operation not found",
                {"txId", txId},
            );
            return true;
        }

        BuildId = *operationIdPtr;
        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        if (!operationInfoPtr) {
            YDB_LOG_INFO("TTxReplyCompleted: operation not found by BuildId",
                {"buildId", BuildId},
                {"txId", txId},
            );
            return true;
        }

        auto& operationInfo = *operationInfoPtr->get();
        YDB_LOG_INFO("TTxReplyCompleted",
            {"buildId", BuildId},
            {"txId", txId},
        );

        NIceDb::TNiceDb db(txc.DB);
        if (operationInfo.OperationState == TSetColumnConstraintOperationInfo::EOperationState::Locking) {
            Y_ENSURE(txId == operationInfo.LockTxId);
            operationInfo.LockTxDone = true;
            Self->PersistSetColumnConstraintLockTxDone(db, operationInfo);
        } else if (operationInfo.OperationState == TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites) {
            Y_ENSURE(txId == operationInfo.LockNullWritesTxId);
            operationInfo.LockNullWritesTxDone = true;
            Self->PersistSetColumnConstraintLockNullWritesTxDone(db, operationInfo);
        } else if (operationInfo.OperationState == TSetColumnConstraintOperationInfo::EOperationState::Finishing) {
            Y_ENSURE(txId == operationInfo.UnlockNullWritesTxId);
            operationInfo.UnlockNullWritesTxDone = true;
            Self->PersistSetColumnConstraintUnlockNullWritesTxDone(db, operationInfo);
        } else if (operationInfo.OperationState == TSetColumnConstraintOperationInfo::EOperationState::Unlocking) {
            Y_ENSURE(txId == operationInfo.UnlockTxId);
            operationInfo.UnlockTxDone = true;
            Self->PersistSetColumnConstraintUnlockTxDone(db, operationInfo);
        } else {
            Y_UNREACHABLE();
        }

        Progress(BuildId);
        return true;
    }

    void DoComplete(const TActorContext& /*ctx*/) override {}

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* /*operationInfo*/, const std::exception& exc) override
    {
        YDB_LOG_ERROR("TTxReplyCompleted: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

struct TTxReplyValidateRowCondition : public TSchemeShard::TIndexBuilder::TTxBase {
private:
    const TTabletId TabletId;
    const NKikimrSetColumnConstraint::EValidateStatus Status;
    const bool IsValid;
    google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> Issues;

public:
    template<typename TRecord>
    TTxReplyValidateRowCondition(TSchemeShard* self, TRecord& record)
        : TTxBase(self, TIndexBuildId(record.GetId()), TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
        , TabletId(record.GetTabletId())
        , Status(record.GetStatus())
        , IsValid(record.GetIsValid())
    {
        Issues.Swap(record.MutableIssues());
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        YDB_LOG_INFO("TTxReplyValidateRowCondition",
            {"buildId", BuildId},
            {"tabletId", TabletId},
            {"status", Status},
            {"isValid", IsValid},
        );

        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        if (!operationInfoPtr) {
            YDB_LOG_WARN("TTxReplyValidateRowCondition: operation not found",
                {"buildId", BuildId},
            );
            return true;
        }

        auto& operationInfo = *operationInfoPtr->get();

        if (operationInfo.IsCancelled) {
            YDB_LOG_INFO("TTxReplyValidateRowCondition: operation is cancelled, ignoring message",
                {"buildId", BuildId},
            );
            return true;
        }

        if (operationInfo.ValidationFailed) {
            YDB_LOG_INFO("TTxReplyValidateRowCondition: operation is rejected, ignoring message",
                {"buildId", BuildId},
            );
            return true;
        }

        TShardIdx shardIdx;
        bool found = false;
        for (const auto& [idx, shardStatus] : operationInfo.ValidationShards) {
            if (Self->ShardInfos.at(idx).TabletID == TabletId) {
                shardIdx = idx;
                found = true;
                break;
            }
        }

        if (!found) {
            YDB_LOG_WARN("TTxReplyValidateRowCondition: shard not found",
                {"tabletId", TabletId},
            );
            return true;
        }

        // Retrying a validation request after a pipe reconnect can produce a duplicate reply.
        if (!operationInfo.InProgressValidationShards.contains(shardIdx)) {
            YDB_LOG_NOTICE("TTxReplyValidateRowCondition: superfluous shard event",
                {"buildId", BuildId},
                {"shardIdx", shardIdx},
            );
            return true;
        }

        auto oldValidationFailedValue = operationInfo.ValidationFailed;

        auto& shardStatus = operationInfo.ValidationShards.at(shardIdx);
        shardStatus.ValidateStatus = Status;

        if (!Issues.empty()) {
            TStringBuilder issuesText;
            for (int i = 0; i < Issues.size(); ++i) {
                if (i > 0) {
                    issuesText << "; ";
                }

                issuesText << Issues[i].message();
            }

            shardStatus.DebugMessage = issuesText;
        }

        if (Status == NKikimrSetColumnConstraint::EValidateStatus::DONE) {
            if (!IsValid) {
                YDB_LOG_NOTICE("TTxReplyValidateRowCondition: validation failed on shard",
                    {"shardIdx", shardIdx},
                );
                operationInfo.ValidationFailed = true;
            }

            operationInfo.InProgressValidationShards.erase(shardIdx);
            operationInfo.DoneValidationShards.insert(shardIdx);

            Progress(BuildId);

        } else if (Status == NKikimrSetColumnConstraint::BAD_REQUEST || Status == NKikimrSetColumnConstraint::UNAVAILABLE) {
            YDB_LOG_ERROR("TTxReplyValidateRowCondition: error on shard",
                {"shardIdx", shardIdx},
                {"status", Status},
            );

            operationInfo.ValidationFailed = true;

            operationInfo.InProgressValidationShards.erase(shardIdx);
            operationInfo.DoneValidationShards.insert(shardIdx);

            Progress(BuildId);

        } else {
            YDB_LOG_DEBUG("TTxReplyValidateRowCondition: shard still in progress",
                {"shardIdx", shardIdx},
                {"status", Status},
            );
        }

        {
            NIceDb::TNiceDb db(txc.DB);

            if (oldValidationFailedValue != operationInfo.ValidationFailed) {
                Self->PersistSetColumnConstraintValidationFailedValue(db, operationInfo);
            }

            Self->PersistSetColumnConstraintShardDone(db, BuildId, shardIdx, operationInfo);
        }

        return true;
    }

    void DoComplete(const TActorContext& /*ctx*/) override {
    }

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* operationInfo, const std::exception& exc) override
    {
        if (!operationInfo) {
            YDB_LOG_NOTICE("TTxReplyValidateRowCondition: OnUnhandledException: id not found",
                {"buildId", BuildId},
            );
            return;
        }
        YDB_LOG_ERROR("TTxReplyValidateRowCondition: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

struct TTxReplyRetrySetColumnConstraint : public TSchemeShard::TIndexBuilder::TTxBase
{
private:
    TTabletId ShardId;

public:
    explicit TTxReplyRetrySetColumnConstraint(TSelf* self, TIndexBuildId operationId, TTabletId shardId)
        : TTxBase(self, operationId, TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
        , ShardId(shardId)
    {}

    bool DoExecute([[maybe_unused]] TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& shardIdx = Self->GetShardIdx(ShardId);

        YDB_LOG_NOTICE("TTxReplyRetrySetColumnConstraint: PipeRetry",
            {"buildId", BuildId},
            {"shardId", ShardId},
            {"shardIdx", shardIdx},
        );

        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        if (!operationInfoPtr) {
            YDB_LOG_INFO("TTxReplyRetrySetColumnConstraint: operation not found",
                {"buildId", BuildId},
            );
            return true;
        }

        auto& operationInfo = *operationInfoPtr->get();

        if (operationInfo.OperationState != TSetColumnConstraintOperationInfo::EOperationState::Validating) {
            YDB_LOG_INFO("TTxReplyRetrySetColumnConstraint: superfluous event",
                {"buildId", BuildId},
                {"state", ToString(operationInfo.OperationState)},
            );
            return true;
        }

        if (!operationInfo.ValidationShards.contains(shardIdx)) {
            YDB_LOG_INFO("TTxReplyRetrySetColumnConstraint: shard not found in ValidationShards",
                {"buildId", BuildId},
                {"shardIdx", shardIdx},
            );
            return true;
        }

        if (operationInfo.InProgressValidationShards.erase(shardIdx)) {
            operationInfo.ToValidateShards.emplace_front(shardIdx);

            Self->SetColumnConstraintPipes.Close(BuildId, ShardId, ctx);

            Progress(BuildId);
        }

        return true;
    }

    void DoComplete(const TActorContext& /*ctx*/) override {}

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* /*operationInfo*/, const std::exception& exc) override
    {
        YDB_LOG_ERROR("TTxReplyRetrySetColumnConstraint: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

} // NSetColumnConstraint

using namespace NTabletFlatExecutor;

struct TSchemeShard::TIndexBuilder::TTxProgressSetColumnConstraint
    : public TSchemeShard::TIndexBuilder::TTxBase
{
private:
    TMap<TTabletId, THolder<IEventBase>> ToTabletSend;

    bool InitiateValidationShards(TSetColumnConstraintOperationInfo& operationInfo) {
        YDB_LOG_DEBUG("InitiateValidationShards",
            {"buildId", BuildId},
        );

        Y_ENSURE(operationInfo.ToValidateShards.empty());
        Y_ENSURE(operationInfo.InProgressValidationShards.empty());

        TPath path = TPath::Init(operationInfo.TablePathId, Self);
        if (!path.IsLocked()) {
            YDB_LOG_ERROR("InitiateValidationShards: table is not locked",
                {"buildId", BuildId},
            );
            return false;
        }
        Y_ENSURE(path.LockedBy() == operationInfo.LockTxId);

        TVector<TShardIdx> shards;
        if (path->IsTable()) {
            for (const auto* partition : Self->Tables.at(path->PathId)->GetPartitions()) {
                shards.push_back(partition->ShardIdx);
            }
        } else {
            Y_ENSURE(path->IsColumnTable());
            for (const auto tabletId : Self->ColumnTables.GetVerifiedPtr(path->PathId)->GetColumnShards()) {
                shards.push_back(Self->GetShardIdx(TTabletId(tabletId)));
            }
        }

        for (const auto shardIdx : shards) {
            // We can initate shards after schemeshard's reboot.
            if (operationInfo.DoneValidationShards.contains(shardIdx)) {
                continue;
            }

            Y_ENSURE(Self->ShardInfos.contains(shardIdx));

            // For validation, we scan the entire shard, so use empty range and lastKeyAck
            TValidateColumnConstraintShardStatus shardStatus(TSerializedTableRange{}, "");
            shardStatus.Status = NKikimrIndexBuilder::EBuildStatus::INVALID;

            auto [it, emplaced] = operationInfo.ValidationShards.emplace(shardIdx, std::move(shardStatus));
            Y_ENSURE(emplaced);

            operationInfo.ToValidateShards.emplace_back(shardIdx);
            YDB_LOG_DEBUG("InitiateValidationShards: added shard",
                {"shardIdx", shardIdx},
            );
        }

        return true;
    }

    void SendValidateRowConditionRequest(TShardIdx shardIdx, TSetColumnConstraintOperationInfo& operationInfo) {
        const auto& shard = Self->ShardInfos.at(shardIdx);
        const auto enqueue = [&](auto ev) {
            auto& record = ev->Record;
            record.SetId(ui64(BuildId));
            record.SetTabletId(ui64(shard.TabletID));
            record.SetOwnerId(operationInfo.TablePathId.OwnerId);
            record.SetPathId(operationInfo.TablePathId.LocalPathId);
            record.SetSeqNoGeneration(Self->Generation());
            record.SetSeqNoRound(++operationInfo.ValidationShards.at(shardIdx).SeqNoRound);

            for (const auto& columnName : operationInfo.SetNotNullColumns) {
                record.AddNotNullColumns(TString(columnName));
            }

            YDB_LOG_NOTICE("TTxProgressSetColumnConstraint: TEvValidateRowConditionRequest",
                {"record", record.ShortDebugString()},
            );

            ToTabletSend.emplace(shard.TabletID, std::move(ev));
        };

        if (shard.TabletType == ETabletType::DataShard) {
            enqueue(MakeHolder<TEvDataShard::TEvValidateRowConditionRequest>());
        } else {
            Y_ENSURE(shard.TabletType == ETabletType::ColumnShard);
            enqueue(MakeHolder<TEvColumnShard::TEvValidateRowConditionRequest>());
        }
    }

    template<typename Send>
    bool SendToValidationShards(TSetColumnConstraintOperationInfo& operationInfo, Send&& send) {
        while (!operationInfo.ToValidateShards.empty() &&
               operationInfo.InProgressValidationShards.size() < operationInfo.MaxInProgressValidationShards) {
            auto shardIdx = operationInfo.ToValidateShards.front();
            operationInfo.ToValidateShards.pop_front();
            operationInfo.InProgressValidationShards.emplace(shardIdx);
            send(shardIdx);
        }

        return operationInfo.InProgressValidationShards.empty() && operationInfo.ToValidateShards.empty();
    }

    bool DriveToSendMessageToPartOfShards(TSetColumnConstraintOperationInfo& operationInfo) {
        YDB_LOG_DEBUG("DriveToSendMessageToPartOfShards Start",
            {"buildId", BuildId},
        );

        if (operationInfo.NeedToCalculateValidationShards) {
            operationInfo.NeedToCalculateValidationShards = false;
            if (!InitiateValidationShards(operationInfo)) {
                return false;
            }
        }

        auto done = SendToValidationShards(operationInfo, [&](TShardIdx shardIdx) {
            SendValidateRowConditionRequest(shardIdx, operationInfo);
        }) && operationInfo.DoneValidationShards.size() == operationInfo.ValidationShards.size();

        if (done) {
            YDB_LOG_DEBUG("DriveToSendMessageToPartOfShards Done",
                {"buildId", BuildId},
            );
        }

        return done;
    }

public:
    explicit TTxProgressSetColumnConstraint(TSelf* self, TIndexBuildId operationId)
        : TTxBase(self, operationId, TXTYPE_CREATE_SET_COLUMN_CONSTRAINT)
    {}

    bool DoExecute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        auto* operationInfoPtr = Self->SetColumnConstraintOperations.FindPtr(BuildId);
        Y_ENSURE(operationInfoPtr);
        auto& operationInfo = *operationInfoPtr->get();

        if (operationInfo.IsBroken) {
            SendNotificationsIfFinished(operationInfo);
            return true;
        }

        if (!operationInfo.DependencyTxIds.empty()) {
            YDB_LOG_NOTICE("TTxProgressSetColumnConstraint: waiting for dependencies",
                {"buildId", BuildId},
            );
            return true;
        }

        YDB_LOG_DEBUG("TTxProgressSetColumnConstraint::DoExecute",
            {"buildId", BuildId},
            {"operationState", ToString(operationInfo.OperationState)},
            {"isCancelled", operationInfo.IsCancelled},
            {"validationFailed", operationInfo.ValidationFailed},
        );

        switch (operationInfo.OperationState) {
            case TSetColumnConstraintOperationInfo::EOperationState::Invalid: {
                Y_UNREACHABLE();
                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Locking: {
                if (operationInfo.LockTxId == InvalidTxId) {
                    AllocateTxId(BuildId);
                } else if (operationInfo.LockTxStatus == NKikimrScheme::StatusSuccess) {
                    Send(Self->SelfId(), LockPropose(Self, operationInfo, operationInfo.LockTxId, TPath::Init(operationInfo.TablePathId, Self)), 0, ui64(BuildId));
                } else if (!operationInfo.LockTxDone) {
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(operationInfo.LockTxId)));
                } else {
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites);
                    Progress(BuildId);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::LockingNullWrites: {
                if (operationInfo.LockNullWritesTxId == InvalidTxId) {
                    AllocateTxId(BuildId);
                } else if (operationInfo.LockNullWritesTxStatus == NKikimrScheme::StatusSuccess) {
                    Send(Self->SelfId(), NSetColumnConstraint::AlterMainTableLockNullWritesPropose(Self, operationInfo), 0, ui64(BuildId));
                } else if (!operationInfo.LockNullWritesTxDone) {
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(operationInfo.LockNullWritesTxId)));
                } else {
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Validating);
                    Progress(BuildId);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Validating: {
                // If cancelled, skip to Finishing to release locks without setting constraint
                if (operationInfo.IsCancelled || operationInfo.ValidationFailed) {
                    if (operationInfo.IsCancelled) {
                        YDB_LOG_INFO("TTxProgressSetColumnConstraint: operation cancelled in Validating, jumping to Finishing",
                            {"buildId", BuildId},
                        );
                    } else {
                        YDB_LOG_INFO("TTxProgressSetColumnConstraint: validation failed in Validating, jumping to Finishing",
                            {"buildId", BuildId},
                        );
                    }

                    NIceDb::TNiceDb db(txc.DB);
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Finishing);
                    Progress(BuildId);
                    break;
                }

                if (DriveToSendMessageToPartOfShards(operationInfo)) {
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Finishing);
                    Progress(BuildId);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Finishing: {
                if (operationInfo.UnlockNullWritesTxId == InvalidTxId) {
                    AllocateTxId(BuildId);
                } else if (operationInfo.UnlockNullWritesTxStatus == NKikimrScheme::StatusSuccess) {
                    Send(Self->SelfId(), NSetColumnConstraint::AlterMainTableUnlockNullWritesPropose(Self, operationInfo), 0, ui64(BuildId));
                } else if (!operationInfo.UnlockNullWritesTxDone) {
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(operationInfo.UnlockNullWritesTxId)));
                } else {
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Unlocking);
                    Progress(BuildId);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Unlocking: {
                if (operationInfo.UnlockTxId == InvalidTxId) {
                    AllocateTxId(BuildId);
                } else if (operationInfo.UnlockTxStatus == NKikimrScheme::StatusSuccess) {
                    Send(Self->SelfId(), UnlockPropose(Self, operationInfo), 0, ui64(BuildId));
                } else if (!operationInfo.UnlockTxDone) {
                    Send(Self->SelfId(), MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(ui64(operationInfo.UnlockTxId)));
                } else {
                    ChangeState(BuildId, TSetColumnConstraintOperationInfo::EOperationState::Done);
                    Progress(BuildId);
                }

                break;
            }
            case TSetColumnConstraintOperationInfo::EOperationState::Done: {
                SendNotificationsIfFinished(operationInfo);
                break;
            }
        }

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        // Send all prepared messages via pipes (similar to build_index)
        for (auto& [shardId, ev]: ToTabletSend) {
            Self->SetColumnConstraintPipes.Send(BuildId, shardId, std::move(ev), ctx);
        }
        ToTabletSend.clear();
    }

    void OnUnhandledException(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/,
        TIndexBuildInfo* operationInfo, const std::exception& exc) override
    {
        if (!operationInfo) {
            YDB_LOG_NOTICE("TTxProgressSetColumnConstraint: OnUnhandledException: id not found",
                {"buildId", BuildId},
            );
            return;
        }
        YDB_LOG_ERROR("TTxProgressSetColumnConstraint: OnUnhandledException",
            {"buildId", BuildId},
            {"exception", exc.what()},
        );
    }
};

ITransaction* TSchemeShard::CreateTxSetColumnConstraintProgress(TIndexBuildId operationId) {
    return new TIndexBuilder::TTxProgressSetColumnConstraint(this, operationId);
}

ITransaction* TSchemeShard::CreatePipeRetrySetColumnConstraint(TIndexBuildId operationId, TTabletId tabletId) {
    return new NSetColumnConstraint::TTxReplyRetrySetColumnConstraint(this, operationId, tabletId);
}

ITransaction* TSchemeShard::CreateTxReplyAllocateSetColumnConstraint(
    TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev)
{
    return new NSetColumnConstraint::TTxReplyAllocate(this, ev);
}

ITransaction* TSchemeShard::CreateTxReplyModifySetColumnConstraint(
    TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev)
{
    return new NSetColumnConstraint::TTxReplyModify(this, ev);
}

ITransaction* TSchemeShard::CreateTxReplyCompletedSetColumnConstraint(TTxId completedTxId) {
    return new NSetColumnConstraint::TTxReplyCompleted(this, completedTxId);
}

void TSchemeShard::Handle(TEvDataShard::TEvValidateRowConditionResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(new NSetColumnConstraint::TTxReplyValidateRowCondition(this, ev->Get()->Record), ctx);
}

void TSchemeShard::Handle(TEvColumnShard::TEvValidateRowConditionResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(new NSetColumnConstraint::TTxReplyValidateRowCondition(this, ev->Get()->Record), ctx);
}

} // namespace NSchemeShard
} // namespace NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
