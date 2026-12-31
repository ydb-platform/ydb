#include "schemeshard__operation_common.h"
#include "schemeshard__operation_common_external_data_source.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/tx/tiering/tier/object.h>

#include <util/string/join.h>

#include <utility>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

class TPropose: public TSubOperationState {
private:
    const TOperationId OperationId;

public:
    virtual const char* Name() const override final { return "TPropose"; }

    explicit TPropose(TOperationId id)
        : OperationId(std::move(id))
    {
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        const TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        const TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterExternalDataSource);

        const auto pathId = txState->TargetPathId;
        const auto path = TPath::Init(pathId, context.SS);
        const TPathElement::TPtr pathPtr = context.SS->PathsById.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        IncParentDirAlterVersionWithRepublish(OperationId, path, context);

        context.SS->ClearDescribePathCaches(pathPtr);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterExternalDataSource);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }
};

class TAlterExternalDataSource : public TSubOperation {
public:
    virtual const char* Name() const override final { return "TAlterExternalDataSource"; }

private:
    static TTxState::ETxState NextState() { return TTxState::Propose; }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

    static bool IsDestinationPathValid(const THolder<TProposeResponse>& result,
                                       const TPath& dstPath) {
        const auto checks = dstPath.Check();
        checks.IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .NotUnderDeleting()
            .NotUnderOperation()
            .FailOnWrongType(TPathElement::EPathType::EPathTypeExternalDataSource)
            ;

        if (!checks) {
            result->SetError(checks.GetStatus(), checks.GetError());
            if (dstPath.IsResolved()) {
                result->SetPathCreateTxId(static_cast<ui64>(dstPath.Base()->CreateTxId));
                result->SetPathId(dstPath.Base()->PathId.LocalPathId);
            }
        }

        return static_cast<bool>(checks);
    }

    bool IsApplyIfChecksPassed(const THolder<TProposeResponse>& result,
                               const TOperationContext& context) const {
        TString errorMessage;
        if (!context.SS->CheckApplyIf(Transaction, errorMessage)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errorMessage);
            return false;
        }
        return true;
    }

    static bool IsDescriptionValid(
        const THolder<TProposeResponse>& result,
        const NKikimrSchemeOp::TExternalDataSourceDescription& desc,
        const NExternalSource::IExternalSourceFactory::TPtr& factory) {
        TString errorMessage;
        if (!NExternalDataSource::Validate(desc, factory, errorMessage)) {
            result->SetError(NKikimrScheme::StatusSchemeError, errorMessage);
            return false;
        }
        return true;
    }

    // An AUTO_IMPORT bootstrap uses the location it was created with until its hand-over, or its drop, ends it.
    static bool IsBootstrapStorageKept(const THolder<TProposeResponse>& result, const TPath& dstPath,
        const TExternalDataSourceInfo& oldInfo, const TExternalDataSourceInfo& newInfo, const TOperationContext& context)
    {
        TVector<TString> dependents;
        for (const auto& referrer : oldInfo.ExternalTableReferences.GetReferences()) {
            const auto replication = context.SS->Replications.Value(TPathId::FromProto(referrer.GetPathId()), nullptr);
            // A replication being created has its description only in AlterData.
            if (replication && (replication->Description.GetBootstrapPending()
                || (replication->AlterData && replication->AlterData->Description.GetBootstrapPending())))
            {
                dependents.push_back(referrer.GetPath());
            }
        }
        if (dependents.empty()) {
            return true;
        }

        NExternalDataSource::TObjectStorageLocation oldLocation, newLocation;
        TString error;
        const bool oldParsed = NExternalDataSource::ParseObjectStorageLocation(oldInfo.Location, oldLocation, error);
        if (!NExternalDataSource::ParseObjectStorageLocation(newInfo.Location, newLocation, error)
            || !oldParsed || oldLocation != newLocation)
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Cannot change the storage location of external data source '" << dstPath.PathString()
                << "' (LOCATION '" << oldInfo.Location << "' -> '" << newInfo.Location << "'): it is the BOOTSTRAP_STORAGE"
                   " of replications whose BOOTSTRAP = 'AUTO_IMPORT' has not finished: " << JoinSeq(", ", dependents)
                << ". AWS credentials may be changed");
            return false;
        }
        // Mirrors the controller's storage resolution: AWS auth with secrets named by absolute paths.
        const auto& aws = newInfo.Auth.GetAws();
        if (!newInfo.Auth.HasAws() || !aws.GetAwsAccessKeyIdSecretName().StartsWith('/')
            || !aws.GetAwsSecretAccessKeySecretName().StartsWith('/'))
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Cannot change the authentication of external data source '" << dstPath.PathString()
                << "': it is the BOOTSTRAP_STORAGE of replications whose BOOTSTRAP = 'AUTO_IMPORT' has not finished: "
                << JoinSeq(", ", dependents) << ". It must keep AUTH_METHOD = 'AWS' with secrets named by absolute paths");
            return false;
        }
        return true;
    }

    static void AddPathInSchemeShard(
        const THolder<TProposeResponse>& result, const TPath& dstPath) {
        result->SetPathId(dstPath.Base()->PathId.LocalPathId);
    }

    TPathElement::TPtr ReplaceExternalDataSourcePathElement(const TPath& dstPath) const {
        TPathElement::TPtr externalDataSource = dstPath.Base();

        externalDataSource->PathState = TPathElement::EPathState::EPathStateAlter;
        externalDataSource->LastTxId  = OperationId.GetTxId();

        return externalDataSource;
    }

public:
    using TSubOperation::TSubOperation;

    THolder<TProposeResponse> Propose(const TString& owner,
                                      TProposeContext& context) override {
        Y_UNUSED(owner);
        const auto ssId = context.SS->SelfTabletId();
        const TString& parentPathStr = Transaction.GetWorkingDir();
        const auto& externalDataSourceDescription = Transaction.GetCreateExternalDataSource();
        const TString& name = externalDataSourceDescription.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", parentPathStr + "/" + name},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted,
                                                   static_cast<ui64>(OperationId.GetTxId()),
                                                   static_cast<ui64>(ssId));

        if (context.SS->IsServerlessDomain(TPath::Init(context.SS->RootPathId(), context.SS))) {
            if (!context.SS->EnableExternalDataSourcesOnServerless) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "External data sources are disabled for serverless domains. Please contact your system administrator to enable it");
                return result;
            }
        }

        const TPath parentPath = TPath::Resolve(parentPathStr, context.SS);
        RETURN_RESULT_UNLESS(NExternalDataSource::IsParentPathValid(result, parentPath, Transaction, /* isCreate */ false));

        const TPath dstPath = parentPath.Child(name);

        RETURN_RESULT_UNLESS(IsDestinationPathValid(result, dstPath));
        RETURN_RESULT_UNLESS(IsApplyIfChecksPassed(result, context));
        RETURN_RESULT_UNLESS(IsDescriptionValid(result, externalDataSourceDescription, context.SS->ExternalSourceFactory));

        const auto oldExternalDataSourceInfo = context.SS->ExternalDataSources.Value(dstPath->PathId, nullptr);
        YDB_LOG_ENSURE(oldExternalDataSourceInfo,
            {"path", dstPath.PathString()},
            {"pathId", dstPath->PathId}
        );
        const TExternalDataSourceInfo::TPtr externalDataSourceInfo = NExternalDataSource::CreateExternalDataSource(
            externalDataSourceDescription,
            oldExternalDataSourceInfo->AlterVersion + 1
        );
        Y_ABORT_UNLESS(externalDataSourceInfo);
        externalDataSourceInfo->ExternalTableReferences = oldExternalDataSourceInfo->ExternalTableReferences;

        {
            bool isTieredStorage = false;
            for (const auto& referrer : externalDataSourceInfo->ExternalTableReferences.GetReferences()) {
                if (TPath::Init(TPathId::FromProto(referrer.GetPathId()), context.SS)->PathType ==
                    NKikimrSchemeOp::EPathType::EPathTypeColumnTable) {
                    isTieredStorage = true;
                    break;
                }
            }
            if (isTieredStorage) {
                if (auto status = NColumnShard::NTiers::TTierConfig().DeserializeFromProto(externalDataSourceDescription); status.IsFail()) {
                    result->SetError(NKikimrScheme::StatusInvalidParameter,
                        "Cannot make this change while the external data source is used as a tiered storage: " + status.GetErrorMessage());
                    return result;
                }
            }
        }

        if (oldExternalDataSourceInfo->SourceType != externalDataSourceInfo->SourceType) {
            result->SetError(NKikimrScheme::StatusSchemeError, "Changing external data source type is not allowed");
            return result;
        }

        RETURN_RESULT_UNLESS(IsBootstrapStorageKept(result, dstPath, *oldExternalDataSourceInfo, *externalDataSourceInfo, context));

        AddPathInSchemeShard(result, dstPath);
        const TPathElement::TPtr externalDataSource = ReplaceExternalDataSourcePathElement(dstPath);

        auto guard = context.DbGuard();

        context.MemChanges.GrabPath(context.SS, externalDataSource->PathId);
        context.MemChanges.GrabPath(context.SS, parentPath.Base()->PathId);
        context.MemChanges.GrabExternalDataSource(context.SS, externalDataSource->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(externalDataSource->PathId);
        context.DbChanges.PersistPath(parentPath.Base()->PathId);
        context.DbChanges.PersistExternalDataSource(externalDataSource->PathId);
        context.DbChanges.PersistTxState(OperationId);

        context.SS->ExternalDataSources.Set(externalDataSource->PathId, externalDataSourceInfo);

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxAlterExternalDataSource, externalDataSource->PathId);
        txState.Shards.clear();
        txState.State = TTxState::Propose;
        context.OnComplete.ActivateTx(OperationId);

        RegisterParentPathDependencies(OperationId, context, parentPath);

        IncParentDirAlterVersionWithRepublishSafeWithUndo(OperationId,
                                                          dstPath,
                                                          context.SS,
                                                          context.OnComplete);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterExternalDataSource AbortUnsafe",
            {"operationId", OperationId},
            {"txId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );
        context.OnComplete.DoneOperation(OperationId);
    }
};

} // anonymous namespace

ISubOperation::TPtr CreateAlterExternalDataSource(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterExternalDataSource>(id, tx);
}

ISubOperation::TPtr CreateAlterExternalDataSource(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TAlterExternalDataSource>(id, state);
}

} // namespace NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
