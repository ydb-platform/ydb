#include "schemeshard__op_traits.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_common_subdomain.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/persqueue/public/config.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void DeclareShards(TTxState& txState, TTxId txId, TPathId pathId,
                   ui32 count, TTabletTypes::EType type,
                   const TChannelsBindings& channelsBindings,
                   TSchemeShard* ss)
{
    txState.Shards.reserve(count);
    for (ui64 i = 0; i < count; ++i) {
        auto shardId = ss->RegisterShardInfo(
            TShardInfo(txId, pathId, type)
                .WithBindedChannels(channelsBindings));
        txState.Shards.emplace_back(shardId, type, TTxState::CreateParts);
    }
}

void PersistShards(NIceDb::TNiceDb& db, TTxState& txState, TSchemeShard* ss) {
    for (const auto& shard : txState.Shards) {
        Y_ABORT_UNLESS(ss->ShardInfos.contains(shard.Idx), "shard info is set before");
        auto& shardInfo = ss->ShardInfos.at(shard.Idx);
        ss->PersistShardMapping(db, shard.Idx, InvalidTabletId, shardInfo.PathId, shardInfo.CurrentTxId, shardInfo.TabletType);
        ss->PersistChannelsBinding(db, shard.Idx, shardInfo.BindedChannels);
    }
}


class TCreateSubDomain: public TSubOperation {
    virtual const char* Name() const override final { return "TCreateSubDomain"; }
    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<NSubDomainState::TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<NSubDomainState::TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto acceptExisted = !Transaction.GetFailOnExist();
        const auto& settings = Transaction.GetSubDomain();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = settings.GetName();

        ui64 shardsToCreate = settings.GetCoordinators() + settings.GetMediators();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
        );

        TEvSchemeShard::EStatus status = NKikimrScheme::StatusAccepted;
        auto result = MakeHolder<TProposeResponse>(status, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!parentPathStr) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                             "Malformed subdomain request: no working dir");
            return result;
        }

        if (!name) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed subdomain request: no name");
            return result;
        }

        NSchemeShard::TPath parentPath = NSchemeShard::TPath::Resolve(parentPathStr, context.SS);
        {
            NSchemeShard::TPath::TChecker checks = parentPath.Check();
            checks
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsLikeDirectory()
                .FailOnRestrictedCreateInTempZone();

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        const TString acl = Transaction.GetModifyACL().GetDiffACL();

        NSchemeShard::TPath dstPath = parentPath.Child(name);
        {
            NSchemeShard::TPath::TChecker checks = dstPath.Check();
            checks.IsAtLocalSchemeShard();
            if (dstPath.IsResolved()) {
                checks
                    .IsResolved()
                    .NotUnderDeleting()
                    .FailOnExist(TPathElement::EPathType::EPathTypeSubDomain, acceptExisted);
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (checks) {
                checks
                    .IsValidLeafName(context.UserToken.Get())
                    .DepthLimit()
                    .PathsLimit() //check capacity on root Domain
                    .DirChildrenLimit()
                    .PathShardsLimit(shardsToCreate)
                    .ShardsLimit(shardsToCreate) //check capacity on root Domain
                    .IsValidACL(acl);
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (dstPath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(dstPath.Base()->CreateTxId));
                    result->SetPathId(dstPath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        const bool onlyDeclaration = settings.GetTimeCastBucketsPerMediator() == 0 &&
                settings.GetPlanResolution() == 0 &&
                settings.GetCoordinators() == 0 &&
                settings.GetMediators() == 0;

        if (0 == settings.GetTimeCastBucketsPerMediator() && !onlyDeclaration) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed subdomain request: TimeCastBucketsPerMediator is 0");
            return result;
        }

        if (0 == settings.GetPlanResolution() && !onlyDeclaration) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed subdomain request: plan resolution is 0");
            return result;
        }

        if (0 == settings.GetCoordinators() && 0 != settings.GetMediators()) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed subdomain request: cant create subdomain with mediators, but no coordinators");
            return result;
        }

        if (0 != settings.GetCoordinators() && 0 == settings.GetMediators()) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed subdomain request: cant create subdomain with coordinators, but no mediators");
            return result;
        }

        if (settings.HasResourcesDomainKey()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Resources domain key unsupported for non-external subdomains");
            return result;
        }

        auto domainPathId = parentPath.GetPathIdForDomain();
        Y_ABORT_UNLESS(context.SS->PathsById.contains(domainPathId));
        Y_ABORT_UNLESS(context.SS->SubDomains.contains(domainPathId));
        if (domainPathId != context.SS->RootPathId()) {
            result->SetError(NKikimrScheme::StatusNameConflict, "Nested subdomains is forbidden");
            return result;
        }

        auto requestedStoragePools = TStoragePools(settings.GetStoragePools().begin(), settings.GetStoragePools().end());
        std::sort(requestedStoragePools.begin(), requestedStoragePools.end());
        auto uniqEnd = std::unique(requestedStoragePools.begin(), requestedStoragePools.end());
        if (uniqEnd !=  requestedStoragePools.end()) {
            if (!context.SS->ChannelProfiles || context.SS->ChannelProfiles->Profiles.size() == 0) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "Requested not uniq storage pools, for example, '" + uniqEnd->GetName() + "'");
                return result;
            }
        }

        TChannelsBindings channelBindings;
        if (settings.GetCoordinators() || settings.GetMediators()) {
            if (!context.SS->ResolveSubdomainsChannels(requestedStoragePools, channelBindings)) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "Unable construct channels binding");
                return result;
            }
        }

        const auto& userAttrsDetails = Transaction.GetAlterUserAttributes();
        TUserAttributes::TPtr userAttrs = new TUserAttributes(1);

        TString errStr;

        if (!userAttrs->ApplyPatch(EUserAttributesOp::CreateSubDomain, userAttrsDetails, errStr) ||
            !userAttrs->CheckLimits(errStr))
        {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!CheckMaxTiers(settings.GetSchemeLimits(), parentPath.DomainInfo()->GetSchemeLimits(), errStr)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        if (settings.HasTablesMetricsLevel()
            && !CheckTablesMetricsLevel(settings.GetTablesMetricsLevel(), /* isRootDomain */ false, errStr)
        ) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        if (settings.HasDatabaseQuotas()
                && !requestedStoragePools.empty()
                && !CheckStoragePoolsInQuotas(settings.GetDatabaseQuotas(), requestedStoragePools, dstPath.PathString(), errStr)
        ) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        dstPath.MaterializeLeaf(owner);
        result->SetPathId(dstPath.Base()->PathId.LocalPathId);

        TPathElement::TPtr newNode = dstPath.Base();
        newNode->CreateTxId = OperationId.GetTxId();
        newNode->LastTxId = OperationId.GetTxId();
        newNode->PathState = TPathElement::EPathState::EPathStateCreate;
        newNode->PathType = TPathElement::EPathType::EPathTypeSubDomain;
        newNode->UserAttrs->AlterData = userAttrs;
        newNode->DirAlterVersion = 1;

        // Undo-safety contract: the first direct DB write follows — from here
        // on this Propose is undo-unsafe. Single-part suboperation only
        // (enforced at ignite time in ProcessOperationParts): a failed propose
        // aborts the whole transaction and the txc rolls everything back.
        // All validations MUST stay above this line — a SetError/return after
        // it would leave unreverted memory changes.
        NIceDb::TNiceDb db(context.GetDB());

        context.SS->ApplyAndPersistUserAttrs(db, newNode->PathId);

        if (!acl.empty()) {
            newNode->ApplyACL(acl);
        }
        context.SS->PersistPath(db, newNode->PathId);

        context.SS->PersistUpdateNextPathId(db);

        context.SS->TabletCounters->Simple()[COUNTER_SUB_DOMAIN_COUNT].Add(1);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxCreateSubDomain, newNode->PathId);

        TSubDomainInfo::TPtr alter = new TSubDomainInfo(
                    1,
                    settings.GetPlanResolution(),
                    settings.GetTimeCastBucketsPerMediator(),
                    newNode->PathId);

        alter->SetSchemeLimits(parentPath.DomainInfo()->GetSchemeLimits()); //inherit from root

        for(auto& pool: settings.GetStoragePools()) {
            alter->AddStoragePool(pool);
        }

        DeclareShards(txState, OperationId.GetTxId(), newNode->PathId, settings.GetCoordinators(), TTabletTypes::Coordinator, channelBindings, context.SS);
        DeclareShards(txState, OperationId.GetTxId(), newNode->PathId, settings.GetMediators(), TTabletTypes::Mediator, channelBindings, context.SS);

        for (auto& shard: txState.Shards) {
            alter->AddPrivateShard(shard.Idx);
        }

        if (settings.HasDeclaredSchemeQuotas()) {
            alter->SetDeclaredSchemeQuotas(settings.GetDeclaredSchemeQuotas());
        }

        if (settings.HasDatabaseQuotas()) {
            alter->SetDatabaseQuotas(settings.GetDatabaseQuotas());
        }

        if (settings.HasAuditSettings()) {
            alter->SetAuditSettings(settings.GetAuditSettings());
        }

        if (settings.HasTablesMetricsLevel()) {
            alter->SetTablesMetricsLevel(settings.GetTablesMetricsLevel());
        }

        Y_ABORT_UNLESS(!context.SS->SubDomains.contains(newNode->PathId));
        auto& subDomainInfo = context.SS->SubDomains.Emplace(newNode->PathId);
        subDomainInfo = new TSubDomainInfo();
        subDomainInfo->SetAlter(alter);

        PersistShards(db, txState, context.SS);
        context.SS->PersistUpdateNextShardIdx(db);
        context.SS->PersistSubDomain(db, newNode->PathId, *subDomainInfo);
        context.SS->PersistSubDomainAlter(db, newNode->PathId, *alter);

        if (parentPath.Base()->HasActiveChanges()) {
            TTxId parentTxId = parentPath.Base()->PlannedToCreate() ? parentPath.Base()->CreateTxId : parentPath.Base()->LastTxId;
            context.OnComplete.Dependence(parentTxId, OperationId.GetTxId());
        }

        txState.State = TTxState::CreateParts;
        context.OnComplete.ActivateTx(OperationId);

        context.SS->PersistTxState(db, OperationId);

        ++parentPath.Base()->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentPath.Base());
        context.SS->ClearDescribePathCaches(parentPath.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, parentPath.Base()->PathId);

        context.SS->ClearDescribePathCaches(dstPath.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, dstPath.Base()->PathId);


        Y_ABORT_UNLESS(shardsToCreate == txState.Shards.size());
        parentPath.DomainInfo()->IncPathsInside(context.SS);
        dstPath.DomainInfo()->AddInternalShards(txState, context.SS);

        dstPath.Base()->IncShardsInside(shardsToCreate);
        IncAliveChildrenDirect(OperationId, parentPath, context); // for correct discard of ChildrenExist prop

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TCreateSubDomain");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TCreateSubDomain AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

using TTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpCreateSubDomain>;

namespace NOperation {

template <>
std::optional<TString> GetTargetName<TTag>(
    TTag,
    const TTxTransaction& tx)
{
    return tx.GetSubDomain().GetName();
}

template <>
bool SetName<TTag>(
    TTag,
    TTxTransaction& tx,
    const TString& name)
{
    tx.MutableSubDomain()->SetName(name);
    return true;
}

} // namespace NOperation

ISubOperation::TPtr CreateSubDomain(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TCreateSubDomain>(id, tx);
}

ISubOperation::TPtr CreateSubDomain(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TCreateSubDomain>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
