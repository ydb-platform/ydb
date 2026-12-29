#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/tx/replication/controller/public_events.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

struct IStrategy {
    virtual void Check(const TPath::TChecker& checks) const = 0;
    virtual bool Validate(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const TOperationContext& context) const = 0;
};

struct TReplicationStrategy : public IStrategy {
    void Check(const TPath::TChecker& checks) const override {
        checks.IsReplication();
    };

    bool Validate(TProposeResponse&, const NKikimrSchemeOp::TReplicationDescription&, const TOperationContext&) const override {
        return true;
    }
};

struct TTransferStrategy : public IStrategy {
    void Check(const TPath::TChecker& checks) const override {
        checks.IsTransfer();
    };

    bool Validate(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const TOperationContext& context) const override {
        const auto& alter = desc.GetAlterTransfer();
        const auto& batching = desc.GetConfig().GetTransferSpecific().GetBatching();

        if ((alter.HasBatchSizeBytes() && alter.GetBatchSizeBytes() > 1_GB)
            || (batching.HasBatchSizeBytes() && batching.GetBatchSizeBytes() > 1_GB)) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Batch size must be less than or equal to 1Gb");
            return false;
        }
        if ((alter.HasFlushIntervalMilliSeconds() && alter.GetFlushIntervalMilliSeconds() < TDuration::Seconds(1).MilliSeconds())
            || (batching.HasFlushIntervalMilliSeconds() && batching.GetFlushIntervalMilliSeconds() < TDuration::Seconds(1).MilliSeconds())) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Flush interval must be greater than or equal to 1 second");
            return false;
        }
        if ((alter.HasFlushIntervalMilliSeconds() && alter.GetFlushIntervalMilliSeconds() > TDuration::Hours(24).MilliSeconds())
            || (batching.HasFlushIntervalMilliSeconds() && batching.GetFlushIntervalMilliSeconds() > TDuration::Hours(24).MilliSeconds())) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Flush interval must be less than or equal to 24 hours");
            return false;
        }
        if (alter.HasDirectoryPath()) {
            auto directoryPath = TPath::Resolve(alter.GetDirectoryPath(), context.SS);
            if (!directoryPath.IsResolved() || directoryPath.IsUnderDeleting() || directoryPath->IsUnderMoving() || directoryPath.IsDeleted()) {
                result.SetError(NKikimrScheme::StatusNotAvailable, TStringBuilder() << "The transfer destination directory path '" << alter.GetDirectoryPath() << "' not found");
                return true;
            }
        }

        return true;
    }
};

static constexpr TReplicationStrategy ReplicationStrategy;
static constexpr TTransferStrategy TransferStrategy;

class TConfigureParts: public TSubOperationState {
    virtual const char* Name() const override final { return "TConfigureParts"; }

public:
    explicit TConfigureParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({
            TEvHive::TEvCreateTabletReply::EventType,
        });
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterReplication);
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->Replications.contains(pathId));
        auto alterData = context.SS->Replications.at(pathId)->AlterData;
        Y_ABORT_UNLESS(alterData);

        txState->ClearShardsInProgress();

        for (const auto& shard : txState->Shards) {
            Y_ABORT_UNLESS(shard.TabletType == ETabletType::ReplicationController);

            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
            const auto tabletId = context.SS->ShardInfos.at(shard.Idx).TabletID;

            if (tabletId == InvalidTabletId) {
                YDB_LOG_DEBUG_CTX(context.Ctx, "Shard is not created yet",
                    {"shardIdx", shard.Idx},
                );
                context.OnComplete.WaitShardCreated(shard.Idx, OperationId);
            } else {
                auto ev = MakeHolder<NReplication::TEvController::TEvAlterReplication>();
                pathId.ToProto(ev->Record.MutablePathId());
                ev->Record.MutableOperationId()->SetTxId(ui64(OperationId.GetTxId()));
                ev->Record.MutableOperationId()->SetPartId(ui32(OperationId.GetSubTxId()));
                ev->Record.MutableConfig()->CopyFrom(alterData->Description.GetConfig());
                if (alterData->Description.GetState().GetStateCase() != context.SS->Replications.at(pathId)->Description.GetState().GetStateCase()) {
                    ev->Record.MutableSwitchState()->CopyFrom(alterData->Description.GetState());
                }
                auto& location = *ev->Record.MutableLocation();
                location.SetPath(TPath::Init(pathId, context.SS).PathString());

                const auto& attrs = context.SS->PathsById.at(context.SS->RootPathId())->UserAttrs->Attrs;
                if (auto it = attrs.find("cloud_id"); it != attrs.end()) {
                    location.SetYcCloudId(it->second);
                }
                if (auto it = attrs.find("folder_id"); it != attrs.end()) {
                    location.SetYcFolderId(it->second);
                }
                if (auto it = attrs.find("database_id"); it != attrs.end()) {
                    location.SetYcResourceId(it->second);
                }
                if (auto it = attrs.find(NSchemeShard::ATTR_MONITORING_PROJECT_ID); it != attrs.end()) {
                    location.SetMonitoringProjectId(it->second);
                }

                YDB_LOG_DEBUG_CTX(context.Ctx, "Send TEvAlterReplication to controller",
                    {"tabletId", tabletId},
                    {"message", ev->ToString()},
                );
                context.OnComplete.BindMsgToPipe(OperationId, tabletId, pathId, ev.Release());
            }

            txState->ShardsInProgress.insert(shard.Idx);
        }

        return false;
    }

    bool HandleReply(NReplication::TEvController::TEvAlterReplicationResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", ev->Get()->ToString()},
        );

        const auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
        const auto status = ev->Get()->Record.GetStatus();

        switch (status) {
        case NKikimrReplication::TEvAlterReplicationResult::SUCCESS:
            break;
        default:
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring unexpected TEvAlterReplicationResult",
                {"tabletId", tabletId},
                {"status", static_cast<int>(status)},
            );
            return false;
        }

        auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterReplication);
        Y_ABORT_UNLESS(txState->State == TTxState::ConfigureParts);

        const auto shardIdx = context.SS->MustGetShardIdx(tabletId);
        if (!txState->ShardsInProgress.erase(shardIdx)) {
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring duplicate TEvAlterReplicationResult");
            return false;
        }

        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, txState->TargetPathId);

        NIceDb::TNiceDb db(context.GetDB());
        const auto& record = ev->Get()->Record;
        auto alterData = context.SS->Replications.at(txState->TargetPathId)->AlterData;
        Y_ABORT_UNLESS(alterData);
        if (record.HasSchemaSyncEnabled() && !record.GetSchemaSyncEnabled()
            && alterData->Description.GetConfig().GetSchemaSync().GetEnabled())
        {
            // The controller fell back to the fixed set of targets.
            alterData->Description.MutableConfig()->MutableSchemaSync()->SetEnabled(false);
            alterData->Description.MutableConfig()->MutableSchemaSync()->ClearFollowTopics();
            context.SS->PersistReplicationAlter(db, txState->TargetPathId, *alterData);
        }

        if (!txState->ShardsInProgress.empty()) {
            return false;
        }

        context.SS->ChangeTxState(db, OperationId, TTxState::Propose);
        context.OnComplete.ActivateTx(OperationId);

        return true;
    }

private:
    const TOperationId OperationId;

}; // TConfigureParts

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

public:
    explicit TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({
            TEvHive::TEvCreateTabletReply::EventType,
            NReplication::TEvController::TEvAlterReplicationResult::EventType,
        });
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterReplication);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        const auto step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterReplication);
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        auto path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->Replications.contains(pathId));
        auto replication = context.SS->Replications.at(pathId);

        auto alterData = replication->AlterData;
        Y_ABORT_UNLESS(alterData);

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->Replications.Set(pathId, alterData);
        context.SS->PersistReplicationAlterRemove(db, pathId);
        context.SS->PersistReplication(db, pathId, *alterData);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

private:
   const TOperationId OperationId;

}; // TPropose

class TAlterReplication: public TSubOperation {
    virtual const char* Name() const override final { return "TAlterReplication"; }

private:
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
            return MakeHolder<TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

    bool ValidateAlterState(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const NKikimrReplication::TReplicationState& newState) {
        using TState = NKikimrReplication::TReplicationState;
        if (newState.HasDone() && desc.GetManagesChangefeeds()) {
            if (newState.GetDone().GetFailoverMode() != NKikimrReplication::TReplicationState::TDone::FAILOVER_MODE_FORCE) {
                result.SetError(NKikimrScheme::StatusPreconditionFailed,
                    "Changefeed mirroring requires FAILOVER_MODE = 'FORCE' to finish replication");
                return false;
            }

            if (!AppData()->FeatureFlags.GetEnableCdcHandoff()) {
                result.SetError(NKikimrScheme::StatusPreconditionFailed,
                    "Finishing replication with managed changefeeds requires EnableCdcHandoff on the destination SchemeShard");
                return false;
            }
        }

        switch (desc.GetState().GetStateCase()) {
        case TState::kStandBy:
            if (!THashSet<TState::StateCase>{TState::kPaused, TState::kDone}.contains(newState.GetStateCase())) {
                result.SetError(NKikimrScheme::StatusInvalidParameter, "Cannot switch state");
                return false;
            }
            break;
        case TState::kPaused:
            if (!THashSet<TState::StateCase>{TState::kStandBy, TState::kDone}.contains(newState.GetStateCase())) {
                result.SetError(NKikimrScheme::StatusInvalidParameter, "Cannot switch state");
                return false;
            }
            break;
        case TState::kDone:
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Cannot switch state");
            return false;
        default:
            result.SetError(NKikimrScheme::StatusInvalidParameter, "State not set");
            return false;
        }
        return true;
    }

    bool ValidateAlterConfig(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const NKikimrReplication::TReplicationConfig& newConf) {
        if (newConf.HasConsumerName()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "CONSUMER can only be set when creating replication");
            return false;
        }
        if (newConf.HasAvailabilityPeriod()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Availability period can only be set when creating replication");
            return false;
        }

        switch (desc.GetState().GetStateCase()) {
        using TState = NKikimrReplication::TReplicationState;
        case TState::kStandBy:
            result.SetError(NKikimrScheme::StatusInvalidParameter,
                "Please ensure the replication is not in StandBy state before attempting to modify its settings. Modifications are not allowed in StandBy state");
            return false;
        case TState::kPaused:
        case TState::kDone:
            break;
        default:
            result.SetError(NKikimrScheme::StatusInvalidParameter, "State not set");
            return false;
        }

        const auto isUserSet = [](const auto& conf) -> bool {
            return conf.HasSrcConnectionParams() && conf.GetSrcConnectionParams().HasStaticCredentials() &&
                conf.GetSrcConnectionParams().GetStaticCredentials().HasUser();
        };

        if (desc.GetConfig().GetSchemaSync().GetEnabled() && newConf.HasSrcConnectionParams()) {
            const auto& oldParams = desc.GetConfig().GetSrcConnectionParams();
            const auto& newParams = newConf.GetSrcConnectionParams();
            if ((newParams.HasEndpoint() && newParams.GetEndpoint() != oldParams.GetEndpoint())
                || (newParams.HasDatabase() && newParams.GetDatabase() != oldParams.GetDatabase()))
            {
                result.SetError(NKikimrScheme::StatusInvalidParameter,
                    "Cannot change the source endpoint or database of a replication with schema sync");
                return false;
            }
        }

        if (newConf.HasSrcConnectionParams() && newConf.GetSrcConnectionParams().HasStaticCredentials()) {
            if (!isUserSet(newConf) && !(desc.HasConfig() && isUserSet(desc.GetConfig()))) {
                result.SetError(NKikimrScheme::StatusInvalidParameter, "User is not set");
                return false;
            }
        }
        return true;
    }

    static bool MergeIamCredentials(TProposeResponse& result, const NKikimrReplication::TIamCredentials& patch,
            NKikimrReplication::TIamCredentials& iam)
    {
        if (patch.HasResourceId()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "RESOURCE_ID cannot be set by ALTER");
            return false;
        }
        if (patch.HasServiceAccountId() && patch.GetServiceAccountId() != iam.GetServiceAccountId()) {
            iam.SetServiceAccountId(patch.GetServiceAccountId());
            iam.ClearResourceId();
        }
        if (iam.GetServiceAccountId().empty()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "SERVICE_ACCOUNT_ID is required for IAM authentication");
            return false;
        }

        // The gateway emits an empty InitialToken for an account-only ALTER.
        // Replacing a supplied token also drops the previous value or reference.
        const auto& token = patch.GetInitialToken();
        if (token.HasToken() || token.HasTokenSecretName()) {
            iam.MutableInitialToken()->CopyFrom(token);
            iam.ClearResourceId();
        } else if (!iam.GetResourceId().empty()) {
            // The source and account are unchanged, so discovery is unnecessary.
            return true;
        }
        const auto& initial = iam.GetInitialToken();
        if (initial.HasToken() == initial.HasTokenSecretName()
            || (initial.GetToken().empty() && initial.GetTokenSecretName().empty()))
        {
            result.SetError(NKikimrScheme::StatusInvalidParameter,
                "IAM authentication requires exactly one non-empty INITIAL_TOKEN or INITIAL_TOKEN_SECRET_PATH");
            return false;
        }
        return true;
    }

    static bool MergeSourceConnection(TProposeResponse& result, const NKikimrReplication::TConnectionParams& current,
            const NKikimrReplication::TConnectionParams& patch, NKikimrReplication::TConnectionParams& params)
    {
        params = current;
        if (patch.HasEndpoint()) {
            params.SetEndpoint(patch.GetEndpoint());
        }
        if (patch.HasDatabase()) {
            params.SetDatabase(patch.GetDatabase());
        }
        if (patch.HasEnableSsl()) {
            params.SetEnableSsl(patch.GetEnableSsl());
            if (!params.GetEnableSsl()) {
                params.ClearCaCert();
            }
        }
        if (patch.HasCaCert()) {
            if (!params.GetEnableSsl()) {
                result.SetError(NKikimrScheme::StatusInvalidParameter, "CA_CERT has no effect in non-secure mode");
                return false;
            }
            params.SetCaCert(patch.GetCaCert());
        }
        if (patch.HasStaticCredentials()) {
            if (patch.GetStaticCredentials().HasUser()) {
                params.MutableStaticCredentials()->SetUser(patch.GetStaticCredentials().GetUser());
            }
            if (patch.GetStaticCredentials().HasPassword()) {
                params.MutableStaticCredentials()->SetPassword(patch.GetStaticCredentials().GetPassword());
                params.MutableStaticCredentials()->ClearPasswordSecretName();
            }
            if (patch.GetStaticCredentials().HasPasswordSecretName()) {
                params.MutableStaticCredentials()->SetPasswordSecretName(patch.GetStaticCredentials().GetPasswordSecretName());
                params.MutableStaticCredentials()->ClearPassword();
            }
        }
        if (patch.HasOAuthToken()) {
            if (patch.GetOAuthToken().HasToken()) {
                params.MutableOAuthToken()->SetToken(patch.GetOAuthToken().GetToken());
                params.MutableOAuthToken()->ClearTokenSecretName();
            }
            if (patch.GetOAuthToken().HasTokenSecretName()) {
                params.MutableOAuthToken()->SetTokenSecretName(patch.GetOAuthToken().GetTokenSecretName());
                params.MutableOAuthToken()->ClearToken();
            }
        }

        // A new source needs discovery even if ALTER did not specify credentials.
        const bool sourceChanged = params.GetEndpoint() != current.GetEndpoint()
            || params.GetDatabase() != current.GetDatabase()
            || params.GetEnableSsl() != current.GetEnableSsl()
            || params.GetCaCert() != current.GetCaCert();
        if (patch.HasIamCredentials() || (params.HasIamCredentials() && sourceChanged)) {
            auto& iam = *params.MutableIamCredentials();
            if (sourceChanged) {
                iam.ClearResourceId();
            }
            return MergeIamCredentials(result, patch.GetIamCredentials(), iam);
        }
        return true;
    }

    bool IsSchemaSyncFallback(const NKikimrSchemeOp::TReplicationDescription& op) const {
        auto rest = op.GetConfig();
        rest.ClearSchemaSync();
        return Transaction.GetInternal() && !op.GetConfig().GetSchemaSync().GetEnabled()
            && !rest.ByteSizeLong() && !op.HasAlterTransfer();
    }

public:
    using TSubOperation::TSubOperation;

    explicit TAlterReplication(TOperationId id, const TTxTransaction& tx, const IStrategy* strategy)
        : TSubOperation(id, tx)
        , Strategy(strategy)
    {
    }

    explicit TAlterReplication(TOperationId id, TTxState::ETxState state, const IStrategy* strategy)
        : TSubOperation(id, state)
        , Strategy(strategy)
    {
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        const auto& op = Transaction.GetAlterReplication();
        const auto& name = op.GetName();
        const auto pathId = op.HasPathId()
            ? TPathId::FromProto(op.GetPathId())
            : InvalidPathId;

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", workingDir + "/" + name},
            {"pathId", pathId},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(context.SS->SelfTabletId()));

        if (!op.HasName() && !op.HasPathId()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Neither name nor pathId in Alter");
            return result;
        }

        const auto path = pathId
            ? TPath::Init(pathId, context.SS)
            : TPath::Resolve(workingDir, context.SS).Dive(name);
        {
            const auto checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderOperation();
            Strategy->Check(checks);

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Replications.contains(path.Base()->PathId));
        auto replication = context.SS->Replications.at(path.Base()->PathId);

        if (replication->AlterVersion == 0) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "Replication is not created yet");
            return result;
        }

        if (replication->AlterData) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "There's another Alter in flight");
            return result;
        }

        const bool registerChangefeeds = op.HasManagesChangefeeds();
        const bool hasAlter = op.HasConfig() || op.HasState() || op.HasAlterTransfer();
        if (registerChangefeeds) {
            const bool internalReplication = Transaction.GetInternal() && path.Base()->IsReplication();
            if (!internalReplication || !op.HasChangefeedDiscoveryRevision() || hasAlter) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "Invalid changefeed registration");
                return result;
            }
            if (replication->Description.GetState().HasDone()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Replication is already DONE");
                return result;
            }
            const auto& current = replication->Description;
            if (op.GetChangefeedDiscoveryRevision() < current.GetChangefeedDiscoveryRevision()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Obsolete changefeed discovery");
                return result;
            }
            if (op.GetChangefeedDiscoveryRevision() == current.GetChangefeedDiscoveryRevision()
                && op.GetManagesChangefeeds() == current.GetManagesChangefeeds())
            {
                result->SetStatus(NKikimrScheme::StatusSuccess);
                return result;
            }
        } else if (!hasAlter) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Empty alter");
            return result;
        }

        if (op.HasConfig() && op.HasState()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                "It is not allowed to change both settings and the state of the replication in the same query. Please submit separate queries for each action");
            return result;
        }

        if (op.HasState() && !ValidateAlterState(*result, replication->Description, op.GetState())) {
            return result;
        }

        // Only the controller reports its fallback to the fixed set of targets, in any state.
        const bool schemaSyncFallback = op.HasConfig() && op.GetConfig().HasSchemaSync();
        if (schemaSyncFallback && !IsSchemaSyncFallback(op)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Schema sync can only be set when creating replication");
            return result;
        }

        if (op.HasConfig() && !schemaSyncFallback && !ValidateAlterConfig(*result, replication->Description, op.GetConfig())) {
            return result;
        }

        if (!Strategy->Validate(*result, op, context)) {
            return result;
        }

        // Validate the effective connection before CreateNextVersion installs AlterData.
        NKikimrReplication::TConnectionParams params;
        if (op.GetConfig().HasSrcConnectionParams()
            && !MergeSourceConnection(*result, replication->Description.GetConfig().GetSrcConnectionParams(),
                op.GetConfig().GetSrcConnectionParams(), params))
        {
            return result;
        }

        auto alterData = replication->CreateNextVersion();
        if (registerChangefeeds) {
            alterData->Description.SetManagesChangefeeds(op.GetManagesChangefeeds());
            alterData->Description.SetChangefeedDiscoveryRevision(op.GetChangefeedDiscoveryRevision());
        }

        if (op.HasState()) {
            alterData->Description.MutableState()->CopyFrom(op.GetState());
        }

        if (schemaSyncFallback && alterData->Description.GetConfig().HasSchemaSync()) {
            auto& schemaSync = *alterData->Description.MutableConfig()->MutableSchemaSync();
            schemaSync.SetEnabled(false);
            schemaSync.ClearFollowTopics();
        }

        if (op.GetConfig().HasSrcConnectionParams()) {
            alterData->Description.MutableConfig()->MutableSrcConnectionParams()->Swap(&params);
        }

        auto transferSetter = [&](const TString& name, auto&& action) {
            auto& oldConf = *(alterData->Description.MutableConfig());
            if (!oldConf.HasTransferSpecific()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    TStringBuilder() << "Change " << name << " allowed only for transfer");
                return false;
            }
            action(*oldConf.MutableTransferSpecific());
            return true;
        };

        if (op.HasAlterTransfer()) {
            if (op.GetAlterTransfer().HasTransformLambda()) {
                if (!transferSetter("TransformLambda", [&](NKikimrReplication::TReplicationConfig::TTransferSpecific& specific) -> void {
                    specific.MutableTarget()->SetTransformLambda(op.GetAlterTransfer().GetTransformLambda());
                })) {
                    return result;
                }
            }

            if (op.GetAlterTransfer().HasFlushIntervalMilliSeconds()) {
                if (!transferSetter("FlushInterval", [&](NKikimrReplication::TReplicationConfig::TTransferSpecific& specific) -> void {
                    specific.MutableBatching()->SetFlushIntervalMilliSeconds(op.GetAlterTransfer().GetFlushIntervalMilliSeconds());
                })) {
                    return result;
                }
            }

            if (op.GetAlterTransfer().HasBatchSizeBytes()) {
                if (!transferSetter("BatchSize", [&](NKikimrReplication::TReplicationConfig::TTransferSpecific& specific) -> void {
                    specific.MutableBatching()->SetBatchSizeBytes(op.GetAlterTransfer().GetBatchSizeBytes());
                })) {
                    return result;
                }
            }

            if (op.GetAlterTransfer().HasDirectoryPath()) {
                if (!transferSetter("DirectoryPath", [&](NKikimrReplication::TReplicationConfig::TTransferSpecific& specific) -> void {
                    specific.MutableTarget()->SetDirectoryPath(op.GetAlterTransfer().GetDirectoryPath());
                })) {
                    return result;
                }
            }
        }

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, TTxState::TxAlterReplication, path.Base()->PathId);
        if (registerChangefeeds) {
            txState.State = TTxState::Propose;
        } else {
            txState.Shards.emplace_back(replication->AlterData->ControllerShardIdx,
                ETabletType::ReplicationController, TTxState::ConfigureParts);
            txState.State = NextState();
        }

        path.Base()->LastTxId = OperationId.GetTxId();
        path.Base()->PathState = TPathElement::EPathState::EPathStateAlter;

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistReplicationAlter(db, path.Base()->PathId, *replication->AlterData);
        context.SS->PersistTxState(db, OperationId);

        context.OnComplete.ActivateTx(OperationId);

        SetState(txState.State);
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TAlterReplication");
    }

    void AbortUnsafe(TTxId txId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterReplication AbortUnsafe",
            {"schemeshard", context.SS->TabletID()},
            {"operationId", OperationId},
            {"txId", txId},
        );
        context.OnComplete.DoneOperation(OperationId);
    }

private:
    const IStrategy* Strategy;

}; // TAlterReplication

} // anonymous

ISubOperation::TPtr CreateAlterReplication(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterReplication>(id, tx, &ReplicationStrategy);
}

ISubOperation::TPtr CreateAlterReplication(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TAlterReplication>(id, state, &ReplicationStrategy);
}

ISubOperation::TPtr CreateAlterTransfer(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterReplication>(id, tx, &TransferStrategy);
}

ISubOperation::TPtr CreateAlterTransfer(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TAlterReplication>(id, state, &TransferStrategy);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
