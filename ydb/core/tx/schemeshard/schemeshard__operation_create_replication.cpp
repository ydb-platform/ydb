#include "schemeshard__op_traits.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/util/s3_uri/s3_uri.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/util/proto_duration.h>
#include <ydb/library/actors/core/log.h>

#include <yql/essentials/public/udf/udf_data_type.h>

#include <google/protobuf/util/time_util.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

struct IStrategy {
    virtual TPathElement::EPathType GetPathType() const = 0;
    virtual bool Validate(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const TOperationContext& context) const = 0;
    virtual bool ValidateNewPath(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc) const = 0;
    virtual void Proccess(NKikimrReplication::TReplicationConfig& config, const TString& owner) const = 0;
};

// Root kinds are not checked here: the source is another cluster, the controller checks them.
bool QualifiesForSchemaSync(const NKikimrReplication::TReplicationConfig& config) {
    using TConfig = NKikimrReplication::TReplicationConfig;
    const auto& flags = AppData()->FeatureFlags;
    const auto bootstrap = config.GetBootstrap();
    return flags.GetEnableAsyncReplicationSchemaSync()
        && flags.GetEnableAsyncReplicationSchemaChanges()
        && config.GetConsistencySettings().HasRow()
        && config.GetInitialScan()
        && (bootstrap == TConfig::BOOTSTRAP_MODE_UNSPECIFIED || bootstrap == TConfig::BOOTSTRAP_MODE_SCAN)
        && !config.GetSrcConnectionParams().GetEndpoint().empty()
        && config.HasSpecific()
        && config.GetSpecific().TargetsSize() > 0;
}

struct TReplicationStrategy : public IStrategy {
    TPathElement::EPathType GetPathType() const override {
        return TPathElement::EPathType::EPathTypeReplication;
    };

    bool Validate(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const TOperationContext&) const override {
        if (!AppData()->FeatureFlags.GetEnableReplication()) {
            result.SetError(NKikimrScheme::StatusPreconditionFailed, "Asynchronous replication is disabled");
            return true;
        }
        if (desc.GetConfig().HasTransferSpecific()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Wrong replication configuration");
            return true;
        }
        if (desc.HasState()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Cannot create replication with explicit state");
            return true;
        }

        if (desc.GetConfig().HasAvailabilityPeriod()) {
            const auto& period = desc.GetConfig().GetAvailabilityPeriod();
            if (period.HasDuration()) {
                const auto& duration = period.GetDuration();
                if (!google::protobuf::util::TimeUtil::IsDurationValid(duration)
                    || duration.seconds() < 0 || duration.nanos() < 0
                    || (duration.seconds() == 0 && duration.nanos() == 0))
                {
                    result.SetError(NKikimrScheme::StatusInvalidParameter,
                        "Availability period must be a positive, representable duration");
                    return true;
                }

                if (GetDuration(duration).MicroSeconds() >= NYql::NUdf::MAX_TIMESTAMP) {
                    result.SetError(NKikimrScheme::StatusInvalidParameter,
                        "Availability period cannot be represented as SQL Interval after rounding to milliseconds");
                    return true;
                }
            } else if (!period.HasUnlimited()) {
                result.SetError(NKikimrScheme::StatusInvalidParameter, "Availability period is not set");
                return true;
            }
        }

        return false;
    }

    bool ValidateNewPath(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc) const override {
        if (desc.GetConfig().GetConsistencySettings().HasGlobal() && !AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning()) {
            result.SetError(NKikimrScheme::StatusPreconditionFailed, "Asynchronous replication with GLOBAL consistency level is disabled (EnableCdcKeyRangePartitioning)");
            return true;
        }

        return false;
    }

    void Proccess(NKikimrReplication::TReplicationConfig& config, const TString&) const override {
        if (!config.HasAvailabilityPeriod()) {
            config.MutableAvailabilityPeriod()->MutableUnlimited();
        } else if (config.GetAvailabilityPeriod().HasDuration()) {
            auto& duration = *config.MutableAvailabilityPeriod()->MutableDuration();
            SetDuration(GetDuration(duration), duration);
        }
    }
};

struct TTransferStrategy : public IStrategy {
    TPathElement::EPathType GetPathType() const override {
        return TPathElement::EPathType::EPathTypeTransfer;
    };

    bool Validate(TProposeResponse& result, const NKikimrSchemeOp::TReplicationDescription& desc, const TOperationContext& context) const override {
        if (!desc.GetConfig().HasTransferSpecific()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Wrong transfer configuration");
            return true;
        }
        if (desc.GetConfig().HasAvailabilityPeriod()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Availability period is only supported for replication");
            return true;
        }
        if (desc.HasState()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Cannot create transfer with explicit state");
            return true;
        }

        const auto& batching = desc.GetConfig().GetTransferSpecific().GetBatching();
        if (batching.HasBatchSizeBytes() && batching.GetBatchSizeBytes() > 1_GB) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Batch size must be less than or equal to 1Gb");
            return true;
        }
        if (batching.HasFlushIntervalMilliSeconds() && batching.GetFlushIntervalMilliSeconds() < TDuration::Seconds(1).MilliSeconds()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Flush interval must be greater than or equal to 1 second");
            return true;
        }
        if (batching.HasFlushIntervalMilliSeconds() && batching.GetFlushIntervalMilliSeconds() > TDuration::Hours(24).MilliSeconds()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, "Flush interval must be less than or equal to 24 hours");
            return true;
        }

        const auto& target = desc.GetConfig().GetTransferSpecific().GetTarget();
        auto targetPath = TPath::Resolve(target.GetDstPath(), context.SS);
        if (!targetPath.IsResolved() || targetPath.IsUnderDeleting() || targetPath->IsUnderMoving() || targetPath.IsDeleted()) {
            result.SetError(NKikimrScheme::StatusNotAvailable, TStringBuilder() << "The transfer destination path '" << target.GetDstPath() << "' not found");
            return true;
        }
        if (!targetPath->IsColumnTable() && !targetPath->IsTable()) {
            result.SetError(NKikimrScheme::StatusNotAvailable, TStringBuilder() << "The transfer destination path '" << target.GetDstPath() << "' isn`t a table");
            return true;
        }

        if (target.HasDirectoryPath()) {
            auto directoryPath = TPath::Resolve(target.GetDirectoryPath(), context.SS);
            if (!directoryPath.IsResolved() || directoryPath.IsUnderDeleting() || directoryPath->IsUnderMoving() || directoryPath.IsDeleted()) {
                result.SetError(NKikimrScheme::StatusNotAvailable, TStringBuilder() << "The transfer destination directory path '" << target.GetDirectoryPath() << "' not found");
                return true;
            }
        }

        if (!AppData()->TransferWriterFactory) {
            result.SetError(NKikimrScheme::StatusNotAvailable, "The transfer is only available in the Enterprise version");
            return true;
        }

        return false;
    }

    bool ValidateNewPath(TProposeResponse&, const NKikimrSchemeOp::TReplicationDescription&) const override {
        return false;
    }

    void Proccess(NKikimrReplication::TReplicationConfig& config, const TString& owner) const override {
        config.MutableTransferSpecific()->SetRunAsUser(owner);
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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateReplication);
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
                auto ev = MakeHolder<NReplication::TEvController::TEvCreateReplication>();
                pathId.ToProto(ev->Record.MutablePathId());
                ev->Record.MutableOperationId()->SetTxId(ui64(OperationId.GetTxId()));
                ev->Record.MutableOperationId()->SetPartId(ui32(OperationId.GetSubTxId()));
                ev->Record.MutableConfig()->CopyFrom(alterData->Description.GetConfig());
                ev->Record.SetDatabase(TPath::Init(context.SS->RootPathId(), context.SS).PathString());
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

                YDB_LOG_DEBUG_CTX(context.Ctx, "Send TEvCreateReplication to controller",
                    {"tabletId", tabletId},
                    {"message", ev->ToString()},
                );
                context.OnComplete.BindMsgToPipe(OperationId, tabletId, pathId, ev.Release());
            }

            txState->ShardsInProgress.insert(shard.Idx);
        }

        return false;
    }

    bool HandleReply(NReplication::TEvController::TEvCreateReplicationResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
        const auto status = ev->Get()->Record.GetStatus();

        switch (status) {
        case NKikimrReplication::TEvCreateReplicationResult::SUCCESS:
        case NKikimrReplication::TEvCreateReplicationResult::ALREADY_EXISTS:
            break;
        default:
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring unexpected TEvCreateReplicationResult",
                {"tabletId", tabletId},
                {"status", static_cast<int>(status)},
            );
            return false;
        }

        auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateReplication);
        Y_ABORT_UNLESS(txState->State == TTxState::ConfigureParts);

        const auto shardIdx = context.SS->MustGetShardIdx(tabletId);
        if (!txState->ShardsInProgress.erase(shardIdx)) {
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring duplicate TEvCreateReplicationResult");
            return false;
        }

        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, txState->TargetPathId);

        if (!txState->ShardsInProgress.empty()) {
            return false;
        }

        NIceDb::TNiceDb db(context.GetDB());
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
            NReplication::TEvController::TEvCreateReplicationResult::EventType,
        });
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateReplication);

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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateReplication);
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        auto path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->Replications.contains(pathId));
        auto replication = context.SS->Replications.at(pathId);

        auto alterData = replication->AlterData;
        Y_ABORT_UNLESS(alterData);

        NIceDb::TNiceDb db(context.GetDB());

        path->StepCreated = step;
        context.SS->PersistCreateStep(db, pathId, step);

        context.SS->Replications.Set(pathId, alterData);
        context.SS->PersistReplicationAlterRemove(db, pathId);
        context.SS->PersistReplication(db, pathId, *alterData);

        Y_ABORT_UNLESS(context.SS->PathsById.contains(path->ParentPathId));
        auto parentPath = context.SS->PathsById.at(path->ParentPathId);

        ++parentPath->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentPath);

        context.SS->ClearDescribePathCaches(parentPath);
        context.OnComplete.PublishToSchemeBoard(OperationId, parentPath->PathId);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

private:
   const TOperationId OperationId;

}; // TPropose

class TCreateReplication: public TSubOperation {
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

public:
    using TSubOperation::TSubOperation;

    virtual const char* Name() const override final { return "TCreateReplication"; }

    explicit TCreateReplication(const TOperationId& id, TTxState::ETxState state, const IStrategy* strategy)
        : TSubOperation(id, state)
        , Strategy(strategy)
    {
    }

    explicit TCreateReplication(const TOperationId& id, const TTxTransaction& tx, const IStrategy* strategy)
        : TSubOperation(id, tx)
        , Strategy(strategy)
    {
    }

    // Normalizes the prefix as the export does, so the controller finds what the export wrote.
    static bool ValidateBootstrapStorage(NKikimrReplication::TBootstrapStorageSettings& storage,
            TProposeResponse& result, const TOperationContext& context)
    {
        if (storage.HasPrefix()) {
            TString normalized, error;
            if (!NBackup::TryNormalizeObjectPrefix(storage.GetPrefix(), normalized, error)) {
                result.SetError(NKikimrScheme::StatusInvalidParameter,
                    TStringBuilder() << "BOOTSTRAP_PREFIX " << error);
                return false;
            }
            storage.SetPrefix(normalized);
        }

        const auto& path = storage.GetExternalDataSource().GetPath();
        const auto eds = TPath::Resolve(path, context.SS);
        {
            const auto checks = eds.Check();
            checks
                .NotEmpty(NKikimrScheme::StatusInvalidParameter)
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsExternalDataSource()
                .NotUnderOperation();
            if (!checks) {
                result.SetError(checks.GetStatus(), TStringBuilder() << "BOOTSTRAP_STORAGE: " << checks.GetError());
                return false;
            }
        }

        const auto info = context.SS->ExternalDataSources.Value(eds->PathId, nullptr);
        if (!info || info->SourceType != "ObjectStorage") {
            result.SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << path << "' must be an external data source of type ObjectStorage");
            return false;
        }
        if (!info->Auth.HasAws()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << path << "' must use AUTH_METHOD = 'AWS'");
            return false;
        }

        // The location is pinned, not the credentials: those may be rotated.
        auto uri = NS3::TS3Uri::ParseUri(info->Location);
        if (uri.IsFail()) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << path << "': " << uri.GetErrorMessage());
            return false;
        }
        if (const auto& folder = uri->GetFolder(); folder && *folder) {
            result.SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "BOOTSTRAP_STORAGE '" << path << "' LOCATION must be scheme://host[:port]/bucket with no further path");
            return false;
        }
        auto& pin = *storage.MutableExternalDataSource();
        eds->PathId.ToProto(pin.MutablePathId());
        TString endpoint = uri->GetHost();
        if (const auto port = uri->GetPort()) {
            endpoint += TStringBuilder() << ':' << *port;
        }
        pin.SetEndpoint(endpoint);
        pin.SetBucket(uri->GetBucket());
        pin.SetUseHttps(uri->GetScheme() != NKikimrSchemeOp::TS3Settings::HTTP);
        NKikimrSchemeOp::TS3Settings addressing;
        uri->FillSettings(addressing);
        pin.SetUseVirtualAddressing(addressing.GetUseVirtualAddressing());
        return true;
    }

    THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        auto desc = Transaction.GetReplication();
        const auto& name = desc.GetName();
        const auto& acl = Transaction.GetModifyACL().GetDiffACL();
        const auto acceptExisted = !Transaction.GetFailOnExist();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", workingDir + "/" + name},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(context.SS->SelfTabletId()));

        const auto parentPath = TPath::Resolve(workingDir, context.SS);
        {
            const auto checks = parentPath.Check();
            checks
                .NotEmpty()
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

        if (Strategy->Validate(*result, desc, context)) {
            return result;
        }

        auto path = parentPath.Child(name, TPath::TSplitChildTag{});
        {
            const auto checks = path.Check();
            checks
                .IsAtLocalSchemeShard();

            if (path.IsResolved()) {
                checks
                    .IsResolved()
                    .NotUnderDeleting()
                    .FailOnExist(Strategy->GetPathType(), acceptExisted);
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (checks) {
                checks
                    .IsValidLeafName(context.UserToken.Get())
                    .DepthLimit()
                    .PathsLimit()
                    .DirChildrenLimit()
                    .ShardsLimit(1)
                    .IsValidACL(acl);
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (path.IsResolved()) {
                    result->SetPathCreateTxId(ui64(path->CreateTxId));
                    result->SetPathId(path->PathId.LocalPathId);
                }

                return result;
            }
        }

        if (Strategy->ValidateNewPath(*result, desc)) {
            return result;
        }

        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        TChannelsBindings channelsBindings;
        if (!context.SS->ResolveTabletChannels(0, parentPath.GetPathIdForDomain(), channelsBindings)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                "Unable to construct channel binding for replication controller with the storage pool");
            return result;
        }

        const auto& connectionParams = desc.GetConfig().GetSrcConnectionParams();
        if (desc.GetConfig().HasConsumerName()) {
            if (desc.GetConfig().GetConsumerName().empty()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "CONSUMER must not be empty");
                return result;
            }
            if (desc.GetConfig().HasTransferSpecific()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "CONSUMER is not supported for transfers; use the transfer's CONSUMER option");
                return result;
            }
        }
        if (connectionParams.HasCaCert() && !connectionParams.GetEnableSsl()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "CA_CERT has no effect in non-secure mode");
            return result;
        }

        const bool autoImport = desc.GetConfig().HasBootstrap()
            && desc.GetConfig().GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_AUTO_IMPORT;
        if (!autoImport && desc.GetConfig().HasBootstrapStorage()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                "BOOTSTRAP_STORAGE is only supported with BOOTSTRAP = 'AUTO_IMPORT'");
            return result;
        }

        // Validated before MaterializeLeaf, which would leave a refused path behind.
        if (desc.GetConfig().HasBootstrap()) {
            // Before the storage is resolved, so a transfer cannot probe an external data source.
            if (desc.GetConfig().HasTransferSpecific()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "BOOTSTRAP is not supported for a transfer");
                return result;
            }
            const auto bootstrap = desc.GetConfig().GetBootstrap();
            const bool scans = bootstrap == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SCAN;
            const bool switchover = bootstrap == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER;

            if (autoImport) {
                if (!AppData()->FeatureFlags.GetEnableAsyncReplicationBootstrap()) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed,
                        "BOOTSTRAP = 'AUTO_IMPORT' is not supported: EnableAsyncReplicationBootstrap is off");
                    return result;
                }
                if (!desc.GetConfig().HasBootstrapStorage()) {
                    result->SetError(NKikimrScheme::StatusInvalidParameter,
                        "BOOTSTRAP = 'AUTO_IMPORT' requires BOOTSTRAP_STORAGE");
                    return result;
                }
                // A local source cannot export.
                if (connectionParams.GetEndpoint().empty()) {
                    result->SetError(NKikimrScheme::StatusInvalidParameter,
                        "BOOTSTRAP = 'AUTO_IMPORT' requires a remote source endpoint");
                    return result;
                }
                if (!ValidateBootstrapStorage(*desc.MutableConfig()->MutableBootstrapStorage(), *result, context)) {
                    return result;
                }
                // Unread feed records past a finite period would expire before a long bootstrap hands over.
                if (desc.GetConfig().GetAvailabilityPeriod().HasDuration()) {
                    result->SetError(NKikimrScheme::StatusInvalidParameter,
                        "BOOTSTRAP = 'AUTO_IMPORT' requires AVAILABILITY_PERIOD = 'UNLIMITED'");
                    return result;
                }
            }

            // BOOTSTRAP names what INITIAL_SCAN only implied. Both may be given, but not with
            // contradictory meanings.
            if (desc.GetConfig().HasInitialScan() && desc.GetConfig().GetInitialScan() != scans) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "BOOTSTRAP and INITIAL_SCAN contradict each other");
                return result;
            }
            // A switchover demotes tables the replication did not create, bypassing every
            // protection a replica table has, so it needs a real cluster administrator. "All
            // users are admins by default" does not count, as for an index implementation
            // table alter.
            const bool clusterAdmin = IsAdministrator(AppData(), context.UserToken.Get())
                && !AppData()->AdministrationAllowedSIDs.empty();
            if (switchover && !clusterAdmin) {
                result->SetError(NKikimrScheme::StatusAccessDenied,
                    "BOOTSTRAP = 'SWITCHOVER' requires a cluster administrator");
                return result;
            }
        }

        path.MaterializeLeaf(owner);
        path->CreateTxId = OperationId.GetTxId();
        path->LastTxId = OperationId.GetTxId();
        path->PathState = TPathElement::EPathState::EPathStateCreate;
        path->PathType = Strategy->GetPathType();
        result->SetPathId(path->PathId.LocalPathId);

        IncAliveChildrenDirect(OperationId, parentPath, context); // for correct discard of ChildrenExist prop
        parentPath.DomainInfo()->IncPathsInside(context.SS);

        if (connectionParams.GetCredentialsCase() == NKikimrReplication::TConnectionParams::CREDENTIALS_NOT_SET) {
            desc.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken(BUILTIN_ACL_ROOT);
        }

        if (desc.GetConfig().GetConsistencySettings().GetLevelCase() == NKikimrReplication::TConsistencySettings::LEVEL_NOT_SET) {
            desc.MutableConfig()->MutableConsistencySettings()->MutableRow();
        }

        Strategy->Proccess(*desc.MutableConfig(), owner);

        if (desc.GetConfig().HasBootstrap()) {
            desc.MutableConfig()->SetInitialScan(
                desc.GetConfig().GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SCAN);
        }

        if (desc.GetConfig().HasTransferSpecific()) {
            desc.MutableConfig()->ClearInitialScan();
        } else if (!desc.GetConfig().HasInitialScan()) {
            desc.MutableConfig()->SetInitialScan(AppData()->ReplicationConfig.GetInitialScan());
        }
        if (QualifiesForSchemaSync(desc.GetConfig())) {
            auto& schemaSync = *desc.MutableConfig()->MutableSchemaSync();
            schemaSync.SetEnabled(true);
            if (AppData()->FeatureFlags.GetEnableTopicReplication()) {
                schemaSync.SetFollowTopics(true);
            } else {
                schemaSync.ClearFollowTopics();
            }
        } else {
            desc.MutableConfig()->ClearSchemaSync();
        }
        // A switchover has nothing to wait for: its destination tables already hold the data.
        const bool startsWorking = desc.GetConfig().GetInitialScan()
            || desc.GetConfig().GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER;
        if (startsWorking) {
            desc.MutableState()->MutableStandBy();
        } else {
            desc.MutableState()->MutablePaused();
        }
        if (autoImport) {
            desc.SetBootstrapPending(true);
        }
        const auto& storagePin = desc.GetConfig().GetBootstrapStorage().GetExternalDataSource();
        const auto storagePathId = storagePin.HasPathId() ? TPathId::FromProto(storagePin.GetPathId()) : TPathId();
        auto replication = TReplicationInfo::Create(std::move(desc));
        context.SS->Replications.Set(path->PathId, replication);
        context.SS->TabletCounters->Simple()[COUNTER_REPLICATION_COUNT].Add(1);

        replication->AlterData->ControllerShardIdx = context.SS->RegisterShardInfo(
            TShardInfo::ReplicationControllerInfo(OperationId.GetTxId(), path->PathId)
                .WithBindedChannels(channelsBindings));
        context.SS->TabletCounters->Simple()[COUNTER_REPLICATION_CONTROLLER_COUNT].Add(1);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, TTxState::TxCreateReplication, path->PathId);
        txState.Shards.emplace_back(replication->AlterData->ControllerShardIdx,
            ETabletType::ReplicationController, TTxState::CreateParts);
        txState.State = TTxState::CreateParts;

        path->IncShardsInside();
        parentPath.DomainInfo()->AddInternalShards(txState, context.SS);

        if (parentPath->HasActiveChanges()) {
            const auto parentTxId = parentPath->PlannedToCreate() ? parentPath->CreateTxId : parentPath->LastTxId;
            context.OnComplete.Dependence(parentTxId, OperationId.GetTxId());
        }

        // Undo-safety contract: the first direct DB write follows — from here
        // on this Propose is undo-unsafe. Single-part suboperation only
        // (enforced at ignite time in ProcessOperationParts): a failed propose
        // aborts the whole transaction and the txc rolls everything back.
        // All validations MUST stay above this line — a SetError/return after
        // it would leave unreverted memory changes.
        NIceDb::TNiceDb db(context.GetDB());

        if (!acl.empty()) {
            path->ApplyACL(acl);
        }
        context.SS->PersistPath(db, path->PathId);

        context.SS->PersistReplication(db, path->PathId, *replication);
        context.SS->PersistReplicationAlter(db, path->PathId, *replication->AlterData);
        if (storagePathId) {
            // Referenced like an external table's source, so it cannot be dropped while the replication exists.
            context.SS->PersistReplicationStorageReference(db, storagePathId, path);
            context.OnComplete.PublishToSchemeBoard(OperationId, storagePathId);
        }

        Y_ABORT_UNLESS(txState.Shards.size() == 1);
        for (const auto& shard : txState.Shards) {
            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
            const TShardInfo& shardInfo = context.SS->ShardInfos.at(shard.Idx);

            if (shard.Operation == TTxState::CreateParts) {
                context.SS->PersistShardMapping(db, shard.Idx, InvalidTabletId, path->PathId, OperationId.GetTxId(), shard.TabletType);
                context.SS->PersistChannelsBinding(db, shard.Idx, shardInfo.BindedChannels);
            }
        }

        context.SS->ChangeTxState(db, OperationId, txState.State);
        context.SS->PersistTxState(db, OperationId);
        context.SS->PersistUpdateNextPathId(db);
        context.SS->PersistUpdateNextShardIdx(db);

        ++parentPath->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentPath.Base());

        context.SS->ClearDescribePathCaches(parentPath.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, parentPath->PathId);

        context.SS->ClearDescribePathCaches(path.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TCreateReplication");
    }

    void AbortUnsafe(TTxId txId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TCreateReplication AbortUnsafe",
            {"operationId", OperationId},
            {"txId", txId},
            {"schemeshard", context.SS->TabletID()},
        );
        context.OnComplete.DoneOperation(OperationId);
    }

private:
    const IStrategy* Strategy;

}; // TCreateReplication

} // anonymous

using TReplicationTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpCreateReplication>;
using TTransferTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpCreateTransfer>;

namespace NOperation {

template <>
std::optional<TString> GetTargetName<TReplicationTag>(TReplicationTag, const TTxTransaction& tx) {
    return tx.GetReplication().GetName();
}

template <>
bool SetName<TReplicationTag>(TReplicationTag, TTxTransaction& tx, const TString& name) {
    tx.MutableReplication()->SetName(name);
    return true;
}

template <>
std::optional<TString> GetTargetName<TTransferTag>(TTransferTag, const TTxTransaction& tx) {
    return tx.GetReplication().GetName();
}

template <>
bool SetName<TTransferTag>(TTransferTag, TTxTransaction& tx, const TString& name) {
    tx.MutableReplication()->SetName(name);
    return true;
}

} // namespace NOperation

ISubOperation::TPtr CreateNewReplication(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TCreateReplication>(id, tx, &ReplicationStrategy);
}

ISubOperation::TPtr CreateNewReplication(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TCreateReplication>(id, state, &ReplicationStrategy);
}

ISubOperation::TPtr CreateNewTransfer(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TCreateReplication>(id, tx, &TransferStrategy);
}

ISubOperation::TPtr CreateNewTransfer(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TCreateReplication>(id, state, &TransferStrategy);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
