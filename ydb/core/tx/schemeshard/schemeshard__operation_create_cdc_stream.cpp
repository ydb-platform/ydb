#include "schemeshard__operation_create_cdc_stream.h"

#include "common/validation.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_cdc_stream_common.h"
#include "schemeshard_impl.h"

#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace NCdc {

namespace {

TCdcStreamAccess GetStreamAccess(const TTxTransaction& tx) {
    const auto& stream = tx.GetCreateCdcStream().GetStreamDescription();
    TCdcStreamAccess access;
    access.Internal = tx.GetInternal();
    access.Disabled = stream.GetState() == NKikimrSchemeOp::ECdcStreamStateDisabled;
    if (tx.HasExpectedReplicationOwnerPathId()) {
        access.ExpectedOwner = TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId());
    }
    return access;
}

bool IsReplicationSupport(const NKikimrSchemeOp::TCdcStreamDescription& streamDesc, const TString& capability) {
    for (auto& attribute : streamDesc.GetUserAttributes()) {
        if (attribute.GetKey() == ATTR_ASYNC_REPLICATION) {
            if (!attribute.HasValue()) {
                break;
            }

            NJson::TJsonValue result;
            if (!NJson::ReadJsonFastTree(attribute.GetValue(), &result)) {
                break;
            }

            auto map = result.GetMap();
            return map[capability].GetBoolean();
        }
    }

    return false;
}

bool IsAsyncReplicationStream(const NKikimrSchemeOp::TCdcStreamDescription& streamDesc) {
    return AnyOf(streamDesc.GetUserAttributes(), [](const auto& attribute) {
        return attribute.GetKey() == ATTR_ASYNC_REPLICATION;
    });
}

bool SupportsKeyRangePartitioning(const NKikimrSchemeOp::TCreateCdcStream& op) {
    const auto& streamDesc = op.GetStreamDescription();
    if (IsAsyncReplicationStream(streamDesc)) {
        return IsReplicationSupport(streamDesc, "supports_key_range_autopartitioning");
    }

    const bool isAutoPartitioningDisabled = op.HasTopicAutoPartitioning() && !op.GetTopicAutoPartitioning();
    return !isAutoPartitioningDisabled;
}

bool ShouldUseKeyRangePartitioning(
    const NKikimrSchemeOp::TCreateCdcStream& op,
    ui64 tablePartitionCount,
    ui64 maxShardsInPath,
    const TFeatureFlags& featureFlags)
{
    if (!featureFlags.GetEnableCdcKeyRangePartitioning() || !SupportsKeyRangePartitioning(op)) {
        return false;
    }

    const auto& streamDesc = op.GetStreamDescription();
    const bool requiresKeyRange = IsAsyncReplicationStream(streamDesc) && streamDesc.GetResolvedTimestampsIntervalMs() > 0;
    const TCdcPqPartParams keyRangeParams{.TotalGroupCount = static_cast<ui32>(tablePartitionCount)};
    return requiresKeyRange || keyRangeParams.ShardsToCreate() <= maxShardsInPath;
}

class TPropose: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TPropose"; }

    explicit TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateCdcStream);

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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateCdcStream);
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        auto path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->CdcStreams.contains(pathId));
        auto stream = context.SS->CdcStreams.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        path->StepCreated = step;
        context.SS->PersistCreateStep(db, pathId, step);

        context.SS->PersistCdcStream(db, pathId);
        context.SS->CdcStreams.Set(pathId, stream->AlterData);

        context.SS->TabletCounters->Simple()[COUNTER_CDC_STREAMS_COUNT].Add(1);
        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

private:
    const TOperationId OperationId;

}; // TPropose

class TNewCdcStream: public TSubOperation {
    static TTxState::ETxState NextState() {
        return TTxState::Propose;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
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

    virtual const char* Name() const override final { return "TNewCdcStream"; }

    THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        const auto& op = Transaction.GetCreateCdcStream();
        const auto& streamDesc = op.GetStreamDescription();
        const auto& streamName = streamDesc.GetName();
        const auto acceptExisted = !Transaction.GetFailOnExist();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"stream", workingDir + "/" + streamName},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), context.SS->TabletID());

        const auto tablePath = TPath::Resolve(workingDir, context.SS);
        {
            const auto checks = tablePath.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsTable()
                .NotBackupTable()
                .NotUnderDeleting()
                .CanCreateCdcStream(GetStreamAccess(Transaction));

            if (checks && !tablePath.IsInsideTableIndexPath()) {
                checks.IsCommonSensePath();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        auto streamPath = tablePath.Child(streamName);
        {
            const auto checks = streamPath.Check();
            checks
                .IsAtLocalSchemeShard();

            if (streamPath.IsResolved()) {
                checks
                    .IsResolved()
                    .NotUnderDeleting()
                    .FailOnExist(TPathElement::EPathType::EPathTypeCdcStream, acceptExisted);
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (checks) {
                checks
                    .IsValidLeafName(context.UserToken.Get())
                    .PathsLimit()
                    .DirChildrenLimit();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (streamPath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(streamPath.Base()->CreateTxId));
                    result->SetPathId(streamPath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        switch (streamDesc.GetMode()) {
        case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
        case NKikimrSchemeOp::ECdcStreamModeNewImage:
        case NKikimrSchemeOp::ECdcStreamModeOldImage:
        case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages:
        case NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup:
            break;
        case NKikimrSchemeOp::ECdcStreamModeUpdate:
            if (streamDesc.GetFormat() == NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "DYNAMODB_STREAMS_JSON format incompatible with specified stream mode");
                return result;
            }
            if (streamDesc.GetFormat() == NKikimrSchemeOp::ECdcStreamFormatDebeziumJson) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "DEBEZIUM_JSON format incompatible with specified stream mode");
                return result;
            }
            break;
        default:
            result->SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "Invalid stream mode: " << static_cast<ui32>(streamDesc.GetMode()));
            return result;
        }

        switch (streamDesc.GetFormat()) {
        case NKikimrSchemeOp::ECdcStreamFormatProto:
        case NKikimrSchemeOp::ECdcStreamFormatJson:
            break;
        case NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson:
            if (!AppData()->FeatureFlags.GetEnableChangefeedDynamoDBStreamsFormat()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed,
                    "DYNAMODB_STREAMS_JSON format is not supported yet");
                return result;
            }
            if (tablePath.Base()->DocumentApiVersion < 1) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "DYNAMODB_STREAMS_JSON format incompatible with non-document table");
                return result;
            }
            break;
        case NKikimrSchemeOp::ECdcStreamFormatDebeziumJson:
            if (!AppData()->FeatureFlags.GetEnableChangefeedDebeziumJsonFormat()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed,
                    "DEBEZIUM_JSON format is not supported yet");
                return result;
            }
            break;
        default:
            result->SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "Invalid stream format: " << static_cast<ui32>(streamDesc.GetFormat()));
            return result;
        }

        switch (streamDesc.GetCompression()) {
        case NKikimrSchemeOp::ECdcStreamCompressionNone:
            if (streamDesc.HasCompressionLevel()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "COMPRESSION_LEVEL requires ZSTD compression");
                return result;
            }
            break;
        case NKikimrSchemeOp::ECdcStreamCompressionZstd:
            if (streamDesc.GetFormat() == NKikimrSchemeOp::ECdcStreamFormatProto) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "ZSTD compression is supported only for JSON changefeed formats");
                return result;
            }
            if (streamDesc.HasCompressionLevel()
                    && (streamDesc.GetCompressionLevel() < 1 || streamDesc.GetCompressionLevel() > 22)) {
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "ZSTD compression level must be in range [1, 22]");
                return result;
            }
            break;
        default:
            result->SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder()
                << "Invalid compression codec: " << static_cast<ui32>(streamDesc.GetCompression()));
            return result;
        }

        if (streamDesc.HasPartitioningMode()) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed,
                "PartitioningMode is assigned by SchemeShard and cannot be set in a request");
            return result;
        }

        if (!streamDesc.GetAwsRegion().empty()) {
            switch (streamDesc.GetFormat()) {
            case NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson:
                break;
            default:
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "AWS_REGION option incompatible with specified stream format");
                return result;
            }
        }

        if (streamDesc.GetVirtualTimestamps()) {
            switch (streamDesc.GetFormat()) {
            case NKikimrSchemeOp::ECdcStreamFormatProto:
            case NKikimrSchemeOp::ECdcStreamFormatJson:
                break;
            default:
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "VIRTUAL_TIMESTAMPS incompatible with specified stream format");
                return result;
            }
        }

        if (streamDesc.GetResolvedTimestampsIntervalMs()) {
            switch (streamDesc.GetFormat()) {
            case NKikimrSchemeOp::ECdcStreamFormatProto:
            case NKikimrSchemeOp::ECdcStreamFormatJson:
                break;
            default:
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "RESOLVED_TIMESTAMPS incompatible with specified stream format");
                return result;
            }
        }

        if (streamDesc.GetSchemaChanges()) {
            switch (streamDesc.GetFormat()) {
            case NKikimrSchemeOp::ECdcStreamFormatJson:
                break;
            default:
                result->SetError(NKikimrScheme::StatusInvalidParameter,
                    "SCHEMA_CHANGES incompatible with specified stream format");
                return result;
            }

            Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
            const auto& families = context.SS->Tables.at(tablePath.Base()->PathId)->PartitionConfig().GetColumnFamilies();
            for (const auto& family : families) {
                if (family.GetId() != 0 && family.GetName().empty()) {
                    result->SetError(NKikimrScheme::StatusInvalidParameter,
                        "SCHEMA_CHANGES requires names for non-default column families");
                    return result;
                }
            }
        }

        TString errStr;
        if (!context.SS->CheckLocks(tablePath.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        TUserAttributes::TPtr userAttrs = new TUserAttributes(1);
        if (!userAttrs->ApplyPatch(EUserAttributesOp::CreateChangefeed, streamDesc.GetUserAttributes(), errStr) ||
            !userAttrs->CheckLimits(errStr))
        {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
        const auto [partitioningMode, partitioningModeError] = ChoosePartitioningMode(op,
            context.SS->Tables.at(tablePath.Base()->PathId)->GetPartitions().size(),
            tablePath.DomainInfo()->GetSchemeLimits().MaxShardsInPath, AppData()->FeatureFlags);
        if (!partitioningMode) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, partitioningModeError);
            return result;
        }

        auto stream = TCdcStreamInfo::Create(streamDesc);
        Y_ABORT_UNLESS(stream);

        auto guard = context.DbGuard();
        const auto pathId = context.SS->AllocatePathId();
        context.MemChanges.GrabNewPath(context.SS, pathId);
        context.MemChanges.GrabPath(context.SS, tablePath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);
        context.MemChanges.GrabDomain(context.SS, streamPath.GetPathIdForDomain());
        context.MemChanges.GrabNewCdcStream(context.SS, pathId);

        context.DbChanges.PersistPath(pathId);
        context.DbChanges.PersistPath(tablePath.Base()->PathId);
        context.DbChanges.PersistApplyUserAttrs(pathId);
        context.DbChanges.PersistAlterCdcStream(pathId);
        context.DbChanges.PersistTxState(OperationId);

        streamPath.MaterializeLeaf(owner, pathId);
        result->SetPathId(pathId.LocalPathId);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, TTxState::TxCreateCdcStream, streamPath.Base()->PathId);
        txState.CdcPathId = streamPath.Base()->PathId;
        YDB_LOG_DEBUG_CTX(context.Ctx, "DoNewStream: Set CdcPathId",
            {"cdcPathId", streamPath.Base()->PathId},
            {"streamName", streamPath.Base()->Name},
        );
        txState.State = TTxState::Propose;

        streamPath.Base()->PathState = NKikimrSchemeOp::EPathStateCreate;
        streamPath.Base()->CreateTxId = OperationId.GetTxId();
        streamPath.Base()->LastTxId = OperationId.GetTxId();
        streamPath.Base()->PathType = TPathElement::EPathType::EPathTypeCdcStream;
        streamPath.Base()->UserAttrs->AlterData = userAttrs;

        context.SS->CdcStreams.Set(pathId, stream);

        stream->AlterData->PartitioningMode = *partitioningMode;

        streamPath.DomainInfo()->IncPathsInside(context.SS);
        IncAliveChildrenSafeWithUndo(OperationId, tablePath, context); // for correct discard of ChildrenExist prop

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId txId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TNewCdcStream AbortUnsafe",
            {"opId", OperationId},
            {"txId", txId},
        );
        context.OnComplete.DoneOperation(OperationId);
    }

}; // TNewCdcStream

class TConfigurePartsAtTable: public NCdcStreamState::TConfigurePartsAtTable {
protected:
    void FillNotice(const TPathId& pathId, NKikimrTxDataShard::TFlatSchemeTransaction& tx, TOperationContext& context) const override {
        auto& notice = *tx.MutableCreateCdcStreamNotice();
        NCdcStreamAtTable::FillNotice(pathId, context, notice);

        // Override table schema version with coordinated version from AlterData
        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        auto table = context.SS->Tables.at(pathId);
        table->InitAlterData(OperationId);
        notice.SetTableSchemaVersion(*table->AlterData->CoordinatedSchemaVersion);

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistAddAlterTable(db, pathId, table->AlterData);
    }

public:
    using NCdcStreamState::TConfigurePartsAtTable::TConfigurePartsAtTable;

}; // TConfigurePartsAtTable

class TProposeAtTableWithInitialScan: public NCdcStreamState::TProposeAtTable {
public:
    using NCdcStreamState::TProposeAtTable::TProposeAtTable;

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        if (!NCdcStreamState::TProposeAtTable::HandleReply(ev, context)) {
            return false;
        }

        const auto step = TStepId(ev->Get()->StepId);
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->SnapshotsStepIds[OperationId.GetTxId()] = step;
        context.SS->PersistSnapshotStepId(db, OperationId.GetTxId(), step);

        context.SS->TabletCounters->Simple()[COUNTER_SNAPSHOTS_COUNT].Add(1);
        return true;
    }

}; // TProposeAtTableWithInitialScan

class TDoneWithInitialScan: public TDone {
public:
    explicit TDoneWithInitialScan(const TOperationId& id)
        : TDone(id)
    {
        auto events = AllIncomingEvents();
        events.erase(TEvPrivate::TEvCompleteBarrier::EventType);
        IgnoreMessages(events);
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        context.OnComplete.Barrier(OperationId, "DoneBarrier");
        return false;
    }

    bool HandleReply(TEvPrivate::TEvCompleteBarrier::TPtr&, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        if (!TDone::Process(context)) {
            return false;
        }

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateCdcStreamAtTableWithInitialScan);
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        auto path = context.SS->PathsById.at(pathId);

        TMaybe<TPathId> streamPathId;
        for (const auto& [_, childPathId] : path->GetChildren()) {
            Y_ABORT_UNLESS(context.SS->PathsById.contains(childPathId));
            auto childPath = context.SS->PathsById.at(childPathId);

            if (childPath->CreateTxId != OperationId.GetTxId()) {
                continue;
            }

            Y_ABORT_UNLESS(childPath->IsCdcStream() && !childPath->Dropped());
            Y_ABORT_UNLESS(context.SS->CdcStreams.contains(childPathId));
            auto stream = context.SS->CdcStreams.at(childPathId);

            Y_ABORT_UNLESS(stream->State == TCdcStreamInfo::EState::ECdcStreamStateScan);
            Y_VERIFY_S(!streamPathId, "Too many cdc streams are planned to fill with initial scan"
                << ": found# " << *streamPathId
                << ", another# " << childPathId);
            streamPathId = childPathId;
        }

        if (AppData()->DisableCdcAutoSwitchingToReadyStateForTests) {
            return true;
        }

        Y_ABORT_UNLESS(streamPathId);
        context.OnComplete.Send(context.SS->SelfId(), new TEvPrivate::TEvRunCdcStreamScan(*streamPathId));

        return true;
    }

}; // TDoneWithInitialScan

class TNewCdcStreamAtTable: public TSubOperation {
    static TTxState::ETxState NextState() {
        return TTxState::ConfigureParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigurePartsAtTable>(OperationId);
        case TTxState::Propose:
            if (InitialScan) {
                return MakeHolder<TProposeAtTableWithInitialScan>(OperationId);
            } else {
                return MakeHolder<NCdcStreamState::TProposeAtTable>(OperationId);
            }
        case TTxState::ProposedWaitParts:
            return MakeHolder<NTableState::TProposedWaitParts>(OperationId);
        case TTxState::Done:
            if (InitialScan) {
                return MakeHolder<TDoneWithInitialScan>(OperationId);
            } else {
                return MakeHolder<TDone>(OperationId);
            }
        default:
            return nullptr;
        }
    }

public:
    virtual const char* Name() const override final { return "TNewCdcStreamAtTable"; }

    explicit TNewCdcStreamAtTable(TOperationId id, const TTxTransaction& tx, bool initialScan)
        : TSubOperation(id, tx)
        , InitialScan(initialScan)
    {
    }

    explicit TNewCdcStreamAtTable(TOperationId id, TTxState::ETxState state, bool initialScan)
        : TSubOperation(id, state)
        , InitialScan(initialScan)
    {
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        const auto& op = Transaction.GetCreateCdcStream();
        const auto& tableName = op.GetTableName();
        const auto& streamName = op.GetStreamDescription().GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"stream", workingDir + "/" + tableName + "/" + streamName},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), context.SS->TabletID());

        const auto workingDirPath = TPath::Resolve(workingDir, context.SS);
        {
            const auto checks = workingDirPath.Check();
            NCdcStreamAtTable::CheckWorkingDirOnPropose(
                checks,
                workingDirPath.IsTableIndex(Nothing(), false));
        }

        const auto tablePath = workingDirPath.Child(tableName);
        {
            const auto checks = tablePath.Check();
            NCdcStreamAtTable::CheckSrcDirOnPropose(
                checks,
                tablePath,
                InitialScan ? OperationId.GetTxId() : InvalidTxId,
                GetStreamAccess(Transaction));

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

        NKikimrScheme::EStatus status;
        if (!context.SS->CanCreateSingleSnapshot(tablePath.Base()->PathId, OperationId.GetTxId(), status, errStr)) {
            result->SetError(status, errStr);
            return result;
        }

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, tablePath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(tablePath.Base()->PathId);
        context.DbChanges.PersistTxState(OperationId);

        if (InitialScan) {
            context.MemChanges.GrabNewTableSnapshot(context.SS, tablePath.Base()->PathId, OperationId.GetTxId());
            context.DbChanges.PersistTableSnapshot(tablePath.Base()->PathId, OperationId.GetTxId());

            context.SS->AddTableSnapshot(tablePath.Base()->PathId, OperationId.GetTxId());
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
        auto table = context.SS->Tables.at(tablePath.Base()->PathId);

        Y_ABORT_UNLESS(table->AlterVersion != 0);

        const auto txType = InitialScan
            ? TTxState::TxCreateCdcStreamAtTableWithInitialScan
            : TTxState::TxCreateCdcStreamAtTable;

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, txType, tablePath.Base()->PathId);
        txState.State = TTxState::ConfigureParts;

        // Set CdcPathId for continuous backup detection
        auto streamPath = tablePath.Child(streamName);
        if (streamPath.IsResolved()) {
            txState.CdcPathId = streamPath.Base()->PathId;
            YDB_LOG_DEBUG_CTX(context.Ctx, "Set CdcPathId",
                {"cdcPathId", streamPath.Base()->PathId},
                {"streamName", streamName},
            );
        }

        tablePath.Base()->PathState = NKikimrSchemeOp::EPathStateAlter;
        tablePath.Base()->LastTxId = OperationId.GetTxId();

        for (const auto& splitOpId : table->GetSplitOpsInFlight()) {
            context.OnComplete.Dependence(splitOpId.GetTxId(), OperationId.GetTxId());
        }

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId txId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TNewCdcStreamAtTable AbortUnsafe",
            {"opId", OperationId},
            {"txId", txId},
        );
        context.OnComplete.DoneOperation(OperationId);
    }

private:
    const bool InitialScan;

}; // TNewCdcStreamAtTable

void DoCreateLock(
        TVector<ISubOperation::TPtr>& result,
        const TOperationId opId,
        const TPath& workingDirPath,
        const TPath& tablePath)
{
    auto outTx = TransactionTemplate(workingDirPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateLock);
    outTx.SetFailOnExist(false);
    outTx.SetInternal(true);
    outTx.MutableLockConfig()->SetName(tablePath.LeafName());

    result.push_back(CreateLock(NextPartId(opId, result), outTx));
}

} // anonymous

std::pair<std::optional<NKikimrSchemeOp::ECdcStreamPartitioningMode>, TString> ChoosePartitioningMode(
    const NKikimrSchemeOp::TCreateCdcStream& op,
    ui64 tablePartitionCount,
    ui64 maxShardsInPath,
    const TFeatureFlags& featureFlags)
{
    if (!ShouldUseKeyRangePartitioning(op, tablePartitionCount, maxShardsInPath, featureFlags)) {
        return {NKikimrSchemeOp::ECdcStreamPartitioningModeDirect, TString()};
    }

    const bool isAsyncReplication = IsAsyncReplicationStream(op.GetStreamDescription());
    if (isAsyncReplication && (op.HasTopicPartitions() || op.GetTopicAutoPartitioning())) {
        return {std::nullopt,
            "TopicPartitions and TopicAutoPartitioning are not supported for CDC streams with key range partitioning"};
    }

    if (op.GetTopicPartitions() > tablePartitionCount) {
        return {std::nullopt, TStringBuilder()
            << "Topic partitions count must not exceed the number of table partitions for changefeeds with key range partitioning"
            << ": specified: " << op.GetTopicPartitions()
            << ", max: " << tablePartitionCount};
    }

    if (op.HasMaxPartitionCount() && op.GetMaxPartitionCount() < tablePartitionCount) {
        return {std::nullopt, TStringBuilder()
            << "Topic max partitions count must not be less than the number of table partitions for changefeeds with key range partitioning"
            << ": specified: " << op.GetMaxPartitionCount()
            << ", min: " << tablePartitionCount};
    }

    return {NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange, TString()};
}

ui64 TCdcPqPartParams::ShardsToCreate() const {
    return TTopicInfo::ExpectedShardCount(TotalGroupCount, PartitionPerTablet) + 1;
}

TCdcPqPartParams MakeCdcPqPartParams(const NKikimrSchemeOp::TCreateCdcStream& op, ui64 tablePartitionCount,
        ui64 maxShardsInPath, const TFeatureFlags& featureFlags) {
    // Autopartitioned replication topics are hash-partitioned. Cap that split
    // range by the path shard limit so a large table still gets a creatable topic.
    const ui64 maxPartitionCountLimit = std::min<ui64>(maxShardsInPath, Max<ui32>());
    const ui64 minPartitionCountLimit = maxPartitionCountLimit / 4;

    // Start a key range CDC topic with one partition per table shard and let it split up to the path shard limit
    if (ShouldUseKeyRangePartitioning(op, tablePartitionCount, maxShardsInPath, featureFlags)) {
        const auto totalGroupCount = static_cast<ui32>(tablePartitionCount);
        const ui64 maxPartitionCount = op.HasMaxPartitionCount()
            ? std::min<ui64>(op.GetMaxPartitionCount(), maxPartitionCountLimit)
            : maxPartitionCountLimit;
        return TCdcPqPartParams{
            .TotalGroupCount = totalGroupCount,
            .KeyRangeAutoPartitioning = true,
            .MinPartitionCount = totalGroupCount,
            .MaxPartitionCount = static_cast<ui32>(std::max<ui64>(totalGroupCount, maxPartitionCount)),
        };
    }

    TCdcPqPartParams params;
    params.TotalGroupCount = static_cast<ui32>(op.HasTopicPartitions() ? op.GetTopicPartitions() : tablePartitionCount);
    params.PartitionPerTablet = 2;

    if (!IsReplicationSupport(op.GetStreamDescription(), "supports_topic_autopartitioning")) {
        return params;
    }

    ui64 minParts = std::min<ui64>(std::max<ui64>(tablePartitionCount / 16, 1), minPartitionCountLimit);
    ui64 maxParts = std::min<ui64>(std::max<ui64>(tablePartitionCount * 16, 50), maxPartitionCountLimit);

    ui64 total = params.TotalGroupCount;
    if (op.HasTopicPartitions()) {
        // TopicPartitions is min_active_partitions: the initial count and the
        // strategy minimum. Only the path shard ceiling applies, so a smaller
        // request is not raised to the formula minimum.
        if (total > maxParts) {
            total = maxParts;
        }
        minParts = total;
    } else if (total > maxParts) {
        total = maxParts;
    }

    params.ReplicationAutoPartitioning = true;
    params.TotalGroupCount = static_cast<ui32>(total);
    params.MinPartitionCount = static_cast<ui32>(minParts);
    params.MaxPartitionCount = static_cast<ui32>(maxParts);
    return params;
}

void DoCreatePqPart(
        TVector<ISubOperation::TPtr>& result,
        const NKikimrSchemeOp::TCreateCdcStream& op,
        const TOperationId& opId,
        const TPath& streamPath,
        const TString& streamName,
        TTableInfo::TCPtr table,
        const TVector<TString>& boundaries,
        const bool acceptExisted)
{
    auto outTx = TransactionTemplate(streamPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreatePersQueueGroup);
    outTx.SetFailOnExist(!acceptExisted);

    const ui64 maxShardsInPath = streamPath.DomainInfo()->GetSchemeLimits().MaxShardsInPath;
    const auto pqParams = MakeCdcPqPartParams(op, table->GetPartitions().size(), maxShardsInPath, AppData()->FeatureFlags);

    auto& desc = *outTx.MutableCreatePersQueueGroup();
    desc.SetName("streamImpl");
    desc.SetPartitionPerTablet(pqParams.PartitionPerTablet);

    auto& pqConfig = *desc.MutablePQTabletConfig();
    pqConfig.SetTopicName(streamName);
    pqConfig.SetTopicPath(streamPath.Child("streamImpl").PathString());
    pqConfig.SetMeteringMode(NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS);

    auto& partitionConfig = *pqConfig.MutablePartitionConfig();
    partitionConfig.SetLifetimeSeconds(op.GetRetentionPeriodSeconds());
    partitionConfig.SetWriteSpeedInBytesPerSecond(1_MB); // TODO: configurable write speed
    partitionConfig.SetBurstSize(1_MB); // TODO: configurable burst
    partitionConfig.SetMaxCountInPartition(Max<i32>());

    if (pqParams.ReplicationAutoPartitioning || pqParams.KeyRangeAutoPartitioning) {
        auto * ps = pqConfig.MutablePartitionStrategy();
        ps->SetPartitionStrategyType(::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_CAN_SPLIT);
        ps->SetMinPartitionCount(pqParams.MinPartitionCount);
        ps->SetMaxPartitionCount(pqParams.MaxPartitionCount);
        ps->SetScaleThresholdSeconds(30);
    } else if (op.GetTopicAutoPartitioning()) {
        auto * ps = pqConfig.MutablePartitionStrategy();
        ps->SetPartitionStrategyType(::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_CAN_SPLIT);
        const ui32 minPartitionCount = op.HasTopicPartitions() ? op.GetTopicPartitions() : 1;
        ps->SetMinPartitionCount(minPartitionCount);
        // An explicit max is kept as-is: min > max is rejected in CreatePersQueueGroup.
        // An absent max keeps the historical ceiling of 50, but never below the min.
        if (op.HasMaxPartitionCount()) {
            ps->SetMaxPartitionCount(op.GetMaxPartitionCount());
        } else {
            ps->SetMaxPartitionCount(std::max<ui32>(minPartitionCount, 50));
        }
        ps->SetScaleThresholdSeconds(30);
    }

    if (pqParams.KeyRangeAutoPartitioning) {
        pqConfig.SetSplitByPartitionKey(true);
    }

    if (!pqParams.ReplicationAutoPartitioning && !op.GetTopicAutoPartitioning()) {
        for (const auto& tag : table->KeyColumnIds) {
            Y_ABORT_UNLESS(table->Columns.contains(tag));
            const auto& column = table->Columns.at(tag);

            auto& keyComponent = *pqConfig.AddPartitionKeySchema();
            keyComponent.SetName(column.Name);
            auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.PType, column.PTypeMod);
            keyComponent.SetTypeId(columnType.TypeId);
            if (columnType.TypeInfo) {
                *keyComponent.MutableTypeInfo() = *columnType.TypeInfo;
            }
        }

        for (const auto& serialized : boundaries) {
            TSerializedCellVec endKey(serialized);
            Y_ABORT_UNLESS(endKey.GetCells().size() <= table->KeyColumnIds.size());

            TString errStr;
            auto& boundary = *desc.AddPartitionBoundaries();
            for (ui32 ki = 0; ki < endKey.GetCells().size(); ++ki) {
                const auto& cell = endKey.GetCells()[ki];
                const auto tag = table->KeyColumnIds.at(ki);
                Y_ABORT_UNLESS(table->Columns.contains(tag));
                const auto typeId = table->Columns.at(tag).PType;
                const bool ok = NMiniKQL::CellToValue(typeId, cell, *boundary.AddTuple(), errStr);
                Y_ABORT_UNLESS(ok, "Failed to build key tuple at position %" PRIu32 " error: %s", ki, errStr.data());
            }
        }
    }

    desc.SetTotalGroupCount(pqParams.TotalGroupCount);

    result.push_back(CreateNewPQ(NextPartId(opId, result), outTx));
}

static void FillModifySchemaForCdc(
        NKikimrSchemeOp::TModifyScheme& outTx,
        const NKikimrSchemeOp::TCreateCdcStream& op,
        const TOperationId& opId,
        bool acceptExisted,
        bool initialScan,
        const TCdcStreamAccess& access)
{
    outTx.SetInternal(access.Internal);
    if (access.ExpectedOwner) {
        access.ExpectedOwner->ToProto(outTx.MutableExpectedReplicationOwnerPathId());
    }
    outTx.SetFailOnExist(!acceptExisted);
    outTx.MutableCreateCdcStream()->CopyFrom(op);
    if (initialScan) {
        outTx.MutableLockGuard()->SetOwnerTxId(ui64(opId.GetTxId()));
    }
}

void DoCreateStreamImpl(
        TVector<ISubOperation::TPtr>& result,
        const NKikimrSchemeOp::TCreateCdcStream& op,
        const TOperationId& opId,
        const TPath& tablePath,
        const bool acceptExisted,
        const bool initialScan,
        const TCdcStreamAccess& access)
{
    auto outTx = TransactionTemplate(tablePath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStreamImpl);
    FillModifySchemaForCdc(outTx, op, opId, acceptExisted, initialScan, access);
    result.push_back(CreateNewCdcStreamImpl(NextPartId(opId, result), outTx));
}

void DoCreateStream(
        TVector<ISubOperation::TPtr>& result,
        const NKikimrSchemeOp::TCreateCdcStream& op,
        const TOperationId& opId,
        const TPath& workingDirPath,
        const TPath& tablePath,
        const bool acceptExisted,
        const bool initialScan,
        const TCdcStreamAccess& access)
{
    DoCreateStreamImpl(result, op, opId, tablePath, acceptExisted, initialScan, access);

    {
        auto outTx = TransactionTemplate(workingDirPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStreamAtTable);
        FillModifySchemaForCdc(outTx, op, opId, acceptExisted, initialScan, access);
        result.push_back(CreateNewCdcStreamAtTable(NextPartId(opId, result), outTx, initialScan));
    }
}

namespace {

ISubOperation::TPtr RejectOnCdcChecks(const TOperationContext& context, const TOperationId& opId, const TPath& streamPath, const bool acceptExisted) {
    const auto checks = streamPath.Check();
    checks
        .IsAtLocalSchemeShard();

    if (streamPath.IsResolved()) {
        checks
            .IsResolved()
            .NotUnderDeleting()
            .FailOnExist(TPathElement::EPathType::EPathTypeCdcStream, acceptExisted);
    } else {
        checks
            .NotEmpty()
            .NotResolved();
    }

    if (checks) {
        checks
            .IsValidLeafName(context.UserToken.Get())
            .PathsLimit()
            .DirChildrenLimit();
    }

    if (!checks) {
        return CreateReject(opId, checks.GetStatus(), checks.GetError());
    }

    return nullptr;
}

ISubOperation::TPtr RejectOnTablePathChecks(const TOperationContext& context, const TOperationId& opId, const TPath& tablePath, const TCdcStreamAccess& access) {
    const auto checks = tablePath.Check();
    checks
        .NotEmpty()
        .NotUnderDomainUpgrade()
        .IsAtLocalSchemeShard()
        .IsResolved()
        .NotDeleted()
        .IsTable()
        .NotUnderDeleting()
        .NotUnderOperation()
        .CanCreateCdcStream(access);

    if (checks) {
        if (!tablePath.IsInsideTableIndexPath()) {
            checks.IsCommonSensePath();
        } else {
            const auto& parentPath = tablePath.Parent();
            const auto index = context.SS->Indexes.at(parentPath.Base()->PathId);
            if (!NCdcStreamAtTable::IsIndexTypeSupportedForCdc(index->Type)) {
                return CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "Cannot add changefeed to index table");
            }
            if (!AppData()->FeatureFlags.GetEnableChangefeedsOnIndexTables()) {
                return CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "Changefeed on index table is not supported yet");
            }
        }
    }

    if (!checks) {
        return CreateReject(opId, checks.GetStatus(), checks.GetError());
    }

    return nullptr;
}

bool FillSavedTopicBoundaries(const TTableInfo& table, const NKikimrSchemeOp::TCreateCdcStream& op,
    TVector<TString>& boundaries, TString& errStr)
{
    TVector<NScheme::TTypeInfo> keyTypes;
    for (const auto id : table.KeyColumnIds) {
        keyTypes.push_back(table.Columns.at(id).PType);
    }

    TVector<TCell> previous(keyTypes.size());
    TVector<TCell> key;
    for (const auto& bound : op.GetTopicPartitionBoundaries()) {
        if (!TSerializedCellVec::TryParseCells(bound, key)) {
            errStr = TStringBuilder() << "Cannot decode CDC topic partition boundary at position " << boundaries.size();
            return false;
        }

        // The table key may have gained columns since the static topic was created.
        if (key.size() < keyTypes.size()) {
            key.resize(keyTypes.size());
        }

        if (!NValidation::IsValidTableKey(key, keyTypes)) {
            errStr = TStringBuilder() << "Invalid CDC topic partition boundary at position " << boundaries.size();
            return false;
        }

        if (CompareTypedCellVectors(previous.data(), key.data(), keyTypes.data(), keyTypes.size()) >= 0) {
            errStr = TStringBuilder() << "CDC topic partition boundaries must increase at position " << boundaries.size();
            return false;
        }

        previous.swap(key);
        boundaries.push_back(bound);
    }

    return true;
}

bool FillBoundaries(const TTableInfo& table, const NKikimrSchemeOp::TCreateCdcStream& op, TVector<TString>& boundaries, TString& errStr) {
    if (op.TopicPartitionBoundariesSize()) {
        return FillSavedTopicBoundaries(table, op, boundaries, errStr);
    }

    if (op.HasTopicPartitions()) {
        const auto& keyColumns = table.KeyColumnIds;
        const auto& columns = table.Columns;

        Y_ABORT_UNLESS(!keyColumns.empty());
        Y_ABORT_UNLESS(columns.contains(keyColumns.at(0)));
        const auto firstKeyColumnType = columns.at(keyColumns.at(0)).PType;

        if (!TSchemeShard::FillUniformPartitioning(boundaries, keyColumns.size(), firstKeyColumnType, op.GetTopicPartitions(), AppData()->TypeRegistry, errStr)) {
            return false;
        }
    } else {
        const auto& partitions = table.GetPartitions();
        boundaries.reserve(partitions.size() - 1);

        for (ui32 i = 0; i < partitions.size(); ++i) {
            const auto* partition = partitions.at(i);
            if (i != partitions.size() - 1) {
                boundaries.push_back(partition->EndOfRange);
            }
        }
    }

    return true;
}

} // anonymous

std::variant<TStreamPaths, ISubOperation::TPtr> DoNewStreamPathChecks(
    const TOperationContext& context,
    const TOperationId& opId,
    const TPath& workingDirPath,
    const TString& tableName,
    const TString& streamName,
    bool acceptExisted,
    const TCdcStreamAccess& access,
    bool isAsyncReplication)
{
    const auto tablePath = workingDirPath.Child(tableName, TPath::TSplitChildTag{});
    if (auto reject = RejectOnTablePathChecks(context, opId, tablePath, access)) {
        return reject;
    }

    // An existing changefeed can return success on a bootstrap retry.
    if (isAsyncReplication) {
        const auto& table = context.SS->Tables.at(tablePath.Base()->PathId);
        for (const auto& [_, column] : table->Columns) {
            NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
            if (!column.IsDropped() && column.TryGetDefaultExpression(expression) && expression.GetWritable()) {
                return CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Cannot create a replication changefeed on a table with DEFAULT expressions. Column: " << column.Name);
            }
        }
    }

    const auto streamPath = tablePath.Child(streamName);
    if (auto reject = RejectOnCdcChecks(context, opId, streamPath, acceptExisted)) {
        return reject;
    }

    return TStreamPaths{tablePath, streamPath};
}

} // namespace NCdc

using namespace NCdc;

ISubOperation::TPtr CreateNewCdcStreamImpl(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TNewCdcStream>(id, tx);
}

ISubOperation::TPtr CreateNewCdcStreamImpl(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TNewCdcStream>(id, state);
}

ISubOperation::TPtr CreateNewCdcStreamAtTable(TOperationId id, const TTxTransaction& tx, bool initialScan) {
    return MakeSubOperation<TNewCdcStreamAtTable>(id, tx, initialScan);
}

ISubOperation::TPtr CreateNewCdcStreamAtTable(TOperationId id, TTxState::ETxState state, bool initialScan) {
    return MakeSubOperation<TNewCdcStreamAtTable>(id, state, initialScan);
}

TVector<ISubOperation::TPtr> CreateNewCdcStream(TOperationId opId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStream);

    YDB_LOG_DEBUG_CTX(context.Ctx, "CreateNewCdcStream",
        {"opId", opId},
        {"tx", tx.ShortDebugString()},
        {"schemeshard", context.SS->TabletID()},
    );

    if (!AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, TStringBuilder()
            << "CDC stream creation is not allowed when topic is not FirstClassCitizen")};
    }

    const auto acceptExisted = !tx.GetFailOnExist();
    auto op = tx.GetCreateCdcStream();
    const auto& tableName = op.GetTableName();
    const auto& streamDesc = op.GetStreamDescription();
    const auto& streamName = streamDesc.GetName();
    const auto workingDirPath = TPath::Resolve(tx.GetWorkingDir(), context.SS);
    const bool isAsyncReplication = IsAsyncReplicationStream(streamDesc);

    const auto access = GetStreamAccess(tx);
    const auto checksResult = DoNewStreamPathChecks(
        context, opId, workingDirPath, tableName, streamName, acceptExisted, access, isAsyncReplication);
    if (std::holds_alternative<ISubOperation::TPtr>(checksResult)) {
        return {std::get<ISubOperation::TPtr>(checksResult)};
    }

    const auto [tablePath, streamPath] = std::get<TStreamPaths>(checksResult);

    switch (streamDesc.GetMode()) {
    case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
    case NKikimrSchemeOp::ECdcStreamModeUpdate:
    case NKikimrSchemeOp::ECdcStreamModeNewImage:
    case NKikimrSchemeOp::ECdcStreamModeOldImage:
    case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages:
    case NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup:
        break;
    default:
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, TStringBuilder()
            << "Invalid stream mode: " << static_cast<ui32>(streamDesc.GetMode()))};
    }

    const ui64 aliveStreams = context.SS->GetAliveChildren(tablePath.Base(), NKikimrSchemeOp::EPathTypeCdcStream);
    if (aliveStreams + 1 > tablePath.DomainInfo()->GetSchemeLimits().MaxTableCdcStreams) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusResourceExhausted, TStringBuilder()
            << "cdc streams count has reached maximum value in the table"
            << ", children limit for dir in domain: " << tablePath.DomainInfo()->GetSchemeLimits().MaxTableCdcStreams
            << ", intention to create new children: " << aliveStreams + 1)};
    }

    if (!AppData()->PQConfig.GetEnableProtoSourceIdInfo()) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, TStringBuilder()
            << "Changefeeds require proto source id info to be enabled")};
    }

    TString errStr;
    if (!context.SS->CheckApplyIf(tx, errStr)) {
        return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, errStr)};
    }

    if (!context.SS->CheckLocks(tablePath.Base()->PathId, tx, errStr)) {
        return {CreateReject(opId, NKikimrScheme::StatusMultipleModifications, errStr)};
    }

    // This name skips the index alter below, which is what checks the base table lock.
    if (streamName.EndsWith("_continuousBackupImpl") && !NCdcStreamAtTable::CheckIndexBaseLock(tx, workingDirPath, context, errStr)) {
        return {CreateReject(opId, NKikimrScheme::StatusMultipleModifications, errStr)};
    }

    const bool initialScan = op.GetStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateScan;
    if (initialScan && !AppData()->FeatureFlags.GetEnableChangefeedInitialScan()) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, TStringBuilder()
            << "Initial scan is not supported yet")};
    }

    if (op.HasTopicPartitions() && op.GetTopicPartitions() <= 0) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, "Topic partitions count must be greater than 0")};
    }

    if (access.ExpectedOwner) {
        op.SetTopicAutoPartitioning(false);
    } else if (AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning()
        && op.HasTopicAutoPartitioning() && !op.GetTopicAutoPartitioning())
    {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
            "Topic auto partitioning cannot be disabled for changefeeds with key range partitioning")};
    }

    if (op.TopicPartitionBoundariesSize()) {
        if (!tx.GetInternal() || isAsyncReplication) {
            return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
                "Explicit CDC topic boundaries require an internal request without async replication")};
        }

        if (op.GetTopicAutoPartitioning() || streamDesc.GetFormat() == NKikimrSchemeOp::ECdcStreamFormatProto) {
            return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
                "Explicit CDC topic boundaries require a static JSON topic")};
        }

        if (op.GetTopicPartitions() != op.TopicPartitionBoundariesSize() + 1) {
            return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
                "CDC topic partition count must exceed the number of boundaries by one")};
        }
    }

    // Validate the uint64 request before DoCreatePqPart narrows it to an int32 lifetime.
    const ui64 retentionPeriodSeconds = op.GetRetentionPeriodSeconds();
    if (retentionPeriodSeconds == 0 || retentionPeriodSeconds > TSchemeShard::MaxPQLifetimeSeconds) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, TStringBuilder()
            << "Invalid retention period"
            << ": specified: " << retentionPeriodSeconds << "s"
            << ", min: " << 1 << "s"
            << ", max: " << TSchemeShard::MaxPQLifetimeSeconds << "s")};
    }

    TVector<ISubOperation::TPtr> result;

    if (initialScan) {
        DoCreateLock(result, opId, workingDirPath, tablePath);
    }

    if (workingDirPath.IsTableIndex() && !streamName.EndsWith("_continuousBackupImpl")) {
        auto outTx = TransactionTemplate(workingDirPath.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTableIndex);
        outTx.MutableAlterTableIndex()->SetName(workingDirPath.LeafName());
        outTx.MutableAlterTableIndex()->SetState(NKikimrSchemeOp::EIndexState::EIndexStateReady);
        NCdcStreamAtTable::MaybeGuardIndexWithBaseCdcScanLock(outTx, workingDirPath, context);

        result.push_back(CreateAlterTableIndex(NextPartId(opId, result), outTx));
    }

    Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
    auto table = context.SS->Tables.at(tablePath.Base()->PathId);

    const auto [partitioningMode, partitioningModeError] = ChoosePartitioningMode(op, table->GetPartitions().size(),
        tablePath.DomainInfo()->GetSchemeLimits().MaxShardsInPath, AppData()->FeatureFlags);
    if (!partitioningMode) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, partitioningModeError)};
    }

    if (*partitioningMode == NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange) {
        op.ClearTopicPartitions();
        op.ClearTopicAutoPartitioning();
    }

    TVector<TString> boundaries;
    if (!FillBoundaries(*table, op, boundaries, errStr)) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, errStr)};
    }

    DoCreateStream(result, op, opId, workingDirPath, tablePath, acceptExisted, initialScan, access);
    DoCreatePqPart(result, op, opId, streamPath, streamName, table, boundaries, acceptExisted);

    return result;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
