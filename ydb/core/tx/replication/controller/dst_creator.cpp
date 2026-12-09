#include "dst_creator.h"
#include "dst_cdc_creator.h"
#include "logging.h"
#include "private_events.h"
#include "util.h"
#include "topic_mirror.h"
#include "target_cdc.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/persqueue/public/schema/schema.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NConsole;
using namespace NSchemeShard;

namespace {

bool CheckColumnFamilySettings(
        const NKikimrSchemeOp::TFamilyDescription& expected,
        const NKikimrSchemeOp::TFamilyDescription& actual,
        TString& error)
{
    const auto name = GetFamilyName(expected);

    const auto expectedCodec = GetColumnCodec(expected);
    const auto actualCodec = GetColumnCodec(actual);
    if (expectedCodec != actualCodec) {
        error = TStringBuilder() << "Column family codec mismatch"
            << ": name: " << name
            << ", expected: " << static_cast<ui32>(expectedCodec)
            << ", got: " << static_cast<ui32>(actualCodec);
        return false;
    }

    if (expectedCodec == NKikimrSchemeOp::ColumnCodecZSTD) {
        const auto expectedLevel = expected.HasColumnCodecLevel() ? expected.GetColumnCodecLevel() : 1;
        const auto actualLevel = actual.HasColumnCodecLevel() ? actual.GetColumnCodecLevel() : 1;
        if (expectedLevel != actualLevel) {
            error = TStringBuilder() << "Column family compression level mismatch"
                << ": name: " << name
                << ", expected: " << expectedLevel
                << ", got: " << actualLevel;
            return false;
        }
    }

    const auto expectedCacheMode = expected.GetColumnCacheMode();
    const auto actualCacheMode = actual.GetColumnCacheMode();
    if (expectedCacheMode != actualCacheMode) {
        error = TStringBuilder() << "Column family cache mode mismatch"
            << ": name: " << name
            << ", expected: " << static_cast<ui32>(expectedCacheMode)
            << ", got: " << static_cast<ui32>(actualCacheMode);
        return false;
    }

    const auto& expectedData = expected.GetStorageConfig().GetData();
    const auto& expectedMedia = expectedData.GetPreferredPoolKind();
    if (!expectedMedia || expectedData.GetAllowOtherKinds()) {
        return true;
    }

    const auto& actualData = actual.GetStorageConfig().GetData();
    const auto& actualMedia = actualData.GetPreferredPoolKind();
    if (expectedMedia == actualMedia && !actualData.GetAllowOtherKinds()) {
        return true;
    }

    error = TStringBuilder() << "Column family media mismatch"
        << ": name: " << name
        << ", expected: " << expectedMedia
        << ", got: " << actualMedia;
    return false;
}

bool AreLiteralDefaultsEqual(
        const NKikimrSchemeOp::TColumnDescription& expected,
        const NKikimrSchemeOp::TColumnDescription& actual)
{
    if (expected.HasDefaultFromLiteral() != actual.HasDefaultFromLiteral()) {
        return false;
    }

    if (!expected.HasDefaultFromLiteral()) {
        return true;
    }

    const auto& expectedDefault = expected.GetDefaultFromLiteral();
    const auto& actualDefault = actual.GetDefaultFromLiteral();
    return expectedDefault.SerializeAsString() == actualDefault.SerializeAsString();
}

bool IsImported(const NKikimrSchemeOp::TTableDescription& table) {
    return table.GetReplicationConfig().GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTED;
}

} // anonymous namespace

class TDstCreator: public TActorBootstrapped<TDstCreator> {
    using ECdcPath = TCdcCreation::EPath;

    void DescribeCdc(ECdcPath path) {
        Cdc->Describe = path;
        THolder<TEvSchemeShard::TEvDescribeScheme> request;
        if (path == ECdcPath::Table) {
            request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(Cdc->Settings.TablePathId);
        } else {
            const TString streamPath = Cdc->TablePath + "/" + Cdc->Definition.GetStreamDescription().GetName();
            request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(
                path == ECdcPath::Stream ? streamPath : streamPath + "/streamImpl");
        }
        request->Record.MutableOptions()->SetShowPrivateTable(true);
        request->Record.MutableOptions()->SetReturnPartitioningInfo(true);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeCdc);
    }

    STATEFN(StateDescribeCdc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleCdc);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void ExecuteCdcTx() {
        TxBody.SetInternal(true);
        PathId.ToProto(TxBody.MutableExpectedReplicationOwnerPathId());
        if (Cdc->Refusal
            && google::protobuf::util::MessageDifferencer::Equivalent(TxBody, Cdc->Refusal->Proposal))
        {
            return Error(Cdc->Refusal->Status, Cdc->Refusal->Reason, TxBody.HasCreateCdcStream());
        }
        if (TxBody.HasCreateCdcStream() && Cdc->InitialCreateTxId) {
            TxId = Cdc->InitialCreateTxId;
        }
        ExecuteSchemeTx(TxBody);
    }

    void HandleCdc(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }
        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist
            && Cdc->Describe == ECdcPath::Stream && !Cdc->Settings.StreamPathId && !Cdc->Settings.TopicPathId)
        {
            if (Cdc->TablePartitionCount != Cdc->Definition.GetTopicPartitions()) {
                return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Cannot create CDC mirror: source feed has " << Cdc->Definition.GetTopicPartitions()
                    << " partitions, destination table has " << Cdc->TablePartitionCount, true);
            }
            Cdc->FillCreate(TxBody);
            return ExecuteCdcTx();
        }
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            const bool parentGone = Cdc->Describe == ECdcPath::Table
                && record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist;
            return Error(record.GetStatus(), record.GetReason(), parentGone);
        }

        const auto& desc = record.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (!self.GetCreateFinished() || self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges) {
            return Retry();
        }

        switch (Cdc->Describe) {
        case ECdcPath::Table:
            return HandleCdcTable(record);
        case ECdcPath::Stream:
            return HandleCdcStream(record);
        case ECdcPath::Topic:
            return HandleCdcTopic(record);
        }
    }

    void HandleCdcTable(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        TString error;
        if (!Cdc->CheckTable(record, PathId, SchemeShardId, Consistency, Owner, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        DescribeCdc(ECdcPath::Stream);
    }

    void HandleCdcStream(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        TString error;
        if (!Cdc->CheckStream(record, SchemeShardId, Owner, error)) {
            const auto& self = record.GetPathDescription().GetSelf();
            const bool otherCreator = self.GetCreateTxId() && self.GetCreateTxId() != Cdc->InitialCreateTxId;
            return Error(NKikimrScheme::StatusPreconditionFailed, error, otherCreator);
        }

        DescribeCdc(ECdcPath::Topic);
    }

    void HandleCdcTopic(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        TString error;
        if (!Cdc->CheckTopic(record, SchemeShardId, Owner, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if (Cdc->NeedsTopicSetup) {
            Cdc->FillTopicSetup(TxBody, record);
            return ExecuteCdcTx();
        }

        DstPathId = Cdc->Settings.TopicPathId;
        Success();
    }

    bool IsStandby() const {
        return DesiredState == TReplication::EState::Ready;
    }

    void Resolve(const TPathId& pathId) {
        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = Database;

        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = pathId;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        Become(&TThis::StateResolveDatabase);
    }

    STATEFN(StateResolveDatabase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateResolveDatabase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto* response = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry});

        switch (entry.Status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            break;
        default:
            YDB_LOG_WARN("Unexpected status",
                {"entry", entry});
            return Error(NKikimrScheme::StatusSchemeError, "Cannot resolve domain info");
        }

        if (!entry.DomainInfo) {
            YDB_LOG_ERROR("Empty domain info",
                {"entry", entry});
            return Error(NKikimrScheme::StatusSchemeError, "Empty domain info");
        }

        if (entry.SecurityObject) {
            Owner = entry.SecurityObject->GetOwnerSID();
        }

        DescribeSrcPath(true);
    }

    void GetTableProfiles() {
        YDB_LOG_TRACE("Get table profiles");

        using namespace NKikimrConsole;
        auto ev = MakeHolder<TEvConfigsDispatcher::TEvGetConfigRequest>((ui32)TConfigItem::TableProfilesConfigItem);
        Send(MakeConfigsDispatcherID(SelfId().NodeId()), std::move(ev), IEventHandle::FlagTrackDelivery);

        Become(&TThis::StateGetTableProfiles);
    }

    STATEFN(StateGetTableProfiles) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateGetTableProfiles"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvConfigsDispatcher::TEvGetConfigResponse, Handle);
            sFunc(TEvents::TEvUndelivered, DescribeSrcPath);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvConfigsDispatcher::TEvGetConfigResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        TableProfiles.Load(ev->Get()->Config->GetTableProfilesConfig());
        DescribeSrcPath();
    }

    void DescribeSrcPath(bool bootstrap = false) {
        Become(&TThis::StateDescribeSrcPath);

        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            if (bootstrap) {
                GetTableProfiles();
            } else {
                Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(SrcPath, NYdb::NTable::TDescribeTableSettings()
                    .WithSetVal(true)
                    .RequestType("replication")
                    .WithKeyShardBoundary(true)),
                    0,
                    RetryGeneration);
            }
            break;
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic:
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcPath, {}), 0, RetryGeneration);
            break;
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("unreachable");
        }
    }

    STATEFN(StateDescribeSrcPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeSrcPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    static NKikimrScheme::EStatus ConvertStatus(NYdb::EStatus status) {
        switch (status) {
        case NYdb::EStatus::SUCCESS:
            return NKikimrScheme::StatusSuccess;
        case NYdb::EStatus::BAD_REQUEST:
            return NKikimrScheme::StatusInvalidParameter;
        case NYdb::EStatus::UNAUTHORIZED:
            return NKikimrScheme::StatusAccessDenied;
        case NYdb::EStatus::SCHEME_ERROR:
            return NKikimrScheme::StatusSchemeError;
        case NYdb::EStatus::PRECONDITION_FAILED:
            return NKikimrScheme::StatusPreconditionFailed;
        case NYdb::EStatus::ALREADY_EXISTS:
            return NKikimrScheme::StatusAlreadyExists;
        default:
            return NKikimrScheme::StatusNotAvailable;
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        Y_ABORT_UNLESS(Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable);
        const auto& result = ev->Get()->Result;

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                return Retry();
            }

            return Error(ConvertStatus(result.GetStatus()), TStringBuilder() << "Cannot describe table"
                << ": status: " << result.GetStatus()
                << ", issue: " << result.GetIssues().ToOneLineString());
        }

        Ydb::Table::CreateTableRequest scheme;
        const auto description = result.GetTableDescription();
        description.SerializeTo(scheme);

        // SDK table descriptions do not retain literal defaults when serialized.
        const auto& source = NYdb::TProtoAccessor::GetProto(description);
        THashMap<TStringBuf, const Ydb::TypedValue*> literalDefaults;
        for (const auto& column : source.columns()) {
            if (column.has_from_literal()) {
                literalDefaults.emplace(column.name(), &column.from_literal());
            }
        }
        for (auto& column : *scheme.mutable_columns()) {
            if (const auto it = literalDefaults.find(column.name()); it != literalDefaults.end()) {
                column.mutable_from_literal()->CopyFrom(*it->second);
            }
        }

        // async indexes are unsupported if the EnableAsyncIndexReplication feature flag is unset,
        // others are always supported
        auto& indexes = *scheme.mutable_indexes();
        for (auto it = indexes.begin(); it != indexes.end();) {
            if (it->type_case() == Ydb::Table::TableIndex::kGlobalAsyncIndex &&
                !AppData()->FeatureFlags.GetEnableAsyncIndexReplication())
            {
                it = indexes.erase(it);
                continue;
            }
            ++it;
        }

        Ydb::StatusIds::StatusCode status;
        TString error;

        // Sequences (e.g. for serial columns) are only created by the indexed flavor of the create
        // operation, so it is required whenever some column defaults from a sequence.
        bool hasSequences = false;
        for (const auto& column : scheme.columns()) {
            if (column.has_from_sequence()) {
                hasSequences = true;
                break;
            }
        }
        const bool indexedTable = scheme.indexes_size() || hasSequences;

        if (!FillTableDescription(TxBody, scheme, TableProfiles, status, error, indexedTable)) {
            return Error(NKikimrScheme::StatusSchemeError, error);
        }

        std::pair<TString, TString> pathPair;
        if (!TrySplitPathByDb(DstPath, Database, pathPair, error)) {
            return Error(NKikimrScheme::StatusSchemeError, error);
        }

        TxBody.SetWorkingDir(pathPair.first);

        NKikimrSchemeOp::TTableDescription* desc = nullptr;
        if (indexedTable) {
            NeedToCheck = true;
            TxBody.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
            TxBody.SetInternal(true);
            TxBody.MutableCreateIndexedTable()->SetPrepareCdc(PrepareCdcTable);
            desc = TxBody.MutableCreateIndexedTable()->MutableTableDescription();
            if (!FillIndexDescription(*TxBody.MutableCreateIndexedTable(), scheme, AppData()->FeatureFlags.GetEnableCompactFulltextIndex(), status, error)) {
                return Error(NKikimrScheme::StatusSchemeError, error);
            }
        } else {
            TxBody.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
            desc = TxBody.MutableCreateTable();
        }

        Y_ABORT_UNLESS(desc);
        desc->SetName(pathPair.second);

        FillReplicationConfig(*desc->MutableReplicationConfig());
        if (PrepareCdcTable) {
            desc->MutableReplicationConfig()->SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTING);
        }

        if (scheme.indexes_size()) {
            for (auto& index : *TxBody.MutableCreateIndexedTable()->MutableIndexDescription()) {
                // Local indexes live inside the table and have no impl tables to replicate.
                // Async indexes are maintained by the destination's own change exchange.
                // Other index tables have independent replication targets.
                if (NTableIndex::HasReplicatedImplTables(index.GetType())) {
                    for (auto& implTable : *index.MutableIndexImplTableDescriptions()) {
                        FillReplicationConfig(*implTable.MutableReplicationConfig());
                    }
                }
            }
        }

        AllocateTxId();
    }

    void DescribeCdcSource() {
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(TString(ExtractParent(SrcPath)), {}), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeCdcSource);
    }

    STATEFN(StateDescribeCdcSource) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, HandleCdcSourceTable);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, HandleCdcSourceTopic);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    bool CheckSourceResponse(ui64 cookie, const NYdb::TStatus& result) {
        if (cookie != RetryGeneration) {
            return false;
        }
        if (result.IsSuccess()) {
            return true;
        }
        if (IsRetryableError(result)) {
            Retry();
        } else {
            Error(ConvertStatus(result.GetStatus()), result.GetIssues().ToOneLineString());
        }
        return false;
    }

    void HandleCdcSourceTable(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!CheckSourceResponse(ev->Cookie, result)) {
            return;
        }

        if (!Cdc->MatchesSource(result.GetTableDescription())) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Source CDC definition changed after discovery");
        }
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcPath, {}), 0, ++RetryGeneration);
    }

    void HandleCdcSourceTopic(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!CheckSourceResponse(ev->Cookie, result)) {
            return;
        }

        const auto& topic = result.GetTopicDescription();
        TString error;
        if (!Cdc->Prepare(topic, error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }

        auto request = BuildTopicMirrorRequest(topic, Cdc->Settings.Consumer);
        request.mutable_partitioning_settings()->set_min_active_partitions(Cdc->Definition.GetTopicPartitions());
        request.set_path(CanonizePath(Database + "/" + Cdc->Settings.SourceStream.name()));
        PrepareTopic(std::move(request));
        Become(&TThis::StatePrepareCdcTopic);
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!CheckSourceResponse(ev->Cookie, result)) {
            return;
        }
        if (TopicMirror.Error) {
            return Error(NKikimrScheme::StatusInvalidParameter, TopicMirror.Error);
        }

        const auto& source = result.GetTopicDescription();
        ui32 rootPartitions = 0;
        for (const auto& partition : source.GetPartitions()) {
            if (partition.GetParentPartitionIds().empty()) {
                ++rootPartitions;
            }
        }
        if (rootPartitions == 0) {
            return Error(NKikimrScheme::StatusInvalidParameter, "Source topic has no root partitions");
        }

        if (Switchover) {
            SwitchoverSourceTopic.emplace(source);
            return AllocateTxId();
        }

        auto request = BuildTopicMirrorRequest(source, TopicMirror.Config->GetConsumer());
        // Create the source roots without triggering local splits when mirroring is activated.
        request.mutable_partitioning_settings()->set_min_active_partitions(rootPartitions);
        request.mutable_partitioning_settings()->set_max_active_partitions(Max<ui64>(source.GetPartitions().size(), source.GetPartitioningSettings().GetMaxActivePartitions()));

        request.set_path(CanonizePath(DstPath));
        PrepareTopic(std::move(request));
        Become(&TThis::StatePrepareTopic);
    }

    void PrepareTopic(Ydb::Topic::CreateTopicRequest&& request) {
        TopicPreparer = Register(NPQ::NSchema::CreateCreateTopicActor(SelfId(), {
            .Database = Database,
            .Request = std::move(request),
            .PrepareOnly = true,
        }));
    }

    STATEFN(StatePrepareTopic) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StatePrepareTopic"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NPQ::NSchema::TEvSchemaResponse, Handle);
        default:
            return StateBase(ev);
        }
    }

    STATEFN(StatePrepareCdcTopic) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NPQ::NSchema::TEvSchemaResponse, HandlePreparedCdcTopic);
        default:
            return StateBase(ev);
        }
    }

    bool AcceptPreparedTopic(const NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        if (ev->Sender != TopicPreparer) {
            return false;
        }
        TopicPreparer = {};

        const auto& response = *ev->Get();
        if (response.Status != Ydb::StatusIds::SUCCESS) {
            Error(ConvertStatus(static_cast<NYdb::EStatus>(response.Status)), response.ErrorMessage);
            return false;
        }
        return true;
    }

    void HandlePreparedCdcTopic(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        if (!AcceptPreparedTopic(ev)) {
            return;
        }
        TString error;
        if (!Cdc->SetTopicSetup(ev->Get()->ModifyScheme.GetCreatePersQueueGroup().GetPQTabletConfig(), error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }
        AllocateTxId();
    }

    void Handle(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        if (!AcceptPreparedTopic(ev)) {
            return;
        }
        TxBody = std::move(ev->Get()->ModifyScheme);

        std::pair<TString, TString> path;
        TString error;
        if (!TrySplitPathByDb(DstPath, Database, path, error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }
        // Keep missing parent directories in Name so SchemeShard can create them.
        TxBody.SetWorkingDir(path.first);
        TxBody.MutableCreatePersQueueGroup()->SetName(path.second);

        // Start mirroring only after the controller has persisted the destination id.
        TxBody.MutableCreatePersQueueGroup()->MutablePQTabletConfig()
            ->SetReplicationSourceConsumer(TopicMirror.Config->GetConsumer());

        AllocateTxId();
    }

    void FillReplicationConfig(NKikimrSchemeOp::TTableReplicationConfig& replicationConfig) const {
        NController::FillReplicationConfig(replicationConfig, Mode, Consistency);
        if (CreatePlaceholder) {
            replicationConfig.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT);
        }
        if (AssignOwner) {
            PathId.ToProto(replicationConfig.MutableOwnerPathId());
        }
    }

    void AllocateTxId() {
        WaitingTxId = 0;
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (Cdc) {
            if (!Cdc->InitialCreateTxId) {
                if (!PathId || !Cdc->Settings.TablePathId || Cdc->Settings.TablePathId.OwnerId != SchemeShardId) {
                    return Error(NKikimrScheme::StatusInvalidParameter, "CDC creation requires a local destination table");
                }
                return Success();
            }
            DescribeCdc(ECdcPath::Table);
        } else if (SwitchoverTx.HasAlterTable()) {
            ExecuteSchemeTx(SwitchoverTx);
        } else if (InitialScan || CreatePlaceholder) {
            CreateDst();
        } else {
            DescribeDstPath();
        }
    }

    void CreateDst() {
        ExecuteSchemeTx(TxBody);
    }

    void PrepareSwitchover(const NKikimrScheme::TEvDescribeSchemeResult& desc) {
        // Demote the table the replication did not create: the same internal alter the controller
        // already uses to release a destination on DONE, in the opposite direction.
        SwitchoverTx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        SwitchoverTx.SetInternal(true);
        DstPathId.ToProto(SwitchoverTx.MutableAlterTable()->MutablePathId());
        auto& config = *SwitchoverTx.MutableAlterTable()->MutableReplicationConfig();
        FillReplicationConfig(config);
        // The data is already in place, which is what the attach path means by a complete import.
        config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);

        // Bind the demote to the table that was just validated, so a concurrent schema change
        // cannot redirect it.
        auto* condition = SwitchoverTx.AddApplyIf();
        condition->SetPathId(DstPathId.LocalPathId);
        SwitchoverPathVersion = desc.GetPathDescription().GetSelf().GetPathVersion();
        condition->SetPathVersion(SwitchoverPathVersion);

        // Describe again afterwards: the ordinary replica checks then apply to the demoted table,
        // so a restart in between simply re-runs the validation and finds nothing left to do.
        NeedToCheck = true;
        AllocateTxId();
    }

    void ExecuteSchemeTx(const NKikimrSchemeOp::TModifyScheme& tx) {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        *ev->Record.AddTransaction() = tx;

        if (Owner) {
            ev->Record.SetOwner(Owner);
        }

        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateExecuteSchemeTx);
    }

    STATEFN(StateExecuteSchemeTx) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateExecuteSchemeTx"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId) {
            return;
        }

        if (Cdc) {
            const auto status = record.GetStatus();
            // SchemeShard also uses ResourceExhausted for the per-table changefeed limit.
            if (status == NKikimrScheme::StatusResourceExhausted
                && record.GetReason().StartsWith("the limit of operations with tx type "))
            {
                return Retry();
            }
            if (status == NKikimrScheme::StatusAlreadyExists) {
                return AllocateTxId();
            }
            if (Cdc->RememberRefusal(TxBody, status, record.GetReason())) {
                return AllocateTxId();
            }
        }

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            if (!NeedToCheck) {
                DstPathId = TPathId(SchemeShardId, record.GetPathId());
            }
            Y_DEBUG_ABORT_UNLESS(TxId == record.GetTxId());
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
            if (record.HasPathCreateTxId()) {
                NeedToCheck = true;
                return SubscribeTx(record.GetPathCreateTxId());
            } else if (Cdc) {
                return Retry();
            } else if (SwitchoverTx.HasAlterTable()) {
                SwitchoverTx.Clear();
                Become(&TThis::StateDescribeDstPath);
                return Retry();
            } else {
                return Error(record.GetStatus(), record.GetReason());
            }
            break;
        case NKikimrScheme::StatusAlreadyExists:
            return DescribeDstPath();
        case NKikimrScheme::StatusPreconditionFailed:
        case NKikimrScheme::StatusPathDoesNotExist:
            if (SwitchoverTx.HasAlterTable()) {
                // Either the ApplyIf no longer holds -- the destination moved under us, possibly
                // because the demote itself committed and its reply was lost -- or the alter is
                // refused outright, as it is for a table in a backup collection. Describing the
                // destination again tells the two apart, so keep the refusal: it is the answer if
                // the table comes back unchanged.
                SwitchoverRefusal = TRefusal{
                    .PathVersion = SwitchoverPathVersion,
                    .Status = record.GetStatus(),
                    .Reason = record.GetReason(),
                };
                SwitchoverTx.Clear();
                return DescribeDstPath();
            }
            return Error(record.GetStatus(), record.GetReason());
        default:
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    void SubscribeTx(ui64 txId) {
        YDB_LOG_DEBUG("Subscribe tx",
            {"txId", txId});
        WaitingTxId = txId;
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (!WaitingTxId || ev->Get()->Record.GetTxId() != WaitingTxId) {
            return;
        }

        if (Cdc) {
            AllocateTxId();
        } else if (NeedToCheck) {
            DescribeDstPath();
        } else {
            Success();
        }
    }

    void DescribeDstPath() {
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvDescribeScheme(DstPath), SchemeShardId));
        Become(&TThis::StateDescribeDstPath);
    }

    STATEFN(StateDescribeDstPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeDstPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        const auto& record = ev->Get()->GetRecord();

        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess: {
            const auto& desc = record.GetPathDescription();

            TString error;
            if (!CheckScheme(desc, error)) {
                return Error(NKikimrScheme::StatusSchemeError, error);
            }

            DstPathId = TPathId(record.GetPathOwnerId(), record.GetPathId());
            if (Kind == TReplication::ETargetKind::Topic) {
                return Success();
            }

            if (!IsOwnedByThisReplication(desc.GetTable())) {
                return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "`" << DstPath << "` is owned by another replication");
            }
            if (NeedsSwitchover(desc.GetTable())) {
                const auto version = desc.GetSelf().GetPathVersion();
                if (SwitchoverRefusal && SwitchoverRefusal->PathVersion == version) {
                    // Nothing about the destination has changed, so the refused demote would only
                    // be refused again. Report the reason instead of retrying it forever.
                    return Error(SwitchoverRefusal->Status, SwitchoverRefusal->Reason);
                }
                return PrepareSwitchover(record);
            }
            return Success();
        }
        case NKikimrScheme::StatusPathDoesNotExist:
            if (!InitialScan) {
                return Error(record.GetStatus(), TStringBuilder() << "`" << DstPath << "` does not exist");
            }
            return AllocateTxId();
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusRedirectDomain:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(), record.GetReason());
        default:
            return Retry();
        }
    }

    bool CheckScheme(const NKikimrSchemeOp::TPathDescription& desc, TString& error) const {
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            return CheckTableScheme(desc.GetTable(), error);
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic: {
            if (Switchover) {
                return CheckSwitchoverTopic(desc, error);
            }
            const auto& expectedConsumer = TopicMirror.Config->GetConsumer();
            const auto& actualConsumer = desc.GetPersQueueGroup().GetPQTabletConfig().GetReplicationSourceConsumer();
            if (desc.HasPersQueueGroup() && !expectedConsumer.empty() && actualConsumer == expectedConsumer) {
                return true;
            }
            error = "Destination topic was not created by this replication";
            return false;
        }
        case TReplication::ETargetKind::Transfer:
            Y_ABORT("unreachable");
        }
    }

    bool CheckSwitchoverTopic(const NKikimrSchemeOp::TPathDescription& desc, TString& error) const {
        if (!desc.HasPersQueueGroup()) {
            error = "Switchover destination is not a standalone topic";
            return false;
        }

        const auto& topic = desc.GetPersQueueGroup();
        Ydb::Topic::DescribeTopicResult described;
        auto status = Ydb::StatusIds::SUCCESS;
        if (!FillTopicDescription(described, topic, desc.GetSelf(), Nothing(), status, error)) {
            return false;
        }
        const NYdb::NTopic::TTopicDescription destination(std::move(described));
        const auto& source = *SwitchoverSourceTopic;
        if (source.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            != destination.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()) {
            error = "Topic switchover requires matching auto-partitioning strategies";
            return false;
        }

        const auto& sourcePartitions = source.GetPartitions();
        const auto& destinationPartitions = destination.GetPartitions();
        if (sourcePartitions.size() != destinationPartitions.size()) {
            error = "Topic switchover partition graph mismatch: different partition counts";
            return false;
        }

        THashMap<ui64, const NYdb::NTopic::TPartitionInfo*> sourceById;
        for (const auto& partition : sourcePartitions) {
            if (!sourceById.emplace(partition.GetPartitionId(), &partition).second) {
                error = "Topic switchover partition graph mismatch: duplicate source partition ID";
                return false;
            }
        }

        for (const auto& partition : destinationPartitions) {
            const auto it = sourceById.find(partition.GetPartitionId());
            if (it == sourceById.end()) {
                error = TStringBuilder() << "Topic switchover partition graph mismatch: unexpected destination partition "
                    << partition.GetPartitionId();
                return false;
            }
            const auto& expected = *it->second;
            if (partition.GetActive() != expected.GetActive()
                || !std::ranges::is_permutation(partition.GetParentPartitionIds(), expected.GetParentPartitionIds())
                || !std::ranges::is_permutation(partition.GetChildPartitionIds(), expected.GetChildPartitionIds())
                || partition.GetFromBound() != expected.GetFromBound()
                || partition.GetToBound() != expected.GetToBound())
            {
                error = TStringBuilder() << "Topic switchover partition graph mismatch at partition "
                    << partition.GetPartitionId();
                return false;
            }
            sourceById.erase(it);
        }

        return true;
    }

    bool IsOwnedByThisReplication(const NKikimrSchemeOp::TTableDescription& table) const {
        const auto& config = table.GetReplicationConfig();
        // Tables without an owner keep the legacy behavior.
        return !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) == PathId;
    }

    // A destination bootstrapped by SWITCHOVER is an ordinary writable table until the controller
    // demotes it, so the replica configuration checks cannot be applied to it yet. Everything else
    // -- keys, columns, families -- is still verified before anything is altered.
    bool NeedsSwitchover(const NKikimrSchemeOp::TTableDescription& got) const {
        return Switchover
            && got.GetReplicationConfig().GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE;
    }

    // Only a destination an import filled through a placeholder carries a stamp. A SWITCHOVER
    // target is demoted to IMPORTED without one, and a table the controller created was never
    // imported, so neither is checked.
    bool NeedsSnapshotProvenance(const NKikimrSchemeOp::TTableReplicationConfig& config) const {
        return AppData()->FeatureFlags.GetEnableAsyncReplicationSnapshotProvenance()
            && !Switchover
            && StreamName
            && (Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable)
            && config.GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTED;
    }

    // Refuses a snapshot that this replication's feed did not cover. The feed is identified by its
    // name, a GUID this replication minted on that source table, and by its creation version, since
    // a feed recreated after a failed setup keeps the name. The source database is diagnostics
    // only. An unstamped snapshot is refused: a check that passes when it cannot see anything is
    // indistinguishable from no check, and the feature flag is what keeps older sources working.
    bool CheckSnapshotProvenance(const NKikimrSchemeOp::TTableReplicationConfig& config,
            TString& error) const
    {
        if (!NeedsSnapshotProvenance(config)) {
            return true;
        }

        if (!config.GetSnapshotFeedsKnown()) {
            error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                << "': the snapshot that filled it records no async replication provenance, so"
                << " there is no way to tell whether it predates this replication's changefeed."
                << " Export the source with a version that records it, or disable"
                << " EnableAsyncReplicationSnapshotProvenance";
            return false;
        }

        if (!StreamCreated) {
            error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                << "': cannot read the creation version of changefeed '" << StreamPath << "'";
            return false;
        }

        for (const auto& feed : config.GetSnapshotReplicationFeeds()) {
            if (feed.GetName() == StreamName
                && feed.GetCreateStep() == StreamCreated->first
                && feed.GetCreateTxId() == StreamCreated->second)
            {
                return true;
            }
        }

        error = TStringBuilder() << "Cannot attach destination table '" << DstPath
            << "': the snapshot that filled it was not covered by changefeed '" << StreamPath
            << "', so it was taken before that changefeed began capturing changes."
            << " Changes made in between are in neither the snapshot nor the feed. Drop the"
            << " destination table, drop and recreate the replication, then export the source"
            << " only after its changefeeds are ready and import that snapshot";
        return false;
    }

    bool CheckTableScheme(const NKikimrSchemeOp::TTableDescription& got, TString& error) const {
        if (!NeedsSwitchover(got)) {
            if (!got.HasReplicationConfig()) {
                error = TStringBuilder() << "Cannot attach destination table '" << DstPath
                    << "': replication configuration is missing. Recreate the replication and import data"
                    << " into its destination tables before switching to STANDBY";
                return false;
            }

            if (!CheckReplicationConfig(got.GetReplicationConfig(), Mode, Consistency, error)) {
                return false;
            }

            if (!InitialScan && IsStandby() && !IsImported(got)) {
                // Fulltext and vector indexes are replicated as their impl tables, so the index table
                // target refers to an impl table directly (unlike a secondary index one).
                const auto srcParts = SplitPath(SrcPath);
                const auto dstParts = SplitPath(DstPath);
                const bool isIndexImplTable = !srcParts.empty() && !dstParts.empty()
                    && srcParts.back() == dstParts.back();

                if (Kind == TReplication::ETargetKind::IndexTable && isIndexImplTable) {
                    // Its impl table is still importing, i.e. the index was built from the restored data
                    // instead of being imported: its content (segment compaction, clustering) may differ
                    // from the source one, so it cannot be attached to the replication.
                    error = TStringBuilder() << "Cannot attach destination index table '" << DstPath
                        << "': it was built during the import instead of being restored, so its content"
                        << " may differ from the source one. Restore the index together with its data"
                        << " (--include-index-data, --index-population-mode Import) before switching to STANDBY";
                    return false;
                }

                error = "Destination table import is not complete (expected IMPORTED)";
                return false;
            }

            if (!CheckSnapshotProvenance(got.GetReplicationConfig(), error)) {
                return false;
            }
        }

        const NKikimrSchemeOp::TIndexedTableCreationConfig* indexedDesc = nullptr;
        const NKikimrSchemeOp::TTableDescription* tableDesc = nullptr;
        if (TxBody.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable) {
            indexedDesc = &TxBody.GetCreateIndexedTable();
            tableDesc = &indexedDesc->GetTableDescription();
        } else {
            tableDesc = &TxBody.GetCreateTable();
        }

        Y_ABORT_UNLESS(tableDesc);

        // check key
        if (tableDesc->KeyColumnNamesSize() != got.KeyColumnNamesSize()) {
            error = TStringBuilder() << "Key columns size mismatch"
                << ": expected: " << tableDesc->KeyColumnNamesSize()
                << ", got: " << got.KeyColumnNamesSize();
            return false;
        }

        for (ui32 i = 0; i < tableDesc->KeyColumnNamesSize(); ++i) {
            if (tableDesc->GetKeyColumnNames(i) != got.GetKeyColumnNames(i)) {
                error = TStringBuilder() << "Key column name mismatch"
                    << ": position: " << i
                    << ", expected: " << tableDesc->GetKeyColumnNames(i)
                    << ", got: " << got.GetKeyColumnNames(i);
                return false;
            }
        }

        // check columns
        THashMap<TStringBuf, const NKikimrSchemeOp::TColumnDescription*> columns;
        for (const auto& column : got.GetColumns()) {
            columns.emplace(column.GetName(), &column);
        }

        if (tableDesc->ColumnsSize() != columns.size()) {
            error = TStringBuilder() << "Columns size mismatch"
                << ": expected: " << tableDesc->ColumnsSize()
                << ", got: " << columns.size();
            return false;
        }

        // Compare family names instead of IDs: each cluster assigns its own IDs.
        THashMap<ui32, TStringBuf> gotFamilyNames;
        THashMap<TStringBuf, const NKikimrSchemeOp::TFamilyDescription*> families;
        gotFamilyNames.emplace(0, DefaultFamilyName);
        for (const auto& family : got.GetPartitionConfig().GetColumnFamilies()) {
            const auto name = GetFamilyName(family);
            if (name.empty()) {
                error = TStringBuilder() << "Unnamed non-default destination column family"
                    << ": id: " << family.GetId();
                return false;
            }
            gotFamilyNames[family.GetId()] = name;
            families.emplace(name, &family);
        }

        for (const auto& column : tableDesc->GetColumns()) {
            auto it = columns.find(column.GetName());
            if (it == columns.end()) {
                error = TStringBuilder() << "Cannot find column"
                    << ": name: " << column.GetName();
                return false;
            }

            if (column.GetType() != it->second->GetType()) {
                error = TStringBuilder() << "Column type mismatch"
                    << ": name: " << column.GetName()
                    << ", expected: " << column.GetType()
                    << ", got: " << it->second->GetType();
                return false;
            }

            if (!AreLiteralDefaultsEqual(column, *it->second)) {
                error = TStringBuilder() << "Column literal default mismatch"
                    << ": name: " << column.GetName();
                return false;
            }

            const auto expectedFamily = GetColumnFamilyName(column);
            const auto name = gotFamilyNames.find(it->second->GetFamily());
            const TStringBuf actualFamily = name == gotFamilyNames.end() ? TStringBuf("<unknown>") : name->second;
            if (name == gotFamilyNames.end() || actualFamily != expectedFamily) {
                error = TStringBuilder() << "Column family mismatch"
                    << ": column: " << column.GetName()
                    << ", expected: " << expectedFamily
                    << ", got: " << actualFamily;
                return false;
            }
        }

        for (const auto& expected : tableDesc->GetPartitionConfig().GetColumnFamilies()) {
            const auto name = GetFamilyName(expected);
            auto it = families.find(name);
            if (it == families.end()) {
                error = TStringBuilder() << "Cannot find column family"
                    << ": name: " << name;
                return false;
            }

            if (!CheckColumnFamilySettings(expected, *it->second, error)) {
                return false;
            }

            families.erase(it);
        }

        for (const auto& item : families) {
            if (item.first != DefaultFamilyName) {
                error = TStringBuilder() << "Unexpected column family"
                    << ": name: " << item.first;
                return false;
            }
        }

        // check indexes
        THashMap<TStringBuf, const NKikimrSchemeOp::TIndexDescription*> indexes;
        for (const auto& index : got.GetTableIndexes()) {
            indexes.emplace(index.GetName(), &index);
        }

        if (!indexedDesc) {
            if (!indexes.empty()) {
                error = TStringBuilder() << "Indexes size mismatch"
                    << ": expected: " << 0
                    << ", got: " << indexes.size();
                return false;
            }

            return true;
        }

        if (indexedDesc->IndexDescriptionSize() != indexes.size()) {
            error = TStringBuilder() << "Indexes size mismatch"
                << ": expected: " << indexedDesc->IndexDescriptionSize()
                << ", got: " << indexes.size();
            return false;
        }

        for (const auto& index : indexedDesc->GetIndexDescription()) {
            auto it = indexes.find(index.GetName());
            if (it == indexes.end()) {
                error = TStringBuilder() << "Cannot find index"
                    << ": name: " << index.GetName();
                return false;
            }

            if (index.GetType() != it->second->GetType()) {
                error = TStringBuilder() << "Index type mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << NKikimrSchemeOp::EIndexType_Name(index.GetType())
                    << ", got: " << NKikimrSchemeOp::EIndexType_Name(it->second->GetType());
                return false;
            }

            if (index.KeyColumnNamesSize() != it->second->KeyColumnNamesSize()) {
                error = TStringBuilder() << "Index key columns size mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << index.KeyColumnNamesSize()
                    << ", got: " << it->second->KeyColumnNamesSize();
                return false;
            }

            for (ui32 i = 0; i < index.KeyColumnNamesSize(); ++i) {
                if (index.GetKeyColumnNames(i) != it->second->GetKeyColumnNames(i)) {
                    error = TStringBuilder() << "Index key column name mismatch"
                        << ": name: " << index.GetName()
                        << ", position: " << i
                        << ", expected: " << index.GetKeyColumnNames(i)
                        << ", got: " << it->second->GetKeyColumnNames(i);
                    return false;
                }
            }

            if (index.DataColumnNamesSize() != it->second->DataColumnNamesSize()) {
                error = TStringBuilder() << "Index data columns size mismatch"
                    << ": name: " << index.GetName()
                    << ", expected: " << index.DataColumnNamesSize()
                    << ", got: " << it->second->DataColumnNamesSize();
                return false;
            }

            for (ui32 i = 0; i < index.DataColumnNamesSize(); ++i) {
                if (index.GetDataColumnNames(i) != it->second->GetDataColumnNames(i)) {
                    error = TStringBuilder() << "Index data column name mismatch"
                        << ": name: " << index.GetName()
                        << ", position: " << i
                        << ", expected: " << index.GetDataColumnNames(i)
                        << ", got: " << it->second->GetDataColumnNames(i);
                    return false;
                }
            }
        }

        return true;
    }

    void SubscribeDstPath() {
        Subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), DstPath));
        Become(&TThis::StateSubscribeDstPath);
    }

    STATEFN(StateSubscribeDstPath) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateSubscribeDstPath"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TSchemeBoardEvents::TEvNotifyDelete, Handle);
            hFunc(TSchemeBoardEvents::TEvNotifyUpdate, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic:
            return;
        case TReplication::ETargetKind::Transfer:
            return Error(NKikimrScheme::EStatus::StatusPathDoesNotExist,
                TStringBuilder() << "The target table `" << DstPath << "` does not exist");
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& desc = ev->Get()->DescribeSchemeResult;
        if (desc.GetStatus() != NKikimrScheme::StatusSuccess) {
            return;
        }

        const auto& entryDesc = desc.GetPathDescription().GetSelf();
        if (!entryDesc.HasCreateFinished() || !entryDesc.GetCreateFinished()) {
            return;
        }

        if (Kind == TReplication::ETargetKind::IndexTable && !IsOwnedByThisReplication(desc.GetPathDescription().GetTable())) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Index table is not owned by this replication");
        }
        DstPathId = ev->Get()->PathId;
        return Success();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (SchemeShardId != ev->Get()->TabletId) {
            return;
        }

        Retry();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        Retry();
    }

    void Success() {
        Y_ABORT_UNLESS(DstPathId || (Cdc && !Cdc->InitialCreateTxId));
        YDB_LOG_INFO("Success",
            {"dstPathId", DstPathId});

        auto result = MakeHolder<TEvPrivate::TEvCreateDstResult>(ReplicationId, TargetId, DstPathId, CreatePlaceholder);
        if (Cdc) {
            result->CdcState = std::make_unique<NKikimrReplicationController::TCdcTarget>();
            auto& state = *result->CdcState;
            if (!Cdc->InitialCreateTxId) {
                Cdc->Settings.TablePathId.ToProto(state.MutableTablePathId());
                state.SetActivateOnDetach(Cdc->ActivateOnDetach);
                *state.MutableDefinition() = Cdc->Definition;
                *state.MutableTopicSetup() = Cdc->Topic;
                state.SetInitialCreateTxId(TxId);
            } else {
                Cdc->Settings.StreamPathId.ToProto(state.MutableStreamPathId());
            }
        } else {
            result->PreparingCdc = PrepareCdcTable;
        }
        Send(Parent, result.Release());
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error, bool managedStreamAbsent = false) {
        YDB_LOG_ERROR("Error",
            {"status", status},
            {"reason", error});

        auto result = MakeHolder<TEvPrivate::TEvCreateDstResult>(ReplicationId, TargetId, status, error);
        result->ManagedStreamAbsent = managedStreamAbsent;
        Send(Parent, result.Release());
        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup(RetryGeneration));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != RetryGeneration) {
            return;
        }

        const auto state = CurrentStateFunc();
        if (state == &TThis::StateDescribeCdcSource) {
            return DescribeCdcSource();
        }
        if (Cdc) {
            return AllocateTxId();
        }
        if (state == &TThis::StateDescribeSrcPath) {
            DescribeSrcPath();
        } else if (state == &TThis::StateDescribeStream) {
            DescribeStream();
        } else if (state == &TThis::StateDescribeDstPath) {
            DescribeDstPath();
        } else if (state == &TThis::StateExecuteSchemeTx) {
            if (SwitchoverTx.HasAlterTable()) {
                // The demote may already have committed: its reply or completion notification can
                // be lost when the pipe breaks. Replaying it would be refused, because its ApplyIf
                // names the path version from before the demote bumped it, and the destination
                // would be left a read-only replica with no workers. Reconcile instead -- a fresh
                // describe either finds it already demoted, or prepares the demote anew.
                SwitchoverTx.Clear();
                return DescribeDstPath();
            }
            AllocateTxId();
        }
    }

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy == ev->Get()->YdbProxy) {
            return;
        }

        YdbProxy = ev->Get()->YdbProxy;
        // The old proxy discards its outstanding requests on shutdown.
        // Ignore late replies/retries and validate using the new credentials.
        if (CurrentStateFunc() == &TThis::StateDescribeCdcSource) {
            DescribeCdcSource();
        } else if (CurrentStateFunc() == &TThis::StateDescribeSrcPath) {
            ++RetryGeneration;
            DescribeSrcPath();
        } else if (CurrentStateFunc() == &TThis::StateDescribeStream) {
            ++RetryGeneration;
            DescribeStream();
        }
        // Other states either have not used the source yet or are already
        // reconciling local DDL. Keep their requests and retries intact.
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }

        if (const auto& actorId = std::exchange(TopicPreparer, {})) {
            Send(actorId, new TEvents::TEvPoison());
        }
        if (const auto& actorId = std::exchange(Subscriber, {})) {
            Send(actorId, new TEvents::TEvPoison());
        }
        TActorBootstrapped<TDstCreator>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
    }

    explicit TDstCreator(
            const TActorId& parent,
            ui64 schemeShardId,
            const TActorId& proxy,
            const TPathId& pathId,
            ui64 rid,
            ui64 tid,
            TReplication::ETargetKind kind,
            const TString& srcPath,
            const TString& dstPath,
            EReplicationMode mode,
            EConsistencyLevel consistency,
            const TString& database,
            bool initialScan,
            TReplication::EState desiredState,
            bool switchover,
            TTopicMirrorSettings&& topicMirror,
            const TString& streamName,
            const TString& streamPath)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , YdbProxy(proxy)
        , PathId(pathId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(kind)
        , SrcPath(srcPath)
        , StreamName(streamName)
        , StreamPath(streamPath)
        , DstPath(dstPath)
        , Mode(mode)
        , Consistency(consistency)
        , InitialScan(initialScan)
        , Switchover(switchover)
        // A switchover destination already exists and holds its data: there is no placeholder to
        // create for it, paused or not.
        , CreatePlaceholder(kind != TReplication::ETargetKind::Topic
            && !initialScan && !switchover && desiredState == TReplication::EState::Paused)
        , DesiredState(desiredState)
        , TopicMirror(std::move(topicMirror))
        , LogPrefix(CreateActorLogPrefix("DstCreator", ReplicationId, TargetId))
        , Database(database)
    {
    }

    TDstCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy, const TString& database,
            const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath, EConsistencyLevel consistency, TDstCdcSettings&& settings)
        : TDstCreator(parent, schemeShardId, proxy, replicationPathId, rid, tid,
            TReplication::ETargetKind::Topic, srcPath, {}, EReplicationMode::ReadOnly,
            consistency, database, true, TReplication::EState::Ready, false, {}, {}, {})
    {
        Cdc = std::make_unique<TCdcCreation>(TCdcCreation{.Settings = std::move(settings)});
        NeedToCheck = true;
    }

    TDstCreator(const TActorId& parent, ui64 schemeShardId, const TString& database,
            const TPathId& replicationPathId, ui64 rid, ui64 tid,
            EConsistencyLevel consistency, const NKikimrReplicationController::TCdcTarget& birth, const TString& consumer)
        : TDstCreator(parent, schemeShardId, {}, database, replicationPathId, rid, tid, {}, consistency, TDstCdcSettings{
            .TablePathId = TPathId::FromProto(birth.GetTablePathId()),
            .Consumer = consumer,
        })
    {
        Cdc->InitialCreateTxId = birth.GetInitialCreateTxId();
        Cdc->Definition = birth.GetDefinition();
        Cdc->Topic = birth.GetTopicSetup();
    }

    void PrepareCdcChildren() {
        PrepareCdcTable = true;
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!Database) {
            return Error(NKikimrScheme::StatusSchemeError, "Database name must not be empty");
        }

        AssignOwner = AppData()->FeatureFlags.GetEnableAsyncReplicationTableOwnership();
        if (Cdc) {
            if (SrcPath) {
                return DescribeCdcSource();
            }
            if (!Cdc->InitialCreateTxId || Cdc->Settings.Consumer.empty()
                || Cdc->Settings.Consumer != Cdc->Topic.GetReplicationSourceConsumer()
                || !Cdc->Definition.GetTopicPartitions() || Cdc->Definition.GetStreamDescription().GetState()
                    != NKikimrSchemeOp::ECdcStreamStateDisabled)
            {
                return Error(NKikimrScheme::StatusInvalidParameter, "Incomplete saved CDC creation request");
            }
            return AllocateTxId();
        }

        if (AppData()->FeatureFlags.GetEnableAsyncReplicationSnapshotProvenance()
            && !InitialScan && !Switchover && StreamName && StreamPath
            && (Kind == TReplication::ETargetKind::Table || Kind == TReplication::ETargetKind::IndexTable))
        {
            return DescribeStream();
        }
        Start();
    }

    void DescribeStream() {
        Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(StreamPath, {}), 0, RetryGeneration);
        Become(&TThis::StateDescribeStream);
    }

    STATEFN(StateDescribeStream) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeStream"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto& createdAt = result.GetEntry().CreatedAt;
            StreamCreated.emplace(createdAt.PlanStep, createdAt.TxId);
        } else if (IsRetryableError(result)) {
            return Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(RetryGeneration));
        } else {
            // Left unset: the check refuses rather than guesses.
            YDB_LOG_WARN("Cannot describe changefeed",
                {"path", StreamPath},
                {"issues", result.GetIssues().ToOneLineString()});
        }
        Start();
    }

    void Start() {
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::CdcTopic:
        case TReplication::ETargetKind::Topic:
            return Resolve(PathId);
        case TReplication::ETargetKind::IndexTable:
            if (!InitialScan && !CreatePlaceholder) {
                return Resolve(PathId);
            }
            [[fallthrough]];
        case TReplication::ETargetKind::Transfer:
            // indexed table will be created along with its indexes
            // transfer works with an existing table
            return SubscribeDstPath();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvPrivate::TEvUpdateYdbProxy, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    TActorId YdbProxy;
    const TPathId PathId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TString SrcPath;
    const TString StreamName;
    const TString StreamPath;
    // Creation version of this replication's own changefeed, read from the source.
    std::optional<std::pair<ui64, ui64>> StreamCreated;
    const TString DstPath;
    const EReplicationMode Mode;
    const EConsistencyLevel Consistency;
    const bool InitialScan;
    const bool Switchover;
    const bool CreatePlaceholder;
    bool PrepareCdcTable = false;
    const TReplication::EState DesiredState;
    const TTopicMirrorSettings TopicMirror;
    std::optional<NYdb::NTopic::TTopicDescription> SwitchoverSourceTopic;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    std::unique_ptr<TCdcCreation> Cdc;
    const TString Database;
    TString Owner;
    TTableProfiles TableProfiles;
    ui64 TxId = 0;
    ui64 WaitingTxId = 0;
    NKikimrSchemeOp::TModifyScheme TxBody;
    NKikimrSchemeOp::TModifyScheme SwitchoverTx;
    ui64 SwitchoverPathVersion = 0;
    struct TRefusal {
        ui64 PathVersion;
        NKikimrScheme::EStatus Status;
        TString Reason;
    };
    std::optional<TRefusal> SwitchoverRefusal;
    TActorId PipeCache;
    bool NeedToCheck = false;
    bool AssignOwner = false;
    ui64 RetryGeneration = 0;
    TPathId DstPathId;
    TActorId Subscriber;
    TActorId TopicPreparer;

}; // TDstCreator

static NKikimrSchemeOp::TTableReplicationConfig::EConsistencyLevel ConvertConsistencyLevel(EConsistencyLevel value) {
    switch (value) {
    case EConsistencyLevel::Row:
        return NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW;
    case EConsistencyLevel::Global:
        return NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL;
    }
}

static NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode ConvertMode(EReplicationMode value) {
    switch (value) {
    case EReplicationMode::ReadOnly:
        return NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
    }
}

void FillReplicationConfig(
        NKikimrSchemeOp::TTableReplicationConfig& out,
        EReplicationMode mode,
        EConsistencyLevel consistency)
{
    out.SetMode(ConvertMode(mode));
    out.SetConsistencyLevel(ConvertConsistencyLevel(consistency));
}

bool CheckReplicationConfig(
        const NKikimrSchemeOp::TTableReplicationConfig& in,
        EReplicationMode mode,
        EConsistencyLevel consistency,
        TString& error)
{
    if (in.GetMode() != ConvertMode(mode)) {
        error = TStringBuilder() << "Replication mode mismatch"
            << ": expected: " << ConvertMode(mode)
            << ", got: " << static_cast<int>(in.GetMode());
        return false;
    }

    if (in.GetConsistencyLevel() != ConvertConsistencyLevel(consistency)) {
        error = TStringBuilder() << "Replication consistency level mismatch"
            << ": expected: " << ConvertConsistencyLevel(consistency)
            << ", got: " << static_cast<int>(in.GetConsistencyLevel());
        return false;
    }

    return true;
}

static EConsistencyLevel ConvertConsistencyLevel(const NKikimrReplication::TConsistencySettings& settings) {
    switch (settings.GetLevelCase()) {
    case NKikimrReplication::TConsistencySettings::kRow:
        return EConsistencyLevel::Row;
    case NKikimrReplication::TConsistencySettings::kGlobal:
        return EConsistencyLevel::Global;
    default:
        Y_ABORT("Unexpected consistency level");
    }
}

IActor* CreateDstCdcCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy, const TString& database,
        const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath, EConsistencyLevel consistency, TDstCdcSettings&& settings)
{
    return new TDstCreator(parent, schemeShardId, proxy, database, replicationPathId, rid, tid, srcPath, consistency, std::move(settings));
}

IActor* TTargetCdcTopic::MakeDstCreator(const TActorContext& ctx) const {
    auto* replication = GetReplication();
    const auto consistency = ConvertConsistencyLevel(replication->GetConfig().GetConsistencySettings());
    if (Cdc.HasInitialCreateTxId()) {
        return new TDstCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetDatabase(),
            replication->GetPathId(), replication->GetId(), GetId(), consistency, Cdc, GetStreamConsumerName());
    }
    const auto* table = replication->FindTarget(Cdc.GetParentTargetId());
    Y_ABORT_UNLESS(table && table->GetDstPathId());
    TDstCdcSettings settings{
        .TablePathId = table->GetDstPathId(),
        .SourceStream = Cdc.GetSourceStream(),
        .Consumer = GetStreamConsumerName(),
    };
    return CreateDstCdcCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetYdbProxy(),
        replication->GetDatabase(), replication->GetPathId(), replication->GetId(), GetId(),
        GetSrcPath(), consistency, std::move(settings));
}

IActor* TTargetBase::MakeDstCreator(const TActorContext& ctx) const {
    auto* replication = GetReplication();
    if (GetKind() == TReplication::ETargetKind::Topic) {
        TTopicMirrorSettings topicMirror(replication->GetConfig().GetSrcConnectionParams(),
            GetSrcPath(), GetStreamConsumerName());
        return CreateDstTopicCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetYdbProxy(),
            replication->GetDatabase(), replication->GetPathId(),
            replication->GetId(), GetId(), GetSrcPath(), GetDstPath(),
            std::move(topicMirror), IsSwitchover(replication->GetConfig()));
    }

    auto* creator = new TDstCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetYdbProxy(),
        replication->GetPathId(), replication->GetId(), GetId(), GetKind(),
        GetSrcPath(), GetDstPath(), EReplicationMode::ReadOnly,
        ConvertConsistencyLevel(replication->GetConfig().GetConsistencySettings()), replication->GetDatabase(),
        replication->GetConfig().GetInitialScan(), replication->GetDesiredState(),
        IsSwitchover(replication->GetConfig()), {},
        GetStreamName(), GetStreamName() ? GetStreamPath() : TString());
    if (GetKind() == ETargetKind::Table && replication->GetConfig().GetInitialScan()
        && !replication->GetCdcChildren(GetId()).empty())
    {
        creator->PrepareCdcChildren();
    }
    return creator;
}

IActor* CreateDstCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
        const TString& database, const TPathId& pathId,
        ui64 rid, ui64 tid, TReplication::ETargetKind kind, const TString& srcPath, const TString& dstPath,
        EReplicationMode mode, EConsistencyLevel consistency, bool initialScan,
        TReplication::EState desiredState, bool switchover,
        const TString& streamName, const TString& streamPath)
{
    return new TDstCreator(parent, schemeShardId, proxy, pathId, rid, tid, kind, srcPath, dstPath,
        mode, consistency, database, initialScan, desiredState, switchover, {},
        streamName, streamPath);
}

IActor* CreateDstTopicCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
        const TString& database, const TPathId& pathId,
        ui64 rid, ui64 tid, const TString& srcPath, const TString& dstPath,
        TTopicMirrorSettings&& topicMirror, bool switchover)
{
    return new TDstCreator(parent, schemeShardId, proxy, pathId, rid, tid, TReplication::ETargetKind::Topic,
        srcPath, dstPath, EReplicationMode::ReadOnly, EConsistencyLevel::Row, database, !switchover,
        TReplication::EState::Ready, switchover, std::move(topicMirror), {}, {});
}

}
