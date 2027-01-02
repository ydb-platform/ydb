#include "dst_scheme_tx_actor.h"
#include "dst_cdc_creator.h"
#include "dst_cdc_creation.h"
#include "dst_creator.h"
#include "logging.h"
#include "private_events.h"
#include "target_cdc.h"
#include "topic_mirror.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/schema/schema.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/common/cdc.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

class TDstCdcCreator: public TDstSchemeTxActor<TDstCdcCreator> {
    friend class TDstSchemeTxActor<TDstCdcCreator>;

    enum class EMode {
        Prepare,
        Attach,
        FinishImport,
    };

    enum class EPath {
        Table,
        Stream,
        Topic,
    };

    void DescribeCdcSource() {
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(TString(ExtractParent(SrcPath)), {}), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeCdcSource);
    }

    STATEFN(StateDescribeCdcSource) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, HandleCdcSourceTable);
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, HandleCdcSourceTopic);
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
            Error(ConvertDstCreateStatus(result.GetStatus()), result.GetIssues().ToOneLineString());
        }
        return false;
    }

    void HandleCdcSourceTable(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!CheckSourceResponse(ev->Cookie, result)) {
            return;
        }

        const auto feeds = result.GetTableDescription().GetChangefeedDescriptions();
        const auto feed = FindIf(feeds, [&](const auto& item) { return item.GetName() == SourceStream.name(); });
        if (feed == feeds.end()) {
            return Error(NKikimrScheme::StatusPathDoesNotExist, "Source CDC removed after discovery",
                FromBackup ? ECdcCreateFailure::SourceRemoved : ECdcCreateFailure::Other);
        }

        if (MissingTopic) {
            return Error(ConvertDstCreateStatus(MissingTopic->GetStatus()), MissingTopic->GetIssues().ToOneLineString());
        }

        Ydb::Table::ChangefeedDescription actual;
        feed->SerializeTo(actual);
        if (FromBackup && actual.state() == Ydb::Table::ChangefeedDescription::STATE_DISABLED) {
            SourceStream.set_state(actual.state());
        }
        if (!google::protobuf::util::MessageDifferencer::Equivalent(SourceStream, actual)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Source CDC definition changed after discovery");
        }

        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcPath, {}), 0, ++RetryGeneration);
    }

    void HandleCdcSourceTopic(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        const bool missing = EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND);
        if (FromBackup && ev->Cookie == RetryGeneration && missing) {
            MissingTopic = result;
            return DescribeCdcSource();
        }

        if (!CheckSourceResponse(ev->Cookie, result)) {
            return;
        }

        const auto& topic = result.GetTopicDescription();
        if (!HasFixedCdcPartitions(NYdb::TProtoAccessor::GetProto(topic))) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC mirroring requires fixed unsplit source partitions",
                ECdcCreateFailure::UnsupportedPartitions);
        }

        TString error;
        if (!Cdc.Prepare(topic, SourceStream, error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }

        auto request = BuildTopicMirrorRequest(topic, Cdc.Settings.Consumer);
        request.mutable_partitioning_settings()->set_min_active_partitions(Cdc.Definition.GetTopicPartitions());
        request.set_path(CanonizePath(Database + "/" + SourceStream.name()));
        PrepareTopic(std::move(request));
    }

    void PrepareTopic(Ydb::Topic::CreateTopicRequest&& request) {
        TopicPreparer = Register(NPQ::NSchema::CreateCreateTopicActor(SelfId(), {
            .Database = Database,
            .Request = std::move(request),
            .PrepareOnly = true,
        }));
        Become(&TThis::StatePrepareCdcTopic);
    }

    STATEFN(StatePrepareCdcTopic) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NPQ::NSchema::TEvSchemaResponse, HandlePreparedCdcTopic);
        default:
            return StateBase(ev);
        }
    }

    void HandlePreparedCdcTopic(NPQ::NSchema::TEvSchemaResponse::TPtr& ev) {
        if (ev->Sender != TopicPreparer) {
            return;
        }

        TopicPreparer = {};
        const auto& response = *ev->Get();
        if (response.Status != Ydb::StatusIds::SUCCESS) {
            return Error(ConvertDstCreateStatus(static_cast<NYdb::EStatus>(response.Status)), response.ErrorMessage);
        }

        TString error;
        if (!Cdc.SetTopicSetup(response.ModifyScheme.GetCreatePersQueueGroup().GetPQTabletConfig(), error)) {
            return Error(NKikimrScheme::StatusInvalidParameter, error);
        }
        AllocateTxId();
    }

    void OnTxIdAllocated() {
        if (Mode == EMode::Prepare) {
            if (!PathId || !Cdc.Settings.TablePathId || Cdc.Settings.TablePathId.OwnerId != SchemeShardId) {
                return Error(NKikimrScheme::StatusInvalidParameter, "CDC creation requires a local destination table");
            }
            return Prepared();
        }

        DescribeCdc(EPath::Table);
    }

    void DescribeCdc(EPath path) {
        Describe = path;
        THolder<TEvSchemeShard::TEvDescribeScheme> request;
        if (path == EPath::Table) {
            request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(Cdc.Settings.TablePathId);
        } else {
            const TString streamPath = Cdc.TablePath + "/" + Cdc.Definition.GetStreamDescription().GetName();
            request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(
                path == EPath::Stream ? streamPath : streamPath + "/streamImpl");
        }
        request->Record.MutableOptions()->SetShowPrivateTable(true);
        request->Record.MutableOptions()->SetReturnPartitioningInfo(path == EPath::Topic);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId), 0, ++RetryGeneration);
        Become(&TThis::StateDescribeCdc);
    }

    STATEFN(StateDescribeCdc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleCdc);
        default:
            return StateBase(ev);
        }
    }

    void HandleCdc(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != RetryGeneration) {
            return;
        }

        const auto& record = ev->Get()->GetRecord();
        switch (Describe) {
        case EPath::Table:
            return HandleCdcTable(record);
        case EPath::Stream:
            return HandleCdcStream(record);
        case EPath::Topic:
            return HandleCdcTopic(record);
        }
    }

    bool CheckDescribe(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            Error(record.GetStatus(), record.GetReason());
            return false;
        }

        const auto& self = record.GetPathDescription().GetSelf();
        if (!self.GetCreateFinished() || self.GetPathState() != NKikimrSchemeOp::EPathStateNoChanges) {
            Retry();
            return false;
        }

        return true;
    }

    void HandleCdcTable(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            return Error(record.GetStatus(), record.GetReason(), ECdcCreateFailure::StreamAbsent);
        }
        if (!CheckDescribe(record)) {
            return;
        }

        TString error;
        if (!Cdc.CheckTable(record, PathId, SchemeShardId, Consistency, Owner, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        DescribeCdc(EPath::Stream);
    }

    void HandleCdcStream(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
            if (Cdc.AttachExisting) {
                return Error(record.GetStatus(), "CDC attachment requires an existing destination stream",
                    ECdcCreateFailure::StreamAbsent);
            }
            if (Cdc.Settings.StreamPathId || Cdc.Settings.TopicPathId) {
                return Error(record.GetStatus(), record.GetReason());
            }
            if (Cdc.TablePartitionCount != Cdc.Definition.GetTopicPartitions()) {
                const TString reason = TStringBuilder() << "Source feed has " << Cdc.Definition.GetTopicPartitions()
                    << " partitions, destination table has " << Cdc.TablePartitionCount;
                return Error(NKikimrScheme::StatusPreconditionFailed, reason, ECdcCreateFailure::UnsupportedPartitions);
            }

            Cdc.FillCreate(TxBody);
            return ExecuteCdcTx();
        }

        if (!CheckDescribe(record)) {
            return;
        }

        const auto& stream = record.GetPathDescription().GetCdcStreamDescription();
        if (Mode == EMode::FinishImport && stream.GetState() == NKikimrSchemeOp::ECdcStreamStateReady) {
            // IMPORT leaves feeds excluded from mirroring active.
            return Error(NKikimrScheme::StatusPreconditionFailed, "CDC already active", ECdcCreateFailure::AlreadyActive);
        }

        TString error;
        if (!Cdc.CheckStream(record, SchemeShardId, Owner, error)) {
            const auto createTxId = record.GetPathDescription().GetSelf().GetCreateTxId();
            const bool otherCreator = !Cdc.AttachExisting
                && createTxId
                && createTxId != Cdc.InitialCreateTxId;
            return Error(NKikimrScheme::StatusPreconditionFailed, error,
                otherCreator ? ECdcCreateFailure::StreamAbsent : ECdcCreateFailure::Other);
        }

        DescribeCdc(EPath::Topic);
    }

    void HandleCdcTopic(const NKikimrScheme::TEvDescribeSchemeResult& record) {
        if (!CheckDescribe(record)) {
            return;
        }

        if (Mode == EMode::FinishImport) {
            // Promotion keeps the imported partition layout and retention even if the source changed.
            const auto& topic = record.GetPathDescription().GetPersQueueGroup();
            const auto& config = topic.GetPQTabletConfig();
            const auto& consumer = config.GetReplicationSourceConsumer();
            if (!consumer.empty() && consumer != Cdc.Settings.Consumer) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "CDC destination registration changed");
            }
            Definition.SetTopicPartitions(topic.GetTotalGroupCount());
            Definition.SetRetentionPeriodSeconds(config.GetPartitionConfig().GetLifetimeSeconds());
            Topic.MutablePartitionConfig()->SetStorageLimitBytes(config.GetPartitionConfig().GetStorageLimitBytes());
        }

        TString error;
        if (!Cdc.CheckTopic(record, SchemeShardId, Owner, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if (Cdc.NeedsTopicSetup) {
            Cdc.FillTopicSetup(TxBody, record);
            return ExecuteCdcTx();
        }

        Attached();
    }

    void ExecuteCdcTx() {
        TxBody.SetInternal(true);
        PathId.ToProto(TxBody.MutableExpectedReplicationOwnerPathId());

        if (Cdc.AttachExisting) {
            // DROP keeps the read-only table and its owner id, but removes the replication.
            auto& owner = *TxBody.AddApplyIf();
            owner.SetPathOwnerId(PathId.OwnerId);
            owner.SetPathId(PathId.LocalPathId);
        }

        if (Refusal
            && google::protobuf::util::MessageDifferencer::Equivalent(TxBody, Refusal->Proposal))
        {
            return Error(Refusal->Status, Refusal->Reason,
                TxBody.HasCreateCdcStream() ? ECdcCreateFailure::StreamAbsent : ECdcCreateFailure::Other);
        }
        if (TxBody.HasCreateCdcStream() && Cdc.InitialCreateTxId) {
            TxId = Cdc.InitialCreateTxId;
        }
        ExecuteSchemeTx(TxBody, Owner);
    }

    void OnSchemeTxResult(const NKikimrScheme::TEvModifySchemeTransactionResult& record) {
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
            return record.HasPathCreateTxId() ? SubscribeTx(record.GetPathCreateTxId()) : Retry();
        case NKikimrScheme::StatusAlreadyExists:
            return AllocateTxId();
        case NKikimrScheme::StatusResourceExhausted:
            // SchemeShard also uses this status for the permanent per-table changefeed limit.
            if (record.GetReason().StartsWith("the limit of operations with tx type ")) {
                return Retry();
            }
            [[fallthrough]];
        default:
            if (RememberRefusal(record.GetStatus(), record.GetReason())) {
                return AllocateTxId();
            }
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    static bool IsCreateRefusal(NKikimrScheme::EStatus status) {
        switch (status) {
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusPathIsNotDirectory:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusNameConflict:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusReadOnly:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusQuotaExceeded:
        case NKikimrScheme::StatusResourceExhausted:
            return true;
        default:
            return false;
        }
    }

    bool RememberRefusal(NKikimrScheme::EStatus status, const TString& reason) {
        const bool createRejected = TxBody.HasCreateCdcStream() && IsCreateRefusal(status);
        if (status != NKikimrScheme::StatusPreconditionFailed && !createRejected) {
            return false;
        }
        Refusal = TRefusal{TxBody, status, reason};
        return true;
    }

    void OnSchemeTxComplete() {
        AllocateTxId();
    }

    void Prepared() {
        auto prepared = std::make_unique<NKikimrReplicationController::TCdcTarget>();
        Cdc.Settings.TablePathId.ToProto(prepared->MutableTablePathId());
        prepared->SetActivateOnDetach(Cdc.ActivateOnDetach);
        *prepared->MutableDefinition() = std::move(Definition);
        *prepared->MutableTopicSetup() = std::move(Topic);
        prepared->SetInitialCreateTxId(TxId);
        Send(Parent, new TEvPrivate::TEvCreateDstResult(ReplicationId, TargetId, std::move(prepared)));
        PassAway();
    }

    void Attached() {
        Send(Parent, new TEvPrivate::TEvCreateDstResult(ReplicationId, TargetId,
            Cdc.Settings.TopicPathId, Cdc.Settings.StreamPathId));
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error,
            ECdcCreateFailure failure = ECdcCreateFailure::Other)
    {
        if (failure == ECdcCreateFailure::AlreadyActive) {
            YDB_LOG_DEBUG("CDC already active");
        } else if (failure == ECdcCreateFailure::UnsupportedPartitions) {
            YDB_LOG_WARN("Skipping CDC mirror", {"reason", error});
        } else {
            YDB_LOG_ERROR("Error",
                {"status", status},
                {"reason", error});
        }

        auto result = MakeHolder<TEvPrivate::TEvCreateDstResult>(ReplicationId, TargetId, status, error);
        result->CdcFailure = failure;
        Send(Parent, result.Release());
        PassAway();
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(TDuration::Seconds(10), NActors::NewEvent<TEvents::TEvWakeup>(RetryGeneration));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != RetryGeneration) {
            return;
        }

        const auto state = CurrentStateFunc();
        if (state == &TThis::StateDescribeCdcSource) {
            DescribeCdcSource();
        } else if (state == &TThis::StateDescribeCdc || state == &TThis::StateExecuteSchemeTx) {
            AllocateTxId();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvPrivate::TEvUpdateYdbProxy, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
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

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy != ev->Get()->YdbProxy) {
            YdbProxy = ev->Get()->YdbProxy;
            if (CurrentStateFunc() == &TThis::StateDescribeCdcSource) {
                DescribeCdcSource();
            }
        }
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        if (TopicPreparer) {
            Send(TopicPreparer, new TEvents::TEvPoison());
        }
        TActorBootstrapped<TDstCdcCreator>::PassAway();
    }

    TDstCdcCreator(EMode mode, const TActorId& parent, ui64 schemeShardId, const TString& database,
            const TPathId& replicationPathId, ui64 rid, ui64 tid)
        : Mode(mode)
        , Parent(parent)
        , SchemeShardId(schemeShardId)
        , Database(database)
        , PathId(replicationPathId)
        , ReplicationId(rid)
        , TargetId(tid)
        , LogPrefix(CreateActorLogPrefix("DstCdcCreator", rid, tid))
        , Cdc(Definition, Topic)
    {}

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
    }

    TDstCdcCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy, const TString& database,
            const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath,
            const TPathId& tablePathId, const Ydb::Table::ChangefeedDescription& sourceStream, const TString& consumer, bool fromBackup)
        : TDstCdcCreator(EMode::Prepare, parent, schemeShardId, database, replicationPathId, rid, tid)
    {
        YdbProxy = proxy;
        SrcPath = srcPath;
        SourceStream = sourceStream;
        FromBackup = fromBackup;
        Cdc.Settings.TablePathId = tablePathId;
        Cdc.Settings.Consumer = consumer;
    }

    TDstCdcCreator(const TActorId& parent, ui64 schemeShardId, const TString& database,
            const TPathId& replicationPathId, ui64 rid, ui64 tid,
            const NKikimrReplication::TReplicationConfig& config,
            const NKikimrReplicationController::TCdcTarget& birth, const TString& consumer)
        : TDstCdcCreator(config.GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT
            && birth.GetPhase() == NKikimrReplicationController::TCdcTarget::STOPPING ? EMode::FinishImport : EMode::Attach,
            parent, schemeShardId, database, replicationPathId, rid, tid)
    {
        Consistency = ConvertConsistencyLevel(config.GetConsistencySettings());
        Cdc.Settings.TablePathId = TPathId::FromProto(birth.GetTablePathId());
        Cdc.Settings.Consumer = consumer;
        if (birth.HasStreamPathId()) {
            Cdc.Settings.StreamPathId = TPathId::FromProto(birth.GetStreamPathId());
        }
        Cdc.AttachExisting = !config.GetInitialScan();
        Cdc.ActivateOnDetach = birth.GetActivateOnDetach();
        Cdc.InitialCreateTxId = birth.GetInitialCreateTxId();
        Definition = birth.GetDefinition();
        Topic = birth.GetTopicSetup();
        if (Mode == EMode::FinishImport) {
            SourceStream = birth.GetSourceStream();
        }
    }

    void Bootstrap() {
        if (!Database) {
            return Error(NKikimrScheme::StatusSchemeError, "Database name must not be empty");
        }
        if (Mode == EMode::Prepare) {
            return DescribeCdcSource();
        }

        if (Mode == EMode::FinishImport) {
            Ydb::StatusIds::StatusCode status;
            TString error;
            auto& stream = *Definition.MutableStreamDescription();
            if (!FillChangefeedDescription(stream, SourceStream, status, error)) {
                return Error(NKikimrScheme::StatusInvalidParameter, error);
            }
            stream.SetState(NKikimrSchemeOp::ECdcStreamStateDisabled);
            return AllocateTxId();
        }

        const bool validConsumer = !Cdc.Settings.Consumer.empty()
            && Cdc.Settings.Consumer == Topic.GetReplicationSourceConsumer();
        const bool validDefinition = Definition.GetTopicPartitions()
            && Definition.GetStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateDisabled;
        const bool validIntent = Cdc.AttachExisting || Cdc.InitialCreateTxId;
        if (!validIntent || !validConsumer || !validDefinition) {
            return Error(NKikimrScheme::StatusInvalidParameter, "Incomplete saved CDC creation request");
        }
        AllocateTxId();
    }

private:
    const EMode Mode;
    const TActorId Parent;
    const ui64 SchemeShardId;
    const TString Database;
    const TPathId PathId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    TActorId YdbProxy;
    TString SrcPath;
    Ydb::Table::ChangefeedDescription SourceStream;
    bool FromBackup = false;
    std::optional<NYdb::TStatus> MissingTopic;
    NKikimrSchemeOp::TCreateCdcStream Definition;
    NKikimrPQ::TPQTabletConfig Topic;
    TCdcCreation Cdc;
    EConsistencyLevel Consistency = EConsistencyLevel::Row;
    EPath Describe = EPath::Table;
    TString Owner;
    ui64 RetryGeneration = 0;
    TActorId TopicPreparer;
    NKikimrSchemeOp::TModifyScheme TxBody;
    struct TRefusal {
        NKikimrSchemeOp::TModifyScheme Proposal;
        NKikimrScheme::EStatus Status;
        TString Reason;
    };
    std::optional<TRefusal> Refusal;
};

NActors::IActor* CreateDstCdcCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
        const TString& database, const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath,
        const TPathId& tablePathId, const Ydb::Table::ChangefeedDescription& sourceStream, const TString& consumer, bool fromBackup)
{
    return new TDstCdcCreator(parent, schemeShardId, proxy, database, replicationPathId, rid, tid, srcPath,
        tablePathId, sourceStream, consumer, fromBackup);
}

IActor* TTargetCdcTopic::MakeDstCreator(const TActorContext& ctx, bool /*probeOnly*/) const {
    auto* replication = GetReplication();
    const auto& cdc = GetCdc();
    if (cdc.HasInitialCreateTxId()) {
        return new TDstCdcCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetDatabase(),
            replication->GetPathId(), replication->GetId(), GetId(), replication->GetConfig(), cdc, GetStreamConsumerName());
    }

    const auto* table = replication->FindTarget(cdc.GetParentTargetId());
    Y_ABORT_UNLESS(table && table->GetDstPathId());

    return CreateDstCdcCreator(ctx.SelfID, replication->GetSchemeShardId(), replication->GetYdbProxy(),
        replication->GetDatabase(), replication->GetPathId(), replication->GetId(), GetId(),
        GetSrcPath(), table->GetDstPathId(), cdc.GetSourceStream(), GetStreamConsumerName(),
        replication->GetConfig().GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT);
}

}
