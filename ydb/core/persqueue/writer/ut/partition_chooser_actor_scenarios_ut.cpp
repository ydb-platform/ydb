#include <ydb/core/persqueue/writer/partition_chooser.h>
#include <ydb/core/persqueue/writer/partition_chooser_impl__abstract_chooser_actor.h>
#include <ydb/core/persqueue/writer/partition_chooser_impl__old_chooser_actor.h>
#include <ydb/core/persqueue/writer/partition_chooser_impl__sm_chooser_actor.h>
#include <ydb/core/persqueue/writer/pipe_utils.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>
#include <ydb/services/metadata/service.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/text_format.h>

#include <stdexcept>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NPQ;
using namespace NKikimr::NPQ::NPartitionChooser;
using namespace NKikimr::NTabletPipe::NTest;
using namespace Ydb::PersQueue::ErrorCode;

namespace {

void AddPartition(
    NKikimrSchemeOp::TPersQueueGroupDescription& conf,
    ui32 id,
    std::optional<TString> boundaryFrom = std::nullopt,
    std::optional<TString> boundaryTo = std::nullopt,
    std::vector<ui32> children = {},
    NKikimrPQ::ETopicPartitionStatus status = NKikimrPQ::ETopicPartitionStatus::Active)
{
    auto* p = conf.AddPartitions();
    p->SetPartitionId(id);
    p->SetTabletId(1000 + id);
    p->SetStatus(status);
    if (boundaryFrom) {
        p->MutableKeyRange()->SetFromBound(*boundaryFrom);
    }
    if (boundaryTo) {
        p->MutableKeyRange()->SetToBound(*boundaryTo);
    }
    for (ui32 c : children) {
        p->AddChildPartitionIds(c);
    }
}

NKikimrSchemeOp::TPersQueueGroupDescription MakeSmConfig() {
    NKikimrSchemeOp::TPersQueueGroupDescription result;
    result.SetBalancerTabletID(999);
    auto* config = result.MutablePQTabletConfig();
    config->SetTopicName("topic-1");
    config->SetTopicPath("/Root/topic-1");
    auto* strategy = config->MutablePartitionStrategy();
    strategy->SetMinPartitionCount(1);
    strategy->SetMaxPartitionCount(10);
    strategy->SetPartitionStrategyType(
        NKikimrPQ::TPQTabletConfig_TPartitionStrategyType_CAN_SPLIT);
    return result;
}

NKikimrSchemeOp::TPersQueueGroupDescription MakeOldConfig() {
    auto result = MakeSmConfig();
    result.MutablePQTabletConfig()->MutablePartitionStrategy()->SetPartitionStrategyType(
        NKikimrPQ::TPQTabletConfig_TPartitionStrategyType_DISABLED);
    return result;
}

NPersQueue::TTopicConverterPtr MakeConverter(const NKikimrSchemeOp::TPersQueueGroupDescription& config, bool firstClass = true) {
    return firstClass
        ? NPersQueue::TTopicNameConverter::ForFirstClass(config.GetPQTabletConfig())
        : NPersQueue::TTopicNameConverter::ForFederation("Root/PQ", config.GetPQTabletConfig(), "");
}

Ydb::ResultSet MakeSelectResultSet(std::optional<ui32> partition, std::optional<ui64> seqNo) {
    Ydb::ResultSet rs;
    auto addCol = [&](const char* name, Ydb::Type::PrimitiveTypeId typeId) {
        auto& column = *rs.add_columns();
        column.set_name(name);
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(typeId);
    };
    addCol("Partition", Ydb::Type::UINT32);
    addCol("CreateTime", Ydb::Type::UINT64);
    addCol("AccessTime", Ydb::Type::UINT64);
    addCol("SeqNo", Ydb::Type::UINT64);

    if (partition) {
        auto& row = *rs.add_rows();
        row.add_items()->set_uint32_value(*partition);
        row.add_items()->set_uint64_value(1);
        row.add_items()->set_uint64_value(2);
        row.add_items()->set_uint64_value(seqNo.value_or(0));
    }
    return rs;
}

class TTabletMock: public TActor<TTabletMock> {
public:
    TTabletMock(
        NKikimrPQ::ETopicPartitionStatus status = NKikimrPQ::ETopicPartitionStatus::Active,
        std::optional<ui64> checkSeqNo = std::nullopt,
        std::optional<ui64> maxSeqNo = std::nullopt,
        bool maxSeqNoPartitionActive = false,
        bool emptySourceIdInfo = false,
        bool noMaxSeqNoResult = false,
        NMsgBusProxy::EResponseStatus responseStatus = NMsgBusProxy::MSTATUS_OK)
        : TActor(&TThis::StateWork)
        , Status(status)
        , CheckSeqNo(checkSeqNo)
        , MaxSeqNo(maxSeqNo)
        , MaxSeqNoPartitionActive(maxSeqNoPartitionActive)
        , EmptySourceIdInfo(emptySourceIdInfo)
        , NoMaxSeqNoResult(noMaxSeqNoResult)
        , ResponseStatus(responseStatus)
    {
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvPQ::TEvCheckPartitionStatusRequest, Handle);
            HFunc(TEvPersQueue::TEvRequest, Handle);
            HFunc(TEvPersQueue::TEvGetPartitionIdForWrite, Handle);
            default:
                break;
        }
    }

    void Handle(TEvPQ::TEvCheckPartitionStatusRequest::TPtr& ev, const TActorContext& ctx) {
        auto response = MakeHolder<TEvPQ::TEvCheckPartitionStatusResponse>();
        response->Record.SetStatus(Status);
        if (CheckSeqNo) {
            response->Record.SetSeqNo(*CheckSeqNo);
        }
        ctx.Send(ev->Sender, response.Release());
    }

    void Handle(TEvPersQueue::TEvRequest::TPtr& ev, const TActorContext& ctx) {
        auto response = MakeHolder<TEvPersQueue::TEvResponse>();
        response->Record.SetStatus(ResponseStatus);
        response->Record.SetErrorCode(NPersQueue::NErrorCode::OK);
        response->Record.MutablePartitionResponse();

        if (!NoMaxSeqNoResult) {
            auto* result = response->Record.MutablePartitionResponse()->MutableCmdGetMaxSeqNoResult();
            result->SetIsPartitionActive(MaxSeqNoPartitionActive);
            if (!EmptySourceIdInfo) {
                auto* sn = result->AddSourceIdInfo();
                sn->SetSeqNo(MaxSeqNo.value_or(0));
                sn->SetState(MaxSeqNo
                    ? NKikimrPQ::TMessageGroupInfo::STATE_REGISTERED
                    : NKikimrPQ::TMessageGroupInfo::STATE_PENDING_REGISTRATION);
            }
        }
        ctx.Send(ev->Sender, response.Release());
    }

    void Handle(TEvPersQueue::TEvGetPartitionIdForWrite::TPtr& ev, const TActorContext& ctx) {
        ++PartitionIdRequests;
        auto response = MakeHolder<TEvPersQueue::TEvGetPartitionIdForWriteResponse>();
        response->Record.SetPartitionId(PqrPartitionId);
        ctx.Send(ev->Sender, response.Release());
    }

public:
    ui32 PqrPartitionId = 0;
    ui32 PartitionIdRequests = 0;

private:
    NKikimrPQ::ETopicPartitionStatus Status;
    std::optional<ui64> CheckSeqNo;
    std::optional<ui64> MaxSeqNo;
    bool MaxSeqNoPartitionActive;
    bool EmptySourceIdInfo;
    bool NoMaxSeqNoResult;
    NMsgBusProxy::EResponseStatus ResponseStatus;
};

class TMetaMock: public TActor<TMetaMock> {
public:
    TMetaMock()
        : TActor(&TThis::StateWork)
    {
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(NMetadata::NProvider::TEvPrepareManager, Handle);
    )

    void Handle(NMetadata::NProvider::TEvPrepareManager::TPtr& ev, const TActorContext& ctx) {
        ctx.Send(ev->Sender, NActors::NewEvent<NMetadata::NProvider::TEvManagerPrepared>(ev->Get()->GetManager()));
    }
};

struct TKqpSettings {
    Ydb::StatusIds::StatusCode CreateSessionStatus = Ydb::StatusIds::SUCCESS;
    Ydb::StatusIds::StatusCode SelectStatus = Ydb::StatusIds::SUCCESS;
    Ydb::StatusIds::StatusCode UpdateStatus = Ydb::StatusIds::SUCCESS;
    ui32 UpdateAbortsBeforeSuccess = 0;
    std::optional<ui32> SelectPartition;
    std::optional<ui64> SelectSeqNo;
    bool HoldCreateSession = false;
    bool LocalTableMissing = false;
    Ydb::StatusIds::StatusCode CreateTableStatus = Ydb::StatusIds::SUCCESS;
    bool Migration = false;
    std::optional<ui32> SharedPartition;
    std::optional<ui64> SharedSeqNo;
    std::optional<ui32> NameKeyPartition;
    std::optional<ui32> SharedNameKeyPartition;
    Ydb::StatusIds::StatusCode SharedStatus = Ydb::StatusIds::SUCCESS;
    std::optional<ui32> PartitionAfterAbort;
    std::optional<ui32> SharedWinnerOnFirstCommit;
    std::optional<ui32> SharedPartitionAfterUpdateMiss;
};

class TKqpMock: public TActor<TKqpMock> {
public:
    explicit TKqpMock(TKqpSettings settings)
        : TActor(&TThis::StateWork)
        , Settings(std::move(settings))
    {
    }

    struct TQuery {
        TString Database;
        TString Query;
        TString Session;
        TString Tx;
        ui64 AccessTime = 0;
        ui64 CreateTime = 0;
        bool Commit = false;
        TString Topic;
        ui64 Hash = 0;
        ui32 Partition = 0;
        ui64 SeqNo = 0;
    };
    TVector<TQuery> Queries;
    TString LegacyTopicName;
    ui32 CreateSessionRequests = 0;
    ui32 SelectRequests = 0;
    ui32 UpdateRequests = 0;
    TActorId PendingCreateSessionSender;
    ui64 PendingCreateSessionCookie = 0;

    void ReplyPendingCreateSession(const TActorContext& ctx) {
        UNIT_ASSERT(PendingCreateSessionSender);
        auto response = MakeHolder<NKqp::TEvKqp::TEvCreateSessionResponse>();
        response->Record.SetYdbStatus(Settings.CreateSessionStatus);
        if (Settings.CreateSessionStatus == Ydb::StatusIds::SUCCESS) {
            response->Record.MutableResponse()->SetSessionId("session-1");
        }
        ctx.Send(PendingCreateSessionSender, response.Release(), 0, PendingCreateSessionCookie);
        PendingCreateSessionSender = {};
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(NKqp::TEvKqp::TEvCreateSessionRequest, Handle);
        HFunc(NKqp::TEvKqp::TEvQueryRequest, Handle);
        IgnoreFunc(NKqp::TEvKqp::TEvCloseSessionRequest);
    )

    void Handle(NKqp::TEvKqp::TEvCreateSessionRequest::TPtr& ev, const TActorContext& ctx) {
        ++CreateSessionRequests;
        if (Settings.HoldCreateSession) {
            PendingCreateSessionSender = ev->Sender;
            PendingCreateSessionCookie = ev->Cookie;
            return;
        }
        auto response = MakeHolder<NKqp::TEvKqp::TEvCreateSessionResponse>();
        response->Record.SetYdbStatus(Settings.CreateSessionStatus);
        if (Settings.CreateSessionStatus == Ydb::StatusIds::SUCCESS) {
            response->Record.MutableResponse()->SetSessionId(ev->Get()->Record.GetRequest().GetDatabase() + "-session");
        }
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    }

    void Handle(NKqp::TEvKqp::TEvQueryRequest::TPtr& ev, const TActorContext& ctx) {
        UNIT_ASSERT(ev->Get()->IsInternalCall());
        const auto& request = ev->Get()->Record.GetRequest();
        const bool isUpdate = request.GetTxControl().commit_tx();
        const bool shared = Settings.Migration && request.GetDatabase() == "/Root/shared";
        TQuery query;
        query.Database = request.GetDatabase();
        query.Query = request.GetQuery();
        query.Session = request.GetSessionId();
        query.Tx = request.GetTxControl().tx_id();
        query.Commit = isUpdate;
        if (auto it = request.GetYdbParameters().find("$AccessTime"); it != request.GetYdbParameters().end()) {
            query.AccessTime = it->second.value().uint64_value();
        }
        if (auto it = request.GetYdbParameters().find("$CreateTime"); it != request.GetYdbParameters().end()) {
            query.CreateTime = it->second.value().uint64_value();
        }
        if (auto it = request.GetYdbParameters().find("$Topic"); it != request.GetYdbParameters().end()) {
            query.Topic = it->second.value().text_value();
        }
        if (auto it = request.GetYdbParameters().find("$Hash"); it != request.GetYdbParameters().end()) {
            query.Hash = it->second.value().has_uint32_value()
                ? it->second.value().uint32_value() : it->second.value().uint64_value();
        }
        if (auto it = request.GetYdbParameters().find("$Partition"); it != request.GetYdbParameters().end()) {
            query.Partition = it->second.value().uint32_value();
        }
        if (auto it = request.GetYdbParameters().find("$SeqNo"); it != request.GetYdbParameters().end()) {
            query.SeqNo = it->second.value().uint64_value();
        }
        const bool nameKey = Settings.Migration && query.Topic == LegacyTopicName;
        Queries.push_back(std::move(query));
        auto response = MakeHolder<NKqp::TEvKqp::TEvQueryResponse>();

        if (request.GetType() == NKikimrKqp::QUERY_TYPE_SQL_DDL) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetUserToken(), NACLib::TSystemUsers::Metadata().SerializeAsString());
            Settings.LocalTableMissing = false;
            response->Record.SetYdbStatus(Settings.CreateTableStatus);
        } else if (Settings.Migration && !shared && Settings.LocalTableMissing) {
            response->Record.SetYdbStatus(Ydb::StatusIds::SCHEME_ERROR);
        } else if (shared && Settings.SharedStatus != Ydb::StatusIds::SUCCESS) {
            response->Record.SetYdbStatus(Settings.SharedStatus);
        } else if (isUpdate) {
            ++UpdateRequests;
            auto status = Settings.UpdateStatus;
            if (shared && Settings.SharedWinnerOnFirstCommit) {
                Settings.SharedPartition = Settings.SharedWinnerOnFirstCommit;
                Settings.SharedWinnerOnFirstCommit.reset();
                status = Ydb::StatusIds::ABORTED;
            } else if (!shared && Settings.UpdateAbortsBeforeSuccess > 0) {
                --Settings.UpdateAbortsBeforeSuccess;
                status = Ydb::StatusIds::ABORTED;
                if (Settings.PartitionAfterAbort) {
                    Settings.SelectPartition = Settings.PartitionAfterAbort;
                    if (Settings.Migration) {
                        // The winning migration writer committed T0 before T1.
                        Settings.SharedPartition = Settings.PartitionAfterAbort;
                    }
                }
            }
            if (shared && status == Ydb::StatusIds::SUCCESS && request.GetQuery().Contains("UPSERT")) {
                Settings.SharedPartition = Queries.back().Partition;
                Settings.SharedSeqNo = Queries.back().SeqNo;
            }
            if (shared && status == Ydb::StatusIds::SUCCESS && request.GetQuery().Contains("RETURNING")) {
                auto* result = response->Record.MutableResponse()->AddYdbResults();
                auto* column = result->add_columns();
                column->set_name("Partition");
                column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);
                if (Settings.SharedPartition == Queries.back().Partition) {
                    result->add_rows()->add_items()->set_uint32_value(*Settings.SharedPartition);
                } else if (Settings.SharedPartitionAfterUpdateMiss) {
                    Settings.SharedPartition = Settings.SharedPartitionAfterUpdateMiss;
                }
            }
            response->Record.SetYdbStatus(status);
        } else {
            ++SelectRequests;
            response->Record.SetYdbStatus(Settings.SelectStatus);
            if (Settings.SelectStatus == Ydb::StatusIds::SUCCESS) {
                response->Record.MutableResponse()->MutableTxMeta()->set_id(request.GetDatabase() + "-tx");
                *response->Record.MutableResponse()->AddYdbResults() =
                    MakeSelectResultSet(nameKey
                        && (shared ? Settings.SharedNameKeyPartition.has_value() : Settings.NameKeyPartition.has_value())
                        ? (shared ? Settings.SharedNameKeyPartition : Settings.NameKeyPartition)
                        : (shared ? Settings.SharedPartition : Settings.SelectPartition),
                        shared ? Settings.SharedSeqNo : Settings.SelectSeqNo);
            }
        }
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    }

    TKqpSettings Settings;
};

class TPipeFailActor: public TActorBootstrapped<TPipeFailActor> {
public:
    TPipeFailActor(TActorId owner, ui64 tabletId)
        : Owner(owner)
        , TabletId(tabletId)
    {
    }

    void Bootstrap(const TActorContext& ctx) {
        ctx.Send(Owner, NActors::NewEvent<TEvTabletPipe::TEvClientConnected>(
            TabletId, NKikimrProto::ERROR, SelfId(), SelfId(), true, false, 0));
        PassAway();
    }

private:
    TActorId Owner;
    ui64 TabletId;
};

struct TPipeFailCreator {
    static IActor* CreateClient(const TActorId& owner, ui64 tabletId, const NTabletPipe::TClientConfig& = {}) {
        return new TPipeFailActor(owner, tabletId);
    }
};

class TPipeDestroyActor: public TActorBootstrapped<TPipeDestroyActor> {
public:
    TPipeDestroyActor(TActorId owner, ui64 tabletId)
        : Owner(owner)
        , TabletId(tabletId)
    {
    }

    void Bootstrap(const TActorContext& ctx) {
        ctx.Send(Owner, NActors::NewEvent<TEvTabletPipe::TEvClientConnected>(
            TabletId, NKikimrProto::OK, SelfId(), SelfId(), true, false, 1));
        ctx.Send(Owner, NActors::NewEvent<TEvTabletPipe::TEvClientDestroyed>(TabletId, SelfId(), SelfId()));
        PassAway();
    }

private:
    TActorId Owner;
    ui64 TabletId;
};

struct TPipeDestroyCreator {
    static IActor* CreateClient(const TActorId& owner, ui64 tabletId, const NTabletPipe::TClientConfig& = {}) {
        return new TPipeDestroyActor(owner, tabletId);
    }
};

class TMapChooser: public IPartitionChooser {
public:
    void Add(ui32 partitionId, ui64 tabletId) {
        Partitions[partitionId] = TPartitionInfo(partitionId, tabletId);
    }

    void SetSourcePartition(const TString& sourceId, ui32 partitionId) {
        BySource[sourceId] = partitionId;
    }

    void SetRandomPartition(ui32 partitionId) {
        RandomPartition = partitionId;
    }

    const TPartitionInfo* GetPartition(const TString& sourceId) const override {
        auto it = BySource.find(sourceId);
        if (it == BySource.end()) {
            return nullptr;
        }
        return GetPartition(it->second);
    }

    const TPartitionInfo* GetPartition(ui32 partitionId) const override {
        auto it = Partitions.find(partitionId);
        return it == Partitions.end() ? nullptr : &it->second;
    }

    const TPartitionInfo* GetRandomPartition() const override {
        return RandomPartition ? GetPartition(*RandomPartition) : nullptr;
    }

private:
    THashMap<ui32, TPartitionInfo> Partitions;
    THashMap<TString, ui32> BySource;
    std::optional<ui32> RandomPartition;
};

class TThrowInOnSelectedActor
    : public TAbstractPartitionChooserActor<TThrowInOnSelectedActor, TPipeMock>
{
public:
    using TParent = TAbstractPartitionChooserActor<TThrowInOnSelectedActor, TPipeMock>;

    TThrowInOnSelectedActor(
        TActorId parentId,
        const std::shared_ptr<IPartitionChooser>& chooser,
        NPersQueue::TTopicConverterPtr& fullConverter)
        : TParent(parentId, chooser, fullConverter, "source", std::nullopt, /*isServerless=*/false, {})
    {
    }

    void Bootstrap(const TActorContext& ctx) {
        if (!Initialize(ctx)) {
            return;
        }
        // Go to KQP path with NeedTable=false → OnSelected throws.
        InitTable(ctx);
    }

    void OnSelected(const TActorContext&) override {
        throw std::runtime_error("handler-boom");
    }
};

class TAclMock: public TActor<TAclMock> {
public:
    TAclMock()
        : TActor(&TAclMock::StateWork)
    {}

    bool Hold = false;
    bool Deny = false;
    bool MissingOnce = false;
    TActorId PendingSender;
    TVector<NKikimrTxUserProxy::TEvProposeTransaction> Requests;

private:
    void Handle(TEvTxUserProxy::TEvProposeTransaction::TPtr& ev, const TActorContext& ctx) {
        Requests.push_back(ev->Get()->Record);
        PendingSender = ev->Sender;
        if (MissingOnce) {
            MissingOnce = false;
            auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(TEvTxUserProxy::TResultStatus::ExecError);
            response->Record.SetSchemeShardStatus(NKikimrScheme::StatusPathDoesNotExist);
            ctx.Send(ev->Sender, response.Release());
        } else if (!Hold) {
            auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(
                Deny ? TEvTxUserProxy::TResultStatus::AccessDenied : TEvTxUserProxy::TResultStatus::ExecComplete);
            response->Record.SetSchemeShardStatus(NKikimrScheme::StatusSuccess);
            ctx.Send(ev->Sender, response.Release());
        }
    }

    STRICT_STFUNC(StateWork,
        HFunc(TEvTxUserProxy::TEvProposeTransaction, Handle);
    )
};

struct TEnv {
    TTestBasicRuntime Runtime;
    TActorId Edge;
    TKqpMock* Kqp = nullptr;
    TActorId KqpId;
    TAclMock* Acl = nullptr;
    bool IsServerless = false;
    NPersQueue::TTopicConverterPtr Converter;
    NKikimrSchemeOp::TPersQueueGroupDescription Config;
    std::shared_ptr<IPartitionChooser> Chooser;
    std::shared_ptr<TPartitionGraph> Graph;

    explicit TEnv(
        bool firstClassCitizen = true,
        bool useSrcIdMapping = true,
        TKqpSettings kqpSettings = {})
        : Runtime(1, false)
    {
        TPipeMock::Clear();

        TAppPrepare app;
        app.FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);
        app.PQConfig.SetTopicsAreFirstClassCitizen(firstClassCitizen);
        app.PQConfig.SetUseSrcIdMetaMappingInFirstClass(useSrcIdMapping);
        app.PQConfig.SetSourceIdTablePath("/Root/.metadata/TopicPartitionsMapping");
        if (kqpSettings.Migration) {
            app.FeatureFlags.SetEnableTopicSourceIdMappingById(true);
            app.FeatureFlags.SetEnablePartitionMappingTableMigrationPhase1(true);
            app.PQConfig.SetDatabase("/Root/shared");
            app.PQConfig.SetSourceIdTablePath("/Root/shared/PQ/SourceIdMeta2");
        }
        Runtime.Initialize(app.Unwrap());
        Runtime.GetAppData().TenantName = "/Root";

        Edge = Runtime.AllocateEdgeActor();

        auto* meta = new TMetaMock();
        auto metaId = Runtime.Register(meta);
        Runtime.EnableScheduleForActor(metaId);
        Runtime.RegisterService(NMetadata::NProvider::MakeServiceId(Runtime.GetNodeId(0)), metaId);

        Acl = new TAclMock();
        Acl->MissingOnce = kqpSettings.LocalTableMissing;
        Kqp = new TKqpMock(std::move(kqpSettings));
        KqpId = Runtime.Register(Kqp);
        Runtime.EnableScheduleForActor(KqpId);
        Runtime.RegisterService(NKqp::MakeKqpProxyID(Runtime.GetNodeId(0)), KqpId);
        Runtime.RegisterService(MakeTxProxyID(), Runtime.Register(Acl));
    }

    TActorId RegisterTablet(ui32 partitionId, TTabletMock* mock) {
        auto id = Runtime.Register(mock);
        Runtime.EnableScheduleForActor(id);
        TPipeMock::Register(1000 + partitionId, id);
        return id;
    }

    TActorId RegisterBalancer(TTabletMock* mock) {
        auto id = Runtime.Register(mock);
        Runtime.EnableScheduleForActor(id);
        TPipeMock::Register(Config.GetBalancerTabletID(), id);
        return id;
    }

    void SetupSm(NKikimrSchemeOp::TPersQueueGroupDescription config, bool firstClass = true) {
        Config = std::move(config);
        Converter = MakeConverter(Config, firstClass);
        Chooser = CreatePartitionChooser(Config, true);
        Graph = MakeSharedPartitionGraph(Config);
    }

    void SetupOld(NKikimrSchemeOp::TPersQueueGroupDescription config, bool firstClass = true) {
        Config = std::move(config);
        Converter = MakeConverter(Config, firstClass);
        Chooser = CreatePartitionChooser(Config, true);
        Graph = MakeSharedPartitionGraph(Config);
    }

    TActorId StartSm(
        const TString& sourceId,
        std::optional<ui32> prefered = std::nullopt)
    {
        auto actorId = Runtime.Register(CreatePartitionChooserActor<TPipeMock>(
            Edge, Config, Chooser, Graph, Converter, sourceId, prefered, IsServerless, {}));
        Runtime.EnableScheduleForActor(actorId);
        Runtime.DispatchEvents();
        return actorId;
    }

    template <typename TPipeCreator>
    TActorId StartSmWithPipe(
        const TString& sourceId,
        std::optional<ui32> prefered = std::nullopt)
    {
        auto actorId = Runtime.Register(new TSMPartitionChooserActor<TPipeCreator>(
            Edge, Config, Chooser, Graph, Converter, sourceId, prefered, IsServerless, {}));
        Runtime.EnableScheduleForActor(actorId);
        Runtime.DispatchEvents();
        return actorId;
    }

    TActorId StartOld(
        const TString& sourceId,
        std::optional<ui32> prefered = std::nullopt)
    {
        auto actorId = Runtime.Register(CreatePartitionChooserActor<TPipeMock>(
            Edge, Config, Chooser, Graph, Converter, sourceId, prefered, IsServerless, {}));
        Runtime.EnableScheduleForActor(actorId);
        Runtime.DispatchEvents();
        return actorId;
    }

    THolder<TEvPartitionChooser::TEvChooseResult> WaitResult(TDuration timeout = TDuration::Seconds(2)) {
        auto ev = Runtime.GrabEdgeEvent<TEvPartitionChooser::TEvChooseResult>(Edge, timeout);
        if (!ev) {
            return {};
        }
        return THolder<TEvPartitionChooser::TEvChooseResult>(ev->Release().Release());
    }

    THolder<TEvPartitionChooser::TEvChooseError> WaitError(TDuration timeout = TDuration::Seconds(2)) {
        auto ev = Runtime.GrabEdgeEvent<TEvPartitionChooser::TEvChooseError>(Edge, timeout);
        if (!ev) {
            return {};
        }
        return THolder<TEvPartitionChooser::TEvChooseError>(ev->Release().Release());
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TPartitionChooserActorScenarios) {

Y_UNIT_TEST(FastPath_ActiveWithSeqNo) {
    TEnv env;
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Active, /*checkSeqNo=*/42));

    env.StartSm("A_Source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    UNIT_ASSERT(result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 42);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->SelectRequests, 0);
    UNIT_ASSERT(env.Kqp->UpdateRequests >= 1);
}

Y_UNIT_TEST(MigrationFlags_FirstClassWithoutMappingKeepsOwnershipFastPath) {
    TKqpSettings settings;
    settings.Migration = true;
    TEnv env(/*firstClassCitizen=*/true, /*useSrcIdMapping=*/false, settings);
    env.IsServerless = true;
    auto config = MakeSmConfig();
    config.MutablePQTabletConfig()->SetYdbDatabasePath("/Root/local");
    config.MutablePQTabletConfig()->SetTopicPath("/Root/local/topic-1");
    config.MutablePQTabletConfig()->MutableId()->SetId(42);
    AddPartition(config, 0);
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Active, /*checkSeqNo=*/42));

    env.StartSm("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    UNIT_ASSERT(result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 42);
    UNIT_ASSERT(env.Acl->Requests.empty());
    UNIT_ASSERT(env.Kqp->Queries.empty());
}

Y_UNIT_TEST(EmptySourceId_RandomPartition) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    AddPartition(config, 1, {}, {});
    env.SetupSm(std::move(config));

    auto chooser = std::make_shared<TMapChooser>();
    chooser->Add(0, 1000);
    chooser->Add(1, 1001);
    chooser->SetRandomPartition(1);
    env.Chooser = chooser;

    env.RegisterTablet(1, new TTabletMock());
    env.StartSm("");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
}

Y_UNIT_TEST(PipeConnectFail_OwnershipFast) {
    TEnv env;
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));

    env.StartSmWithPipe<TPipeFailCreator>("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("Pipe closed"));
}

Y_UNIT_TEST(PipeDestroyed_OwnershipFast) {
    TEnv env;
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));

    env.StartSmWithPipe<TPipeDestroyCreator>("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("Pipe closed"));
}

Y_UNIT_TEST(KqpCreateSessionError) {
    TKqpSettings kqp;
    kqp.CreateSessionStatus = Ydb::StatusIds::UNAVAILABLE;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("PQ53"));
}

Y_UNIT_TEST(KqpSelectError) {
    TKqpSettings kqp;
    kqp.SelectStatus = Ydb::StatusIds::GENERIC_ERROR;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("PQ50"));
}

Y_UNIT_TEST(KqpUpdateError) {
    TKqpSettings kqp;
    kqp.UpdateStatus = Ydb::StatusIds::GENERIC_ERROR;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("PQ51"));
}

Y_UNIT_TEST(KqpUpdateAbortedThenSuccess) {
    TKqpSettings kqp;
    kqp.UpdateAbortsBeforeSuccess = 1;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    UNIT_ASSERT(env.Kqp->CreateSessionRequests >= 2);
    UNIT_ASSERT(env.Kqp->UpdateRequests >= 2);
}

Y_UNIT_TEST(NeedTableFalse_SkipsKqpSelect) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->SelectRequests, 0);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->UpdateRequests, 0);
}

Y_UNIT_TEST(PartitionInactiveAfterChoose) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Inactive));

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("active"));
}

Y_UNIT_TEST(PreferedPartitionMissing) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));

    auto chooser = std::make_shared<TMapChooser>();
    chooser->Add(0, 1000);
    env.Chooser = chooser;

    env.StartSm("", /*prefered=*/5);
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
}

Y_UNIT_TEST(PreferedConflictsWithBoundSourceId) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 7;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, "F");
    AddPartition(config, 1, "F", {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());
    env.RegisterTablet(1, new TTabletMock());

    env.StartSm("A_Source", /*prefered=*/1);
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::BAD_REQUEST);
    UNIT_ASSERT(error->ErrorMessage.Contains("already bound"));
}

Y_UNIT_TEST(BadSourceId_ErrorCode) {
    TEnv env;
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));

    env.StartSm("base64:a***");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::BAD_REQUEST);
}

Y_UNIT_TEST(PC02_ChooserMissesActiveChild) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 3;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    // 0 is old inactive parent; leaf 1 is inactive in config → not in boundary chooser;
    // active partition 2 exists for boundary of new writes.
    AddPartition(config, 0, {}, "F", {1}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 1, {}, "F", {}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 2, "F", {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Inactive));
    env.RegisterTablet(2, new TTabletMock());

    // SourceId that maps outside child-1 hierarchy boundary path: use AsIs "Y..." → partition 2.
    // Table says old writes were to partition 0; activeChildren={1}; chooser has no 1 → PC02.
    env.StartSm("Y_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::ERROR);
    UNIT_ASSERT(error->ErrorMessage.Contains("PC02"));
}

Y_UNIT_TEST(GetMaxSeqNo_BasicCheckFail) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 3;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {}, {1}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 1, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(
        NKikimrPQ::ETopicPartitionStatus::Inactive,
        /*checkSeqNo=*/std::nullopt,
        /*maxSeqNo=*/std::nullopt,
        /*maxSeqNoPartitionActive=*/false,
        /*emptySourceIdInfo=*/false,
        /*noMaxSeqNoResult=*/false,
        NMsgBusProxy::MSTATUS_ERROR));
    env.RegisterTablet(1, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
}

Y_UNIT_TEST(GetMaxSeqNo_AbsentResult) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 3;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {}, {1}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 1, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(
        NKikimrPQ::ETopicPartitionStatus::Inactive,
        std::nullopt, std::nullopt, false, false, /*noMaxSeqNoResult=*/true));
    env.RegisterTablet(1, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("Absent MaxSeqNo"));
}

Y_UNIT_TEST(GetMaxSeqNo_StaleLeader) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 3;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {}, {1}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 1, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(
        NKikimrPQ::ETopicPartitionStatus::Inactive,
        std::nullopt, 10, /*maxSeqNoPartitionActive=*/true));
    env.RegisterTablet(1, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("stale leader"));
}

Y_UNIT_TEST(GetMaxSeqNo_EmptySourceIdInfo) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 3;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {}, {1}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    AddPartition(config, 1, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(
        NKikimrPQ::ETopicPartitionStatus::Inactive,
        std::nullopt, std::nullopt, false, /*emptySourceIdInfo=*/true));
    env.RegisterTablet(1, new TTabletMock());

    env.StartSm("A_Source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("Empty source id info"));
}

Y_UNIT_TEST(OldActor_PqrRoundRobin) {
    TEnv env(/*fcc=*/false, /*mapping=*/false);
    auto config = MakeOldConfig();
    AddPartition(config, 0);
    AddPartition(config, 1);
    env.SetupOld(std::move(config));

    auto* balancer = new TTabletMock();
    balancer->PqrPartitionId = 1;
    env.RegisterBalancer(balancer);

    env.StartOld("");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
}

Y_UNIT_TEST(OldActor_AbortedInsertWithEmptyRereadUsesCachedBalancerPartition) {
    TKqpSettings settings;
    settings.UpdateAbortsBeforeSuccess = 1;
    // Both SELECTs return no row; migration is disabled.
    TEnv env(/*fcc=*/false, /*mapping=*/false, settings);
    auto config = MakeOldConfig();
    AddPartition(config, 0);
    AddPartition(config, 1);
    env.SetupOld(std::move(config));

    auto* balancer = new TTabletMock();
    balancer->PqrPartitionId = 1;
    env.RegisterBalancer(balancer);

    env.StartOld("new-source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->SelectRequests, 2);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->UpdateRequests, 2);
    UNIT_ASSERT_VALUES_EQUAL(balancer->PartitionIdRequests, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 4);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries[1].Partition, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries[3].Partition, 1);
}

Y_UNIT_TEST(OldActor_PqrPipeFail) {
    TEnv env(/*fcc=*/false, /*mapping=*/false);
    auto config = MakeOldConfig();
    AddPartition(config, 0);
    env.SetupOld(std::move(config));
    // Balancer tablet is not registered → pipe connect fails for TPipeMock ERROR path.
    // Use fail creator via direct old actor construction.
    auto actorId = env.Runtime.Register(new TPartitionChooserActor<TPipeFailCreator>(
        env.Edge, env.Config, env.Chooser, env.Converter, "", std::nullopt, env.IsServerless, {}));
    env.Runtime.EnableScheduleForActor(actorId);
    env.Runtime.DispatchEvents();

    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT(error->ErrorMessage.Contains("Pipe"));
}

Y_UNIT_TEST(OldActor_PreferedConflict) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 5;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeOldConfig();
    AddPartition(config, 0);
    AddPartition(config, 1);
    env.SetupOld(std::move(config));

    env.StartOld("A_Source", /*prefered=*/1);
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::BAD_REQUEST);
}

Y_UNIT_TEST(OldActor_PreferedMissing) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeOldConfig();
    AddPartition(config, 0);
    env.SetupOld(std::move(config));

    auto chooser = std::make_shared<TMapChooser>();
    chooser->Add(0, 1000);
    env.Chooser = chooser;

    env.StartOld("A_Source", /*prefered=*/7);
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::BAD_REQUEST);
}

Y_UNIT_TEST(RefreshRequest_UpdatesAccessTimeWithoutSecondResult) {
    TKqpSettings kqp;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Active, 11));

    auto actorId = env.StartSm("A_Source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);

    const ui32 updatesAfterResult = env.Kqp->UpdateRequests;
    UNIT_ASSERT(updatesAfterResult >= 1);

    ui32 extraResults = 0;
    env.Runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->Recipient == env.Edge && ev->CastAsLocal<TEvPartitionChooser::TEvChooseResult>()) {
            ++extraResults;
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    });

    env.Runtime.Send(IEventHandle::Create(actorId, env.Edge, NActors::NewEvent<TEvPartitionChooser::TEvRefreshRequest>()));

    TDispatchOptions options;
    options.CustomFinalCondition = [&]() {
        return env.Kqp->UpdateRequests > updatesAfterResult;
    };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));

    UNIT_ASSERT_C(env.Kqp->UpdateRequests > updatesAfterResult,
        "updatesAfterResult=" << updatesAfterResult << " now=" << env.Kqp->UpdateRequests);
    UNIT_ASSERT_VALUES_EQUAL(extraResults, 0);
}

Y_UNIT_TEST(ExceptionInOnSelected_RepliesError) {
    TEnv env(/*fcc=*/true, /*mapping=*/false);
    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.Converter = MakeConverter(config);
    env.Chooser = CreatePartitionChooser(config, true);

    auto actorId = env.Runtime.Register(new TThrowInOnSelectedActor(env.Edge, env.Chooser, env.Converter));
    env.Runtime.EnableScheduleForActor(actorId);
    env.Runtime.DispatchEvents();

    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::ERROR);
    UNIT_ASSERT(error->ErrorMessage.Contains("Unhandled exception"));
    UNIT_ASSERT(error->ErrorMessage.Contains("handler-boom"));
}

Y_UNIT_TEST(RegisteredSourceId_PersistsSeqNo) {
    TKqpSettings kqp;
    kqp.SelectPartition = 0;
    kqp.SelectSeqNo = 17;
    TEnv env(/*fcc=*/true, /*mapping=*/true, kqp);

    auto config = MakeSmConfig();
    AddPartition(config, 0, {}, {});
    env.SetupSm(std::move(config));
    env.RegisterTablet(0, new TTabletMock());

    env.StartSm("A_Source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    UNIT_ASSERT(result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 17);
}


void SetupMigration(TEnv& env, bool split = false) {
    env.IsServerless = true;
    auto config = split ? MakeSmConfig() : MakeOldConfig();
    config.MutablePQTabletConfig()->SetYdbDatabasePath("/Root/local");
    config.MutablePQTabletConfig()->SetTopicPath("/Root/local/topic-1");
    config.MutablePQTabletConfig()->SetFederationAccount("account");
    config.MutablePQTabletConfig()->SetDC("dc1");
    config.MutablePQTabletConfig()->MutableId()->SetId(42);
    config.MutablePQTabletConfig()->MutableId()->SetTxStep(0);
    AddPartition(config, 0, {}, split ? std::optional<TString>("M") : std::nullopt);
    AddPartition(config, 1, split ? std::optional<TString>("M") : std::nullopt, {});
    const bool firstClass = env.Runtime.GetAppData().PQConfig.GetTopicsAreFirstClassCitizen();
    if (split) {
        env.SetupSm(std::move(config), firstClass);
    } else {
        env.SetupOld(std::move(config), firstClass);
    }
    env.Kqp->LegacyTopicName = env.Converter->GetClientsideName();
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->LegacyTopicName, firstClass ? "topic-1" : "rt3.dc1--account--topic-1");
    env.RegisterTablet(0, new TTabletMock());
    env.RegisterTablet(1, new TTabletMock());
    env.RegisterBalancer(new TTabletMock());
}

Y_UNIT_TEST(MigrationPhase2_LocalHitUpdatesAndRefreshesOnlyLocalRow) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SelectSeqNo = 17;
    TEnv env(false, true, settings);
    env.Runtime.GetAppData().FeatureFlags.SetEnablePartitionMappingTableMigrationPhase2(true);
    SetupMigration(env, true);
    const auto actor = env.StartSm("A_source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT(result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 17);

    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Tx, "/Root/local-tx");
    env.Runtime.Send(IEventHandle::Create(actor, env.Edge, NActors::NewEvent<TEvPartitionChooser::TEvRefreshRequest>()));
    TDispatchOptions options;
    options.FinalEvents.emplace_back(NKqp::TEvKqp::TEvQueryResponse::EventType);
    UNIT_ASSERT(env.Runtime.DispatchEvents(options, TDuration::Seconds(1)));
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 3);
    UNIT_ASSERT(queries[2].Tx.empty());
    for (const auto& query : queries) {
        UNIT_ASSERT_VALUES_EQUAL(query.Database, "/Root/local");
        UNIT_ASSERT(query.Query.Contains("`.metadata/TopicPartitionsMapping`"));
        UNIT_ASSERT_VALUES_EQUAL(query.Topic, "topic-1+42");
    }
    for (size_t i : {1u, 2u}) {
        UNIT_ASSERT(queries[i].Query.Contains("SET AccessTime = $AccessTime"));
        UNIT_ASSERT_VALUES_EQUAL(queries[i].Partition, 1);
    }
}

Y_UNIT_TEST(MigrationPhase2_LocalMissCreatesOnlyLocalRow) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    env.Runtime.GetAppData().FeatureFlags.SetEnablePartitionMappingTableMigrationPhase2(true);
    SetupMigration(env);
    env.StartOld("source", 0);
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 2);
    for (const auto& query : queries) {
        UNIT_ASSERT_VALUES_EQUAL(query.Database, "/Root/local");
        UNIT_ASSERT(query.Query.Contains("`.metadata/TopicPartitionsMapping`"));
        UNIT_ASSERT_VALUES_EQUAL(query.Topic, "topic-1+42");
    }
    UNIT_ASSERT(queries[0].Query.Contains("SELECT"));
    UNIT_ASSERT(queries[1].Query.Contains("UPSERT"));
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Tx, "/Root/local-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Partition, 0);
}

Y_UNIT_TEST(FirstClassMappingByIdScopesSharedKeysByOwner) {
    for (ui64 ownerId : {1001u, 1002u}) {
        TKqpSettings settings;
        settings.SelectPartition = 1;
        TEnv env(/*firstClassCitizen=*/true, /*useSrcIdMapping=*/true, settings);
        env.Runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(true);
        env.Runtime.GetAppData().TenantName = "/Root/shared";
        SetupMigration(env);
        auto* tablet = env.Config.MutablePQTabletConfig();
        const TString database = "/Root/db" + ToString(ownerId);
        tablet->SetYdbDatabasePath(database);
        tablet->SetTopicPath(database + "/topic-1");
        tablet->MutableId()->SetOwnerId(ownerId);
        env.Converter = MakeConverter(env.Config);

        env.StartOld("source");
        UNIT_ASSERT(env.WaitResult());
        UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 2);
        const TString expected = ToString(ownerId) + "+42";
        const auto key = NSourceIdEncoding::EncodeSrcId(expected, "source", ESourceIdTableGeneration::PartitionMapping);
        for (const auto& query : env.Kqp->Queries) {
            UNIT_ASSERT_VALUES_EQUAL(query.Database, "/Root/shared");
            UNIT_ASSERT_VALUES_EQUAL(query.Topic, expected);
            UNIT_ASSERT_VALUES_EQUAL(query.Hash, key.KeysHash);
        }
    }
}

Y_UNIT_TEST(MigrationPhase1_FirstClassLocalHitUpdatesSharedMapping) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 1;
    TEnv env(/*firstClassCitizen=*/true, /*useSrcIdMapping=*/true, settings);
    env.Runtime.GetAppData().TenantName = "/Root/shared";
    SetupMigration(env);
    env.Config.MutablePQTabletConfig()->MutableId()->SetOwnerId(1001);
    env.StartOld("source");
    UNIT_ASSERT(env.WaitResult());

    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Topic, "1001+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT(queries[1].Query.Contains("/Root/shared/.metadata/TopicPartitionsMapping`"));
    UNIT_ASSERT(queries[1].Query.Contains("ProducerId = $SourceId AND Partition = $Partition RETURNING Partition;"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/local");
    UNIT_ASSERT(queries[2].Query.Contains("UPDATE `.metadata/TopicPartitionsMapping`"));
    UNIT_ASSERT(!queries[2].Query.Contains("RETURNING"));
}

Y_UNIT_TEST(MigrationPhase1_LocalHitUpdatesAccessTimeAndRefreshesBoth) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 1;
    settings.SelectSeqNo = 17;
    TEnv env(false, true, settings);
    SetupMigration(env);
    const auto actor = env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 17);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 3);
    UNIT_ASSERT(queries[0].Query.Contains("`.metadata/TopicPartitionsMapping`"));
    UNIT_ASSERT(queries[0].Query.Contains("DECLARE $Hash AS Uint64"));
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 1);
    UNIT_ASSERT(queries[1].Query.Contains("AND Partition = $Partition RETURNING Partition;"));
    UNIT_ASSERT(!queries[2].Query.Contains("RETURNING"));
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT(queries[1].Tx.empty());
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/local-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, "topic-1+42");
    for (size_t i : {1u, 2u}) {
        UNIT_ASSERT(queries[i].Commit);
        UNIT_ASSERT(queries[i].Query.Contains("SET AccessTime = $AccessTime"));
        UNIT_ASSERT(queries[i].Query.Contains("AND Partition = $Partition"));
        UNIT_ASSERT_VALUES_EQUAL(queries[i].Partition, 1);
        const bool shared = i == 1;
        UNIT_ASSERT_VALUES_EQUAL(queries[i].Topic, shared ? "0+42" : "topic-1+42");
        const auto key = NSourceIdEncoding::EncodeSrcId(queries[i].Topic, "source",
            shared ? ESourceIdTableGeneration::SrcIdMeta2 : ESourceIdTableGeneration::PartitionMapping);
        UNIT_ASSERT_VALUES_EQUAL(queries[i].Hash, shared ? key.Hash : key.KeysHash);
        UNIT_ASSERT(queries[i].Query.Contains(shared ? "SourceId = $SourceId" : "ProducerId = $SourceId"));
    }
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Hash, queries[2].Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].AccessTime, queries[2].AccessTime);
    ui32 refreshResponses = 0;
    auto previousObserver = env.Runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->Recipient == actor && ev->GetTypeRewrite() == NKqp::TEvKqp::TEvQueryResponse::EventType) {
            ++refreshResponses;
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    });
    // Wait for the replies to reach the chooser, not just for KQP to receive UPDATEs.
    const ui32 updatesBeforeRefresh = env.Kqp->UpdateRequests;
    env.Runtime.Send(IEventHandle::Create(actor, env.Edge, NActors::NewEvent<TEvPartitionChooser::TEvRefreshRequest>()));
    TDispatchOptions options;
    options.CustomFinalCondition = [&]() {
        return refreshResponses >= 2;
    };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->UpdateRequests, updatesBeforeRefresh + 2);
    UNIT_ASSERT(env.Kqp->Queries.back().Query.Contains("SET AccessTime"));
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.back().Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 5);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[4].Topic, "topic-1+42");
    UNIT_ASSERT(queries[3].Query.Contains("SET AccessTime"));
    UNIT_ASSERT(!queries[3].Query.Contains("RETURNING"));
    UNIT_ASSERT(!queries[4].Query.Contains("RETURNING"));
    UNIT_ASSERT_VALUES_EQUAL(queries[3].AccessTime, queries[4].AccessTime);
    env.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
    const ui64 nextAccessTime = env.Runtime.GetCurrentTime().MilliSeconds();
    env.Runtime.Send(IEventHandle::Create(actor, env.Edge, NActors::NewEvent<TEvPartitionChooser::TEvRefreshRequest>()));
    options.CustomFinalCondition = [&]() { return refreshResponses >= 4; };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 7);
    UNIT_ASSERT_VALUES_EQUAL(queries[5].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[6].Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries[5].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[6].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[5].AccessTime, nextAccessTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[6].AccessTime, nextAccessTime);
    UNIT_ASSERT_VALUES_EQUAL(refreshResponses, 4);
    env.Runtime.SetObserverFunc(std::move(previousObserver));
}

Y_UNIT_TEST(MigrationPhase1_LocalHitUsesLocalSeqNo) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SelectSeqNo = 17;
    settings.SharedPartition = 1;
    settings.SharedSeqNo = 29;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result && result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 17);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT(queries[1].Query.Contains("SET AccessTime"));
    UNIT_ASSERT(queries[2].Query.Contains("SET AccessTime"));
}

Y_UNIT_TEST(MigrationPhase1_LocalHitRereadsMissingSharedRow) {
    for (bool reappears : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.SelectPartition = 1;
        settings.SelectSeqNo = 17;
        if (reappears) {
            settings.SharedPartitionAfterUpdateMiss = 1;
            settings.SharedSeqNo = 29;
        }
        TEnv env(false, true, settings);
        SetupMigration(env);
        env.StartOld("source");
        auto result = env.WaitResult();
        UNIT_ASSERT(result && result->SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
        UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 17);
        const auto& queries = env.Kqp->Queries;
        UNIT_ASSERT_VALUES_EQUAL(queries.size(), 5);
        UNIT_ASSERT(queries[1].Query.Contains("RETURNING Partition"));
        UNIT_ASSERT(queries[1].Commit && queries[1].Tx.empty());
        UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/shared");
        UNIT_ASSERT(!queries[2].Commit && queries[2].Tx.empty());
        UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/shared-tx");
        UNIT_ASSERT(queries[3].Query.Contains(reappears ? "SET AccessTime" : "UPSERT"));
        UNIT_ASSERT(!queries[3].Query.Contains("RETURNING"));
        UNIT_ASSERT_VALUES_EQUAL(queries[3].Partition, 1);
        UNIT_ASSERT_VALUES_EQUAL(queries[3].CreateTime, 1);
        UNIT_ASSERT_VALUES_EQUAL(queries[3].SeqNo, 17);
        UNIT_ASSERT_VALUES_EQUAL(queries[4].Tx, "/Root/local-tx");
        UNIT_ASSERT(queries[4].Query.Contains("SET AccessTime"));
        UNIT_ASSERT_VALUES_EQUAL(queries[3].AccessTime, queries[4].AccessTime);
    }
}

Y_UNIT_TEST(MigrationPhase1_LocalHitRejectsUnrelatedSharedBinding) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 0;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.StartOld("source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 3);
    UNIT_ASSERT(queries[1].Query.Contains("RETURNING Partition"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/shared");
    UNIT_ASSERT(!queries[2].Commit);
}

Y_UNIT_TEST(MigrationPhase1_ExistingLocalTableWaitsForAclBeforeSelect) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.Acl->Hold = true;
    auto actor = env.Runtime.Register(CreatePartitionChooserActor<TPipeMock>(
        env.Edge, env.Config, env.Chooser, env.Graph, env.Converter, "source", std::nullopt, env.IsServerless, {}));
    env.Runtime.EnableScheduleForActor(actor);
    TDispatchOptions options;
    options.CustomFinalCondition = [&]() { return env.Acl->Requests.size() == 1; };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->CreateSessionRequests, 0);
    UNIT_ASSERT(env.Kqp->Queries.empty());

    auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(TEvTxUserProxy::TResultStatus::ExecComplete);
    response->Record.SetSchemeShardStatus(NKikimrScheme::StatusSuccess);
    env.Runtime.Send(new IEventHandle(env.Acl->PendingSender, env.Edge, response.Release()));
    UNIT_ASSERT(env.WaitResult());
    UNIT_ASSERT(!env.Kqp->Queries.empty());
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 1);
}

Y_UNIT_TEST(MigrationPhase1_AclFailurePreventsSelectAndNextChooserRetries) {
    for (bool missing : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.LocalTableMissing = missing;
        settings.SelectPartition = 1;
        TEnv env(false, true, settings);
        SetupMigration(env);
        env.Acl->Deny = true;
        env.StartOld("source");
        auto error = env.WaitError();
        UNIT_ASSERT(error);
        UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
        UNIT_ASSERT_VALUES_EQUAL(env.Kqp->CreateSessionRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), missing ? 1 : 0);
        const auto aclAttempts = env.Acl->Requests.size();
        UNIT_ASSERT_VALUES_EQUAL(aclAttempts, missing ? 2 : 1);

        env.Acl->Deny = false;
        env.StartOld("source");
        UNIT_ASSERT(env.WaitResult());
        UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), aclAttempts + 1);
    }
}

Y_UNIT_TEST(MigrationPhase1_MissingLocalTableWaitsForAclAndRetries) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.LocalTableMissing = true;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.Acl->Hold = true;
    auto actor = env.Runtime.Register(CreatePartitionChooserActor<TPipeMock>(
        env.Edge, env.Config, env.Chooser, env.Graph, env.Converter, "source", std::nullopt, env.IsServerless, {}));
    env.Runtime.EnableScheduleForActor(actor);
    TDispatchOptions options;
    options.CustomFinalCondition = [&]() { return env.Acl->Requests.size() == 2; };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 1); // CREATE, no SELECT before ACL.
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->CreateSessionRequests, 0);
    UNIT_ASSERT(env.Kqp->Queries[0].Query.Contains("CREATE TABLE IF NOT EXISTS"));
    UNIT_ASSERT(env.Kqp->Queries[0].Query.Contains("Hash Uint64"));
    UNIT_ASSERT(env.Kqp->Queries[0].Query.Contains("PRIMARY KEY (Hash, Topic, ProducerId)"));
    const auto& request = env.Acl->Requests.front();
    UNIT_ASSERT_VALUES_EQUAL(request.GetDatabaseName(), "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(request.GetUserToken(), NACLib::TSystemUsers::Metadata().SerializeAsString());
    const auto& modify = request.GetTransaction().GetModifyScheme();
    UNIT_ASSERT_VALUES_EQUAL(modify.GetWorkingDir(), "/Root/local/.metadata");
    UNIT_ASSERT_VALUES_EQUAL(modify.GetModifyACL().GetName(), "TopicPartitionsMapping");
    UNIT_ASSERT_VALUES_EQUAL(modify.GetModifyACL().GetNewOwner(), NACLib::TSystemUsers::Metadata().GetUserSID());
    const NACLib::TDiffACL diff(modify.GetModifyACL().GetDiffACL());
    UNIT_ASSERT(diff.GetInterruptInheritance());
    NACLib::TSecurityObject security("metadata@system", false);
    security.AddAccess(NACLib::EAccessType::Allow, NACLib::UpdateRow, "writer");
    security.ApplyDiff(diff);
    UNIT_ASSERT(!security.CheckAccess(NACLib::UpdateRow, NACLib::TUserToken("writer", {})));
    const auto& allUsers = env.Runtime.GetAppData().AllAuthenticatedUsers;
    const NACLib::TUserToken reader("reader", {allUsers ? allUsers : "USERS"});
    UNIT_ASSERT(security.CheckAccess(NACLib::SelectRow | NACLib::DescribeSchema, reader));
    UNIT_ASSERT(!security.CheckAccess(NACLib::UpdateRow, reader));

    auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(TEvTxUserProxy::TResultStatus::ExecComplete);
    response->Record.SetSchemeShardStatus(NKikimrScheme::StatusSuccess);
    env.Runtime.Send(new IEventHandle(env.Acl->PendingSender, env.Edge, response.Release()));
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 5);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries[1].Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.back().Database, "/Root/local");

    // Every new chooser sets ACL even when the table already exists.
    env.Acl->Hold = false;
    env.StartOld("another-source");
    UNIT_ASSERT(env.WaitResult());
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 9);
}

Y_UNIT_TEST(MigrationPhase1_LocalDatabaseWithBacktickUsesRelativeSqlPaths) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.LocalTableMissing = true;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    const TString database = "/Root/local`database";
    env.Config.MutablePQTabletConfig()->SetYdbDatabasePath(database);
    const auto actor = env.StartOld("source");
    UNIT_ASSERT(env.WaitResult());

    const ui32 updatesBeforeRefresh = env.Kqp->UpdateRequests;
    env.Runtime.Send(IEventHandle::Create(actor, env.Edge, NActors::NewEvent<TEvPartitionChooser::TEvRefreshRequest>()));
    TDispatchOptions options;
    options.CustomFinalCondition = [&]() { return env.Kqp->UpdateRequests >= updatesBeforeRefresh + 2; };
    env.Runtime.DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->UpdateRequests, updatesBeforeRefresh + 2);
    UNIT_ASSERT(env.Kqp->Queries.back().Query.Contains("SET AccessTime"));

    ui32 localQueries = 0;
    for (const auto& query : env.Kqp->Queries) {
        if (query.Database == database) {
            ++localQueries;
            UNIT_ASSERT(query.Query.Contains("`.metadata/TopicPartitionsMapping`"));
            UNIT_ASSERT(!query.Query.Contains(database));
        }
    }
    // CREATE, SELECT, UPSERT, refresh UPDATE.
    UNIT_ASSERT_VALUES_EQUAL(localQueries, 4);
    UNIT_ASSERT_VALUES_EQUAL(env.Acl->Requests.size(), 2);
    const auto& acl = env.Acl->Requests.front();
    UNIT_ASSERT_VALUES_EQUAL(acl.GetDatabaseName(), database);
    UNIT_ASSERT_VALUES_EQUAL(acl.GetTransaction().GetModifyScheme().GetWorkingDir(), database + "/.metadata");
}

Y_UNIT_TEST(MigrationPhase1_CopiesSharedRowAndRefreshesBothAccessTimes) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedPartition = 1;
    settings.SharedSeqNo = 23;
    TEnv env(false, true, settings);
    SetupMigration(env);
    // The shared row has AccessTime = 2 ms; copy it at a later test time.
    env.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
    const ui64 expectedAccessTime = env.Runtime.GetCurrentTime().MilliSeconds();
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 23);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 4);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT(queries[2].Query.Contains("SET AccessTime"));
    UNIT_ASSERT(queries[3].Query.Contains("UPSERT"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Partition, 1);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].SeqNo, 23);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].CreateTime, 1);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].AccessTime, expectedAccessTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/local-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].CreateTime, 1);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].AccessTime, expectedAccessTime);
}

Y_UNIT_TEST(MigrationPhase1_CreatesBothRowsWithSameTimestamps) {
    TKqpSettings settings;
    settings.Migration = true;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.StartOld("source", 0);
    UNIT_ASSERT(env.WaitResult());
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 4);
    UNIT_ASSERT(queries[2].Query.Contains("UPSERT"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Hash, queries[1].Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Hash, queries[0].Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Topic, "topic-1+42");
    UNIT_ASSERT(queries[3].Query.Contains("`.metadata/TopicPartitionsMapping`"));
    UNIT_ASSERT(queries[3].Query.Contains("ProducerId"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].AccessTime, queries[3].AccessTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].CreateTime, queries[3].CreateTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/local-tx");
}

Y_UNIT_TEST(MigrationPhase1_LocalConflictRereadsWinningPartition) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedPartition = 0;
    settings.UpdateAbortsBeforeSuccess = 1;
    settings.PartitionAfterAbort = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 7);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries[4].Database, "/Root/local");
    UNIT_ASSERT(!env.Kqp->Queries[4].Commit);
}

Y_UNIT_TEST(MigrationPhase1_SharedErrorDoesNotCreateLocalBinding) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedStatus = Ydb::StatusIds::UNAVAILABLE;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.StartOld("source");
    UNIT_ASSERT(env.WaitError());
    for (const auto& query : env.Kqp->Queries) {
        UNIT_ASSERT(!query.Commit);
    }
}

void SetupSplitMigration(TEnv& env, bool secondSplit = false) {
    SetupMigration(env, true);
    auto config = env.Config;
    config.ClearPartitions();
    AddPartition(config, 0, {}, {}, {1, 2}, NKikimrPQ::ETopicPartitionStatus::Inactive);
    if (secondSplit) {
        AddPartition(config, 1, {}, "M", {3, 4}, NKikimrPQ::ETopicPartitionStatus::Inactive);
        AddPartition(config, 3, {}, "F");
        AddPartition(config, 4, "F", "M");
        env.RegisterTablet(1, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Inactive, std::nullopt, 73));
        env.RegisterTablet(3, new TTabletMock());
        env.RegisterTablet(4, new TTabletMock());
    } else {
        AddPartition(config, 1, {}, "M");
    }
    AddPartition(config, 2, "M", {});
    env.SetupSm(std::move(config), /*firstClass=*/false);
    env.RegisterTablet(0, new TTabletMock(NKikimrPQ::ETopicPartitionStatus::Inactive, std::nullopt, 42));
    env.RegisterTablet(2, new TTabletMock());
}

Y_UNIT_TEST(MigrationPhase1_LocalHitRetriesAbortedSharedUpdate) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 1;
    settings.SharedWinnerOnFirstCommit = 1;
    TEnv env(false, true, settings);
    SetupMigration(env, true);
    env.StartSm("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 5);
    UNIT_ASSERT(queries[1].Query.Contains("SET AccessTime"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Database, "/Root/local");
    UNIT_ASSERT(!queries[2].Commit);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Database, "/Root/shared");
    UNIT_ASSERT(queries[3].Query.Contains("SET AccessTime"));
    UNIT_ASSERT_VALUES_EQUAL(queries[4].Tx, "/Root/local-tx");
}

Y_UNIT_TEST(MigrationPhase1_SplitPersistsSharedBindingBeforeLocal) {
    for (auto [localHit, sharedHit] : {std::pair{false, true}, std::pair{true, true}, std::pair{true, false}}) {
        for (bool failSharedUpdate : {false, true}) {
            TKqpSettings settings;
            settings.Migration = true;
            if (localHit) {
                settings.SelectPartition = 0;
            }
            if (sharedHit) {
                settings.SharedPartition = 0;
            }
            // Fail only committed queries, so the shared SELECT still succeeds.
            if (failSharedUpdate) {
                settings.UpdateStatus = Ydb::StatusIds::UNAVAILABLE;
            }
            TEnv env(false, true, settings);
            SetupSplitMigration(env);
            env.StartSm("source", 1);
            const auto& queries = env.Kqp->Queries;
            const size_t sharedUpdate = 2;
            UNIT_ASSERT(queries.size() >= 2);
            UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
            UNIT_ASSERT(!queries[1].Commit);
            if (failSharedUpdate) {
                UNIT_ASSERT(env.WaitError());
                UNIT_ASSERT_VALUES_EQUAL(queries.size(), sharedUpdate + 1);
            } else {
                auto result = env.WaitResult();
                UNIT_ASSERT(result);
                UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
                UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 42);
                UNIT_ASSERT_VALUES_EQUAL(queries.size(), sharedUpdate + 2);
                const auto& local = queries[sharedUpdate + 1];
                UNIT_ASSERT_VALUES_EQUAL(local.Database, "/Root/local");
                UNIT_ASSERT(local.Query.Contains("UPSERT"));
                UNIT_ASSERT_VALUES_EQUAL(local.Partition, 1);
                UNIT_ASSERT_VALUES_EQUAL(local.SeqNo, 42);
                UNIT_ASSERT_VALUES_EQUAL(local.CreateTime, queries[sharedUpdate].CreateTime);
                UNIT_ASSERT_VALUES_EQUAL(local.AccessTime, queries[sharedUpdate].AccessTime);
            }
            const auto& shared = queries[sharedUpdate];
            UNIT_ASSERT_VALUES_EQUAL(shared.Database, "/Root/shared");
            UNIT_ASSERT(shared.Query.Contains("UPSERT"));
            UNIT_ASSERT_VALUES_EQUAL(shared.Partition, 1);
            UNIT_ASSERT_VALUES_EQUAL(shared.SeqNo, 42);
            UNIT_ASSERT_VALUES_EQUAL(shared.CreateTime, 1);
            UNIT_ASSERT_VALUES_EQUAL(shared.Tx, "/Root/shared-tx");
        }
    }
}

Y_UNIT_TEST(MigrationPhase1_SplitUsesActiveSharedDescendant) {
    for (bool secondSplit : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.SelectPartition = 0;
        settings.SharedPartition = secondSplit ? 3 : 1;
        settings.SharedSeqNo = 87;
        TEnv env(false, true, settings);
        SetupSplitMigration(env, secondSplit);
        env.StartSm("source");
        auto result = env.WaitResult();
        UNIT_ASSERT(result && result->SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, *settings.SharedPartition);
        UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 87);
        const auto& queries = env.Kqp->Queries;
        UNIT_ASSERT_VALUES_EQUAL(queries.size(), 4);
        UNIT_ASSERT(queries[2].Query.Contains("SET AccessTime"));
        UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
        UNIT_ASSERT(queries[3].Query.Contains("UPSERT"));
        UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/local-tx");
        UNIT_ASSERT_VALUES_EQUAL(queries[3].Partition, *settings.SharedPartition);
        UNIT_ASSERT_VALUES_EQUAL(queries[3].SeqNo, 87);
        UNIT_ASSERT_VALUES_EQUAL(queries[3].AccessTime, queries[2].AccessTime);
    }
}

Y_UNIT_TEST(MigrationPhase1_SplitRejectsSiblingOfSharedWinner) {
    for (bool concurrent : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.SelectPartition = 0;
        settings.SharedPartition = concurrent ? 0 : 2;
        if (concurrent) {
            settings.SharedWinnerOnFirstCommit = 2;
        }
        TEnv env(false, true, settings);
        SetupSplitMigration(env);
        env.StartSm("source", 1);
        auto error = env.WaitError();
        UNIT_ASSERT(error);
        UNIT_ASSERT_EQUAL(error->Code, ErrorCode::BAD_REQUEST);
        const auto& queries = env.Kqp->Queries;
        UNIT_ASSERT_VALUES_EQUAL(queries.size(), concurrent ? 5 : 2);
        if (concurrent) {
            UNIT_ASSERT(queries[2].Query.Contains("UPSERT"));
            UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
            UNIT_ASSERT_VALUES_EQUAL(queries[2].Partition, 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(queries.back().Database, "/Root/shared");
        UNIT_ASSERT(!queries.back().Commit);
    }
}

Y_UNIT_TEST(MigrationPhase1_SplitRetriesFromSharedDescendantAfterLocalAbort) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 0;
    settings.SharedPartition = 1;
    settings.UpdateAbortsBeforeSuccess = 1;
    TEnv env(false, true, settings);
    SetupSplitMigration(env, true);
    env.StartSm("source", 3);
    auto result = env.WaitResult();
    UNIT_ASSERT(result && result->SeqNo);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 3);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 73);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 8);
    UNIT_ASSERT(queries[2].Query.Contains("UPSERT"));
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].SeqNo, 73);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/local-tx");
    UNIT_ASSERT(queries[6].Query.Contains("SET AccessTime"));
    UNIT_ASSERT_VALUES_EQUAL(queries[7].Tx, "/Root/local-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[7].Partition, 3);
    UNIT_ASSERT_VALUES_EQUAL(queries[7].SeqNo, 73);
}

Y_UNIT_TEST(MigrationPhase1_SplitRejectsUnrelatedSharedPartition) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 2;
    TEnv env(false, true, settings);
    SetupSplitMigration(env, true);
    env.StartSm("source");
    auto error = env.WaitError();
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Code, ErrorCode::INITIALIZING);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->UpdateRequests, 0);
}

Y_UNIT_TEST(MigrationPhase1_RejectsInactivePreferredParentBeforeReadingMapping) {
    for (bool localHit : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.SharedPartition = 0;
        if (localHit) {
            settings.SelectPartition = 0;
        }
        TEnv env(false, true, settings);
        SetupSplitMigration(env);

        env.StartSm("source", 0);
        auto error = env.WaitError();
        UNIT_ASSERT(error);
        UNIT_ASSERT_EQUAL(error->Code, ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
        UNIT_ASSERT_VALUES_EQUAL(env.Kqp->CreateSessionRequests, 0);
        UNIT_ASSERT(env.Kqp->Queries.empty());
        UNIT_ASSERT(env.Acl->Requests.empty());
    }
}

Y_UNIT_TEST(MigrationPhase1_SplitChooserUsesLocalMapping) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SelectPartition = 1;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env, true);
    env.StartSm("A_source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 3);
    UNIT_ASSERT(env.Kqp->Queries[1].Query.Contains("SET AccessTime"));
    UNIT_ASSERT(env.Kqp->Queries[2].Query.Contains("SET AccessTime"));
}


Y_UNIT_TEST(MigrationPhase1_WithoutTopicId) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.Config.MutablePQTabletConfig()->ClearId();
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 4);
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, env.Converter->GetClientsideName());
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Topic, queries[0].Topic);
    const auto key = NSourceIdEncoding::EncodeSrcId(env.Converter->GetTopicForSrcIdHash(),
        "source", ESourceIdTableGeneration::SrcIdMeta2);
    const auto localKey = NSourceIdEncoding::EncodeSrcId(env.Converter->GetTopicForSrcIdHash(),
        "source", ESourceIdTableGeneration::PartitionMapping);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Hash, key.Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Hash, localKey.KeysHash);
    UNIT_ASSERT_VALUES_EQUAL(queries.back().Hash, localKey.KeysHash);
}

Y_UNIT_TEST(MigrationFlags_DedicatedKeepsOriginalTable) {
    for (bool phase2 : {false, true}) {
        TKqpSettings settings;
        settings.Migration = true;
        settings.SharedPartition = 1;
        TEnv env(false, true, settings);
        SetupMigration(env);
        env.IsServerless = false;
        env.Runtime.GetAppData().FeatureFlags.SetEnablePartitionMappingTableMigrationPhase2(phase2);
        env.StartOld("source");
        UNIT_ASSERT(env.WaitResult());
        UNIT_ASSERT(env.Acl->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 2);
        for (const auto& query : env.Kqp->Queries) {
            UNIT_ASSERT_VALUES_EQUAL(query.Database, "/Root/shared");
            UNIT_ASSERT(query.Query.Contains("/Root/shared/PQ/SourceIdMeta2"));
        }
    }
}

Y_UNIT_TEST(MigrationPhase1_TopicIdFlagDisabled) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedPartition = 1;
    TEnv env(false, true, settings);
    SetupMigration(env);
    env.Runtime.GetAppData().FeatureFlags.SetEnableTopicSourceIdMappingById(false);
    env.StartOld("source");
    UNIT_ASSERT(env.WaitResult());
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.size(), 2); // SELECT and UPSERT in T0, no local DDL.
    for (const auto& query : env.Kqp->Queries) {
        UNIT_ASSERT_VALUES_EQUAL(query.Database, "/Root/shared");
        UNIT_ASSERT(query.Query.Contains("/Root/shared/PQ/SourceIdMeta2"));
    }
    UNIT_ASSERT_VALUES_EQUAL(env.Kqp->Queries.back().Topic, env.Converter->GetClientsideName());
}

Y_UNIT_TEST(MigrationPhase1_DoesNotReadLocalNameKey) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.NameKeyPartition = 1;
    settings.SharedPartition = 0;
    TEnv env(false, true, settings);
    SetupMigration(env);
    // TxStep == 0 disables the legacy-key fallback; enter the migration window.
    env.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
    env.Config.MutablePQTabletConfig()->MutableId()->SetTxStep(TAppData::TimeProvider->Now().MilliSeconds());
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 0);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 4);
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries.back().Database, "/Root/local");
    UNIT_ASSERT_VALUES_EQUAL(queries.back().Topic, "topic-1+42");
}

Y_UNIT_TEST(MigrationPhase1_SharedNameFallbackDuringTopicIdMigration) {
    TKqpSettings settings;
    settings.Migration = true;
    settings.SharedNameKeyPartition = 1;
    settings.SharedSeqNo = 29;
    TEnv env(false, true, settings);
    SetupMigration(env);
    // TxStep == 0 disables the legacy-key fallback; enter the migration window.
    env.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
    env.Config.MutablePQTabletConfig()->MutableId()->SetTxStep(TAppData::TimeProvider->Now().MilliSeconds());
    env.StartOld("source");
    auto result = env.WaitResult();
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->PartitionId, 1);
    UNIT_ASSERT_VALUES_EQUAL(*result->SeqNo, 29);
    const auto& queries = env.Kqp->Queries;
    UNIT_ASSERT_VALUES_EQUAL(queries.size(), 5);
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[1].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Topic, env.Converter->GetClientsideName());
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Tx, "/Root/shared-tx");
    const auto key = NSourceIdEncoding::EncodeSrcId(env.Converter->GetTopicForSrcIdHash(),
        "source", ESourceIdTableGeneration::SrcIdMeta2);
    UNIT_ASSERT_VALUES_EQUAL(queries[2].Hash, key.Hash);
    UNIT_ASSERT(queries[3].Query.Contains("UPSERT"));
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Database, "/Root/shared");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Topic, "0+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Tx, "/Root/shared-tx");
    UNIT_ASSERT_VALUES_EQUAL(queries[3].CreateTime, 1);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].CreateTime, queries[4].CreateTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].AccessTime, queries[4].AccessTime);
    UNIT_ASSERT_VALUES_EQUAL(queries[3].Hash, queries[1].Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[4].Hash, queries[0].Hash);
    UNIT_ASSERT_VALUES_EQUAL(queries[0].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[4].Topic, "topic-1+42");
    UNIT_ASSERT_VALUES_EQUAL(queries[4].Tx, "/Root/local-tx");
}

} // Y_UNIT_TEST_SUITE(TPartitionChooserActorScenarios)
