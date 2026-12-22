#include "private_events.h"
#include "public_events.h"
#include "dst_alterer.h"
#include "dst_remover.h"
#include "mirror_reader_factory_ut.h"
#include "stream_remover.h"
#include "topic_mirror.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/scope.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/printf.h>
#include <util/system/mutex.h>

#include <optional>

namespace NKikimr::NReplication::NController {
namespace {
using namespace NTestHelpers;

<<<<<<< HEAD
class TMirrorReaderFactory : public NPQ::TPersQueueMirrorReaderFactory {
    class TReadSession final: public NYdb::NTopic::IReadSession {
        using TEvent = NYdb::NTopic::TReadSessionEvent::TEvent;
        using TSettings = NYdb::NTopic::TReadSessionGetEventSettings;

    public:
        TReadSession(const TMirrorReaderFactory& factory, std::shared_ptr<NYdb::NTopic::IReadSession> session)
            : Factory(factory)
            , Session(std::move(session))
        {}

        NThreading::TFuture<void> WaitEvent() override {
            TGuard<TMutex> guard(Factory.Mutex);
            if (Factory.Resumed.Initialized()) {
                return Factory.Resumed.GetFuture();
            }
            return Session->WaitEvent();
        }

        std::optional<TEvent> GetEvent(bool block, size_t maxByteSize) override {
            TGuard<TMutex> guard(Factory.Mutex);
            if (Factory.Resumed.Initialized()) {
                return std::nullopt;
            }
            return Session->GetEvent(block, maxByteSize);
        }

        std::optional<TEvent> GetEvent(const TSettings& settings) override {
            return Session->GetEvent(settings);
        }

        std::vector<TEvent> GetEvents(bool block, std::optional<size_t> maxEventsCount, size_t maxByteSize) override {
            return Session->GetEvents(block, maxEventsCount, maxByteSize);
        }

        std::vector<TEvent> GetEvents(const TSettings& settings) override {
            return Session->GetEvents(settings);
        }

        bool Close(TDuration timeout) override {
            return Session->Close(timeout);
        }

        NYdb::NTopic::TReaderCounters::TPtr GetCounters() const override {
            return Session->GetCounters();
        }

        std::string GetSessionId() const override {
            return Session->GetSessionId();
        }

    private:
        const TMirrorReaderFactory& Factory;
        std::shared_ptr<NYdb::NTopic::IReadSession> Session;
    };

public:
    std::shared_ptr<NYdb::NTopic::IReadSession> GetReadSession(
            const NKikimrPQ::TMirrorPartitionConfig& config, ui32 partition,
            std::shared_ptr<NYdb::ICredentialsProviderFactory> credentials,
            ui64 maxMemoryUsageBytes, TMaybe<TLog> logger = Nothing()) const override
    {
        return std::make_shared<TReadSession>(*this, TPersQueueMirrorReaderFactory::GetReadSession(
            config, partition, std::move(credentials), maxMemoryUsageBytes, std::move(logger)));
    }

    void Pause() {
        TGuard<TMutex> guard(Mutex);
        UNIT_ASSERT(!Resumed.Initialized());
        Resumed = NThreading::NewPromise<void>();
    }

    void Resume() {
        NThreading::TPromise<void> resumed;
        {
            TGuard<TMutex> guard(Mutex);
            resumed = std::exchange(Resumed, {});
        }
        if (resumed.Initialized()) {
            resumed.SetValue();
        }
    }

private:
    mutable TMutex Mutex;
    NThreading::TPromise<void> Resumed;
};

=======
>>>>>>> 8ec987aef3f (feat: follow topics in async replication schema sync (#62653))
class TTopicMirroringFixture {
    static constexpr const char* Consumer = "application";
    static constexpr const char* SourceTopic = "/Root/src/topic";
    static constexpr const char* DestinationTopic = "/Root/topic";

    static TFeatureFlags Flags() {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        return flags;
    }

    static NKikimrPQ::TPQConfig SourcePqConfig(bool federated) {
        NKikimrPQ::TPQConfig config;
        config.SetRequireCredentialsInNewProtocol(false);
        config.SetTopicsAreFirstClassCitizen(!federated);
        if (federated) {
            config.MutablePQDiscoveryConfig()->SetLbUserDatabaseRoot("/Root");
        }
        return config;
    }

    std::optional<TEnv<>> RemoteSource;

    struct TOffsets {
        ui64 End;
        ui64 Committed;
    };

    static TOffsets GetOffsets(TEnv<>& env, const TString& topic, const TString& consumer) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = env.RunCall([&] {
            return client.DescribeConsumer(topic, consumer, NYdb::NTopic::TDescribeConsumerSettings()
                .IncludeStats(true)).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& partitions = result.GetConsumerDescription().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        const auto& partition = partitions.front();
        UNIT_ASSERT_VALUES_EQUAL(partition.GetPartitionId(), 0);
        UNIT_ASSERT(partition.GetPartitionStats());
        UNIT_ASSERT(partition.GetPartitionConsumerStats());
        return {partition.GetPartitionStats()->GetEndOffset(), partition.GetPartitionConsumerStats()->GetCommittedOffset()};
    }

    TString MirrorConsumer;

public:
    TEnv<> Destination;
    TEnv<>& Source;
    const ui64 SchemeShard = Destination.GetPathId("/Root").OwnerId;
    TTestActorRuntime::TEventObserverHolder SourceClusterObserver;

    enum class EStart {
        Immediate,
        Deferred,
    };

    // The simulated runtime installs a process-wide clock, so simulated tests use one cluster.
    explicit TTopicMirroringFixture(const TString& sourceHost = "localhost", bool stopBeforeCreateResult = false,
            TMirrorReaderFactory* mirrorReaderFactory = nullptr, const TString& sourceWriteMode = {},
            EStart start = EStart::Immediate, ui32 partitionCount = 1, bool federatedSource = false)
        : RemoteSource(stopBeforeCreateResult ? std::nullopt : std::optional<TEnv<>>(
            std::in_place, Flags(), true, ERuntimeMode::RealThreads, SourcePqConfig(federatedSource)))
        , Destination(Flags(), true, stopBeforeCreateResult ? ERuntimeMode::Simulated : ERuntimeMode::RealThreads)
        , Source(RemoteSource ? *RemoteSource : Destination)
    {
        if (federatedSource) {
            UNIT_ASSERT(RemoteSource);
            using namespace NPQ::NClusterTracker;
            auto* actorSystem = Source.GetRuntime().GetAnyNodeActorSystem();
            SourceClusterObserver = Source.GetRuntime().AddObserver<TEvClusterTracker::TEvGetClustersList>(
                [actorSystem](TEvClusterTracker::TEvGetClustersList::TPtr& ev) {
                    auto clusters = MakeIntrusive<TClustersList>();
                    clusters->Clusters.push_back({.Name = "source-dc", .IsLocal = true});
                    clusters->LocalCluster = &clusters->Clusters.back();
                    auto response = MakeHolder<TEvClusterTracker::TEvGetClustersListResponse>();
                    response->Success = true;
                    response->ClustersList = std::move(clusters);
                    actorSystem->Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie));
                    ev.Reset();
                });
        }
        Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
            auto topic = MakeTopicDescription({.Name = "topic"});
            topic->SetTotalGroupCount(partitionCount);
            if (federatedSource) {
                auto& config = *topic->MutablePQTabletConfig();
                config.SetFederationAccount("src");
                config.SetLocalDC(true);
                config.SetDC("source-dc");
                config.SetProducer("src");
                config.SetTopic("topic");
            } else {
                topic->MutablePQTabletConfig()->AddConsumers()->SetName(Consumer);
            }
            UNIT_ASSERT_VALUES_EQUAL(Source.CreateTopic("/Root/src", *topic), NMsgBusProxy::MSTATUS_OK);
        });

        auto& runtime = Destination.GetRuntime();
        auto& appData = runtime.GetAppData(0);
        if (mirrorReaderFactory) {
            appData.PersQueueMirrorReaderFactory = mirrorReaderFactory;
        }
        if (runtime.IsRealThreads()) {
            appData.PersQueueMirrorReaderFactory->Initialize(
                runtime.GetActorSystem(0), appData.PQConfig.GetMirrorConfig().GetPQLibSettings());
        }

        if (!sourceWriteMode.empty()) {
            SetSourceWriteMode(sourceWriteMode);
        }
        if (start == EStart::Immediate) {
            Start(sourceHost, stopBeforeCreateResult);
        }
    }

    void Start(const TString& sourceHost, bool stopBeforeCreateResult = false, const TString& consumerName = {}) {
        bool createResultBlocked = false;
        auto observer = Destination.GetRuntime().AddObserver([&](IEventHandle::TPtr& ev) {
            if (!stopBeforeCreateResult || ev->GetTypeRewrite() != TEvPrivate::EvCreateDstResult || !ev->HasEvent()) {
                return;
            }

            // Other actors can use the same private event ID.
            if (const auto* result = dynamic_cast<TEvPrivate::TEvCreateDstResult*>(ev->GetBase())) {
                UNIT_ASSERT_C(result->IsSuccess(), result->Error);
                ev.Reset();
                createResultBlocked = true;
            }
        });
        const auto endpoint = sourceHost + Source.GetEndpoint().substr(Source.GetEndpoint().rfind(':'));
        const TString consumerOption = consumerName.empty()
            ? TString() : Sprintf(", CONSUMER = '%s'", consumerName.c_str());
        Exec(Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src/topic` AS `/Root/topic`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE%s);)", endpoint.c_str(), consumerOption.c_str()));
        if (stopBeforeCreateResult) {
            Wait([&] { return createResultBlocked; });
            return;
        }
        WaitMirror(true);
        const auto config = Config();
        const auto& mirror = config.GetPartitionConfig().GetMirrorFrom();
        UNIT_ASSERT(mirror.GetMirrorConsumerOffsets());
        MirrorConsumer = mirror.GetConsumer();
        UNIT_ASSERT(!MirrorConsumer.empty());
    }

    void Exec(const TString& query) {
        NYdb::NTable::TTableClient client(Destination.GetDriver());
        auto session = Destination.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        const auto result = Destination.RunCall([&] { return session.ExecuteSchemeQuery(query).GetValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NKikimrPQ::TPQTabletConfig Config(const TString& path = DestinationTopic) {
        const auto result = Destination.Send<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(SchemeShard,
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(path));
        return result->Get()->GetRecord().GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
    }

    template <typename TCondition>
    void Wait(const TCondition& ready, const TString& description = "topic mirroring") {
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        while (!ready()) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for " << description);
            if (Destination.GetRuntime().IsRealThreads()) {
                Sleep(TDuration::MilliSeconds(10));
            } else {
                Destination.GetRuntime().SimulateSleep(TDuration::MilliSeconds(10));
            }
        }
    }

    void WaitMirror(bool enabled) {
        Wait([&] { return Config().GetPartitionConfig().HasMirrorFrom() == enabled; });
    }

    void Done() {
        Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        WaitForDone();
    }

    void WaitForDone() {
        Wait([&] { return Destination.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetState().HasDone(); });
    }

    void CheckDropByMissingId() {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const TPathId missing(SchemeShard, 100500);
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(200600, SchemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropPersQueueGroup);
        tx.MutableDrop()->SetId(missing.LocalPathId);
        const auto drop = Destination.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(SchemeShard, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(drop->Get()->Record.GetStatus(), NKikimrScheme::StatusNameConflict);

        Destination.GetRuntime().Register(CreateDstRemover({
            .Parent = Destination.GetSender(),
            .SchemeShardId = SchemeShard,
            .Proxy = TActorId(),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Topic,
            .DstPathId = missing,
            .ReplicationPathId = Destination.GetPathId("/Root/replication"),
        }));
        const auto cleanup = Destination.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvDropDstResult>(Destination.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(cleanup->Get()->Status, NKikimrScheme::StatusSuccess);
    }

    void CheckMissingDestination() {
        Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitMirror(false);
        const auto pathId = Destination.GetPathId("/Root/topic");
        NYdb::NTopic::TTopicClient client(Destination.GetDriver());
        const auto dropped = client.DropTopic("/Root/topic").GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        for (const auto state : {TReplication::EState::Ready, TReplication::EState::Done}) {
            Destination.GetRuntime().Register(CreateDstTopicAlterer({
                .Parent = Destination.GetSender(),
                .SchemeShardId = SchemeShard,
                .ReplicationId = 1,
                .TargetId = 1,
                .DstPathId = pathId,
                .DesiredState = state,
            }, {}));
            const auto result = Destination.GetRuntime().GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(Destination.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, state == TReplication::EState::Ready
                ? NKikimrScheme::StatusPathDoesNotExist : NKikimrScheme::StatusSuccess);
        }

        UNIT_ASSERT_VALUES_EQUAL(Destination.CreateTopic("/Root", *MakeTopicDescription({.Name = "topic"})), NMsgBusProxy::MSTATUS_OK);
        const auto replacement = Destination.GetPathId("/Root/topic");
        Exec("DROP ASYNC REPLICATION `/Root/replication` CASCADE;");
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId("/Root/topic"), replacement);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    void DropSourceTopic() {
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto dropped = client.DropTopic("/Root/src/topic").GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
    }

    void RemoveSourceDirectory() {
        NYdb::NScheme::TSchemeClient scheme(Source.GetDriver());
        const auto removed = scheme.RemoveDirectory("/Root/src").GetValueSync();
        UNIT_ASSERT_C(removed.IsSuccess(), removed.GetIssues().ToString());
    }

    void CheckDropWithMissingSource() {
        Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT(!Config().GetPartitionConfig().HasMirrorFrom());
    }

    NYdb::TStatus CommitSourceConsumerOffset(ui64 offset) {
        return CommitConsumerOffset(Source, SourceTopic, offset);
    }

    NYdb::TStatus CommitDestinationConsumerOffset(ui64 offset) {
        return CommitConsumerOffset(Destination, DestinationTopic, offset);
    }

    void CheckClientModificationsBlocked(ui64 offset) {
        CheckWriteBlocked(Source, SourceTopic);
        CheckWriteBlocked(Destination, DestinationTopic);

        for (const auto& commit : {CommitSourceConsumerOffset(offset), CommitDestinationConsumerOffset(offset)}) {
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, commit.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(commit.GetIssues().ToString(), "Consumer offset commits are disabled");
        }
    }

    ui64 GetSourceConsumerOffset() {
        return GetOffsets(Source, SourceTopic, Consumer).Committed;
    }

    void CommitAndWaitForConsumerOffset(ui64 offset) {
        const auto commit = CommitSourceConsumerOffset(offset);
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        NYdb::NTopic::TTopicClient destination(Destination.GetDriver());
        Wait([&] {
            const auto result = destination.DescribeConsumer(DestinationTopic, Consumer,
                NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& partitions = result.GetConsumerDescription().GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            const auto& stats = partitions.front().GetPartitionConsumerStats();
            return stats && stats->GetCommittedOffset() == offset;
        });
    }

    void ReplicateFirstMessage() {
        Write({"first"});
        WaitForOffsets(1, 0);
    }

    void SetSourceWriteMode(const TString& mode) {
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto result = Source.RunCall([&] {
            return client.AlterTopic("/Root/src/topic", NYdb::NTopic::TAlterTopicSettings()
                .BeginAlterAttributes().Add("_write_mode", mode).EndAlterAttributes()).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void CheckBacklog(ui64 before, ui64 end) {
        const auto source = GetOffsets(Source, SourceTopic, MirrorConsumer);
        UNIT_ASSERT_VALUES_EQUAL(source.End, end);
        UNIT_ASSERT_VALUES_EQUAL(source.Committed, before);
        UNIT_ASSERT_VALUES_EQUAL(GetOffsets(Destination, DestinationTopic, Consumer).End, before);
        UNIT_ASSERT_C(before < end, "Expected a backlog on partition 0");
    }

    void WaitForOffsets(ui64 end, ui64 appOffset) {
        TString description;
        Wait([&] {
            const auto destination = GetOffsets(Destination, DestinationTopic, Consumer);
            description = TStringBuilder() << "destination partition 0 to reach end offset " << end
                << " and application offset " << appOffset << " (observed " << destination.End
                << " and " << destination.Committed << ')';
            return destination.End == end && destination.Committed == appOffset;
        }, description);

        Wait([&] {
            const auto source = GetOffsets(Source, SourceTopic, MirrorConsumer);
            description = TStringBuilder() << "source mirror consumer " << MirrorConsumer
                << " to commit partition 0 through offset " << end << " (observed " << source.Committed << ')';
            return source.End == end && source.Committed == end;
        }, description);
    }

    void Write(const TVector<TString>& payloads) {
        Write(Source, SourceTopic, "producer", payloads);
    }

    void WriteDestination(const TVector<TString>& payloads) {
        Write(Destination, DestinationTopic, "destination-producer", payloads);
    }

    void ReadBack(const TVector<TString>& payloads, ui64 firstOffset) {
        ReadBack(Destination, DestinationTopic, payloads, firstOffset, nullptr);
    }

    void ReadSourceAsConsumer(const TVector<TString>& payloads) {
        ReadBack(Source, SourceTopic, payloads, 0, Consumer);
    }

    void ReadDestinationAsConsumer(const TVector<TString>& payloads, ui64 firstOffset) {
        ReadBack(Destination, DestinationTopic, payloads, firstOffset, Consumer);
    }

    void CheckSwitchoverClaim(bool pausedOwner) {
        UNIT_ASSERT_VALUES_EQUAL(Source.CreateTopic("/Root/src", *MakeTopicDescription({.Name = "candidate"})),
            NMsgBusProxy::MSTATUS_OK);

        const TString path = pausedOwner ? DestinationTopic : "/Root/legacy";
        if (pausedOwner) {
            Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
            WaitMirror(false);
        } else {
            // Persist the topic config left by a non-cascade DROP before ownership cleanup.
            auto topic = MakeTopicDescription({.Name = "legacy"});
            topic->MutablePQTabletConfig()->SetReplicationSourceConsumer("old-consumer");
            UNIT_ASSERT_VALUES_EQUAL(Destination.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
        }
        const auto pathId = Destination.GetPathId(path);
        const auto oldConsumer = Config(path).GetReplicationSourceConsumer();
        UNIT_ASSERT(!oldConsumer.empty());

        const auto endpoint = "[::1]" + Source.GetEndpoint().substr(Source.GetEndpoint().rfind(':'));
        AdminExec(Destination, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/switchover` FOR `/Root/src/candidate` AS `%s`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", path.c_str(), endpoint.c_str()));

        if (pausedOwner) {
            const auto id = Destination.GetPathId("/Root/switchover");
            const auto controller = Destination.GetDescription("/Root/switchover")
                .GetPathDescription().GetReplicationDescription().GetControllerId();
            Wait([&] {
                auto request = MakeHolder<TEvController::TEvDescribeReplication>();
                id.ToProto(request->Record.MutablePathId());
                const auto result = Destination.Send<TEvController::TEvDescribeReplicationResult>(controller, std::move(request));
                const auto& state = result->Get()->Record.GetState();
                if (!state.HasError()) {
                    return false;
                }
                UNIT_ASSERT_STRING_CONTAINS(state.GetError().ShortDebugString(), "owned by another mirror");
                return true;
            });
        } else {
            Wait([&] { return Config(path).GetPartitionConfig().HasMirrorFrom(); });
            const auto config = Config(path);
            UNIT_ASSERT_UNEQUAL(config.GetReplicationSourceConsumer(), oldConsumer);
            UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), config.GetPartitionConfig().GetMirrorFrom().GetConsumer());
        }

        AdminExec(Destination, "DROP ASYNC REPLICATION `/Root/switchover` CASCADE;");
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(path), pathId);
        const auto config = Config(path);
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), pausedOwner ? oldConsumer : TString());
    }

    void CheckReverseSwitchover() {
        auto& runtime = Source.GetRuntime();
        auto& appData = runtime.GetAppData(0);
        appData.PersQueueMirrorReaderFactory->Initialize(
            runtime.GetActorSystem(0), appData.PQConfig.GetMirrorConfig().GetPQLibSettings());

        const auto pathId = Source.GetPathId(SourceTopic);
        Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);
        Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');");
        WaitForDone();
        Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        UNIT_ASSERT(Config().GetReplicationSourceConsumer().empty());

        WriteDestination({"after-switchover"});
        const auto commit = CommitDestinationConsumerOffset(1);
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        const auto endpoint = "[::1]" + Destination.GetEndpoint().substr(Destination.GetEndpoint().rfind(':'));
        AdminExec(Source, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/reverse` FOR `/Root/topic` AS `/Root/src/topic`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", endpoint.c_str()));
        Wait([&] {
            const auto offsets = GetOffsets(Source, SourceTopic, Consumer);
            return offsets.End == 2 && offsets.Committed == 1;
        }, "reverse topic replication and consumer offset");

        AdminExec(Source, "DROP ASYNC REPLICATION `/Root/reverse` CASCADE;");
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceTopic), pathId);
        auto desc = Source.GetDescription(SourceTopic);
        const auto& config = desc.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT(config.GetReplicationSourceConsumer().empty());
        ReadBack(Source, SourceTopic, {"first", "after-switchover"}, 0, nullptr);
    }

    void WriteAndReadBack(const TString& payload, ui64 offset) {
        Write({payload});
        ReadBack({payload}, offset);
    }

private:
    static void AdminExec(TEnv<>& env, const TString& query) {
        env.GetRuntime().GetAppData().AdministrationAllowedSIDs = {"root@builtin"};
        NYdb::TDriver driver(NYdb::TDriverConfig()
            .SetEndpoint(env.GetEndpoint())
            .SetDatabase("/Root")
            .SetAuthToken("root@builtin"));
        NYdb::NTable::TTableClient client(driver);
        auto session = client.CreateSession().GetValueSync().GetSession();
        const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    static NYdb::TStatus CommitConsumerOffset(TEnv<>& env, const TString& topic, ui64 offset) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        return client.CommitOffset(topic, 0, Consumer, offset).GetValueSync();
    }

    void CheckWriteBlocked(TEnv<>& env, const TString& topic) {
        using namespace NYdb::NTopic;
        TTopicClient client(env.GetDriver());
        auto writer = client.CreateWriteSession(TWriteSessionSettings()
            .Path(topic).ProducerId("blocked-producer").MessageGroupId("blocked-producer").Codec(ECodec::RAW)
            .RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
        bool sent = false;
        Wait([&] {
            auto event = writer->GetEvent();
            if (!event) {
                return false;
            }
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event)) {
                if (!sent) {
                    writer->Write(std::move(ready->ContinuationToken), "rejected-write");
                    sent = true;
                }
            } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_ASSERT_C(!closed->IsSuccess(), closed->DebugString());
                UNIT_ASSERT_STRING_CONTAINS(closed->GetIssues().ToString(), "Client data writes are disabled");
                return true;
            } else {
                UNIT_FAIL("Unexpected acknowledgement for a blocked write to " << topic);
            }
            return false;
        }, TStringBuilder() << "client write rejection on " << topic);
    }

    static void Write(TEnv<>& env, const TString& topic, const TString& producer, const TVector<TString>& payloads) {
        using namespace NYdb::NTopic;
        TTopicClient client(env.GetDriver());
        auto writer = client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
            .Path(topic).ProducerId(producer).MessageGroupId(producer).Codec(ECodec::RAW));
        for (const auto& payload : payloads) {
            UNIT_ASSERT(writer->Write(payload));
        }
        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
    }

    void ReadBack(TEnv<>& env, const TString& topic, const TVector<TString>& payloads, ui64 firstOffset,
            const char* consumer)
    {
        using namespace NYdb::NTopic;
        TTopicClient client(env.GetDriver());
        TReadSessionSettings settings;
        if (consumer) {
            settings.ConsumerName(consumer);
        } else {
            settings.WithoutConsumer();
        }
        auto reader = client.CreateReadSession(settings.AppendTopics(TTopicReadSettings(topic).AppendPartitionIds(0)));
        size_t index = 0;
        Wait([&] {
            auto event = reader->GetEvent();
            if (!event) {
                return false;
            }
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                if (consumer) {
                    UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), firstOffset);
                }
                start->Confirm(consumer && index == 0 ? std::nullopt : std::optional<ui64>(firstOffset + index));
            } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    UNIT_ASSERT(index < payloads.size());
                    UNIT_ASSERT_VALUES_EQUAL(message.GetOffset(), firstOffset + index);
                    UNIT_ASSERT_VALUES_EQUAL(message.GetData(), payloads[index]);
                    ++index;
                }
            } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
            return index == payloads.size();
        });
        UNIT_ASSERT(env.RunCall([&] { return reader->Close(TDuration::Seconds(10)); }));
    }
};

class TConsumerRemovalFixture {
public:
    explicit TConsumerRemovalFixture(const TString& identity = {}) {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Parent = Runtime.AllocateEdgeActor();
        Proxy = Runtime.AllocateEdgeActor();
        Remover = Runtime.Register(CreateStreamRemover({
            .Parent = Parent,
            .Proxy = Proxy,
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = TReplication::ETargetKind::Topic,
            .SrcPath = "/Root/topic",
            .StreamName = "consumer",
            .SrcIdentity = identity,
        }));
        Runtime.EnableScheduleForActor(Remover);
        Runtime.GrabEdgeEvent<TEvPrivate::TEvRequestDropStream>(Parent);
        Runtime.Send(Remover, Parent, new TEvPrivate::TEvAllowDropStream());
    }

    void DenyAndWaitForRetry() {
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
        const auto start = Runtime.GetCurrentTime();
        Reply(NYdb::EStatus::UNAUTHORIZED);
        Regrant();
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
        UNIT_ASSERT(Runtime.GetCurrentTime() - start >= TDuration::Seconds(10));
    }

    // A retry gives the permission back and asks for it again.
    void Regrant() {
        Runtime.GrabEdgeEvent<TEvPrivate::TEvCancelDropStream>(Parent);
        Runtime.GrabEdgeEvent<TEvPrivate::TEvRequestDropStream>(Parent);
        Runtime.Send(Remover, Parent, new TEvPrivate::TEvAllowDropStream());
    }

    void CheckAmbiguousAbsence() {
        for (const auto status : {NYdb::EStatus::SUCCESS, NYdb::EStatus::UNAUTHORIZED}) {
            Reply(NYdb::EStatus::SCHEME_ERROR);
            const auto request = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvListDirectoryRequest>(Proxy);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(request->Get()->GetArgs()), "/Root");

            NYdb::NScheme::TSchemeEntry parent;
            parent.Type = NYdb::NScheme::ESchemeEntryType::SubDomain;
            NYdb::NScheme::TSchemeEntry topic;
            topic.Name = "topic";
            topic.Type = NYdb::NScheme::ESchemeEntryType::Topic;
            std::vector<NYdb::NScheme::TSchemeEntry> children;
            if (status == NYdb::EStatus::SUCCESS) {
                children.push_back(topic);
            }
            const auto start = Runtime.GetCurrentTime();
            Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvListDirectoryResponse(
                NYdb::NScheme::TListDirectoryResult(NYdb::TStatus(status, {}), parent, std::move(children))));
            Regrant();
            Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
            UNIT_ASSERT(Runtime.GetCurrentTime() - start >= TDuration::Seconds(10));
        }
    }

    // Answers the describe that precedes a drop with the topic created by the given tx.
    void DescribeTopic(ui64 txId) {
        const auto request = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(Proxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(request->Get()->GetArgs()), "/Root/topic");
        Ydb::Topic::DescribeTopicResult proto;
        proto.mutable_self()->mutable_created_at()->set_tx_id(txId);
        proto.mutable_self()->mutable_created_at()->set_plan_step(1);
        Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvDescribeTopicResponse(
            NYdb::NTopic::TDescribeTopicResult(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(proto))));
    }

    // Answers the SchemeShard lookup of the topic path with the topic created by the given tx.
    void DescribePath(ui64 txId) {
        const auto request = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathRequest>(Proxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(request->Get()->GetArgs()), "/Root/topic");
        NYdb::NScheme::TSchemeEntry topic;
        topic.Name = "topic";
        topic.Type = NYdb::NScheme::ESchemeEntryType::Topic;
        topic.CreatedAt.TxId = txId;
        Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvDescribePathResponse(
            NYdb::NScheme::TDescribePathResult(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), topic)));
    }

    void DenyDescribe() {
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(Proxy);
        Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvDescribeTopicResponse(
            NYdb::NTopic::TDescribeTopicResult(NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, {}), {})));
    }

    // Answers the listing that confirms a topic with the one created by the given tx.
    void ListTopic(ui64 txId) {
        const auto request = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvListDirectoryRequest>(Proxy);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(request->Get()->GetArgs()), "/Root");
        NYdb::NScheme::TSchemeEntry parent;
        parent.Type = NYdb::NScheme::ESchemeEntryType::SubDomain;
        NYdb::NScheme::TSchemeEntry topic;
        topic.Name = "topic";
        topic.Type = NYdb::NScheme::ESchemeEntryType::Topic;
        topic.CreatedAt.TxId = txId;
        Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvListDirectoryResponse(
            NYdb::NScheme::TListDirectoryResult(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), parent, {topic})));
    }

    void ExpectDrop() {
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
    }

    void Deny() {
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
        Reply(NYdb::EStatus::UNAUTHORIZED);
    }

    void CheckFinished() {
        const auto result = Runtime.GrabEdgeEvent<TEvPrivate::TEvDropStreamResult>(Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
    }

    void FinishWithMissingConsumer() {
        Reply(NYdb::EStatus::NOT_FOUND);
        const auto result = Runtime.GrabEdgeEvent<TEvPrivate::TEvDropStreamResult>(Parent);
        UNIT_ASSERT(result->Get()->IsSuccess());
    }

    void Cancel() {
        Runtime.Send(Remover, Parent, new TEvents::TEvPoison());
        Runtime.GrabEdgeEvent<TEvPrivate::TEvCancelDropStream>(Parent);
    }

private:
    void Reply(NYdb::EStatus status) {
        Runtime.Send(Remover, Proxy, new TEvYdbProxy::TEvAlterTopicResponse(NYdb::TStatus(status, {})));
    }

    TTestActorRuntime Runtime;
    TActorId Parent;
    TActorId Proxy;
    TActorId Remover;
};

Y_UNIT_TEST_SUITE(TopicMirroring) {
    Y_UNIT_TEST(CreatesAllRootsAfterSourceMinimumDecreased) {
        // Use the fixture's single-cluster simulated mode so the proposal observer is invoked.
        TTopicMirroringFixture test("localhost", true, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 3);
        NYdb::NTopic::TTopicClient sourceClient(test.Source.GetDriver());

        NYdb::NTopic::TAlterTopicSettings enable;
        enable.BeginAlterPartitioningSettings()
            .MinActivePartitions(3)
            .MaxActivePartitions(8)
            .BeginAlterAutoPartitioningSettings()
                .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
            .EndAlterAutoPartitioningSettings()
        .EndAlterTopicPartitioningSettings();
        const auto enabled = test.Source.RunCall([&] {
            return sourceClient.AlterTopic("/Root/src/topic", enable).GetValueSync();
        });
        UNIT_ASSERT_C(enabled.IsSuccess(), enabled.GetIssues().ToString());

        const auto checkRoots = [](const NYdb::NTopic::TTopicDescription& description, ui64 minimum, ui64 maximum) {
            const auto& settings = description.GetPartitioningSettings();
            UNIT_ASSERT_VALUES_EQUAL(settings.GetMinActivePartitions(), minimum);
            UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxActivePartitions(), maximum);
            UNIT_ASSERT(settings.GetAutoPartitioningSettings().GetStrategy()
                == NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp);
            TVector<ui64> ids;
            for (const auto& partition : description.GetPartitions()) {
                UNIT_ASSERT(partition.GetParentPartitionIds().empty());
                UNIT_ASSERT(partition.GetChildPartitionIds().empty());
                UNIT_ASSERT(partition.GetActive());
                ids.push_back(partition.GetPartitionId());
            }
            Sort(ids);
            UNIT_ASSERT_VALUES_EQUAL(ids.size(), 3);
            for (ui64 id = 0; id < ids.size(); ++id) {
                UNIT_ASSERT_VALUES_EQUAL(ids[id], id);
            }
        };
        const auto initial = test.Source.RunCall([&] {
            return sourceClient.DescribeTopic("/Root/src/topic").GetValueSync();
        });
        UNIT_ASSERT_C(initial.IsSuccess(), initial.GetIssues().ToString());
        checkRoots(initial.GetTopicDescription(), 3, 8);

        NYdb::NTopic::TAlterTopicSettings decrease;
        decrease.BeginAlterPartitioningSettings().MinActivePartitions(1).EndAlterTopicPartitioningSettings();
        const auto altered = test.Source.RunCall([&] {
            return sourceClient.AlterTopic("/Root/src/topic", decrease).GetValueSync();
        });
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        const auto source = test.Source.RunCall([&] {
            return sourceClient.DescribeTopic("/Root/src/topic").GetValueSync();
        });
        UNIT_ASSERT_C(source.IsSuccess(), source.GetIssues().ToString());
        checkRoots(source.GetTopicDescription(), 1, 8);

        // Check the initial creation too: later graph reconciliation must not hide a wrong root count.
        ui32 createdRootCount = 0;
        auto observer = test.Destination.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
            [&](auto& ev) {
                for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                    if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup
                        && tx.GetWorkingDir() == "/Root" && tx.GetCreatePersQueueGroup().GetName() == "topic") {
                        createdRootCount = tx.GetCreatePersQueueGroup().GetTotalGroupCount();
                    }
                }
            });
        test.Start("localhost");
        UNIT_ASSERT_VALUES_EQUAL(createdRootCount, 3);

        NYdb::NTopic::TTopicClient destinationClient(test.Destination.GetDriver());
        const auto destination = test.Destination.RunCall([&] {
            return destinationClient.DescribeTopic("/Root/topic").GetValueSync();
        });
        UNIT_ASSERT_C(destination.IsSuccess(), destination.GetIssues().ToString());
        checkRoots(destination.GetTopicDescription(), 3, NPQ::MAX_TOPIC_PARTITIONS);
    }

    Y_UNIT_TEST(CreatesMissingDestinationParent) {
        TTopicMirroringFixture test("localhost", false, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        const auto parent = test.Destination.Send<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(test.SchemeShard,
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme("/Root/nested"));
        UNIT_ASSERT_VALUES_EQUAL(parent->Get()->GetRecord().GetStatus(), NKikimrScheme::StatusPathDoesNotExist);

        test.Exec(Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src/topic` AS `/Root/nested/topic`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE);)", test.Source.GetEndpoint().c_str()));

        test.Wait([&] {
            const auto result = test.Destination.Send<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(test.SchemeShard,
                new NSchemeShard::TEvSchemeShard::TEvDescribeScheme("/Root/nested/topic"));
            const auto& record = result->Get()->GetRecord();
            return record.GetStatus() == NKikimrScheme::StatusSuccess
                && record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig()
                    .GetPartitionConfig().HasMirrorFrom();
        }, "nested destination topic creation and mirroring setup");
    }

    void CheckNamedConsumerLifecycle(const TString& requestedName, const TString& name) {
        TTopicMirroringFixture test("localhost", false, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        test.Start("localhost", false, requestedName);

        const auto config = test.Config();
        UNIT_ASSERT_VALUES_EQUAL(config.GetPartitionConfig().GetMirrorFrom().GetConsumer(), name);
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), name);
        UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers(0).GetName(), "application");

        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        const auto* consumer = NPQ::GetConsumer(source, name);
        UNIT_ASSERT(consumer);
        UNIT_ASSERT(consumer->GetImportant());
        UNIT_ASSERT(consumer->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);

        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        test.WaitMirror(true);
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetConfig().GetConsumerName(), requestedName);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetPartitionConfig().GetMirrorFrom().GetConsumer(), name);
        test.WriteAndReadBack("named-consumer", 0);

        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto remaining = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(remaining.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(remaining.GetConsumers(0).GetName(), "application");
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST_TWIN(NamedConsumerLifecycle, dashedName) {
        const TString name = dashedName ? "replication-reader" : "replication_reader";
        CheckNamedConsumerLifecycle(name, name);
    }

    Y_UNIT_TEST_TWIN(NormalizedConsumerLifecycle, nestedName) {
        CheckNamedConsumerLifecycle(
            nestedName ? "/shared/account/replication-reader/" : "/shared/replication_reader/",
            nestedName ? "account@replication-reader" : "replication_reader");
    }

    Y_UNIT_TEST_TWIN(FederatedConsumerCleanup, nestedName) {
        // The requested spelling differs from both the stored and public names.
        // Cover shared consumers and account-scoped consumers (stored with '@').
        const TString requestedName = nestedName ? "/shared/account/reader/" : "/shared/reader/";
        const TString storedName = nestedName ? "account@reader" : "reader";
        const TString publicName = nestedName ? "account/reader" : "shared/reader";
        TTopicMirroringFixture test("localhost", false, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        UNIT_ASSERT(!test.Source.GetRuntime().GetAppData().PQConfig.GetTopicsAreFirstClassCitizen());

        test.Start("localhost", false, requestedName);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetPartitionConfig().GetMirrorFrom().GetConsumer(), storedName);

        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(source.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(source.GetConsumers(0).GetName(), storedName);
        UNIT_ASSERT(source.GetConsumers(0).GetImportant());
        UNIT_ASSERT(source.GetConsumers(0).GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);

        // Verify the source really exposes federated names through the Topic API.
        NYdb::NTopic::TTopicClient client(test.Source.GetDriver());
        const auto described = client.DescribeTopic("/Root/src/topic").GetValueSync();
        UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
        const auto& consumers = described.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers[0].GetConsumerName(), publicName);

        // Pausing preserves the source consumer; dropping the replication must remove it.
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        const auto paused = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(NPQ::GetConsumer(paused, storedName));

        // A successful DROP alone is insufficient: cleanup treats NOT_FOUND as success.
        // Inspect the source config to catch an important consumer left behind.
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto remaining = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(remaining.ConsumersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST_TWIN(NamedConsumerRejectsExistingConsumer, normalizedName) {
        TTopicMirroringFixture test("localhost", false, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        NYdb::NTopic::TTopicClient sourceClient(test.Source.GetDriver());
        const auto added = sourceClient.AlterTopic("/Root/src/topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("reader").EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        const auto before = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        const auto* originalConsumer = NPQ::GetConsumer(before, "reader");
        UNIT_ASSERT(originalConsumer);

        const TString requestedName = normalizedName ? "/shared/reader/" : "reader";
        test.Exec(Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src/topic` AS `/Root/topic`
            WITH (ENDPOINT = '%s', DATABASE = '/Root', TOKEN = 'root@builtin',
                CONSISTENCY_LEVEL = 'ROW', CONSUMER = '%s');)",
            test.Source.GetEndpoint().c_str(), requestedName.c_str()));
        NYdb::NReplication::TReplicationClient client(test.Destination.GetDriver());
        TString error;
        test.Wait([&] {
            const auto result = test.Destination.RunCall([&] {
                return client.DescribeReplication("/Root/replication").ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& description = result.GetReplicationDescription();
            if (description.GetState() != NYdb::NReplication::TReplicationDescription::EState::Error) {
                return false;
            }
            error = description.GetErrorState().GetIssues().ToString();
            return true;
        }, "consumer name conflict");
        UNIT_ASSERT_STRING_CONTAINS(error, "already exists in the source topic");
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(source.ConsumersSize(), before.ConsumersSize());
        const auto* remainingConsumer = NPQ::GetConsumer(source, "reader");
        UNIT_ASSERT(remainingConsumer);
        UNIT_ASSERT_VALUES_EQUAL(remainingConsumer->SerializeAsString(), originalConsumer->SerializeAsString());
    }

    Y_UNIT_TEST(DoesNotInheritSourceWriteMode) {
        for (const auto* mode : {"unavailable", "prohibited"}) {
            TTopicMirroringFixture test("localhost", false, nullptr, mode);
            const auto config = test.Config();
            UNIT_ASSERT(!config.HasWriteMode());
            UNIT_ASSERT(config.GetWriteMode() == NKikimrPQ::TPQTabletConfig::WRITE_AVAILABLE);

            NYdb::NTopic::TTopicClient client(test.Destination.GetDriver());
            const auto description = client.DescribeTopic("/Root/topic").GetValueSync();
            UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
            UNIT_ASSERT(!description.GetTopicDescription().GetAttributes().contains("_write_mode"));

            test.SetSourceWriteMode("available");
            test.WriteAndReadBack("after-reopening-source", 0);
        }
    }

    void CheckNamedConsumerLifecycle(const TString& requestedName, const TString& name) {
        TTopicMirroringFixture test("localhost", false, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        test.Start("localhost", false, requestedName);

        const auto config = test.Config();
        UNIT_ASSERT_VALUES_EQUAL(config.GetPartitionConfig().GetMirrorFrom().GetConsumer(), name);
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), name);
        UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers(0).GetName(), "application");

        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        const auto* consumer = NPQ::GetConsumer(source, name);
        UNIT_ASSERT(consumer);
        UNIT_ASSERT(consumer->GetImportant());
        UNIT_ASSERT(consumer->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);

        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        test.WaitMirror(true);
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetConfig().GetConsumerName(), requestedName);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetPartitionConfig().GetMirrorFrom().GetConsumer(), name);
        test.WriteAndReadBack("named-consumer", 0);

        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto remaining = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(remaining.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(remaining.GetConsumers(0).GetName(), "application");
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST_TWIN(NamedConsumerLifecycle, dashedName) {
        const TString name = dashedName ? "replication-reader" : "replication_reader";
        CheckNamedConsumerLifecycle(name, name);
    }

    Y_UNIT_TEST_TWIN(NormalizedConsumerLifecycle, nestedName) {
        CheckNamedConsumerLifecycle(
            nestedName ? "/shared/account/replication-reader/" : "/shared/replication_reader/",
            nestedName ? "account@replication-reader" : "replication_reader");
    }

    Y_UNIT_TEST_TWIN(FederatedConsumerCleanup, nestedName) {
        // The requested spelling differs from both the stored and public names.
        // Cover shared consumers and account-scoped consumers (stored with '@').
        const TString requestedName = nestedName ? "/shared/account/reader/" : "/shared/reader/";
        const TString storedName = nestedName ? "account@reader" : "reader";
        const TString publicName = nestedName ? "account/reader" : "shared/reader";
        TTopicMirroringFixture test("localhost", false, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        UNIT_ASSERT(!test.Source.GetRuntime().GetAppData().PQConfig.GetTopicsAreFirstClassCitizen());

        test.Start("localhost", false, requestedName);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetPartitionConfig().GetMirrorFrom().GetConsumer(), storedName);

        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(source.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(source.GetConsumers(0).GetName(), storedName);
        UNIT_ASSERT(source.GetConsumers(0).GetImportant());
        UNIT_ASSERT(source.GetConsumers(0).GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);

        // Verify the source really exposes federated names through the Topic API.
        NYdb::NTopic::TTopicClient client(test.Source.GetDriver());
        const auto described = client.DescribeTopic("/Root/src/topic").GetValueSync();
        UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
        const auto& consumers = described.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers[0].GetConsumerName(), publicName);

        // Pausing preserves the source consumer; dropping the replication must remove it.
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        const auto paused = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(NPQ::GetConsumer(paused, storedName));

        // A successful DROP alone is insufficient: cleanup treats NOT_FOUND as success.
        // Inspect the source config to catch an important consumer left behind.
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto remaining = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(remaining.ConsumersSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST_TWIN(NamedConsumerRejectsExistingConsumer, normalizedName) {
        TTopicMirroringFixture test("localhost", false, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        NYdb::NTopic::TTopicClient sourceClient(test.Source.GetDriver());
        const auto added = sourceClient.AlterTopic("/Root/src/topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("reader").EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        const auto before = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        const auto* originalConsumer = NPQ::GetConsumer(before, "reader");
        UNIT_ASSERT(originalConsumer);

        const TString requestedName = normalizedName ? "/shared/reader/" : "reader";
        test.Exec(Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src/topic` AS `/Root/topic`
            WITH (ENDPOINT = '%s', DATABASE = '/Root', TOKEN = 'root@builtin',
                CONSISTENCY_LEVEL = 'ROW', CONSUMER = '%s');)",
            test.Source.GetEndpoint().c_str(), requestedName.c_str()));
        NYdb::NReplication::TReplicationClient client(test.Destination.GetDriver());
        TString error;
        test.Wait([&] {
            const auto result = test.Destination.RunCall([&] {
                return client.DescribeReplication("/Root/replication").ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& description = result.GetReplicationDescription();
            if (description.GetState() != NYdb::NReplication::TReplicationDescription::EState::Error) {
                return false;
            }
            error = description.GetErrorState().GetIssues().ToString();
            return true;
        }, "consumer name conflict");
        UNIT_ASSERT_STRING_CONTAINS(error, "already exists in the source topic");
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        const auto source = test.Source.GetDescription("/Root/src/topic")
            .GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_VALUES_EQUAL(source.ConsumersSize(), before.ConsumersSize());
        const auto* remainingConsumer = NPQ::GetConsumer(source, "reader");
        UNIT_ASSERT(remainingConsumer);
        UNIT_ASSERT_VALUES_EQUAL(remainingConsumer->SerializeAsString(), originalConsumer->SerializeAsString());
    }

    Y_UNIT_TEST(ConsumerCleanupRetriesUnauthorizedAndAcceptsMissing) {
        TConsumerRemovalFixture test;
        test.DenyAndWaitForRetry();
        test.CheckAmbiguousAbsence();
        test.FinishWithMissingConsumer();
    }

    // A replacement at the source path does not hold the consumer: a denied alter of it does not stall cleanup.
    Y_UNIT_TEST(ConsumerCleanupSkipsReplacementTopic) {
        TConsumerRemovalFixture test("20");
        test.DescribeTopic(20);
        test.Deny();
        test.Regrant();
        test.DescribeTopic(40);
        test.DescribePath(40);
        test.CheckFinished();
    }

    // A stale describe of the previous topic is not taken for the followed one being gone.
    Y_UNIT_TEST(ConsumerCleanupConfirmsStaleDescribe) {
        TConsumerRemovalFixture test("40");
        test.DescribeTopic(20);
        test.DescribePath(40);
        test.ExpectDrop();
        test.FinishWithMissingConsumer();
    }

    // A replacement this account cannot describe is told apart by the listing.
    Y_UNIT_TEST(ConsumerCleanupListsWhenTopicCannotBeDescribed) {
        TConsumerRemovalFixture test("20");
        test.DenyDescribe();
        test.ListTopic(40);
        test.CheckFinished();
    }

    Y_UNIT_TEST(ConsumerCleanupCanBeCancelledAfterFailure) {
        TConsumerRemovalFixture test;
        test.DenyAndWaitForRetry();
        test.Cancel();
    }

    Y_UNIT_TEST(DoneBeforeCreateResultDoesNotStartMirroring) {
        TTopicMirroringFixture test("localhost", true);
        test.Done();
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
    }

    Y_UNIT_TEST_TWIN(DropSucceedsAfterSourceDirectoryWasDeleted, ReplaceParentWithTopic) {
        TTopicMirroringFixture test;
        test.DropSourceTopic();
        test.RemoveSourceDirectory();
        if (ReplaceParentWithTopic) {
            UNIT_ASSERT_VALUES_EQUAL(test.Source.CreateTopic("/Root", *MakeTopicDescription({.Name = "src"})), NMsgBusProxy::MSTATUS_OK);
        }
        test.CheckDropWithMissingSource();
    }

    Y_UNIT_TEST(DropSucceedsAfterDirectoryReplacesSourceTopic) {
        TTopicMirroringFixture test;
        test.DropSourceTopic();
        UNIT_ASSERT_VALUES_EQUAL(test.Source.MkDir("/Root/src", "topic"), NMsgBusProxy::MSTATUS_OK);
        test.CheckDropWithMissingSource();
    }

    Y_UNIT_TEST(TopicCleanupConfirmsMissingIdAfterNameConflict) {
        TTopicMirroringFixture test;
        test.CheckDropByMissingId();
    }

    Y_UNIT_TEST(MissingDestinationCannotResume) {
        TTopicMirroringFixture test;
        test.CheckMissingDestination();
    }

    Y_UNIT_TEST(CopiesMessagesAcrossPauseAndResume) {
        TTopicMirroringFixture test("[::1]");
        test.WriteAndReadBack("first", 0);
        test.WriteAndReadBack("second", 1);
        test.CommitAndWaitForConsumerOffset(1);
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        UNIT_ASSERT(!DescribeTopicLag(test.Destination, "/Root/replication", "/Root/topic"));
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        test.WaitMirror(true);
        test.WriteAndReadBack("third", 2);
        test.CommitAndWaitForConsumerOffset(2);
        test.CommitAndWaitForConsumerOffset(3);
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        test.WaitMirror(false);
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
    }

    Y_UNIT_TEST(MissingPartitionConsumerStats) {
        TTopicMirroringFixture test("localhost", true, nullptr, {}, TTopicMirroringFixture::EStart::Deferred, 2);
        test.Start("localhost");
        auto& env = test.Destination;
        test.Wait([&] { return DescribeTopicLag(env, "/Root/replication", "/Root/topic").has_value(); },
            "first consumer lag measurement");

        auto& runtime = env.GetRuntime();
        bool removed = false;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvStatusResponse>([&](auto& ev) {
            for (auto& part : *ev->Get()->Record.MutablePartResult()) {
                if (part.GetPartition() == 0 && part.HasLagsInfo()) {
                    removed = true;
                    part.ClearLagsInfo();
                }
            }
        });
        UNIT_ASSERT(!DescribeTopicLag(env, "/Root/replication", "/Root/topic"));
        UNIT_ASSERT(removed);
    }

    Y_UNIT_TEST(PauseWhileConsumerLagIsPending) {
        TTopicMirroringFixture test("localhost", true, nullptr, {}, TTopicMirroringFixture::EStart::Deferred);
        test.Start("localhost");
        auto& env = test.Destination;
        auto& runtime = env.GetRuntime();
        test.Wait([&] { return DescribeTopicLag(env, "/Root/replication", "/Root/topic").has_value(); },
            "first consumer lag measurement");
        const auto controller = env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription().GetControllerId();
        NActors::TBlockEvents<TEvPrivate::TEvDescribeTargetsResult> pending(runtime, [](const auto& ev) {
            return ev->HasEvent() && dynamic_cast<TEvPrivate::TEvDescribeTargetsResult*>(ev->GetBase());
        });
        for (ui32 attempt = 0;; ++attempt) {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            env.GetPathId("/Root/replication").ToProto(request->Record.MutablePathId());
            request->Record.SetIncludeStats(true);
            env.SendAsync(controller, std::move(request));
            runtime.WaitFor("consumer lag result", [&] { return !pending.empty(); });
            if (!pending.front()->Get()->Result->empty() || attempt == 10) {
                break;
            }
            // Simulated time can reach the describer deadline before the wall-time gRPC describe returns.
            pending.Unblock();
            runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(env.GetSender());
        }
        const auto& stats = *pending.front()->Get()->Result;
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        UNIT_ASSERT(std::get<TEvPrivate::TEvDescribeTargetsResult::TTopicLagMs>(stats.begin()->second).has_value());

        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        pending.Stop().Unblock();

        auto reply = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.TargetsSize(), 1);
        UNIT_ASSERT(!reply->Get()->Record.GetTargets(0).HasLagMilliSeconds());
    }

    Y_UNIT_TEST(DrainsBacklogWhenSourceClientModificationsAreDisabled) {
        TMirrorReaderFactory mirrorReader;
        TTopicMirroringFixture test("[::1]", false, &mirrorReader);
        test.ReplicateFirstMessage();

        const TVector<TString> backlog = {"second", "third", "fourth"};
        const ui64 end = 1 + backlog.size();
        constexpr ui64 appOffset = 2;
        mirrorReader.Pause();
        Y_DEFER { mirrorReader.Resume(); };
        test.Write(backlog);
        const auto commit = test.CommitSourceConsumerOffset(appOffset);
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(test.GetSourceConsumerOffset(), appOffset);
        test.Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);

        const auto denied = test.CommitSourceConsumerOffset(end);
        UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(denied.GetIssues().ToString(), "Consumer offset commits are disabled");
        UNIT_ASSERT_VALUES_EQUAL(test.GetSourceConsumerOffset(), appOffset);

        test.CheckBacklog(1, end);
        UNIT_ASSERT(!DescribeTopicLag(test.Destination, "/Root/replication", "/Root/topic", false));
        test.Wait([&] {
            const auto lag = DescribeTopicLag(test.Destination, "/Root/replication", "/Root/topic");
            return lag && *lag > TDuration::Zero();
        }, "mirroring consumer has committed time lag");
        mirrorReader.Resume();
        test.ReadBack(backlog, 1);
        test.WaitForOffsets(end, appOffset);
        test.Wait([&] {
            return DescribeTopicLag(test.Destination, "/Root/replication", "/Root/topic") == TDuration::Zero();
        }, "mirroring consumer has committed the backlog");
        UNIT_ASSERT_VALUES_EQUAL(test.GetSourceConsumerOffset(), appOffset);
    }

    Y_UNIT_TEST(TopicFailoverDrainsBacklogWithClientModificationsDisabled) {
        TMirrorReaderFactory mirrorReader;
        TTopicMirroringFixture test("[::1]", false, &mirrorReader, {}, TTopicMirroringFixture::EStart::Deferred);

        const TVector<TString> consumed = {"first", "second"};
        TVector<TString> unread;
        constexpr size_t messageCount = 10000;
        unread.reserve(messageCount);
        for (size_t index = 0; index < messageCount; ++index) {
            unread.emplace_back(TStringBuilder() << "unread-" << index);
        }
        const ui64 end = consumed.size() + unread.size();
        test.Write(consumed);
        test.ReadSourceAsConsumer(consumed);
        const auto sourceCommit = test.CommitSourceConsumerOffset(consumed.size());
        UNIT_ASSERT_C(sourceCommit.IsSuccess(), sourceCommit.GetIssues().ToString());
        test.Write(unread);

        mirrorReader.Pause();
        Y_DEFER { mirrorReader.Resume(); };
        test.Start("[::1]");
        test.Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);
        test.Destination.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);

        test.CheckClientModificationsBlocked(end);
        test.CheckBacklog(0, end);
        mirrorReader.Resume();
        test.WaitForOffsets(end, consumed.size());
        test.ReadDestinationAsConsumer(unread, consumed.size());

        test.Done();
        test.WaitMirror(false);
        test.Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);

        test.Destination.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(true);
        const auto destinationCommit = test.CommitDestinationConsumerOffset(end);
        UNIT_ASSERT_C(destinationCommit.IsSuccess(), destinationCommit.GetIssues().ToString());
        test.WriteDestination({"after-failover"});
        test.ReadDestinationAsConsumer({"after-failover"}, end);
    }

    Y_UNIT_TEST_TWIN(StopRestoresSourceTopicSettings, SourceWasMirror) {
        for (const auto finalState : {TReplication::EState::Done, TReplication::EState::Removing}) {
            TEnv env;
            auto& runtime = env.GetRuntime();
            auto topic = MakeTopicDescription({.Name = "topic"});
            topic->SetTotalGroupCount(2);
            auto& config = *topic->MutablePQTabletConfig();
            config.SetReplicationSourceConsumer("replicator");
            config.SetReplicatedConfigVersion(7);
            auto* strategy = config.MutablePartitionStrategy();
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
            strategy->SetMinPartitionCount(2);
            strategy->SetMaxPartitionCount(NPQ::MAX_TOPIC_PARTITIONS);
            auto* mirror = config.MutablePartitionConfig()->MutableMirrorFrom();
            mirror->SetEndpoint("localhost");
            mirror->SetEndpointPort(2135);
            mirror->SetTopic("/Root/source");
            mirror->SetConsumer("replicator");
            auto* after = config.MutableAfterReplicationConfig();
            after->SetMinPartitionCount(1);
            after->SetMaxPartitionCount(8);
            if constexpr (SourceWasMirror) {
                after->MutableMirrorFrom()->CopyFrom(*mirror);
                after->MutableMirrorFrom()->SetTopic("/Root/upstream");
                after->MutableMirrorFrom()->SetConsumer("upstream-reader");
            }
            const auto saved = *after;
            UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);

            const auto alter = [&](TReplication::EState state) {
                TTopicMirrorSettings settings;
                settings.Config->SetConsumer("replicator");
                runtime.Register(CreateDstTopicAlterer({
                    .Parent = env.GetSender(),
                    .SchemeShardId = env.GetSchemeshardId("/Root"),
                    .ReplicationId = 1,
                    .TargetId = 1,
                    .DstPathId = env.GetPathId("/Root/topic"),
                    .DesiredState = state,
                }, std::move(settings)));
                const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.GetSender());
                UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
                return env.GetDescription("/Root/topic").GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
            };

            // PAUSED detaches the current mirror but retains temporary limits and restoration settings.
            const auto paused = alter(TReplication::EState::Paused);
            UNIT_ASSERT(!paused.GetPartitionConfig().HasMirrorFrom());
            UNIT_ASSERT_VALUES_EQUAL(paused.GetPartitionStrategy().GetMinPartitionCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(paused.GetPartitionStrategy().GetMaxPartitionCount(), NPQ::MAX_TOPIC_PARTITIONS);
            UNIT_ASSERT_VALUES_EQUAL(paused.GetAfterReplicationConfig().SerializeAsString(), saved.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(paused.GetReplicationSourceConsumer(), "replicator");

            const auto restored = alter(finalState);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionStrategy().GetMinPartitionCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionStrategy().GetMaxPartitionCount(), 8);
            UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionConfig().HasMirrorFrom(), SourceWasMirror);
            if constexpr (SourceWasMirror) {
                UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionConfig().GetMirrorFrom().SerializeAsString(),
                    saved.GetMirrorFrom().SerializeAsString());
            }
            UNIT_ASSERT(!restored.HasAfterReplicationConfig());
            UNIT_ASSERT(!restored.HasReplicatedConfigVersion());
            UNIT_ASSERT(!restored.HasReplicationSourceConsumer());

            // Retrying completion or dropping a DONE replication must not clear the restored mirror.
            const auto repeated = alter(TReplication::EState::Removing);
            UNIT_ASSERT_VALUES_EQUAL(repeated.SerializeAsString(), restored.SerializeAsString());
        }
    }

    Y_UNIT_TEST_TWIN(StopWithoutSavedPartitionLimits, HasSavedConfig) {
        TEnv env;
        auto topic = MakeTopicDescription({.Name = "topic"});
        auto& config = *topic->MutablePQTabletConfig();
        config.SetReplicationSourceConsumer("replicator");
        auto* strategy = config.MutablePartitionStrategy();
        strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        strategy->SetMinPartitionCount(1);
        strategy->SetMaxPartitionCount(NPQ::MAX_TOPIC_PARTITIONS);
        if constexpr (HasSavedConfig) {
            config.MutableAfterReplicationConfig();
        }
        UNIT_ASSERT_VALUES_EQUAL(env.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
        TTopicMirrorSettings settings;
        settings.Config->SetConsumer("replicator");
        auto& runtime = env.GetRuntime();
        runtime.Register(CreateDstTopicAlterer({
            .Parent = env.GetSender(),
            .SchemeShardId = env.GetSchemeshardId("/Root"),
            .ReplicationId = 1,
            .TargetId = 1,
            .DstPathId = env.GetPathId("/Root/topic"),
            .DesiredState = TReplication::EState::Removing,
        }, std::move(settings)));
        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.GetSender());
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        const auto restored = env.GetDescription("/Root/topic").GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_C(restored.IsInitialized(), restored.InitializationErrorString());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionStrategy().HasMinPartitionCount(), !HasSavedConfig);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionStrategy().HasMaxPartitionCount(), !HasSavedConfig);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetPartitionStrategy().GetMaxPartitionCount(), HasSavedConfig ? 1 : NPQ::MAX_TOPIC_PARTITIONS);
        UNIT_ASSERT(!restored.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT(!restored.HasAfterReplicationConfig());
    }

    Y_UNIT_TEST_TWIN(CleanSwitchoverSkipsOwnershipLookup, HasStrategy) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto parent = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId destination(1, 2);
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("mirror");
        const auto alterer = runtime.Register(CreateDstTopicAlterer({
            .Parent = parent,
            .SchemeShardId = destination.OwnerId,
            .ReplicationId = 1,
            .TargetId = 1,
            .DstPathId = destination,
            .DesiredState = TReplication::EState::Ready,
            .Switchover = true,
            .ReplicationPathId = TPathId(1, 3),
        }, std::move(mirror)));

        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = pipeCache;
        runtime.Send(alterer, allocator, new TEvTxUserProxy::TEvAllocateTxIdResult(100, services, {}));

        const auto describe = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT_VALUES_EQUAL(describe->Get()->Ev->Type(), NSchemeShard::TEvSchemeShard::TEvDescribeScheme::EventType);
        const auto& request = static_cast<NSchemeShard::TEvSchemeShard::TEvDescribeScheme&>(*describe->Get()->Ev);
        UNIT_ASSERT(!request.Record.GetOptions().GetReturnSoleTopicReplication());

        auto response = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        response->Record.SetStatus(NKikimrScheme::StatusSuccess);
        response->Record.SetPath("/Root/topic");
        auto& description = *response->Record.MutablePathDescription();
        description.MutableSelf()->SetName("topic");
        auto* topic = description.MutablePersQueueGroup();
        topic->AddPartitions()->SetPartitionId(0);
        auto* config = topic->MutablePQTabletConfig();
        if constexpr (HasStrategy) {
            auto* strategy = config->MutablePartitionStrategy();
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
            strategy->SetMinPartitionCount(1);
            strategy->SetMaxPartitionCount(1);
        }
        runtime.Send(new IEventHandle(alterer, pipeCache, response.Release(), 0, describe->Cookie));

        const auto next = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Ev->Type(), NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
        const auto& proposal = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction&>(*next->Get()->Ev);
        const auto& prepared = proposal.Record.GetTransaction(0).GetAlterPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT_C(prepared.IsInitialized(), prepared.InitializationErrorString());
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMinPartitionCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetPartitionStrategy().GetMaxPartitionCount(), NPQ::MAX_TOPIC_PARTITIONS);
        UNIT_ASSERT(prepared.GetPartitionStrategy().GetPartitionStrategyType() == (HasStrategy
            ? NKikimrPQ::TPQTabletConfig::CAN_SPLIT : NKikimrPQ::TPQTabletConfig::DISABLED));
    }

    // A partition increase refused by a quota is reported instead of retried forever.
    Y_UNIT_TEST(PartitionIncreaseOverQuotaIsReported) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto parent = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId destination(1, 2);
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("mirror");
        const auto alterer = runtime.Register(CreateDstTopicAlterer({
            .Parent = parent,
            .SchemeShardId = destination.OwnerId,
            .ReplicationId = 1,
            .TargetId = 1,
            .DstPathId = destination,
            .DesiredState = TReplication::EState::Ready,
            .PartitionCount = 4,
        }, std::move(mirror)));
        runtime.EnableScheduleForActor(alterer);

        ui64 txId = 100;
        const auto attempt = [&](const TString& reason) {
            runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
            NTxProxy::TTxProxyServices services;
            services.LeaderPipeCache = pipeCache;
            runtime.Send(alterer, allocator, new TEvTxUserProxy::TEvAllocateTxIdResult(++txId, services, {}));

            const auto describe = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            auto response = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            response->Record.SetStatus(NKikimrScheme::StatusSuccess);
            response->Record.SetPath("/Root/topic");
            auto& description = *response->Record.MutablePathDescription();
            description.MutableSelf()->SetName("topic");
            auto* topic = description.MutablePersQueueGroup();
            topic->SetTotalGroupCount(1);
            topic->AddPartitions()->SetPartitionId(0);
            topic->MutablePQTabletConfig()->SetReplicationSourceConsumer("mirror");
            runtime.Send(new IEventHandle(alterer, pipeCache, response.Release(), 0, describe->Cookie));

            const auto next = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            const auto& proposal = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction&>(*next->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(proposal.Record.GetTransaction(0).GetAlterPersQueueGroup().GetTotalGroupCount(), 4);
            runtime.Send(new IEventHandle(alterer, pipeCache, new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusResourceExhausted, txId, destination.OwnerId, reason)));
        };

        // A full SchemeShard in-flight limit clears by waiting: keep retrying past the quota cap.
        for (ui32 i = 0; i <= 30; ++i) {
            attempt("the limit of operations with tx type TxAlterPQGroup has been exceeded, limit: 10");
        }
        for (ui32 i = 0; i <= 30; ++i) {
            attempt("data stream shards limit exceeded, limit: 1");
        }

        const auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(parent);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusResourceExhausted);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "data stream shards limit exceeded");
    }

    Y_UNIT_TEST_TWIN(SwitchoverClaimsLegacyDetachedTopic, PausedOwner) {
        TTopicMirroringFixture test("[::1]");
        test.CheckSwitchoverClaim(PausedOwner);
    }

    Y_UNIT_TEST(ReverseSwitchoverPreservesTopicAndOffsets) {
        TTopicMirroringFixture test("[::1]");
        test.ReplicateFirstMessage();
        test.CheckReverseSwitchover();
    }

    Y_UNIT_TEST(DrainsBurstBacklog) {
        TMirrorReaderFactory mirrorReader;
        TTopicMirroringFixture test("[::1]", false, &mirrorReader);
        test.ReplicateFirstMessage();

        constexpr size_t messageCount = 10000;
        TVector<TString> burst;
        burst.reserve(messageCount);
        for (size_t index = 0; index < messageCount; ++index) {
            burst.emplace_back(TStringBuilder() << "burst-" << index);
        }

        mirrorReader.Pause();
        Y_DEFER { mirrorReader.Resume(); };
        test.Write(burst);
        const ui64 end = 1 + burst.size();
        test.CheckBacklog(1, end);

        const auto commit = test.CommitSourceConsumerOffset(end);
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        mirrorReader.Resume();

        test.ReadBack(burst, 1);
        test.WaitForOffsets(end, end);
    }
}
}
}
