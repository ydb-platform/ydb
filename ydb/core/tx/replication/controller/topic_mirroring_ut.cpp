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
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/printf.h>
#include <util/system/mutex.h>

#include <optional>

namespace NKikimr::NReplication::NController {
namespace {
using namespace NTestHelpers;

class TTopicMirroringFixture {
    static constexpr const char* Consumer = "application";
    static constexpr const char* SourceTopic = "/Root/src/topic";
    static constexpr const char* DestinationTopic = "/Root/topic";

    static TFeatureFlags Flags(bool splitBootstrap) {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableTopicReplication(true);
        flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        flags.FeatureFlags.SetEnableSplitTopicBootstrap(splitBootstrap);
        return flags;
    }

    std::optional<TEnv<>> RemoteSource;

    struct TOffsets {
        ui64 End;
        ui64 Committed;
    };

    static TOffsets GetOffsets(TEnv<>& env, const TString& topic, const TString& consumer, ui32 partitionId = 0) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = env.RunCall([&] {
            return client.DescribeConsumer(topic, consumer, NYdb::NTopic::TDescribeConsumerSettings()
                .IncludeStats(true)).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& partitions = result.GetConsumerDescription().GetPartitions();
        const auto selected = FindIf(partitions, [partitionId](const auto& partition) {
            return partition.GetPartitionId() == partitionId;
        });
        UNIT_ASSERT_C(selected != partitions.end(), "Missing partition " << partitionId << " on " << topic);
        const auto& partition = *selected;
        UNIT_ASSERT(partition.GetPartitionStats());
        UNIT_ASSERT(partition.GetPartitionConsumerStats());
        return {partition.GetPartitionStats()->GetEndOffset(), partition.GetPartitionConsumerStats()->GetCommittedOffset()};
    }

    TString MirrorConsumer;

public:
    TEnv<> Destination;
    TEnv<>& Source;
    const ui64 SchemeShard = Destination.GetPathId("/Root").OwnerId;

    enum class EStart {
        Immediate,
        Deferred,
    };

    // The simulated runtime installs a process-wide clock, so simulated tests use one cluster.
    explicit TTopicMirroringFixture(const TString& sourceHost = "localhost", bool stopBeforeCreateResult = false,
            TMirrorReaderFactory* mirrorReaderFactory = nullptr, const TString& sourceWriteMode = {},
            EStart start = EStart::Immediate, ui32 partitionCount = 1, bool splitBootstrap = false)
        : RemoteSource(stopBeforeCreateResult ? std::nullopt : std::optional<TEnv<>>(std::in_place, Flags(splitBootstrap)))
        , Destination(Flags(splitBootstrap), true, stopBeforeCreateResult ? ERuntimeMode::Simulated : ERuntimeMode::RealThreads)
        , Source(RemoteSource ? *RemoteSource : Destination)
    {
        Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
            auto topic = MakeTopicDescription({.Name = "topic"});
            topic->SetTotalGroupCount(partitionCount);
            topic->MutablePQTabletConfig()->AddConsumers()->SetName(Consumer);
            UNIT_ASSERT_VALUES_EQUAL(Source.CreateTopic("/Root/src", *topic), NMsgBusProxy::MSTATUS_OK);
        });

        if (mirrorReaderFactory) {
            auto& runtime = Destination.GetRuntime();
            auto& appData = runtime.GetAppData();
            mirrorReaderFactory->Initialize(runtime.GetAnyNodeActorSystem(), appData.PQConfig.GetMirrorConfig().GetPQLibSettings());
            appData.PersQueueMirrorReaderFactory = mirrorReaderFactory;
        }

        if (!sourceWriteMode.empty()) {
            SetSourceWriteMode(sourceWriteMode);
        }
        if (start == EStart::Immediate) {
            Start(sourceHost, stopBeforeCreateResult);
        }
    }

    void Start(const TString& sourceHost, bool stopBeforeCreateResult = false, bool switchover = false,
            bool waitForStarted = true) {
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
        Exec(Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src/topic` AS `/Root/topic`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", %s);)", endpoint.c_str(),
            switchover ? "BOOTSTRAP = 'SWITCHOVER'" : "INITIAL_SCAN = TRUE"));
        if (!waitForStarted) {
            return;
        }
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

    void MakeRestoredRoot() {
        auto topic = MakeTopicDescription({.Name = "topic"});
        auto& config = *topic->MutablePQTabletConfig();
        config.AddConsumers()->SetName(Consumer);
        auto& strategy = *config.MutablePartitionStrategy();
        strategy.SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        strategy.SetMinPartitionCount(1);
        strategy.SetMaxPartitionCount(8);
        UNIT_ASSERT_VALUES_EQUAL(Destination.CreateTopic("/Root", *topic), NMsgBusProxy::MSTATUS_OK);
    }

    void WaitForReplicationError(TStringBuf expected) {
        Wait([&] {
            const auto response = Destination.GetDescription("/Root/replication");
            const auto& state = response.GetPathDescription().GetReplicationDescription().GetState();
            if (!state.HasError()) {
                return false;
            }
            TStringBuilder issues;
            for (const auto& issue : state.GetError().GetIssues()) {
                issues << issue.message() << ' ';
            }
            UNIT_ASSERT_STRING_CONTAINS(issues, expected);
            return true;
        }, "replication error");
    }

    void EnableSourceSplits() {
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto status = Source.RunCall([&] {
            return client.AlterTopic(SourceTopic, NYdb::NTopic::TAlterTopicSettings()
                .BeginAlterPartitioningSettings()
                    .MaxActivePartitions(8)
                    .BeginAlterAutoPartitioningSettings()
                        .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                    .EndAlterAutoPartitioningSettings()
                .EndAlterTopicPartitioningSettings()).GetValueSync();
        });
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    NYdb::NTopic::TTopicDescription DescribeTopic(bool source) {
        auto& env = source ? Source : Destination;
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        const auto result = env.RunCall([&] {
            return client.DescribeTopic(source ? SourceTopic : DestinationTopic).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result.GetTopicDescription();
    }

    void SplitSourcePartition(ui32 id, const TString& boundary, size_t expectedPartitions) {
        const auto balancer = Source.GetDescription(SourceTopic)
            .GetPathDescription().GetPersQueueGroup().GetBalancerTabletID();
        auto event = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>(id, NKikimrPQ::EScaleStatus::NEED_SPLIT);
        event->Record.SetSplitBoundary(boundary);
        Source.GetRuntime().SendToPipe(balancer, Source.GetSender(), event.Release());
        Wait([&] { return DescribeTopic(true).GetPartitions().size() == expectedPartitions; }, "source partition split");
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

        Destination.GetRuntime().Register(CreateDstRemover(Destination.GetSender(), SchemeShard, {}, 1, 1,
            TReplication::ETargetKind::Topic, missing, Destination.GetPathId("/Root/replication")));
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
            Destination.GetRuntime().Register(CreateDstTopicAlterer(Destination.GetSender(), SchemeShard,
                1, 1, pathId, state, {}));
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

    NYdb::TStatus CommitSourceConsumerOffset(ui64 offset, ui32 partitionId = 0) {
        return CommitConsumerOffset(Source, SourceTopic, offset, partitionId);
    }

    NYdb::TStatus CommitDestinationConsumerOffset(ui64 offset, ui32 partitionId = 0) {
        return CommitConsumerOffset(Destination, DestinationTopic, offset, partitionId);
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

    void CheckBacklog(ui64 before, ui64 end, ui32 partitionId = 0) {
        const auto source = GetOffsets(Source, SourceTopic, MirrorConsumer, partitionId);
        UNIT_ASSERT_VALUES_EQUAL(source.End, end);
        UNIT_ASSERT_VALUES_EQUAL(source.Committed, before);
        UNIT_ASSERT_VALUES_EQUAL(GetOffsets(Destination, DestinationTopic, Consumer, partitionId).End, before);
        UNIT_ASSERT_C(before < end, "Expected a backlog on partition " << partitionId);
    }

    void WaitForOffsets(ui64 end, ui64 appOffset, ui32 partitionId = 0) {
        TString description;
        Wait([&] {
            const auto destination = GetOffsets(Destination, DestinationTopic, Consumer, partitionId);
            description = TStringBuilder() << "destination partition " << partitionId << " to reach end offset " << end
                << " and application offset " << appOffset << " (observed " << destination.End
                << " and " << destination.Committed << ')';
            return destination.End == end && destination.Committed == appOffset;
        }, description);

        Wait([&] {
            const auto source = GetOffsets(Source, SourceTopic, MirrorConsumer, partitionId);
            description = TStringBuilder() << "source mirror consumer " << MirrorConsumer
                << " to commit partition " << partitionId << " through offset " << end << " (observed " << source.Committed << ')';
            return source.End == end && source.Committed == end;
        }, description);
    }

    void Write(const TVector<TString>& payloads, ui32 partitionId = 0) {
        Write(Source, SourceTopic, "producer", payloads, partitionId);
    }

    void WriteDestination(const TVector<TString>& payloads, ui32 partitionId = 0) {
        Write(Destination, DestinationTopic, "destination-producer", payloads, partitionId);
    }

    void ReadBack(const TVector<TString>& payloads, ui64 firstOffset) {
        ReadBack(Destination, DestinationTopic, payloads, firstOffset, nullptr);
    }

    void ReadSourceAsConsumer(const TVector<TString>& payloads) {
        ReadBack(Source, SourceTopic, payloads, 0, Consumer);
    }

    void ReadDestinationAsConsumer(const TVector<TString>& payloads, ui64 firstOffset, ui32 partitionId = 0) {
        ReadBack(Destination, DestinationTopic, payloads, firstOffset, Consumer, partitionId);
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

    void CheckReverseSwitchover(ui32 partitionId = 0, const TString& first = "first") {
        const auto pathId = Source.GetPathId(SourceTopic);
        Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);
        Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');");
        WaitForDone();
        Exec("DROP ASYNC REPLICATION `/Root/replication`;");
        UNIT_ASSERT(Config().GetReplicationSourceConsumer().empty());

        WriteDestination({"after-switchover"}, partitionId);
        const auto commit = CommitDestinationConsumerOffset(1, partitionId);
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        const auto endpoint = "[::1]" + Destination.GetEndpoint().substr(Destination.GetEndpoint().rfind(':'));
        AdminExec(Source, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/reverse` FOR `/Root/topic` AS `/Root/src/topic`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", endpoint.c_str()));
        Wait([&] {
            const auto offsets = GetOffsets(Source, SourceTopic, Consumer, partitionId);
            return offsets.End == 2 && offsets.Committed == 1;
        }, "reverse topic replication and consumer offset");

        AdminExec(Source, "DROP ASYNC REPLICATION `/Root/reverse` CASCADE;");
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceTopic), pathId);
        auto desc = Source.GetDescription(SourceTopic);
        const auto& config = desc.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT(config.GetReplicationSourceConsumer().empty());
        ReadBack(Source, SourceTopic, {first, "after-switchover"}, 0, nullptr, partitionId);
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

    static NYdb::TStatus CommitConsumerOffset(TEnv<>& env, const TString& topic, ui64 offset, ui32 partitionId) {
        NYdb::NTopic::TTopicClient client(env.GetDriver());
        return client.CommitOffset(topic, partitionId, Consumer, offset).GetValueSync();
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

    static void Write(TEnv<>& env, const TString& topic, const TString& producer,
            const TVector<TString>& payloads, ui32 partitionId)
    {
        using namespace NYdb::NTopic;
        TTopicClient client(env.GetDriver());
        const TString partitionProducer = TStringBuilder() << producer << "-" << partitionId;
        auto writer = client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
            .Path(topic).ProducerId(partitionProducer).MessageGroupId(partitionProducer).PartitionId(partitionId).Codec(ECodec::RAW));
        for (const auto& payload : payloads) {
            UNIT_ASSERT_C(writer->Write(payload), "Write failed on " << topic << " partition " << partitionId);
        }
        UNIT_ASSERT_C(writer->Close(TDuration::Seconds(30)), "Writer close failed on " << topic << " partition " << partitionId);
    }

    void ReadBack(TEnv<>& env, const TString& topic, const TVector<TString>& payloads, ui64 firstOffset,
            const char* consumer, ui32 partitionId = 0)
    {
        using namespace NYdb::NTopic;
        TTopicClient client(env.GetDriver());
        TReadSessionSettings settings;
        if (consumer) {
            settings.ConsumerName(consumer);
        } else {
            settings.WithoutConsumer();
        }
        auto reader = client.CreateReadSession(settings.AppendTopics(TTopicReadSettings(topic).AppendPartitionIds(partitionId)));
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
        Remover = Runtime.Register(CreateStreamRemover(Parent, Proxy, 1, 1,
            TReplication::ETargetKind::Topic, "/Root/topic", "consumer", identity));
        Runtime.EnableScheduleForActor(Remover);
        Runtime.GrabEdgeEvent<TEvPrivate::TEvRequestDropStream>(Parent);
        Runtime.Send(Remover, Parent, new TEvPrivate::TEvAllowDropStream());
    }

    void DenyAndWaitForRetry() {
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
        const auto start = Runtime.GetCurrentTime();
        Reply(NYdb::EStatus::UNAUTHORIZED);
        Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTopicRequest>(Proxy);
        UNIT_ASSERT(Runtime.GetCurrentTime() - start >= TDuration::Seconds(10));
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
    Y_UNIT_TEST(ChecksHistoricalSplitMetadata) {
        Ydb::Topic::DescribeTopicResult topic;
        topic.mutable_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AUTO_PARTITIONING_STRATEGY_SCALE_UP);
        auto* root = topic.add_partitions();
        root->add_child_partition_ids(1);
        root->add_child_partition_ids(2);
        auto* offsets = root->mutable_partition_stats()->mutable_partition_offsets();
        offsets->set_start(10);
        offsets->set_end(20);

        auto* right = topic.add_partitions();
        right->set_partition_id(1);
        right->set_active(true);
        right->add_parent_partition_ids(0);
        right->mutable_key_range()->set_from_bound("m");

        auto* left = topic.add_partitions();
        left->set_partition_id(2);
        left->set_active(true);
        left->add_parent_partition_ids(0);
        left->mutable_key_range()->set_to_bound("m");

        const auto build = [&](NKikimrPQ::TTopicSplitBootstrap& plan) {
            plan.Clear();
            return BuildTopicSplitBootstrap(NYdb::NTopic::TTopicDescription(Ydb::Topic::DescribeTopicResult(topic)), &plan);
        };
        NKikimrPQ::TTopicSplitBootstrap plan;
        UNIT_ASSERT_VALUES_EQUAL(build(plan), "");
        UNIT_ASSERT_VALUES_EQUAL(plan.SplitsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(plan.GetSplits(0).GetLeftChildId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(plan.GetSplits(0).GetRightChildId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(plan.GetSplits(0).GetBoundary(), "m");
        UNIT_ASSERT_VALUES_EQUAL(plan.GetSplits(0).GetParentEndOffset(), 20);

        offsets->set_start(20);
        UNIT_ASSERT_STRING_CONTAINS(build(plan), "retained data");
        root->clear_partition_stats();
        UNIT_ASSERT_STRING_CONTAINS(build(plan), "known end offset");

        left->add_parent_partition_ids(1);
        UNIT_ASSERT_STRING_CONTAINS(build(plan), "parent and child links");
        topic.mutable_partitions()->RemoveLast();
        UNIT_ASSERT_STRING_CONTAINS(build(plan), "consecutive child IDs");
    }

    Y_UNIT_TEST_TWIN(SwitchesOverRestoredTopicWithHistoricalSplits, HasParentData) {
        TTopicMirroringFixture test("[::1]", false, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        test.EnableSourceSplits();
        test.MakeRestoredRoot();
        const auto restoredId = test.Destination.GetPathId("/Root/topic");

        if (HasParentData) {
            test.Write({"before-root-split"});
        }
        test.SplitSourcePartition(0, "m", 3);
        test.SplitSourcePartition(1, "d", 5);
        test.SplitSourcePartition(2, "t", 7);
        for (ui32 id = 3; id < 7; ++id) {
            test.Write({TStringBuilder() << "before-bootstrap-" << id}, id);
        }

        test.Start("[::1]", false, true);
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetPathId("/Root/topic"), restoredId);
        const auto source = test.DescribeTopic(true).GetPartitions();
        test.Wait([&] { return test.DescribeTopic(false).GetPartitions().size() == source.size(); }, "historical splits");
        const auto destination = test.DescribeTopic(false).GetPartitions();
        for (const auto& partition : source) {
            const auto part = FindIf(destination, [&](const auto& item) {
                return item.GetPartitionId() == partition.GetPartitionId();
            });
            UNIT_ASSERT(part != destination.end());
            UNIT_ASSERT_VALUES_EQUAL(part->GetActive(), partition.GetActive());
            UNIT_ASSERT(part->GetParentPartitionIds() == partition.GetParentPartitionIds());
            UNIT_ASSERT(part->GetChildPartitionIds() == partition.GetChildPartitionIds());
            UNIT_ASSERT(part->GetFromBound() == partition.GetFromBound());
            UNIT_ASSERT(part->GetToBound() == partition.GetToBound());
        }

        if (HasParentData) {
            test.WaitForOffsets(1, 0);
            test.ReadDestinationAsConsumer({"before-root-split"}, 0);
        }
        for (ui32 id = 3; id < 7; ++id) {
            test.WaitForOffsets(1, 0, id);
            test.ReadDestinationAsConsumer({TStringBuilder() << "before-bootstrap-" << id}, 0, id);
        }

        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        test.WaitMirror(false);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetReplicationSplitBootstrap().SplitsSize(), 3);
        test.Exec("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        test.WaitMirror(true);
        UNIT_ASSERT_VALUES_EQUAL(test.Config().GetReplicationSplitBootstrap().SplitsSize(), 3);
        test.CheckReverseSwitchover(6, "before-bootstrap-6");
        UNIT_ASSERT(!test.Config().HasReplicationSplitBootstrap());
    }

    Y_UNIT_TEST(RefusesNonemptyRestoredRootAndReleasesFence) {
        TTopicMirroringFixture test("[::1]", false, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        test.EnableSourceSplits();
        test.SplitSourcePartition(0, "m", 3);
        test.MakeRestoredRoot();
        const auto restoredId = test.Destination.GetPathId("/Root/topic");
        test.WriteDestination({"preexisting"});

        test.Start("[::1]", false, true, false);
        test.WaitForReplicationError("restored root is not empty");
        UNIT_ASSERT_VALUES_EQUAL(test.Destination.GetPathId("/Root/topic"), restoredId);
        UNIT_ASSERT(!test.Config().HasReplicationSplitBootstrap());
        UNIT_ASSERT(!test.Config().HasReplicationSourceConsumer());
        UNIT_ASSERT(!test.Config().GetPartitionConfig().HasMirrorFrom());
        test.WriteDestination({"after-refusal"});
        test.ReadDestinationAsConsumer({"preexisting", "after-refusal"}, 0);
    }

    Y_UNIT_TEST(ResumesRestoredTopicFenceAfterControllerRestart) {
        using namespace NYdb::NTopic;
        TTopicMirroringFixture test("localhost", true, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        test.EnableSourceSplits();
        test.SplitSourcePartition(0, "m", 3);
        test.MakeRestoredRoot();

        auto& env = test.Destination;
        auto& runtime = env.GetRuntime();
        const auto tablet = env.GetDescription("/Root/topic").GetPathDescription()
            .GetPersQueueGroup().GetPartitions(0).GetTabletId();
        NActors::TBlockEvents<TEvPersQueue::TEvStatusResponse> offsetCheck(runtime, [tablet](const auto& ev) {
            return ev->Cookie != 0 && ev->Get()->Record.GetTabletId() == tablet;
        });

        TTopicClient client(env.GetDriver());
        auto writer = client.CreateWriteSession(TWriteSessionSettings().Path("/Root/topic").ProducerId("late-writer")
            .Codec(ECodec::RAW).RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
        NActors::TBlockEvents<TEvPQ::TEvWrite> queuedWrite(runtime);
        bool submitted = false;
        test.Wait([&] {
            if (!submitted) {
                auto event = writer->GetEvent();
                if (event) {
                    auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event);
                    UNIT_ASSERT(ready);
                    writer->Write(std::move(ready->ContinuationToken), "queued-before-fence");
                    submitted = true;
                }
            }
            return !queuedWrite.empty();
        }, "client write queued at the partition");

        test.Start("localhost", false, true, false);
        runtime.WaitFor("fenced offset check", [&] { return !offsetCheck.empty(); });
        UNIT_ASSERT(test.Config().GetReplicationSplitBootstrap().GetPendingFence());

        queuedWrite.Stop().Unblock();
        test.Wait([&] {
            auto event = writer->GetEvent();
            if (!event || std::holds_alternative<TWriteSessionEvent::TReadyToAcceptEvent>(*event)) {
                return false;
            }
            auto* closed = std::get_if<TSessionClosedEvent>(&*event);
            UNIT_ASSERT(closed);
            UNIT_ASSERT_STRING_CONTAINS(closed->GetIssues().ToString(), "Client writes are fenced for topic split bootstrap");
            return true;
        }, "queued client write rejection");

        const auto controller = env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        offsetCheck.Stop();
        RebootTablet(runtime, controller, env.GetSender());
        test.WaitMirror(true);
        test.Wait([&] { return test.DescribeTopic(false).GetPartitions().size() == 3; }, "split replay after restart");
        UNIT_ASSERT(!test.Config().GetReplicationSplitBootstrap().GetPendingFence());
    }

    Y_UNIT_TEST(FencedRestoredRootRejectsPreparedProducerTransaction) {
        using namespace NYdb::NTopic;
        using namespace NYdb::NTable;
        TTopicMirroringFixture test("localhost", true, nullptr, {},
            TTopicMirroringFixture::EStart::Deferred, 1, true);
        test.EnableSourceSplits();
        test.SplitSourcePartition(0, "m", 3);
        test.MakeRestoredRoot();
        test.Exec("CREATE TABLE `/Root/tx_anchor` (id Uint64, PRIMARY KEY (id));");

        auto& env = test.Destination;
        auto& runtime = env.GetRuntime();
        const auto tablet = env.GetDescription("/Root/topic").GetPathDescription()
            .GetPersQueueGroup().GetPartitions(0).GetTabletId();
        TTableClient tables(env.GetDriver());
        auto session = env.RunCall([&] { return tables.CreateSession().GetValueSync().GetSession(); });
        const auto begun = env.RunCall([&] { return session.BeginTransaction().GetValueSync(); });
        UNIT_ASSERT_C(begun.IsSuccess(), begun.GetIssues().ToString());
        auto tx = begun.GetTransaction();
        const auto anchor = env.RunCall([&] {
            return session.ExecuteDataQuery("UPSERT INTO `/Root/tx_anchor` (id) VALUES (1u);", TTxControl::Tx(tx))
                .GetValueSync();
        });
        UNIT_ASSERT_C(anchor.IsSuccess(), anchor.GetIssues().ToString());

        TTopicClient topics(env.GetDriver());
        auto writer = topics.CreateSimpleBlockingWriteSession(TWriteSessionSettings().Path("/Root/topic")
            .ProducerId("transactional-writer").Codec(ECodec::RAW));
        env.RunCall([&] {
            TWriteMessage message("prepared-before-fence");
            message.Tx(tx);
            UNIT_ASSERT(writer->Write(std::move(message)));
            UNIT_ASSERT(writer->Close(TDuration::Seconds(10)));
            return true;
        });

        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> prepared(runtime, [tablet](const auto& ev) {
            const auto& result = ev->Get()->Record;
            return result.GetOrigin() == tablet && result.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::PREPARED;
        });
        auto commit = tx.Commit();
        runtime.WaitFor("accepted producer transaction", [&] { return !prepared.empty(); });
        const auto txId = prepared.front()->Get()->Record.GetTxId();
        prepared.Stop();

        NActors::TBlockEvents<TEvPersQueue::TEvStatusResponse> offsetCheck(runtime, [tablet](const auto& ev) {
            return ev->Cookie != 0 && ev->Get()->Record.GetTabletId() == tablet;
        });
        test.Start("localhost", false, true, false);
        runtime.WaitFor("fenced offset check", [&] { return !offsetCheck.empty(); });

        NActors::TBlockEvents<TEvPQ::TEvTxCalcPredicateResult> predicate(runtime, [txId](const auto& ev) {
            return ev->Get()->TxId == txId;
        });
        prepared.Unblock();
        runtime.WaitFor("fenced producer transaction predicate", [&] { return !predicate.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(predicate.front()->Get()->Predicate.GetOrElse(true), false);
        UNIT_ASSERT_STRING_CONTAINS(predicate.front()->Get()->IssueMsg, "Client writes are fenced for topic split bootstrap");
        predicate.Stop().Unblock();
        UNIT_ASSERT(!runtime.WaitFuture(std::move(commit)).IsSuccess());

        offsetCheck.Stop().Unblock();
        test.WaitMirror(true);
        test.Wait([&] { return test.DescribeTopic(false).GetPartitions().size() == 3; }, "split replay after transaction rejection");
    }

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
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        env.GetPathId("/Root/replication").ToProto(request->Record.MutablePathId());
        request->Record.SetIncludeStats(true);

        NActors::TBlockEvents<TEvPrivate::TEvDescribeTargetsResult> pending(runtime, [](const auto& ev) {
            return ev->HasEvent() && dynamic_cast<TEvPrivate::TEvDescribeTargetsResult*>(ev->GetBase());
        });
        env.SendAsync(controller, std::move(request));
        runtime.WaitFor("consumer lag result", [&] { return !pending.empty(); });
        const auto& stats = pending.front()->Get()->Result;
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
                runtime.Register(CreateDstTopicAlterer(env.GetSender(), env.GetSchemeshardId("/Root"),
                    1, 1, env.GetPathId("/Root/topic"), state, std::move(settings)));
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
        runtime.Register(CreateDstTopicAlterer(env.GetSender(), env.GetSchemeshardId("/Root"),
            1, 1, env.GetPathId("/Root/topic"), TReplication::EState::Removing, std::move(settings)));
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
        const auto proxy = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId destination(1, 2);
        TTopicMirrorSettings mirror;
        mirror.Config->SetConsumer("mirror");
        const auto alterer = runtime.Register(CreateDstTopicAlterer(parent, destination.OwnerId,
            1, 1, destination, TReplication::EState::Ready, std::move(mirror), true, TPathId(1, 3), 0, proxy));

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
        topic->SetTotalGroupCount(1);
        auto* root = topic->AddPartitions();
        root->SetPartitionId(0);
        root->SetStatus(NKikimrPQ::ETopicPartitionStatus::Active);
        auto* config = topic->MutablePQTabletConfig();
        if constexpr (HasStrategy) {
            auto* strategy = config->MutablePartitionStrategy();
            strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
            strategy->SetMinPartitionCount(1);
            strategy->SetMaxPartitionCount(1);
        }
        runtime.Send(new IEventHandle(alterer, pipeCache, response.Release(), 0, describe->Cookie));

        const auto sourceRequest = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);
        Ydb::Topic::DescribeTopicResult source;
        source.add_partitions()->set_active(true);
        source.mutable_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(HasStrategy
            ? Ydb::Topic::AUTO_PARTITIONING_STRATEGY_SCALE_UP : Ydb::Topic::AUTO_PARTITIONING_STRATEGY_DISABLED);
        runtime.Send(new IEventHandle(alterer, proxy, new TEvYdbProxy::TEvDescribeTopicResponse(
            NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(source)), 0, sourceRequest->Cookie));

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

    Y_UNIT_TEST_TWIN(SwitchoverClaimsLegacyDetachedTopic, PausedOwner) {
        TTopicMirroringFixture test("[::1]");
        test.CheckSwitchoverClaim(PausedOwner);
    }

    Y_UNIT_TEST(ReverseSwitchoverPreservesTopicAndOffsets) {
        TTopicMirroringFixture test("[::1]");
        test.ReplicateFirstMessage();
        test.CheckReverseSwitchover();
    }

    Y_UNIT_TEST(TopicFailoverAcrossPartitions) {
        constexpr ui32 partitionCount = 3;
        constexpr ui32 laggingPartition = partitionCount - 1;
        TMirrorReaderFactory mirrorReader;
        TTopicMirroringFixture test("[::1]", false, &mirrorReader, {},
            TTopicMirroringFixture::EStart::Deferred, partitionCount);

        TVector<TVector<TString>> unread(partitionCount);
        TVector<ui64> ends(partitionCount);
        for (ui32 partition = 0; partition < partitionCount; ++partition) {
            TVector<TString> consumed(partition + 1, TStringBuilder() << "consumed-" << partition);
            for (ui32 index = 0; index < (partition + 1) * 32; ++index) {
                unread[partition].push_back(TStringBuilder() << "unread-" << partition << "-" << index);
            }
            test.Write(consumed, partition);
            const auto commit = test.CommitSourceConsumerOffset(consumed.size(), partition);
            UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
            test.Write(unread[partition], partition);
            ends[partition] = consumed.size() + unread[partition].size();
        }

        mirrorReader.Pause(laggingPartition);
        Y_DEFER { mirrorReader.Resume(); };
        test.Start("[::1]");
        test.Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);

        for (ui32 partition = 0; partition < laggingPartition; ++partition) {
            test.WaitForOffsets(ends[partition], partition + 1, partition);
        }
        test.CheckBacklog(0, ends[laggingPartition], laggingPartition);
        mirrorReader.Resume();
        test.WaitForOffsets(ends[laggingPartition], laggingPartition + 1, laggingPartition);

        test.Done();
        test.WaitMirror(false);
        for (ui32 partition = 0; partition < partitionCount; ++partition) {
            test.ReadDestinationAsConsumer(unread[partition], partition + 1, partition);
            const auto commit = test.CommitDestinationConsumerOffset(ends[partition], partition);
            UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

            const TVector<TString> local = {TStringBuilder() << "local-" << partition};
            test.WriteDestination(local, partition);
            test.ReadDestinationAsConsumer(local, ends[partition], partition);
        }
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
