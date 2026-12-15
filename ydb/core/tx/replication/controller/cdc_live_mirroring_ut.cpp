#include "private_events.h"
#include "public_events.h"

#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>

#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {
namespace {
using namespace NTestHelpers;

template <typename TEv>
const TEv* GetPrivateEvent(IEventHandle& ev) {
    // Private event ids are reused by other actors in this runtime.
    if (ev.GetTypeRewrite() != TEv::EventType || !ev.HasEvent()) {
        return nullptr;
    }
    return dynamic_cast<const TEv*>(ev.GetBase());
}

TFeatureFlags CdcReplicationFlags(bool handoff = false) {
    auto flags = TopicReplicationFlags();
    flags.FeatureFlags.SetEnableCdcReplication(true);
    flags.FeatureFlags.SetEnableCdcHandoff(handoff);
    return flags;
}

class TLiveCdcMirror {
    static constexpr const char* Consumer = "application";
    static constexpr const char* SourceFeed = "/Root/source/feed";
    static constexpr const char* DestinationFeed = "/Root/replica/feed";

    static NYdb::NTable::TSession Session(TEnv<>& env) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        const auto result = client.CreateSession().GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result.GetSession();
    }

    static void Scheme(TEnv<>& env, const TString& query) {
        const auto result = Session(env).ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    static auto Execute(TEnv<>& env, const TString& query) {
        auto result = Session(env).ExecuteDataQuery(query,
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    void WaitForState(NKikimrReplication::TReplicationState::StateCase state, const TString& expectedIssue = {}) {
        const auto description = Destination.GetDescription("/Root/replication").GetPathDescription();
        const auto controllerId = description.GetReplicationDescription().GetControllerId();
        const auto pathId = Destination.GetPathId("/Root/replication");

        WaitForReplication(Destination, [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            pathId.ToProto(request->Record.MutablePathId());
            const auto result = Destination.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
            const auto& record = result->Get()->Record;
            UNIT_ASSERT(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
            if (record.GetState().HasError()) {
                UNIT_ASSERT_C(state == NKikimrReplication::TReplicationState::kError, record.GetState().ShortDebugString());
                UNIT_ASSERT_STRING_CONTAINS(record.GetState().ShortDebugString(), expectedIssue);
            }
            if (record.GetState().HasDone()) {
                const auto* feed = FindIfPtr(record.GetTargets(), [](const auto& item) {
                    return item.GetDstPath() == DestinationFeed;
                });
                UNIT_ASSERT(feed);
                UNIT_ASSERT_C(feed->GetIssues().empty(), feed->ShortDebugString());
            }
            return record.GetState().GetStateCase() == state;
        }, "replication controller state");
    }

    void CheckOffsets(ui64 end) {
        WaitForTopicOffsets(Destination, DestinationFeed, Consumer, [&](const TTopicOffsets& offsets) {
            return offsets.Start == 0 && offsets.End == end && offsets.Committed == 1;
        }, "destination data and consumer offsets");
    }

    static void CreateReplication(TEnv<>& destination, const TString& sourceEndpoint, bool global = false) {
        const char* options = global
            ? R"(CONSISTENCY_LEVEL = "GLOBAL", ALLOW_ROW_FOR_TOPICS_IN_GLOBAL = TRUE, AVAILABILITY_PERIOD = Interval('PT2H'))"
            : R"(CONSISTENCY_LEVEL = "ROW")";
        Scheme(destination, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                %s, INITIAL_SCAN = TRUE);)", sourceEndpoint.c_str(), options));
    }

    void ReplicateInitialRow(const TString& expectedPath, bool global = false) {
        CreateReplication(Destination, Source.GetEndpoint(), global);
        WaitForReplication(Destination, [&] {
            return Destination.GetDescription(expectedPath).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
        }, expectedPath);
        WaitForReplication(Destination, [&] {
            return Execute(Destination, "SELECT key FROM `/Root/replica` WHERE key = 1u AND value = 10u;")
                .GetResultSet(0).RowsCount() == 1;
        }, "initially scanned table row");
    }

public:
    explicit TLiveCdcMirror(const TFeatureFlags& destinationFlags, ui32 feedPartitions = 1)
        : Source(CdcReplicationFlags(true))
        , Destination(destinationFlags)
    {
        auto& runtime = Destination.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        Scheme(Source, "CREATE TABLE `/Root/source` (key Uint32, value Uint32, PRIMARY KEY (key));");
        Scheme(Source, Sprintf("ALTER TABLE `/Root/source` ADD CHANGEFEED feed WITH "
            "(FORMAT = 'JSON', MODE = 'UPDATES', TOPIC_MIN_ACTIVE_PARTITIONS = %u);", feedPartitions));
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        NYdb::NTopic::TAlterTopicSettings consumers;
        consumers.BeginAddConsumer(Consumer);
        const auto added = client.AlterTopic(SourceFeed, consumers).GetValueSync();
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        Execute(Source, "UPSERT INTO `/Root/source` (key, value) VALUES (1u, 10u);");
    }

    static void RediscoverAfterRegisteredFeedDisappears() {
        TEnv<> env(CdcReplicationFlags(), true, ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        env.RunCall([&] {
            Scheme(env, "CREATE TABLE `/Root/source` (key Uint32, PRIMARY KEY (key));");
            Scheme(env, "ALTER TABLE `/Root/source` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');");
        });

        bool blocked = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (!blocked && GetPrivateEvent<TEvPrivate::TEvDiscoveryTargetsResult>(*ev)) {
                blocked = true;
                ev.Reset();
            }
        });
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint(), true); });
        WaitForReplication(env, [&] { return blocked; }, "first discovery before controller commit");
        observer.Remove();
        auto describe = [&] {
            return env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription();
        };
        UNIT_ASSERT(describe().GetManagesChangefeeds());
        env.RunCall([&] { Scheme(env, "ALTER TABLE `/Root/source` DROP CHANGEFEED feed;"); });
        RebootTablet(runtime, describe().GetControllerId(), env.GetSender());
        WaitForReplication(env, [&] {
            return env.GetDescription("/Root/replica").GetSchemeStatus() == NKikimrScheme::StatusSuccess;
        }, "destination table after discovery replay");

        const auto result = env.RunCall([&] {
            return Session(env).ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');").GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(!describe().GetManagesChangefeeds());
    }

    static void SetupSource(TEnv<>& env) {
        auto& runtime = env.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        env.RunCall([&] {
            Scheme(env, "CREATE TABLE `/Root/source` (key Uint32, value Uint32, PRIMARY KEY (key));");
            Scheme(env, "ALTER TABLE `/Root/source` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');");
            Execute(env, "UPSERT INTO `/Root/source` (key, value) VALUES (1u, 10u);");
        });
    }

    static void ResumeBeforeParentAttachment() {
        TEnv<> env(CdcReplicationFlags(), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        ui32 blocked = 0;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (blocked == 2) {
                return;
            }
            const auto* result = GetPrivateEvent<TEvPrivate::TEvCreateDstResult>(*ev);
            if (result && result->PreparingCdc) {
                ++blocked;
                ev.Reset();
            }
        });
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint()); });
        WaitForReplication(env, [&] { return blocked == 1; }, "initial parent attachment");
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');"); });
        WaitForReplication(env, [&] { return blocked == 2; }, "parent attachment while paused");
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');"); });

        WaitForReplication(env, [&] {
            return env.RunCall([&] {
                return Execute(env, "SELECT key FROM `/Root/replica` WHERE key = 1u AND value = 10u;")
                    .GetResultSet(0).RowsCount() == 1;
            });
        }, "replicated row after parent attachment");
    }

    static void ResumeAttachedSwitchover() {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        bool blocked = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            const auto* result = GetPrivateEvent<TEvPrivate::TEvCreateDstResult>(*ev);
            if (result && result->CdcPrepared) {
                blocked = true;
                ev.Reset();
            }
        });
        env.RunCall([&] {
            Scheme(env, "CREATE TABLE `/Root/replica` (key Uint32, value Uint32, PRIMARY KEY (key));");
            Scheme(env, "ALTER TABLE `/Root/replica` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES');");
            Execute(env, "UPSERT INTO `/Root/replica` (key, value) VALUES (1u, 10u);");
            AdminExec(env, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
                WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                    CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", env.GetEndpoint().c_str()));
        });
        WaitForReplication(env, [&] { return blocked; }, "CDC preparation after table attachment");
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');"); });
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');"); });
        observer.Remove();

        const auto desc = env.GetDescription("/Root/replication").GetPathDescription();
        RebootTablet(runtime, desc.GetReplicationDescription().GetControllerId(), env.GetSender());
        WaitForReplication(env, [&] {
            const auto topic = env.GetDescription(TString(DestinationFeed) + "/streamImpl").GetPathDescription();
            return topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
        }, "CDC mirror after resuming an attached table");
    }

    static void DeferredDoneDuringSetup() {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        ui64 rid = 0, table = 0, feed = 0;
        bool stopping = false;
        bool blocked = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (const auto* result = GetPrivateEvent<TEvPrivate::TEvCreateDstResult>(*ev)) {
                if (result->PreparingCdc) {
                    rid = result->ReplicationId;
                    table = result->TargetId;
                } else if (result->CdcStreamPathId) {
                    feed = result->TargetId;
                }
            }
            const auto* result = GetPrivateEvent<TEvPrivate::TEvAlterDstResult>(*ev);
            if (result && rid && result->TargetId == (stopping ? feed : table)) {
                UNIT_ASSERT(result->IsSuccess());
                blocked = true;
                ev.Reset();
            }
        });
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint()); });
        WaitForReplication(env, [&] { return blocked; }, "parent setup result");
        stopping = true;
        blocked = false;
        env.RunCall([&] {
            Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        });
        WaitForReplication(env, [&] { return blocked; }, "mirror stop result");
        observer.Remove();

        // Restore the snapshot before a deferred ALTER enters the target loop, with the feed already STOPPING.
        const auto controller = env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto query = Sprintf(R"((
            (let parent '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (let child '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (let repl '('('Id (Uint64 '%lu))))
            (return (AsList
                (UpdateRow 'Replications repl '('('DeferredAlter (Bool 'true))))
                (UpdateRow 'Targets parent '('('DstState (Uint8 '%u))))
                (UpdateRow 'Targets child '('('DstState (Uint8 '%u)))))))
        )", rid, table, rid, feed, rid, ui32(TReplication::EDstState::PreparingCdc), ui32(TReplication::EDstState::Ready));
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controller, query, result), NKikimrProto::OK);
        auto holdResume = runtime.AddObserver([](IEventHandle::TPtr& ev) {
            if (GetPrivateEvent<TEvPrivate::TEvResumeDeferredAlter>(*ev)) {
                ev.Reset();
            }
        });
        RebootTablet(runtime, controller, env.GetSender());

        WaitForReplication(env, [&] {
            const auto read = Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'R (SelectRow 'Targets key '('DstState)))))
            ))", rid, table);
            NKikimrMiniKQL::TResult row;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controller, read, row), NKikimrProto::OK);
            return row.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32()
                == ui32(TReplication::EDstState::Alter);
        }, "parent waiting for the stopped mirror");
        holdResume.Remove();
        env.SendAsync(controller, new TEvPrivate::TEvResumeDeferredAlter(rid));
        WaitForReplication(env, [&] {
            return env.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription().GetState()
                == NKikimrSchemeOp::ECdcStreamStateReady;
        }, "CDC activation after detach");
    }

    static void DropRetriesUnavailableMirror() {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint()); });
        const TString path = TString(DestinationFeed) + "/streamImpl";
        WaitForReplication(env, [&] {
            return env.GetDescription(path).GetPathDescription().GetPersQueueGroup().GetPQTabletConfig()
                .GetPartitionConfig().HasMirrorFrom();
        }, "active mirror");

        namespace TEv = NSchemeShard::TEvSchemeShard;
        bool failed = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (failed || ev->GetTypeRewrite() != TEv::TEvDescribeSchemeResult::EventType) {
                return;
            }
            const auto& record = ev->Get<TEv::TEvDescribeSchemeResult>()->GetRecord();
            if (record.GetPath() == path) {
                auto reply = MakeHolder<TEv::TEvDescribeSchemeResultBuilder>();
                reply->Record.SetStatus(NKikimrScheme::StatusNotAvailable);
                ev.Reset(new IEventHandle(ev->GetRecipientRewrite(), ev->Sender, reply.Release(), 0, ev->Cookie));
                failed = true;
            }
        });
        const auto dropped = env.RunCall([&] {
            return Session(env).ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;",
                NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(30))).GetValueSync();
        });
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        UNIT_ASSERT(failed);
        const auto desc = env.GetDescription(path).GetPathDescription();
        UNIT_ASSERT(desc.HasPersQueueGroup());
        UNIT_ASSERT(!desc.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());
    }

    void DropAfterCdcCreationFailed(bool forceDone) {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        CreateReplication(Destination, Source.GetEndpoint());
        WaitForState(NKikimrReplication::TReplicationState::kError, "source feed has 2 partitions, destination table has 1");
        DropWithAbsentStream(forceDone, sourceFeedId);
    }

    void SwitchoverWithoutDestinationStream(bool forceDone) {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        Scheme(Destination, "CREATE TABLE `/Root/replica` (key Uint32, value Uint32, PRIMARY KEY (key));");
        AdminExec(Destination, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", Source.GetEndpoint().c_str()));
        WaitForState(NKikimrReplication::TReplicationState::kError, "CDC switchover requires an existing destination stream");
        DropWithAbsentStream(forceDone, sourceFeedId);
    }

    void DropWithAbsentStream(bool forceDone, const TPathId& sourceFeedId) {
        if (forceDone) {
            Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
            WaitForState(NKikimrReplication::TReplicationState::kDone);
            Execute(Destination, "UPSERT INTO `/Root/replica` (key, value) VALUES (2u, 20u);");
        }

        const auto dropped = Session(Destination).ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;",
            NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(60))).GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription(DestinationFeed).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceFeed), sourceFeedId);
        const auto source = NYdb::NTopic::TTopicClient(Source.GetDriver()).DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(source.IsSuccess(), source.GetIssues().ToString());
        const auto& consumers = source.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumers.front().GetConsumerName(), Consumer);
    }

    void CheckTableReplicationWithoutChangefeed() {
        ReplicateInitialRow("/Root/replica");
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription(DestinationFeed).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    void InitialScanAndMirror(bool global) {
        Scheme(Source, "ALTER TABLE `/Root/source` ADD INDEX by_value GLOBAL SYNC ON (value);");
        const auto first = ReadTopic(Source, SourceFeed, 1).front();
        UNIT_ASSERT_VALUES_EQUAL(first.Data, R"({"update":{"value":10},"key":[1]})");
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto commit = client.CommitOffset(SourceFeed, 0, Consumer, 1).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        const auto before = client.DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
        ReplicateInitialRow(DestinationFeed, global);

        const auto after = client.DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        const auto& topic = after.GetTopicDescription();
        UNIT_ASSERT_VALUES_EQUAL(topic.GetRetentionPeriod(), before.GetTopicDescription().GetRetentionPeriod());
        const auto& marker = topic.GetAttributes().at("_ydb_replication_consumer");
        const auto* mirror = FindIfPtr(topic.GetConsumers(), [&](const auto& consumer) {
            return consumer.GetConsumerName() == marker;
        });
        UNIT_ASSERT(mirror);
        UNIT_ASSERT_VALUES_EQUAL(mirror->GetImportant(), !global);
        UNIT_ASSERT_VALUES_EQUAL(mirror->GetAvailabilityPeriod(), global ? TDuration::Hours(2) : TDuration::Zero());

        const auto index = Destination.GetDescription("/Root/replica/by_value/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(index.GetSchemeStatus(), NKikimrScheme::StatusSuccess);
        const auto& indexConfig = index.GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(indexConfig.GetMode(), NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        UNIT_ASSERT_VALUES_EQUAL(indexConfig.GetImportState(), NKikimrSchemeOp::TTableReplicationConfig::IMPORT_STATE_NONE);

        const auto mirrored = ReadTopic(Destination, DestinationFeed, 1).front();
        UNIT_ASSERT_VALUES_EQUAL(mirrored.Data, first.Data);
        UNIT_ASSERT_VALUES_EQUAL(mirrored.Offset, first.Offset);
        UNIT_ASSERT(!first.Producer.empty());
        UNIT_ASSERT(mirrored.Producer.empty());
        UNIT_ASSERT_VALUES_EQUAL(mirrored.SeqNo, first.SeqNo);
        CheckOffsets(1);

        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        Execute(Source, "UPSERT INTO `/Root/source` (key, value) VALUES (2u, 20u);");

        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        WaitForState(NKikimrReplication::TReplicationState::kStandBy);
        WaitForReplication(Destination, [&] {
            return Execute(Destination, "SELECT key FROM `/Root/replica` WHERE key = 2u AND value = 20u;")
                .GetResultSet(0).RowsCount() == 1;
        }, "live replicated table row");
        const auto source = ReadTopic(Source, SourceFeed, 2);
        const auto destination = ReadTopic(Destination, DestinationFeed, 2);
        UNIT_ASSERT_VALUES_EQUAL(source[1].Data, R"({"update":{"value":20},"key":[2]})");
        for (size_t i = 0; i < source.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(destination[i].Data, source[i].Data);
            UNIT_ASSERT_VALUES_EQUAL(destination[i].Offset, i);
            UNIT_ASSERT(destination[i].Producer.empty());
            UNIT_ASSERT_VALUES_EQUAL(destination[i].SeqNo, source[i].SeqNo);
        }
        CheckOffsets(2); // Initial scan must not add another CDC record for the existing row.
    }

    void ForceDonePreservesHistory() {
        const auto feedId = Destination.GetPathId(DestinationFeed);
        const TString topicPath = TString(DestinationFeed) + "/streamImpl";
        const auto topicId = Destination.GetPathId(topicPath);
        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        UNIT_ASSERT(!Destination.GetDescription(topicPath).GetPathDescription()
            .GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());

        Execute(Source, "UPSERT INTO `/Root/source` (key, value) VALUES (3u, 30u);");
        UNIT_ASSERT_VALUES_EQUAL(ReadTopic(Source, SourceFeed, 3).back().Offset, 2);
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto commit = client.CommitOffset(SourceFeed, 0, Consumer, 2).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        WaitForTopicOffsets(Source, SourceFeed, Consumer, [&](const TTopicOffsets& offsets) {
            return offsets.End == 3 && offsets.Committed == 2;
        }, "source history and consumer commit ahead of standby");
        CheckOffsets(2);

        const auto result = Session(Destination).ExecuteSchemeQuery(
            "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');").GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FORCE");
        WaitForState(NKikimrReplication::TReplicationState::kPaused);

        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        WaitForState(NKikimrReplication::TReplicationState::kDone);
        CheckOffsets(2);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(DestinationFeed), feedId);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(topicPath), topicId);

        Execute(Destination, "UPSERT INTO `/Root/replica` (key, value) VALUES (4u, 40u);");
        const auto records = ReadTopic(Destination, DestinationFeed, 3, 0);
        UNIT_ASSERT_VALUES_EQUAL(records[0].Data, R"({"update":{"value":10},"key":[1]})");
        UNIT_ASSERT_VALUES_EQUAL(records[1].Data, R"({"update":{"value":20},"key":[2]})");
        UNIT_ASSERT_VALUES_EQUAL(records[2].Offset, 2);
        UNIT_ASSERT(!records[2].Producer.empty());
        UNIT_ASSERT_VALUES_EQUAL(records[2].Data, R"({"update":{"value":40},"key":[4]})");
        CheckOffsets(3);
    }

    void ReverseSwitchover() {
        const auto feedId = Source.GetPathId(SourceFeed);
        const auto topicId = Source.GetPathId(TString(SourceFeed) + "/streamImpl");
        Source.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);
        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        WaitForState(NKikimrReplication::TReplicationState::kDone);
        Scheme(Destination, "DROP ASYNC REPLICATION `/Root/replication`;");

        auto& runtime = Source.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        AdminExec(Source, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/reverse` FOR `/Root/replica` AS `/Root/source`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", Destination.GetEndpoint().c_str()));

        WaitForReplication(Source, [&] {
            const auto topic = Source.GetDescription(TString(SourceFeed) + "/streamImpl").GetPathDescription();
            return topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
        }, "reverse CDC mirror");

        Execute(Destination, "UPSERT INTO `/Root/replica` (key, value) VALUES (3u, 30u);");
        NYdb::NTopic::TTopicClient client(Destination.GetDriver());
        const auto commit = client.CommitOffset(DestinationFeed, 0, Consumer, 2).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        WaitForTopicOffsets(Source, SourceFeed, Consumer, [](const TTopicOffsets& offsets) {
            return offsets.End == 3 && offsets.Committed == 2;
        }, "reverse CDC data and offset");

        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceFeed), feedId);
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(TString(SourceFeed) + "/streamImpl"), topicId);
        const auto records = ReadTopic(Source, SourceFeed, 3, 0);
        UNIT_ASSERT_VALUES_EQUAL(records[2].Data, R"({"update":{"value":30},"key":[3]})");
        UNIT_ASSERT(records[2].Producer.empty());
        AdminExec(Source, "DROP ASYNC REPLICATION `/Root/reverse`;");
    }

    void DropPreservesHistory(bool pauseFirst) {
        const TString topicPath = TString(DestinationFeed) + "/streamImpl";
        if (pauseFirst) {
            Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
            WaitForState(NKikimrReplication::TReplicationState::kPaused);
        }

        const auto before = Destination.GetDescription(topicPath).GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(before.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom(), !pauseFirst);

        Scheme(Destination, "DROP ASYNC REPLICATION `/Root/replication`;");
        const auto table = Destination.GetDescription("/Root/replica").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        const auto feed = Destination.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription();
        UNIT_ASSERT_VALUES_EQUAL(feed.GetState(), NKikimrSchemeOp::ECdcStreamStateDisabled);
        const auto topic = Destination.GetDescription(topicPath).GetPathDescription();
        UNIT_ASSERT_GT(topic.GetSelf().GetPathVersion(), before.GetSelf().GetPathVersion());
        UNIT_ASSERT(!topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());
        CheckOffsets(2);
        const auto records = ReadTopic(Destination, DestinationFeed, 2, 0);
        UNIT_ASSERT_VALUES_EQUAL(records[0].Data, R"({"update":{"value":10},"key":[1]})");
        UNIT_ASSERT_VALUES_EQUAL(records[1].Data, R"({"update":{"value":20},"key":[2]})");
    }

private:
    TEnv<> Source;
    TEnv<> Destination;
};

Y_UNIT_TEST_SUITE(CdcLiveMirroring) {
    Y_UNIT_TEST(RediscoverAfterRegisteredFeedDisappears) {
        TLiveCdcMirror::RediscoverAfterRegisteredFeedDisappears();
    }

    Y_UNIT_TEST(ResumeBeforeParentAttachment) {
        TLiveCdcMirror::ResumeBeforeParentAttachment();
    }

    Y_UNIT_TEST(ResumeAttachedSwitchover) {
        TLiveCdcMirror::ResumeAttachedSwitchover();
    }

    Y_UNIT_TEST(DeferredDoneDuringSetup) {
        TLiveCdcMirror::DeferredDoneDuringSetup();
    }

    Y_UNIT_TEST(DropRetriesUnavailableMirror) {
        TLiveCdcMirror::DropRetriesUnavailableMirror();
    }

    Y_UNIT_TEST_TWIN(DropAfterCdcCreationFailed, ForceDone) {
        TLiveCdcMirror test(CdcReplicationFlags(ForceDone), 2);
        test.DropAfterCdcCreationFailed(ForceDone);
    }

    Y_UNIT_TEST_TWIN(DropAfterSwitchoverWithMissingFeed, ForceDone) {
        TLiveCdcMirror test{CdcReplicationFlags(ForceDone)};
        test.SwitchoverWithoutDestinationStream(ForceDone);
    }

    Y_UNIT_TEST(InitialScanSkipsChangefeedsByDefault) {
        TLiveCdcMirror test{TopicReplicationFlags()};
        test.CheckTableReplicationWithoutChangefeed();
    }

    Y_UNIT_TEST(ForceDonePreservesMirroredCdcHistoryAndConsumerOffset) {
        TLiveCdcMirror test(CdcReplicationFlags(/* handoff */ true));
        test.InitialScanAndMirror(/* global */ false);
        test.ForceDonePreservesHistory();
    }

    Y_UNIT_TEST(ReverseSwitchoverPreservesCdcTopicAndOffsets) {
        TLiveCdcMirror test(CdcReplicationFlags(true));
        test.InitialScanAndMirror(false);
        test.ReverseSwitchover();
    }

    Y_UNIT_TEST_TWIN(DropPreservesMirroredCdcHistoryAndConsumerOffsetInGlobal, PauseFirst) {
        TLiveCdcMirror test(CdcReplicationFlags(/* handoff */ true));
        test.InitialScanAndMirror(/* global */ true);
        test.DropPreservesHistory(PauseFirst);
    }
}
}
}
