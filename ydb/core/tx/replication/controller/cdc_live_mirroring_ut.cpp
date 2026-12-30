#include "private_events.h"
#include "public_events.h"

#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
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
#include <util/generic/hash_set.h>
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
    static constexpr const char* DestinationTopic = "/Root/replica/feed/streamImpl";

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

    static void RegisterReplicationService(TEnv<>& env) {
        auto& runtime = env.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
    }

    static auto DescribeReplication(TEnv<>& env) {
        return env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription();
    }

    static void RebootController(TEnv<>& env) {
        RebootTablet(env.GetRuntime(), DescribeReplication(env).GetControllerId(), env.GetSender());
    }

    static void Pause(TEnv<>& env) {
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');"); });
    }

    static void Resume(TEnv<>& env) {
        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');"); });
    }

    static void ForceDone(TEnv<>& env) {
        env.RunCall([&] {
            Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        });
    }

    static void WaitForMirror(TEnv<>& env, const TString& path) {
        WaitForReplication(env, [&] {
            const auto topic = env.GetDescription(path).GetPathDescription();
            return topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
        }, path);
    }

    static void WaitForCdcActivation(TEnv<>& env) {
        WaitForReplication(env, [&] {
            return env.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription().GetState()
                == NKikimrSchemeOp::ECdcStreamStateReady;
        }, "CDC activation");
    }

    static void WaitForRow(TEnv<>& env, ui32 key, ui32 value, const char* table = "/Root/replica") {
        const auto query = Sprintf("SELECT key FROM `%s` WHERE key = %uu AND value = %uu;", table, key, value);
        WaitForReplication(env, [&] {
            return env.RunCall([&] { return Execute(env, query).GetResultSet(0).RowsCount() == 1; });
        }, query);
    }

    static void WaitForState(TEnv<>& env, NKikimrReplication::TReplicationState::StateCase state, const TString& expectedIssue = {}) {
        const auto controllerId = DescribeReplication(env).GetControllerId();
        const auto pathId = env.GetPathId("/Root/replication");

        WaitForReplication(env, [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            pathId.ToProto(request->Record.MutablePathId());
            const auto result = env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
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

    void WaitForState(NKikimrReplication::TReplicationState::StateCase state, const TString& expectedIssue = {}) {
        WaitForState(Destination, state, expectedIssue);
    }

    void CheckOffsets(ui64 end) {
        WaitForTopicOffsets(Destination, DestinationFeed, Consumer, [&](const TTopicOffsets& offsets) {
            return offsets.Start == 0 && offsets.End == end && offsets.Committed == 1;
        }, "destination data and consumer offsets");
    }

    static void SeedTable(TEnv<>& env, const char* path, const char* options = "") {
        Scheme(env, Sprintf("CREATE TABLE `%s` (key Uint32, value Uint32, PRIMARY KEY (key))%s;", path, options));
        Scheme(env, Sprintf("ALTER TABLE `%s` ADD CHANGEFEED feed WITH "
            "(FORMAT = 'JSON', MODE = 'UPDATES', TOPIC_MIN_ACTIVE_PARTITIONS = 1);", path));
        Execute(env, Sprintf("UPSERT INTO `%s` (key, value) VALUES (1u, 10u);", path));
    }

    static void SetupSource(TEnv<>& env) {
        RegisterReplicationService(env);
        env.RunCall([&] { SeedTable(env, "/Root/source"); });
    }

    static void CreateReplication(TEnv<>& destination, const TString& sourceEndpoint, bool limitedAvailability = false) {
        const char* availability = limitedAvailability ? ", AVAILABILITY_PERIOD = Interval('PT2H')" : "";
        Scheme(destination, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE%s);)", sourceEndpoint.c_str(), availability));
    }

    static void CreateSwitchover(TEnv<>& destination, const TString& sourceEndpoint) {
        AdminExec(destination, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", sourceEndpoint.c_str()));
    }

    void ReplicateInitialRow(const TString& expectedPath, bool limitedAvailability = false) {
        CreateReplication(Destination, Source.GetEndpoint(), limitedAvailability);
        WaitForReplication(Destination, [&] {
            return Destination.GetDescription(expectedPath).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
        }, expectedPath);
        WaitForRow(Destination, 1, 10);
    }

public:
    explicit TLiveCdcMirror(const TFeatureFlags& destinationFlags, ui32 feedPartitions = 1)
        : Source(CdcReplicationFlags(true))
        , Destination(destinationFlags)
    {
        RegisterReplicationService(Destination);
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
        RegisterReplicationService(env);
        auto& runtime = env.GetRuntime();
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
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint()); });
        WaitForReplication(env, [&] { return blocked; }, "first discovery before controller commit");
        observer.Remove();
        UNIT_ASSERT(DescribeReplication(env).GetManagesChangefeeds());
        env.RunCall([&] {
            const auto result = Session(env).ExecuteSchemeQuery(
                "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');").GetValueSync();
            UNIT_ASSERT(!result.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FAILOVER_MODE");
        });

        env.RunCall([&] { Scheme(env, "ALTER TABLE `/Root/source` DROP CHANGEFEED feed;"); });
        RebootController(env);
        WaitForReplication(env, [&] {
            return env.GetDescription("/Root/replica").GetSchemeStatus() == NKikimrScheme::StatusSuccess;
        }, "destination table after discovery replay");

        env.RunCall([&] { Scheme(env, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE');"); });
        UNIT_ASSERT(!DescribeReplication(env).GetManagesChangefeeds());
    }

    static void ResumeBeforeParentAttachment(bool waitForPause) {
        TEnv<> env(CdcReplicationFlags(), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        ui32 blocked = 0;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (blocked == 2 || (blocked && waitForPause)) {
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
        Pause(env);
        if (waitForPause) {
            WaitForState(env, NKikimrReplication::TReplicationState::kPaused);
        } else {
            WaitForReplication(env, [&] { return blocked == 2; }, "parent attachment while paused");
        }
        Resume(env);

        WaitForMirror(env, DestinationTopic);
        WaitForRow(env, 1, 10);
    }

    static void DisableFeed(TEnv<>& env, const TString& table) {
        namespace TEvSS = NSchemeShard::TEvSchemeShard;
        constexpr ui64 txId = 100500;
        const auto ss = env.GetSchemeshardId("/Root/" + table);
        auto request = MakeHolder<TEvSS::TEvModifySchemeTransaction>(txId, ss);
        auto& tx = *request->Record.AddTransaction();
        tx.SetWorkingDir("/Root");
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterCdcStream);
        auto& alter = *tx.MutableAlterCdcStream();
        alter.SetTableName(table);
        alter.SetStreamName("feed");
        alter.MutableDisable();

        const auto result = env.Send<TEvSS::TEvModifySchemeTransactionResult>(ss, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.GetReason());
        env.Send<TEvSS::TEvNotifyTxCompletionResult>(ss, new TEvSS::TEvNotifyTxCompletion(txId));
    }

    static void ResumeAttachedSwitchover(bool disabledSource) {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        if (disabledSource) {
            DisableFeed(env, "source");
        }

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
            SeedTable(env, "/Root/replica");
            CreateSwitchover(env, env.GetEndpoint());
        });
        WaitForReplication(env, [&] { return blocked; }, "CDC preparation after table attachment");
        Pause(env);
        Resume(env);
        observer.Remove();

        RebootController(env);
        WaitForMirror(env, DestinationTopic);
    }

    static void SplitWithPendingCdc(TEnv<>& env, ui64 shard) {
        namespace TEvSS = NSchemeShard::TEvSchemeShard;
        SetSplitMergePartCountLimit(&env.GetRuntime(), -1);
        const auto ss = env.GetSchemeshardId("/Root/replica");
        auto request = MakeHolder<TEvSS::TEvModifySchemeTransaction>(100500, ss);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
        auto& split = *tx.MutableSplitMergeTablePartitions();
        split.SetTablePath("/Root/replica");
        split.AddSourceTabletId(shard);
        split.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(10);

        const auto result = env.Send<TEvSS::TEvModifySchemeTransactionResult>(ss, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.GetReason());

        // The parent cannot acknowledge the split until it delivers its queued record.
        THashSet<ui64> children;
        auto observer = env.GetRuntime().AddObserver<TEvDataShard::TEvGetTableStatsResult>([&](const auto& ev) {
            const auto& stats = ev->Get()->Record;
            if (stats.HasCdcStreamDrained() && stats.GetDatashardId() != shard) {
                UNIT_ASSERT(!stats.GetCdcStreamDrained());
                children.insert(stats.GetDatashardId());
            }
        });
        WaitForReplication(env, [&] { return children.size() == 2; }, "CDC probes of both split children");
    }

    static void SwitchoverWaitsForCdcDelivery(bool split) {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        RegisterReplicationService(env);
        env.RunCall([&] {
            constexpr auto options = " WITH (UNIFORM_PARTITIONS = 2)";
            SeedTable(env, "/Root/source", options);
            SeedTable(env, "/Root/replica", options);
        });

        const auto stream = env.GetPathId(DestinationFeed);
        auto& runtime = env.GetRuntime();
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blocked(runtime, [&](const auto& ev) {
            return AnyOf(ev->Get()->Records, [&](const auto& record) { return record.PathId == stream; });
        });
        ui32 pending = 0;
        ui32 drained = 0;
        ui64 pendingShard = 0;
        TBlockEvents<TEvDataShard::TEvGetTableStatsResult> delayed(runtime, [&](const auto& ev) {
            const auto& result = ev->Get()->Record;
            if (!result.HasCdcStreamDrained()) {
                return false;
            }
            if (!result.GetCdcStreamDrained()) {
                pendingShard = result.GetDatashardId();
                ++pending;
                return false;
            }
            if (result.GetDatashardId() == pendingShard) {
                return true;
            }
            ++drained;
            return false;
        });

        env.RunCall([&] {
            Execute(env, "UPSERT INTO `/Root/replica` (key, value) VALUES (2u, 20u);");
            Execute(env, "UPSERT INTO `/Root/source` (key, value) VALUES (2u, 20u);");
            CreateSwitchover(env, env.GetEndpoint());
        });
        WaitForReplication(env, [&] { return !blocked.empty() && pending >= 2; }, "pending CDC delivery");
        if (split) {
            delayed.Stop();
            SplitWithPendingCdc(env, pendingShard);
        }
        const auto topic = env.GetDescription(DestinationTopic).GetPathDescription();
        UNIT_ASSERT(!topic.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());

        blocked.Stop().Unblock();
        if (!split) {
            // Return only the first confirmation after the controller has retried the slow shard.
            WaitForReplication(env, [&] { return delayed.size() >= 2; }, "CDC delivery retry");
            delayed.Unblock(1);
        }
        WaitForMirror(env, DestinationTopic);
        UNIT_ASSERT_VALUES_EQUAL(drained, 1);
        env.RunCall([&] { Execute(env, "UPSERT INTO `/Root/source` (key, value) VALUES (3u, 30u);"); });
        const auto records = ReadTopic(env, DestinationFeed, 3);
        UNIT_ASSERT_VALUES_EQUAL(records[1].Data, R"({"update":{"value":20},"key":[2]})");
        UNIT_ASSERT(!records[1].Producer.empty());
        UNIT_ASSERT_VALUES_EQUAL(records[2].Data, R"({"update":{"value":30},"key":[3]})");
        UNIT_ASSERT(records[2].Producer.empty());
    }

    static void DropBeforeSwitchoverDisable() {
        namespace TEvSS = NSchemeShard::TEvSchemeShard;
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        THolder<TEvSS::TEvModifySchemeTransaction> disable;
        auto observer = env.GetRuntime().AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() != TEvSS::TEvModifySchemeTransaction::EventType) {
                return;
            }
            const auto& record = ev->Get<TEvSS::TEvModifySchemeTransaction>()->Record;
            if (record.TransactionSize() == 1 && record.GetTransaction(0).GetAlterCdcStream().HasDisable()) {
                disable.Reset(ev->Release<TEvSS::TEvModifySchemeTransaction>());
                ev.Reset();
            }
        });
        env.RunCall([&] {
            SeedTable(env, "/Root/replica");
            CreateSwitchover(env, env.GetEndpoint());
        });
        WaitForReplication(env, [&] { return bool(disable); }, "pending CDC disable");
        env.RunCall([&] { AdminExec(env, "DROP ASYNC REPLICATION `/Root/replication`;"); });
        observer.Remove();

        const auto ss = disable->Record.GetTabletId();
        auto response = env.Send<TEvSS::TEvModifySchemeTransactionResult>(ss, std::move(disable));
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
    }

    static void DeferredDoneDuringMirrorStart() {
        auto flags = CdcReplicationFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TEnv<> env(flags, true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        ui64 feed = 0;
        IEventHandle::TPtr started, altered;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (const auto* result = GetPrivateEvent<TEvPrivate::TEvCreateDstResult>(*ev); result && result->CdcStreamPathId) {
                feed = result->TargetId;
            }
            if (const auto* result = GetPrivateEvent<TEvPrivate::TEvAlterDstResult>(*ev); result && result->TargetId == feed) {
                UNIT_ASSERT(result->IsSuccess());
                started = std::move(ev);
            } else if (GetPrivateEvent<TEvPrivate::TEvSchemaChangeDstAlterResult>(*ev)) {
                altered = std::move(ev);
            }
        });
        env.RunCall([&] {
            Scheme(env, "CREATE TABLE `/Root/other` (key Uint32, PRIMARY KEY (key));");
            AdminExec(env, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/replication`
                FOR `/Root/source` AS `/Root/replica`, `/Root/other` AS `/Root/copy`
                WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                    CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE);)", env.GetEndpoint().c_str()));
        });
        runtime.WaitFor("mirror start result", [&] { return bool(started); }, TDuration::Seconds(30));
        env.RunCall([&] { Scheme(env, "ALTER TABLE `/Root/other` ADD COLUMN extra Uint32;"); });
        runtime.WaitFor("schema barrier on another table", [&] { return bool(altered); }, TDuration::Seconds(30));

        ForceDone(env);
        observer.Remove();
        // Deliver the old start while DONE still waits for the other table.
        runtime.Send(started.Release());
        runtime.Send(altered.Release());

        WaitForCdcActivation(env);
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
        ForceDone(env);
        WaitForReplication(env, [&] { return blocked; }, "mirror stop result");
        observer.Remove();

        // Restore the snapshot before a deferred ALTER enters the target loop, with the feed already STOPPING.
        const auto controller = DescribeReplication(env).GetControllerId();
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
        WaitForCdcActivation(env);
    }

    static void DropRetriesUnavailableMirror() {
        TEnv<> env(CdcReplicationFlags(true), true, ERuntimeMode::Simulated);
        SetupSource(env);
        auto& runtime = env.GetRuntime();
        env.RunCall([&] { CreateReplication(env, env.GetEndpoint()); });
        WaitForMirror(env, DestinationTopic);

        namespace TEv = NSchemeShard::TEvSchemeShard;
        bool failed = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (failed || ev->GetTypeRewrite() != TEv::TEvDescribeSchemeResult::EventType) {
                return;
            }
            const auto& record = ev->Get<TEv::TEvDescribeSchemeResult>()->GetRecord();
            if (record.GetPath() == DestinationTopic) {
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
        const auto desc = env.GetDescription(DestinationTopic).GetPathDescription();
        UNIT_ASSERT(desc.HasPersQueueGroup());
        UNIT_ASSERT(!desc.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom());
    }

    void SkipIncompatiblePartitions() {
        auto& runtime = Destination.GetRuntime();
        auto& limits = *runtime.GetAppData().ReplicationConfig.MutableSchemeOperationLimits();
        limits.SetInflightDropStreamLimit(0);
        CreateReplication(Destination, Source.GetEndpoint());

        const auto controller = DescribeReplication(Destination).GetControllerId();
        WaitForReplication(Destination, [&] {
            NKikimrMiniKQL::TResult result;
            const auto query = R"((
                (let range '('('ReplicationId (Null) (Void)) '('TargetId (Null) (Void))))
                (return (AsList (SetResult 'R (SelectRange 'SrcStreams range '('State) '()))))
            ))";
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controller, query, result), NKikimrProto::OK);
            const auto& rows = result.GetValue().GetStruct(0).GetOptional().GetStruct(0);
            return AnyOf(rows.GetList(), [](const auto& row) {
                return row.GetStruct(0).GetOptional().GetUint32() == ui32(TReplication::EStreamState::Removing);
            });
        }, "skipped feed cleanup");
        WaitForRow(Destination, 1, 10);

        Pause(Destination);
        limits.SetInflightDropStreamLimit(1);
        Destination.SendAsync(controller, new TEvPrivate::TEvCancelDropStream());
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        WaitForReplication(Destination, [&] {
            return !DescribeReplication(Destination).GetManagesChangefeeds();
        }, "last skipped changefeed unregistered");
        CheckSourceConsumers();

        Resume(Destination);
        Execute(Source, "UPSERT INTO `/Root/source` (key, value) VALUES (2u, 20u);");
        WaitForRow(Destination, 2, 20);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription(DestinationFeed).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        Scheme(Destination, "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'CONSISTENT');");
        UNIT_ASSERT(DescribeReplication(Destination).GetState().HasDone());
    }

    void DropAfterTableRemoval() {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        ReplicateInitialRow(DestinationFeed);
        Pause(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        Scheme(Destination, "DROP TABLE `/Root/replica`;");
        DropAndCheckSource(sourceFeedId);
    }

    void DropWithFrozenSource() {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        auto& app = Source.GetRuntime().GetAppData();
        app.AdministrationAllowedSIDs = {"admin@builtin"};
        ReplicateInitialRow(DestinationFeed);
        app.FeatureFlags.SetEnableClientModifications(false);

        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(Source.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("root@builtin"));
        NYdb::NTopic::TTopicClient client(driver);
        const auto denied = client.AlterTopic(SourceFeed,
            NYdb::NTopic::TAlterTopicSettings().AppendDropConsumers(Consumer)).GetValueSync();
        UNIT_ASSERT(!denied.IsSuccess());

        const auto description = client.DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        const auto& mirror = description.GetTopicDescription().GetAttributes().at("_ydb_replication_consumer");
        const auto mixed = client.AlterTopic(SourceFeed, NYdb::NTopic::TAlterTopicSettings()
            .AppendDropConsumers(mirror).AppendDropConsumers(Consumer)).GetValueSync();
        UNIT_ASSERT(!mixed.IsSuccess());

        DropAndCheckSource(sourceFeedId);
    }

    void SwitchoverWithoutDestinationStream(bool forceDone) {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        Scheme(Destination, "CREATE TABLE `/Root/replica` (key Uint32, value Uint32, PRIMARY KEY (key));");
        CreateSwitchover(Destination, Source.GetEndpoint());
        WaitForState(NKikimrReplication::TReplicationState::kError, "CDC attachment requires an existing destination stream");
        FinishFailedSwitchover(forceDone, sourceFeedId);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription(DestinationFeed).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    void ForceDoneWithDifferentStorageLimit(bool disabled) {
        SeedTable(Destination, "/Root/replica");
        NYdb::NTopic::TTopicClient client(Destination.GetDriver());
        const auto result = client.AlterTopic(DestinationFeed,
            NYdb::NTopic::TAlterTopicSettings().SetRetentionStorageMb(100)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        if (disabled) {
            DisableFeed(Source, "source");
            DisableFeed(Destination, "replica");
        }

        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        CreateSwitchover(Destination, Source.GetEndpoint());
        WaitForState(NKikimrReplication::TReplicationState::kError, "CDC destination topic storage limit changed");
        FinishFailedSwitchover(true, sourceFeedId);

        const auto feed = Destination.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription();
        UNIT_ASSERT_VALUES_EQUAL(feed.GetState(), disabled
            ? NKikimrSchemeOp::ECdcStreamStateDisabled
            : NKikimrSchemeOp::ECdcStreamStateReady);
    }

    void DropAfterIncompatibleSwitchover(bool forceDone) {
        const auto sourceFeedId = Source.GetPathId(SourceFeed);
        Scheme(Destination, "CREATE TABLE `/Root/replica` (key Uint32, value Uint32, PRIMARY KEY (key));");
        Scheme(Destination, "ALTER TABLE `/Root/replica` ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'KEYS_ONLY');");
        const auto feedId = Destination.GetPathId(DestinationFeed);

        CreateSwitchover(Destination, Source.GetEndpoint());
        WaitForState(NKikimrReplication::TReplicationState::kError, "CDC destination stream configuration changed");
        FinishFailedSwitchover(forceDone, sourceFeedId);

        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(DestinationFeed), feedId);
        const auto feed = Destination.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription();
        UNIT_ASSERT_VALUES_EQUAL(feed.GetState(), NKikimrSchemeOp::ECdcStreamStateReady);
    }

    void FinishFailedSwitchover(bool forceDone, const TPathId& sourceFeedId) {
        if (forceDone) {
            ForceDone(Destination);
            WaitForState(NKikimrReplication::TReplicationState::kDone);
            Execute(Destination, "UPSERT INTO `/Root/replica` (key, value) VALUES (2u, 20u);");
        }

        DropAndCheckSource(sourceFeedId);
    }

    void DropAndCheckSource(const TPathId& sourceFeedId) {
        const auto dropped = Session(Destination).ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;",
            NYdb::NTable::TExecSchemeQuerySettings().ClientTimeout(TDuration::Seconds(60))).GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceFeed), sourceFeedId);
        CheckSourceConsumers();
    }

    void CheckSourceConsumers() {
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

    void InitialScanAndMirror(bool limitedAvailability) {
        Scheme(Source, "ALTER TABLE `/Root/source` ADD INDEX by_value GLOBAL SYNC ON (value);");
        const auto first = ReadTopic(Source, SourceFeed, 1).front();
        UNIT_ASSERT_VALUES_EQUAL(first.Data, R"({"update":{"value":10},"key":[1]})");
        NYdb::NTopic::TTopicClient client(Source.GetDriver());
        const auto commit = client.CommitOffset(SourceFeed, 0, Consumer, 1).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        const auto before = client.DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
        ReplicateInitialRow(DestinationFeed, limitedAvailability);

        const auto after = client.DescribeTopic(SourceFeed).GetValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        const auto& topic = after.GetTopicDescription();
        UNIT_ASSERT_VALUES_EQUAL(topic.GetRetentionPeriod(), before.GetTopicDescription().GetRetentionPeriod());
        const auto& marker = topic.GetAttributes().at("_ydb_replication_consumer");
        const auto* mirror = FindIfPtr(topic.GetConsumers(), [&](const auto& consumer) {
            return consumer.GetConsumerName() == marker;
        });
        UNIT_ASSERT(mirror);
        UNIT_ASSERT_VALUES_EQUAL(mirror->GetImportant(), !limitedAvailability);
        UNIT_ASSERT_VALUES_EQUAL(mirror->GetAvailabilityPeriod(), limitedAvailability ? TDuration::Hours(2) : TDuration::Zero());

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

        Pause(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        Execute(Source, "UPSERT INTO `/Root/source` (key, value) VALUES (2u, 20u);");

        Resume(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kStandBy);
        WaitForRow(Destination, 2, 20);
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
        const auto topicId = Destination.GetPathId(DestinationTopic);
        Pause(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kPaused);
        UNIT_ASSERT(!Destination.GetDescription(DestinationTopic).GetPathDescription()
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

        ForceDone(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kDone);
        CheckOffsets(2);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(DestinationFeed), feedId);
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetPathId(DestinationTopic), topicId);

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
        ForceDone(Destination);
        WaitForState(NKikimrReplication::TReplicationState::kDone);
        Scheme(Destination, "DROP ASYNC REPLICATION `/Root/replication`;");

        RegisterReplicationService(Source);
        AdminExec(Source, Sprintf(R"(CREATE ASYNC REPLICATION `/Root/reverse` FOR `/Root/replica` AS `/Root/source`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin",
                CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "SWITCHOVER");)", Destination.GetEndpoint().c_str()));

        WaitForMirror(Source, TString(SourceFeed) + "/streamImpl");

        Execute(Destination, "UPSERT INTO `/Root/replica` (key, value) VALUES (3u, 30u);");
        NYdb::NTopic::TTopicClient client(Destination.GetDriver());
        const auto commit = client.CommitOffset(DestinationFeed, 0, Consumer, 2).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        WaitForTopicOffsets(Source, SourceFeed, Consumer, [](const TTopicOffsets& offsets) {
            return offsets.End == 3 && offsets.Committed == 2;
        }, "reverse CDC data and offset");
        WaitForRow(Source, 3, 30, "/Root/source");

        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(SourceFeed), feedId);
        UNIT_ASSERT_VALUES_EQUAL(Source.GetPathId(TString(SourceFeed) + "/streamImpl"), topicId);
        const auto records = ReadTopic(Source, SourceFeed, 3, 0);
        UNIT_ASSERT_VALUES_EQUAL(records[2].Data, R"({"update":{"value":30},"key":[3]})");
        UNIT_ASSERT(records[2].Producer.empty());
        AdminExec(Source, "DROP ASYNC REPLICATION `/Root/reverse`;");
    }

    void DropPreservesHistory(bool pauseFirst) {
        if (pauseFirst) {
            Pause(Destination);
            WaitForState(NKikimrReplication::TReplicationState::kPaused);
        }

        const auto before = Destination.GetDescription(DestinationTopic).GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(before.GetPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom(), !pauseFirst);

        Scheme(Destination, "DROP ASYNC REPLICATION `/Root/replication`;");
        const auto table = Destination.GetDescription("/Root/replica").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        const auto feed = Destination.GetDescription(DestinationFeed).GetPathDescription().GetCdcStreamDescription();
        UNIT_ASSERT_VALUES_EQUAL(feed.GetState(), NKikimrSchemeOp::ECdcStreamStateDisabled);
        const auto topic = Destination.GetDescription(DestinationTopic).GetPathDescription();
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

    Y_UNIT_TEST_TWIN(ResumeBeforeParentAttachment, WaitForPause) {
        TLiveCdcMirror::ResumeBeforeParentAttachment(WaitForPause);
    }

    Y_UNIT_TEST_TWIN(ResumeAttachedSwitchover, DisabledSource) {
        TLiveCdcMirror::ResumeAttachedSwitchover(DisabledSource);
    }

    Y_UNIT_TEST_TWIN(SwitchoverWaitsForCdcDelivery, Split) {
        TLiveCdcMirror::SwitchoverWaitsForCdcDelivery(Split);
    }

    Y_UNIT_TEST(DropBeforeSwitchoverDisable) {
        TLiveCdcMirror::DropBeforeSwitchoverDisable();
    }

    Y_UNIT_TEST(DeferredDoneDuringMirrorStart) {
        TLiveCdcMirror::DeferredDoneDuringMirrorStart();
    }

    Y_UNIT_TEST(DeferredDoneDuringSetup) {
        TLiveCdcMirror::DeferredDoneDuringSetup();
    }

    Y_UNIT_TEST(DropRetriesUnavailableMirror) {
        TLiveCdcMirror::DropRetriesUnavailableMirror();
    }

    Y_UNIT_TEST(SkipIncompatiblePartitions) {
        TLiveCdcMirror test(CdcReplicationFlags(), 2);
        test.SkipIncompatiblePartitions();
    }

    Y_UNIT_TEST(DropAfterTableRemoval) {
        TLiveCdcMirror test(CdcReplicationFlags());
        test.DropAfterTableRemoval();
    }

    Y_UNIT_TEST(DropWithFrozenSource) {
        TLiveCdcMirror test(CdcReplicationFlags());
        test.DropWithFrozenSource();
    }

    Y_UNIT_TEST_TWIN(DropAfterIncompatibleSwitchover, ForceDone) {
        TLiveCdcMirror test(CdcReplicationFlags(true));
        test.DropAfterIncompatibleSwitchover(ForceDone);
    }

    Y_UNIT_TEST_TWIN(ForceDoneWithDifferentStorageLimit, Disabled) {
        TLiveCdcMirror test(CdcReplicationFlags(true));
        test.ForceDoneWithDifferentStorageLimit(Disabled);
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
        test.InitialScanAndMirror(/* limitedAvailability */ false);
        test.ForceDonePreservesHistory();
    }

    Y_UNIT_TEST(ReverseSwitchoverPreservesCdcTopicAndOffsets) {
        TLiveCdcMirror test(CdcReplicationFlags(true));
        test.InitialScanAndMirror(false);
        test.ReverseSwitchover();
    }

    Y_UNIT_TEST_TWIN(DropPreservesMirroredCdcHistoryAndConsumerOffset, PauseFirst) {
        TLiveCdcMirror test(CdcReplicationFlags(/* handoff */ true));
        test.InitialScanAndMirror(/* limitedAvailability */ true);
        test.DropPreservesHistory(PauseFirst);
    }
}
}
}
