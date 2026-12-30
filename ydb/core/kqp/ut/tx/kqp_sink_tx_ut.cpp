#include "kqp_sink_common.h"

#include <ydb/core/base/hive.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/runtime/kqp_write_actor_settings.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/common_helper.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/coordinator/coordinator.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/scope.h>
#include <util/system/mutex.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpSinkTx) {
    enum class EOverloadedStreamWriteScenario {
        Retry,
        RetryResolve,
        LateWriteResult,
    };

    static void CheckCommitAfterOverloadedStreamWrite(EOverloadedStreamWriteScenario scenario) {
        const auto previousSettings = GetWriteActorSettings();
        Y_DEFER { SetWriteActorSettings(MakeIntrusive<TWriteActorSettings>(previousSettings)); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableStreamWrite(true);
        // Two 4 KiB payloads force a stream flush. One ACK releases enough memory to finish the sink.
        config->MutableWriteActorSettings()->SetInFlightMemoryLimitPerActorBytes(6_KB);
        if (scenario == EOverloadedStreamWriteScenario::RetryResolve) {
            config->MutableWriteActorSettings()->SetMaxWriteAttempts(1);
        }
        settings.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE Items (Key Uint32 NOT NULL, V String NOT NULL, PRIMARY KEY (Key))
                WITH (UNIFORM_PARTITIONS = 2);
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetFastSimulatedTime(false);
        using TEvWrite = NEvents::TDataEvents::TEvWrite;
        TBlockEvents<TEvPipeCache::TEvForward> writes(runtime, [](const auto& ev) {
            return ev->Get()->Ev->Type() == TEvWrite::EventType;
        });
        TBlockEvents<TEvKqpBuffer::TEvCommit> commits(runtime);
        auto future = kikimr.RunInThreadPool([&] {
            auto params = TParamsBuilder().AddParam("$v").String(TString(4_KB, 'x')).Build().Build();
            return session.ExecuteQuery(R"(
                DECLARE $v AS String;
                UPSERT INTO Items (Key, V) VALUES (1u, $v), (4000000000u, $v);
            )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), std::move(params)).ExtractValueSync();
        });
        runtime.WaitFor("two streaming writes", [&] {
            return writes.size() >= 2 || future.IsReady() || !commits.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writes.size(), 2u);
        UNIT_ASSERT_UNEQUAL(writes.front()->Get()->TabletId, writes.back()->Get()->TabletId);
        TEvPipeCache::TEvForward::TPtr otherWrite;
        if (scenario == EOverloadedStreamWriteScenario::RetryResolve) {
            otherWrite = std::move(writes.front());
            writes.pop_front();
        } else {
            writes.Unblock(1);
        }
        auto rejected = std::move(writes.front());
        writes.pop_front();
        const auto& original = static_cast<const TEvWrite&>(*rejected->Get()->Ev).Record;
        UNIT_ASSERT_VALUES_EQUAL(original.OperationsSize(), 1);
        UNIT_ASSERT(original.GetOperations(0).HasWriteSeqNum());
        const auto waitForCommit = [&] {
            runtime.WaitFor("commit with a write outstanding", [&] { return !commits.empty() || future.IsReady(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(commits.size(), 1u);
        };
        if (!otherWrite) {
            waitForCommit();
        }

        const auto writer = rejected->Sender;
        const auto shard = rejected->Get()->TabletId;
        TBlockEvents<TEvTxProxySchemeCache::TEvResolveKeySetResult> resolves(runtime, [&](const auto& ev) {
            return scenario == EOverloadedStreamWriteScenario::RetryResolve && ev->GetRecipientRewrite() == writer;
        });
        const auto reject = [&](const TEvPipeCache::TEvForward::TPtr& write, bool subscribe = false) {
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            auto result = NEvents::TDataEvents::TEvWriteResult::BuildError(write->Get()->TabletId, record.GetTxId(),
                NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED,
                subscribe ? "decided to reject due to given RejectProbability" : "MaxTxInFly was exceeded");
            if (subscribe) {
                result->Record.SetOverloadSubscribed(record.GetOverloadSubscribe());
            }
            runtime.Send(new IEventHandle(write->Sender, write->GetRecipientRewrite(), result.release(), 0, write->Cookie));
        };

        TEvPipeCache::TEvForward::TPtr lateWrite;
        if (scenario == EOverloadedStreamWriteScenario::LateWriteResult) {
            // A broken pipe can cause a resend while the first attempt's result is still in transit.
            runtime.Send(IEventHandle::Create(writer, rejected->GetRecipientRewrite(),
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(shard, /* notDelivered */ false)));
            runtime.WaitFor("retry after delivery problem", [&] { return !writes.empty() || future.IsReady(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(writes.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(writes.front()->Get()->TabletId, shard);
            lateWrite = std::move(rejected);
            rejected = std::move(writes.front());
            writes.pop_front();
            UNIT_ASSERT_UNEQUAL(lateWrite->Cookie, rejected->Cookie);
        }

        reject(rejected);
        if (otherWrite) {
            runtime.WaitFor("resolve after retry budget is exhausted", [&] {
                return !resolves.empty() || future.IsReady();
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(resolves.size(), 1u);

            // OverloadReady resets the other shard's attempt counter. Its resend must still go out now.
            UNIT_ASSERT_VALUES_EQUAL(otherWrite->Sender, writer);
            const auto otherShard = otherWrite->Get()->TabletId;
            const auto& otherRecord = static_cast<const TEvWrite&>(*otherWrite->Get()->Ev).Record;
            reject(otherWrite, /* subscribe */ true);
            runtime.Send(new IEventHandle(writer, otherWrite->GetRecipientRewrite(),
                new TEvDataShard::TEvOverloadReady(otherShard, otherRecord.GetOverloadSubscribe())));
            runtime.WaitFor("other shard retries while resolve is pending", [&] {
                return !writes.empty() || future.IsReady();
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(writes.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(writes.front()->Get()->TabletId, otherShard);
            writes.Unblock(1);
            waitForCommit();
        }
        commits.Stop().Unblock();
        if (scenario == EOverloadedStreamWriteScenario::RetryResolve) {
            // Dispatch the commit while the new partitioning is still held by the test.
            bool commitDispatched = false;
            TDispatchOptions options;
            options.FinalEvents.emplace_back([&](IEventHandle& ev) {
                commitDispatched |= ev.GetTypeRewrite() == TEvKqpBuffer::TEvCommit::EventType;
                return false;
            });
            runtime.DispatchEvents(options, TDuration::MilliSeconds(50));
            UNIT_ASSERT(commitDispatched);
            UNIT_ASSERT(writes.empty());
            UNIT_ASSERT(!future.IsReady());
            resolves.Stop().Unblock();
        }
        runtime.WaitFor("uncommitted write retry", [&] { return !writes.empty() || future.IsReady(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writes.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(writes.front()->Get()->TabletId, rejected->Get()->TabletId);
        const auto& retry = static_cast<const TEvWrite&>(*writes.front()->Get()->Ev).Record;
        UNIT_ASSERT_VALUES_EQUAL(retry.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UNIT_ASSERT_VALUES_EQUAL(retry.OperationsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(retry.GetOperations(0).GetWriteSeqNum().SerializeAsString(),
            original.GetOperations(0).GetWriteSeqNum().SerializeAsString());

        if (lateWrite) {
            writes.Unblock(1);
            runtime.WaitFor("distributed prepare", [&] { return !writes.empty() || future.IsReady(); }, TDuration::Seconds(30));
            UNIT_ASSERT(!writes.empty());
            const auto& prepare = static_cast<const TEvWrite&>(*writes.front()->Get()->Ev).Record;
            UNIT_ASSERT(prepare.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_PREPARE
                || prepare.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(original.GetTxId(), 0u);
            UNIT_ASSERT_VALUES_UNEQUAL(prepare.GetTxId(), original.GetTxId());
            reject(lateWrite);
        }
        writes.Stop().Unblock();

        auto result = runtime.WaitFuture(future);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto read = kikimr.RunCall([&] {
            return session.ExecuteQuery("SELECT Key FROM Items ORDER BY Key", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson("[[1u];[4000000000u]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST(CommitWaitsForOverloadedStreamWrite) {
        CheckCommitAfterOverloadedStreamWrite(EOverloadedStreamWriteScenario::Retry);
    }

    Y_UNIT_TEST(CommitWaitsForOverloadedStreamWriteResolve) {
        CheckCommitAfterOverloadedStreamWrite(EOverloadedStreamWriteScenario::RetryResolve);
    }

    Y_UNIT_TEST(CommitIgnoresSupersededStreamWriteResult) {
        CheckCommitAfterOverloadedStreamWrite(EOverloadedStreamWriteScenario::LateWriteResult);
    }

    Y_UNIT_TEST(DataShardWritePayloadLimitConfig) {
        const auto previous = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previous); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);
        auto checkNativeDefaults = [] {
            const TWriteActorSettings defaults;
            const auto current = GetWriteActorSettings();
            UNIT_ASSERT(!current.EnableDataShardWritePayloadLimit);
            UNIT_ASSERT_VALUES_EQUAL(current.DataShardMaxWritePayloadBytes, 0);
            UNIT_ASSERT_VALUES_EQUAL(current.StartRetryDelay, defaults.StartRetryDelay);
            UNIT_ASSERT_VALUES_EQUAL(current.MaxRetryDelay, defaults.MaxRetryDelay);
            UNIT_ASSERT_VALUES_EQUAL(current.MaxWriteAttempts, defaults.MaxWriteAttempts);
            UNIT_ASSERT_VALUES_EQUAL(current.MaxResolveAttempts, defaults.MaxResolveAttempts);
        };
        checkNativeDefaults();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto& protoDefaults = NKikimrConfig::TTableServiceConfig::TWriteActorSettings::default_instance();
        const ui64 maxWriteAttempts = protoDefaults.GetMaxWriteAttempts() + 1;
        auto update = [&](std::optional<ui64> limit, bool enabled) {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            auto* config = request->Record.MutableConfig()->MutableTableServiceConfig();
            if (limit) {
                auto* writeSettings = config->MutableWriteActorSettings();
                writeSettings->SetEnableDataShardWritePayloadLimit(enabled);
                writeSettings->SetDataShardMaxWritePayloadBytes(*limit);
                writeSettings->SetMaxWriteAttempts(maxWriteAttempts);
            }
            runtime.Send(MakeKqpNodeServiceID(runtime.GetNodeId()), edge, request.Release());
            UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(10)));
            if (!limit) {
                checkNativeDefaults();
                return;
            }
            const auto current = GetWriteActorSettings();
            UNIT_ASSERT_VALUES_EQUAL(current.EnableDataShardWritePayloadLimit, enabled);
            UNIT_ASSERT_VALUES_EQUAL(current.DataShardMaxWritePayloadBytes, *limit);
            UNIT_ASSERT_VALUES_EQUAL(current.MaxWriteAttempts, maxWriteAttempts);
            UNIT_ASSERT_VALUES_EQUAL(current.StartRetryDelay.MilliSeconds(), protoDefaults.GetStartRetryDelayMs());
        };
        update(64_MB - 1, true);
        update(0, true);
        update(1, true);
        update(64_MB + 1, true);
        update(64_MB + 1, false);
        update(64_MB, true);
        update(std::nullopt, false);
    }

    Y_UNIT_TEST(ReadCommittedFlushSplitsBufferedInsertSelect) {
        const auto previous = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previous); };

        // Two 4 MiB values plus their keys exceed the 8 MiB batching target, so each row is one operation.
        constexpr ui64 valueBytes = 4_MB;
        const ui64 operationBytes = GetCellMatrixHeaderSize() + 2 * GetCellHeaderSize() + sizeof(ui64) + valueBytes;
        const ui64 payloadLimit = 2 * operationBytes;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableReadCommittedIsolation(true);
        config->SetEnableStreamWrite(false);
        auto* writeSettings = config->MutableWriteActorSettings();
        writeSettings->SetEnableDataShardWritePayloadLimit(true);
        writeSettings->SetDataShardMaxWritePayloadBytes(payloadLimit);
        writeSettings->SetInFlightMemoryLimitPerActorBytes(10 * payloadLimit);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto execute = [&](const TString& query, const TTxControl& control, const TParams& params = TParamsBuilder().Build()) {
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(query, control, params).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        execute("CREATE TABLE Src (Key Uint64 NOT NULL, Val String NOT NULL, PRIMARY KEY (Key))", TTxControl::NoTx());
        execute("CREATE TABLE Dst (Key Uint64 NOT NULL, Val String NOT NULL, PRIMARY KEY (Key))", TTxControl::NoTx());
        const auto params = TParamsBuilder().AddParam("$prefix").String(TString(valueBytes - 1, 'x')).Build().Build();
        execute(R"(
            DECLARE $prefix AS String;
            UPSERT INTO Src (Key, Val) VALUES
                (1u, $prefix || "1"), (2u, $prefix || "2"), (3u, $prefix || "3"),
                (4u, $prefix || "4"), (5u, $prefix || "5"), (6u, $prefix || "6");
        )", TTxControl::BeginTx().CommitTx(), params);

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto shards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/Dst");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        std::optional<NYdb::NQuery::TTransaction> tx;
        {
            TVector<TStringBuf> events;
            TActorId buffer;
            auto flushes = runtime.AddObserver<TEvKqpBuffer::TEvFlush>([&](auto& ev) {
                buffer = ev->GetRecipientRewrite();
                events.emplace_back("Flush");
            });
            auto flushResults = runtime.AddObserver<TEvKqpBuffer::TEvResult>([&](auto& ev) {
                if (ev->Sender == buffer) {
                    events.emplace_back("FlushResult");
                }
            });

            using TWrite = NEvents::TDataEvents::TEvWrite;
            using TWriteResult = NEvents::TDataEvents::TEvWriteResult;
            TActorId writer;
            auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                const auto& forward = *ev->Get();
                if (forward.TabletId != shards.front() || forward.Ev->Type() != TWrite::EventType) {
                    return;
                }
                const auto& write = static_cast<const TWrite&>(*forward.Ev);
                if (!write.Record.OperationsSize()) {
                    return;
                }
                UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), 2);
                for (const auto& operation : write.Record.GetOperations()) {
                    UNIT_ASSERT_VALUES_EQUAL(write.GetPayload(operation.GetPayloadIndex()).GetSize(), operationBytes);
                }
                writer = ev->Sender;
                events.emplace_back("Write");
            });
            auto replies = runtime.AddObserver<TWriteResult>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == writer && ev->Get()->Record.GetOrigin() == shards.front()) {
                    UNIT_ASSERT(ev->Get()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
                    events.emplace_back("Ack");
                }
            });

            auto inserted = execute("INSERT INTO Dst (Key, Val) SELECT Key, Val FROM Src",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
            const TVector<TStringBuf> expected{"Flush", "Write", "Ack", "Write", "Ack", "Write", "Ack", "FlushResult"};
            UNIT_ASSERT_VALUES_EQUAL(events, expected);
            tx = inserted.GetTransaction();
        }
        UNIT_ASSERT(tx);
        auto commit = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        auto read = execute(R"(
            DECLARE $prefix AS String;
            SELECT Key, COALESCE(Val = ($prefix || CAST(Key AS String)), false) AS ValueMatches
            FROM Dst ORDER BY Key;
        )", TTxControl::BeginTx().CommitTx(), params);
        CompareYson("[[1u;%true];[2u;%true];[3u;%true];[4u;%true];[5u;%true];[6u;%true]]",
            FormatResultSetYson(read.GetResultSet(0)));
    }

    enum class EAfterPendingWrite { Read, ImmediateCommit, DistributedCommit };

    void CheckPendingShardWrite(bool newRbo, EAfterPendingWrite next) {
        // The runner updates process-wide writer settings. Restore them after its shutdown.
        const auto previousWriteSettings = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER {
            SetWriteActorSettings(previousWriteSettings);
        };

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false)
            .SetEnableForceImmediateEffectsExecution(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableStreamWrite(true);
        config->SetEnableIndexStreamWrite(true);
        config->SetEnableNewRBO(newRbo);
        DisableRowTableDmlFallbacks(*config);
        config->MutableWriteActorSettings()->SetInFlightMemoryLimitPerActorBytes(2 * sizeof(TCell));
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key))
                    WITH (PARTITION_AT_KEYS = (10));
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto shards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/Items");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        const auto firstShard = shards.front();

        TActorId buffer;
        TActorId flushExecuter;
        size_t reports = 0;
        auto flushes = runtime.AddObserver<TEvKqpBuffer::TEvFlush>([&](auto& ev) {
            if (!buffer) {
                buffer = ev->GetRecipientRewrite();
                flushExecuter = ev->Sender;
            }
        });
        auto results = runtime.AddObserver<TEvKqpBuffer::TEvResult>([&](auto& ev) {
            reports += ev->Sender == buffer && ev->GetRecipientRewrite() == flushExecuter;
        });
        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TWriteResult = NEvents::TDataEvents::TEvWriteResult;
        TActorId writer;
        TVector<ui64> writeCookies;
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& forward = *ev->Get();
            if (forward.Ev->Type() == TWrite::EventType && forward.TabletId == firstShard) {
                writer = ev->Sender;
                writeCookies.push_back(ev->Cookie);
            }
        });
        TBlockEvents<TWriteResult> acks(runtime, [&](const TWriteResult::TPtr& ev) {
            return ev->Get()->Record.GetOrigin() == firstShard && ev->GetRecipientRewrite() == writer
                && ev->Get()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;
        });

        // Two inline cells fill the buffer. RETURNING lets the statement finish
        // in SerializableRW while the first shard's ordinary write ACK is held.
        auto first = kikimr.RunCall([&] {
            return session.ExecuteQuery(next == EAfterPendingWrite::ImmediateCommit
                    ? "UPSERT INTO Items (Key) VALUES (1u), (2u) RETURNING Key"
                    : "UPSERT INTO Items (Key) VALUES (1u), (11u) RETURNING Key",
                TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        });
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        auto tx = first.GetTransaction();
        UNIT_ASSERT(tx);
        runtime.WaitFor("first shard write acknowledgement", [&] { return acks.size() == 1; }, TDuration::Seconds(30));
        if (next != EAfterPendingWrite::Read) {
            const auto& held = acks.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(held.TxLocksSize(), 1);
            const auto lockId = held.GetTxLocks(0).GetLockId();
            size_t commitWrites = 0;
            auto commitWritesObserver = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                const auto& forward = *ev->Get();
                if (ev->Sender != writer || forward.Ev->Type() != TWrite::EventType) {
                    return;
                }
                const auto& record = static_cast<const TWrite&>(*forward.Ev).Record;
                if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit) {
                    ++commitWrites;
                    if (forward.TabletId == firstShard) {
                        UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().LocksSize(), 1);
                        UNIT_ASSERT_VALUES_EQUAL(record.GetLocks().GetLocks(0).GetLockId(), lockId);
                        UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                            next == EAfterPendingWrite::ImmediateCommit);
                    }
                }
            });
            size_t commitRequests = 0;
            auto commits = runtime.AddObserver<TEvKqpBuffer::TEvCommit>([&](auto&) { ++commitRequests; });
            auto pending = kikimr.RunInThreadPool([&] { return tx->Commit().ExtractValueSync(); });
            runtime.WaitFor("commit with an outstanding write", [&] { return commitRequests || pending.IsReady(); },
                TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(commitRequests, 1);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(!pending.IsReady());
            UNIT_ASSERT_VALUES_EQUAL(commitWrites, 0);
            acks.Stop().Unblock();
            auto result = runtime.WaitFuture(pending);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(commitWrites, (next == EAfterPendingWrite::ImmediateCommit ? 1u : 2u));
            auto read = kikimr.RunCall([&] {
                return session.ExecuteQuery("SELECT Key FROM Items ORDER BY Key",
                    TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            CompareYson(next == EAfterPendingWrite::ImmediateCommit ? "[[1u];[2u]]" : "[[1u];[11u]]",
                FormatResultSetYson(read.GetResultSet(0)));
            return;
        }

        // Only the second shard has released its space, so another row can
        // queue behind the held ACK before the read requests a flush.
        auto second = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (2u) RETURNING Key",
                TTxControl::Tx(*tx)).ExtractValueSync();
        });
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        UNIT_ASSERT(!buffer);
        UNIT_ASSERT_VALUES_EQUAL(writeCookies.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(acks.size(), 1);

        // Reading our writes requests a flush while the next message is still queued.
        auto read = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery("SELECT Key FROM Items ORDER BY Key", TTxControl::Tx(*tx)).ExtractValueSync();
        });
        runtime.WaitFor("read-your-writes flush", [&] { return buffer || read.IsReady(); }, TDuration::Seconds(30));
        UNIT_ASSERT_C(!read.IsReady(), "Read finished before flush with status " << read.GetValue().GetStatus()
            << ". " << read.GetValue().GetIssues().ToString());
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        acks.Unblock(1);
        runtime.WaitFor("next write acknowledgement from the same shard", [&] {
            return writeCookies.size() == 2 && acks.size() == 1;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_UNEQUAL(writeCookies[0], writeCookies[1]);
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);

        acks.Stop().Unblock();
        auto result = runtime.WaitFuture(read);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(R"([[1u];[2u];[11u]])", FormatResultSetYson(result.GetResultSet(0)));
        UNIT_ASSERT_VALUES_EQUAL(reports, 1);
        auto commit = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(FlushSendsNextWriteToSameShard, NewRbo) {
        CheckPendingShardWrite(NewRbo, EAfterPendingWrite::Read);
    }

    Y_UNIT_TEST_TWIN(CommitWaitsForOutstandingWrite, Distributed) {
        CheckPendingShardWrite(true, Distributed ? EAfterPendingWrite::DistributedCommit : EAfterPendingWrite::ImmediateCommit);
    }

    Y_UNIT_TEST_TWIN(DistributedPrepareRetriesOverloadedShard, NewRbo) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(NewRbo);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnDML(false);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key))
                    WITH (PARTITION_AT_KEYS = (10));
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto shards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/Items");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        const auto firstShard = shards.front();
        const auto overloadedShard = shards.back();
        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TWriteResult = NEvents::TDataEvents::TEvWriteResult;
        THashMap<ui64, size_t> prepareSends;
        TActorId writer;
        ui64 overloadSeqNo = 0;
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& forward = *ev->Get();
            if (forward.Ev->Type() != TWrite::EventType) {
                return;
            }
            const auto& record = static_cast<const TWrite&>(*forward.Ev).Record;
            if (record.GetTxMode() != NKikimrDataEvents::TEvWrite::MODE_PREPARE
                    && record.GetTxMode() != NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE) {
                return;
            }
            const auto shardId = forward.TabletId;
            const auto attempt = ++prepareSends[shardId];
            if (shardId != overloadedShard || attempt != 1) {
                return;
            }

            // Reject before the shard sees the first request, acknowledging its overload subscription.
            writer = ev->Sender;
            overloadSeqNo = record.GetOverloadSubscribe();
            UNIT_ASSERT(overloadSeqNo);
            auto rejected = TWriteResult::BuildError(shardId, record.GetTxId(),
                NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED, "Test overload");
            rejected->Record.SetOverloadSubscribed(overloadSeqNo);
            runtime.Send(new IEventHandle(writer, ev->GetRecipientRewrite(), rejected.release(), 0, ev->Cookie), 0, true);
            ev.Reset();
        });

        const auto isFirstPrepared = [&](const TWriteResult::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetOrigin() == firstShard
                && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED;
        };
        // Hold the first reply so it cannot trigger the initial send to the second shard.
        TBlockEvents<TWriteResult> firstPrepared(runtime, isFirstPrepared);
        bool overloadDelivered = false;
        auto overloadReplies = runtime.AddObserver<TWriteResult>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            overloadDelivered |= record.GetOrigin() == overloadedShard && ev->GetRecipientRewrite() == writer
                && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED;
        });
        auto query = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (1u), (11u)",
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        });
        runtime.WaitFor("both initial prepares sent before the first reply is delivered", [&] {
            return !firstPrepared.empty() && overloadDelivered;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(firstPrepared.size(), 1);
        bool firstPreparedDelivered = false;
        auto preparedReplies = runtime.AddObserver<TWriteResult>([&](auto& ev) {
            firstPreparedDelivered |= isFirstPrepared(ev);
        });
        firstPrepared.Stop().Unblock();
        runtime.WaitFor("first PREPARED delivered", [&] { return firstPreparedDelivered; }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(!query.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(prepareSends.at(firstShard), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepareSends.at(overloadedShard), 1);

        runtime.Send(new IEventHandle(writer, {},
            new TEvDataShard::TEvOverloadReady(overloadedShard, overloadSeqNo)), 0, true);
        auto result = runtime.WaitFuture(query, TDuration::Seconds(30));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(prepareSends.at(firstShard), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepareSends.at(overloadedShard), 2);
    }

    struct TReturningAfterBlindUpsertFixture {
        static TKikimrSettings MakeSettings(bool enableIndexStreamWrite) {
            TKikimrSettings settings;
            settings.SetWithSampleTables(false).SetEnableForceImmediateEffectsExecution(false);
            auto* config = settings.AppConfig.MutableTableServiceConfig();
            config->SetEnableStreamWrite(false);
            config->SetEnableIndexStreamWrite(enableIndexStreamWrite);
            return settings;
        }

        explicit TReturningAfterBlindUpsertFixture(bool enableIndexStreamWrite)
            : Kikimr(MakeSettings(enableIndexStreamWrite))
            , Session(Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession())
        {
            AssertSuccessResult(Session.ExecuteQuery(
                "CREATE TABLE T (k Int32 NOT NULL, v Int32 NOT NULL, PRIMARY KEY (k))",
                TTxControl::NoTx()).ExtractValueSync());
        }

        void CheckCommittedRows(const TString& expected) {
            auto read = Session.ExecuteQuery("SELECT k, v FROM T ORDER BY k",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            AssertSuccessResult(read);
            CompareYson(expected, FormatResultSetYson(read.GetResultSet(0)));
        }

        TKikimrRunner Kikimr;
        TSession Session;
    };

    Y_UNIT_TEST_TWIN(BlindUpsertThenInsertReturningSameKey, EnableIndexStreamWrite) {
        TReturningAfterBlindUpsertFixture fixture(EnableIndexStreamWrite);
        auto result = fixture.Session.ExecuteQuery(R"(
            UPSERT INTO T (k, v) VALUES (1, 10);
            INSERT INTO T (k, v) VALUES (1, 20) RETURNING k;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION),
            result.GetIssues().ToString());
        fixture.CheckCommittedRows("[]");
    }

    static void CheckReturningAfterBlindUpsert(bool enableIndexStreamWrite, const TString& returningQuery) {
        TReturningAfterBlindUpsertFixture fixture(enableIndexStreamWrite);
        auto first = fixture.Session.ExecuteQuery("UPSERT INTO T (k, v) VALUES (1, 10)",
            TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        AssertSuccessResult(first);
        auto tx = first.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        // A separate request can return v from its input while the first write is still deferred.
        auto second = fixture.Session.ExecuteQuery(returningQuery, TTxControl::Tx(*tx)).ExtractValueSync();
        AssertSuccessResult(second);
        UNIT_ASSERT_VALUES_EQUAL(second.GetResultSets().size(), 1u);
        CompareYson("[[20]]", FormatResultSetYson(second.GetResultSet(0)));

        AssertSuccessResult(tx->Commit().ExtractValueSync());
        fixture.CheckCommittedRows("[[1;20]]");
    }

    Y_UNIT_TEST_TWIN(BlindUpsertThenUpsertReturningAcrossRequests, EnableIndexStreamWrite) {
        CheckReturningAfterBlindUpsert(EnableIndexStreamWrite, "UPSERT INTO T (k, v) VALUES (1, 20) RETURNING v");
    }

    static void CheckUpsertPreservesDefaultFromPreviousStatement(TStringBuf columnDefinition, bool enableIndexStreamWrite, bool withReturning) {
        auto settings = TReturningAfterBlindUpsertFixture::MakeSettings(enableIndexStreamWrite);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCompileTimeDefaults(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteQuery(
            TStringBuilder() << "CREATE TABLE T (k Int32 NOT NULL, d " << columnDefinition << ", p Int32 NOT NULL, PRIMARY KEY (k))",
            TTxControl::NoTx()).ExtractValueSync());

        const TString query = TStringBuilder()
            << "UPSERT INTO T (k, d, p) VALUES (7, 77, 10);"
            << "UPSERT INTO T (k, p) VALUES (7, 20)" << (withReturning ? " RETURNING p;" : ";");
        auto write = session.ExecuteQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        AssertSuccessResult(write);
        if (withReturning) {
            UNIT_ASSERT_VALUES_EQUAL(write.GetResultSets().size(), 1u);
            CompareYson("[[20]]", FormatResultSetYson(write.GetResultSet(0)));
        }

        // RETURNING p cannot reveal a stale lookup of d. Check the row in a new transaction.
        auto read = session.ExecuteQuery("SELECT k, d, p FROM T", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(read);
        CompareYson("[[7;77;20]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_QUAD(UpsertPreservesSerialFromPreviousStatement, EnableIndexStreamWrite, WithReturning) {
        CheckUpsertPreservesDefaultFromPreviousStatement("Serial", EnableIndexStreamWrite, WithReturning);
    }

    Y_UNIT_TEST(LegacyUpsertPreservesLiteralDefaultFromPreviousStatement) {
        CheckUpsertPreservesDefaultFromPreviousStatement("Int32 NOT NULL DEFAULT 42",
            /* enableIndexStreamWrite */ false, /* withReturning */ false);
    }

    Y_UNIT_TEST_TWIN(BlindUpsertThenReplaceReturningAcrossRequests, EnableIndexStreamWrite) {
        CheckReturningAfterBlindUpsert(EnableIndexStreamWrite, "REPLACE INTO T (k, v) VALUES (1, 20) RETURNING v");
    }

    Y_UNIT_TEST_TWIN(BlindUpsertThenWriteTwoTablesReturningFromSecond, EnableIndexStreamWrite) {
        auto settings = TReturningAfterBlindUpsertFixture::MakeSettings(EnableIndexStreamWrite);
        settings.SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE A (k Int32 NOT NULL, v Int32 NOT NULL, PRIMARY KEY (k));
                CREATE TABLE B (k Int32 NOT NULL, v Int32 NOT NULL, PRIMARY KEY (k));
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        AssertSuccessResult(create);

        auto first = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO A (k, v) VALUES (1, 10)",
                TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        });
        AssertSuccessResult(first);
        auto tx = first.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        size_t flushCount = 0;
        auto flushObserver = kikimr.GetTestServer().GetRuntime()->AddObserver<TEvKqpBuffer::TEvFlush>(
            [&](auto&) { ++flushCount; });
        auto second = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                UPSERT INTO A (k, v) VALUES (1, 20);
                REPLACE INTO B (k, v) VALUES (7, 70) RETURNING v;
            )", TTxControl::Tx(*tx)).ExtractValueSync();
        });
        AssertSuccessResult(second);
        UNIT_ASSERT_VALUES_EQUAL(second.GetResultSets().size(), 1u);
        CompareYson("[[70]]", FormatResultSetYson(second.GetResultSet(0)));
        UNIT_ASSERT_VALUES_EQUAL(flushCount, 0u);

        AssertSuccessResult(kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); }));
        auto read = kikimr.RunCall([&] {
            return session.ExecuteQuery("SELECT k, v FROM A",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        AssertSuccessResult(read);
        CompareYson("[[1;20]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(BlindUpsertThenDeleteOnReturningKey, EnableIndexStreamWrite) {
        TReturningAfterBlindUpsertFixture fixture(EnableIndexStreamWrite);
        auto result = fixture.Session.ExecuteQuery(R"(
            UPSERT INTO T (k, v) VALUES (1, 10);
            DELETE FROM T ON (k) VALUES (1) RETURNING k;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        AssertSuccessResult(result);
        CompareYson("[[1]]", FormatResultSetYson(result.GetResultSet(0)));
        fixture.CheckCommittedRows("[]");
    }

    class TDeferredEffects : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test`
                SELECT Group, "Sergey" AS Name
                FROM `/Root/Test`;
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx = result.GetTransaction();

            result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Group = 1 ORDER BY Name;
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([
                [[3500u];["None"];1u;"Anna"];
                [[300u];["None"];1u;"Paul"]
            ])", FormatResultSetYson(result.GetResultSet(0)));

            auto commitResult = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Group = 1 ORDER BY Name;
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([
                [[3500u];["None"];1u;"Anna"];
                [[300u];["None"];1u;"Paul"];
                [#;#;1u;"Sergey"]
            ])", FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(DeferredEffects) {
        TDeferredEffects tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapDeferredEffects) {
        TDeferredEffects tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TExplicitTcl : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto tx = session.BeginTransaction(TTxSettings::SerializableRW())
                .ExtractValueSync()
                .GetTransaction();
            UNIT_ASSERT(tx.IsActive());

            auto result = session.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES (10u, "New");
            )"), TTxControl::Tx(tx)).ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());

            result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV` WHERE Value = "New";
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(R"([])", FormatResultSetYson(result.GetResultSet(0)));

            auto commitResult = tx.Commit().ExtractValueSync();
            UNIT_ASSERT_C(commitResult.IsSuccess(), commitResult.GetIssues().ToString());

            result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV` WHERE Value = "New";
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            CompareYson(R"([[10u;["New"]]])", FormatResultSetYson(result.GetResultSet(0)));

            commitResult = tx.Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::NOT_FOUND, commitResult.GetIssues().ToString());
            UNIT_ASSERT_C(HasIssue(commitResult.GetIssues(), NYql::TIssuesIds::KIKIMR_TRANSACTION_NOT_FOUND), commitResult.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(ExplicitTcl) {
        TExplicitTcl tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapExplicitTcl) {
        TExplicitTcl tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TLocksAbortOnCommit : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            {
                auto result = session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (1, "One");
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (2, "Two");
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (3, "Three");
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (4, "Four");
                )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }


            auto result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV`;
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx = result.GetTransaction();

            result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/KV` SET Value = "second" WHERE Key = 3;
            )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/KV` SET Value = "third" WHERE Key = 4;
            )"), TTxControl::Tx(*tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            auto commitResult = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::ABORTED, commitResult.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(LocksAbortOnCommit) {
        TLocksAbortOnCommit tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapLocksAbortOnCommit) {
        TLocksAbortOnCommit tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TInvalidateOnError : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto tx = session.BeginTransaction(TTxSettings::SerializableRW())
                .ExtractValueSync()
                .GetTransaction();
            UNIT_ASSERT(tx.IsActive());

            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "New");
            )"), TTxControl::Tx(tx)).ExtractValueSync();
            result.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());

            result = session.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "New");
            )"), TTxControl::Tx(tx)).ExtractValueSync();
            result.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(InvalidateOnError) {
        TInvalidateOnError tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapInvalidateOnError) {
        TInvalidateOnError tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TInteractive : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto tx = session.BeginTransaction(TTxSettings::SerializableRW())
                .ExtractValueSync()
                .GetTransaction();
            UNIT_ASSERT(tx.IsActive());

            auto result = session.ExecuteQuery(R"(
                SELECT * FROM `/Root/KV`
            )", TTxControl::Tx(tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session.ExecuteQuery(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "New");
            )", TTxControl::Tx(tx).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session.ExecuteQuery(R"(
                SELECT * FROM `/Root/KV` WHERE Key < 3 ORDER BY Key
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([
                [1u;["New"]];
                [2u;["Two"]]
                ])", FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(Interactive) {
        TInteractive tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapInteractive) {
        TInteractive tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TSnapshotRO : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            // Read Immediate
            auto result = session.ExecuteQuery(Q1_(R"(
                SELECT * FROM KV WHERE Key = 2;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[2u;["Two"]]])", FormatResultSetYson(result.GetResultSet(0)));

            // Read Distributed
            result = session.ExecuteQuery(Q1_(R"(
                SELECT COUNT(*) FROM KV WHERE Value = "One";
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[1u]])", FormatResultSetYson(result.GetResultSet(0)));

            // Write
            result = session.ExecuteQuery(Q1_(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES
                    (100, "100500"),
                    (100500, "100");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            result.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_OPERATION));
        }
    };

    Y_UNIT_TEST(SnapshotRO) {
        TSnapshotRO tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapSnapshotRO) {
        TSnapshotRO tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TSnapshotROInteractive1 : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto readQuery = Q1_(R"(
                SELECT * FROM KV WHERE Key = 1u;
            )");

            auto readResult = R"([
                [1u;["One"]]
            ])";

            auto result = session.ExecuteQuery(readQuery,
                TTxControl::BeginTx(TTxSettings::SnapshotRO())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(readResult, FormatResultSetYson(result.GetResultSet(0)));

            auto tx = result.GetTransaction();
            UNIT_ASSERT(tx);
            UNIT_ASSERT(tx->IsActive());

            result = session.ExecuteQuery(Q1_(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES
                    (1u, "value");
            )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session.ExecuteQuery(readQuery,
                TTxControl::Tx(*tx).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(readResult, FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(SnapshotROInteractive1) {
        TSnapshotROInteractive1 tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapSnapshotROInteractive1) {
        TSnapshotROInteractive1 tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TSnapshotROInteractive2 : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session = client.GetSession().GetValueSync().GetSession();
            auto readQuery = Q1_(R"(
                SELECT COUNT(*) FROM KV WHERE Value = "One";
            )");

            auto readResult = R"([
                [1u]
            ])";

            auto tx = session.BeginTransaction(TTxSettings::SnapshotRO())
                .ExtractValueSync()
                .GetTransaction();
            UNIT_ASSERT(tx.IsActive());

            auto result = session.ExecuteQuery(readQuery,
                TTxControl::Tx(tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(readResult, FormatResultSetYson(result.GetResultSet(0)));

            result = session.ExecuteQuery(Q1_(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES
                    (100500u, "One");
            )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session.ExecuteQuery(readQuery,
                TTxControl::Tx(tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(readResult, FormatResultSetYson(result.GetResultSet(0)));

            auto commitResult = tx.Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(SnapshotROInteractive2) {
        TSnapshotROInteractive2 tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(OlapSnapshotROInteractive2) {
        TSnapshotROInteractive2 tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TIsolationSetting : public TTableDataModificationTester {
    public:
        TIsolationSetting(std::string isolation, bool usePragma)
            : Isolation(isolation)
            , UsePragma(usePragma) {}

    private:
        std::string Isolation;
        bool UsePragma;

    protected:
        void Setup(TKikimrSettings& settings) override {
            if (!UsePragma) {
                settings.AppConfig.MutableTableServiceConfig()->SetDefaultTxMode([&]() {
                    if (Isolation == "SerializableRW") {
                        return NKikimrConfig::TTableServiceConfig::SerializableRW;
                    } else if (Isolation == "SnapshotRW") {
                        return NKikimrConfig::TTableServiceConfig::SnapshotRW;
                    } else if (Isolation == "SnapshotRO") {
                        return NKikimrConfig::TTableServiceConfig::SnapshotRO;
                    } else if (Isolation == "StaleRO") {
                        return NKikimrConfig::TTableServiceConfig::StaleRO;
                    } else {
                        ythrow yexception() << "unknonw isolation: " << Isolation;
                    }
                }());
            }
        }

        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            {
                std::vector<std::unique_ptr<IEventHandle>> writes;
                size_t evWriteCounter = 0;

                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);
                        if (evWrite->Record.OperationsSize() == 1 ) {
                            ++evWriteCounter;
                            if (Isolation == "SnapshotRW" || GetIsOlap()) {
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() != 0);
                            } else {
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() == 0);
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() == 0);
                            }
                        }
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                auto future = Kikimr->RunInThreadPool([&]{
                    return session1.ExecuteQuery(std::format(R"(
                        {}

                        SELECT * FROM `/Root/KV` WHERE Key = 1;

                        UPSERT INTO `/Root/KV2` (Key, Value)
                        VALUES (1, "1");
                    )", UsePragma
                        ? std::format(R"(PRAGMA ydb.DefaultTxMode="{}";)", Isolation)
                        : std::string{}),
                    TTxControl::NoTx()).ExtractValueSync();
                });

                auto result = runtime.WaitFuture(future);
                if (Isolation == "SerializableRW" || Isolation == "SnapshotRW") {
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        EStatus::SUCCESS,
                        result.GetIssues().ToString());

                    UNIT_ASSERT(evWriteCounter == 1);
                } else if (Isolation == "SnapshotRO" || (!GetIsOlap() && Isolation == "StaleRO")) {
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        EStatus::GENERIC_ERROR,
                        result.GetIssues().ToString());
                    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "can't be performed in read only transaction");
                } else if (GetIsOlap() && Isolation == "StaleRO") {
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        EStatus::PRECONDITION_FAILED,
                        result.GetIssues().ToString());
                    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Read from column-oriented tables is not supported in Online Read-Only or Stale Read-Only transaction modes");
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        EStatus::GENERIC_ERROR,
                        result.GetIssues().ToString());
                    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown DefaultTxMode");
                }
            }
        }
    };

    Y_UNIT_TEST_QUAD(TIsolationSettingTest, IsOlap, UsePragma) {
        for (const std::string isolation : {"SerializableRW", "SnapshotRW", "SnapshotRO", "StaleRO", "OnlineRO"}) {
            if (isolation == "OnlineRO" && !UsePragma) {
                continue;
            }

            TIsolationSetting tester(isolation, UsePragma);
            tester.SetIsOlap(IsOlap);
            tester.SetFillTables(false);
            tester.SetUseRealThreads(false);
            tester.Execute();
        }
    }

    class TDisableOnlineRO : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetDisableOnlineRO(true);
        }

        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session = client.GetSession().GetValueSync().GetSession();

            {
                auto result = session.ExecuteQuery(Q_(R"(
                    SELECT * FROM `/Root/KV` ;
                )"), TTxControl::BeginTx(TTxSettings::OnlineRO()).CommitTx()).ExtractValueSync();
                result.GetIssues().PrintTo(Cerr);
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            {
                auto result = session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "New");
                )"), TTxControl::BeginTx(TTxSettings::OnlineRO()).CommitTx()).ExtractValueSync();
                result.GetIssues().PrintTo(Cerr);
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Operation 'Upsert' can't be performed in read only transaction");
            }
        }
    };

    Y_UNIT_TEST(DisableOnlineRO) {
        TDisableOnlineRO tester;
        tester.SetIsOlap(false);
        tester.SetFillTables(true);
        tester.Execute();
    }

    // Reads between upserts force a chain of uncommitted writes; results must be identical
    // whether or not KQP attaches WriteSeqNum.
    class TUncommittedWriteSeqNum : public TTableDataModificationTester {
    protected:
        YDB_ACCESSOR(bool, Enabled, true);
        YDB_ACCESSOR(TString, Table, "/Root/KV");

        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(Enabled);
        }

        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session = client.GetSession().GetValueSync().GetSession();

            auto tx = session.BeginTransaction(TTxSettings::SerializableRW())
                .ExtractValueSync()
                .GetTransaction();

            {
                auto result = session.ExecuteQuery(Sprintf(R"(
                    UPSERT INTO `%s` (Key, Value) VALUES (10u, "Ten"), (4000000010u, "BigTen");
                )", Table.c_str()), TTxControl::Tx(tx)).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // Forces the first flush; must observe the transaction's own writes
            {
                auto result = session.ExecuteQuery(Sprintf(R"(
                    SELECT Key, Value FROM `%s` WHERE Key IN (10u, 4000000010u) ORDER BY Key;
                )", Table.c_str()), TTxControl::Tx(tx)).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]];[4000000010u;["BigTen"]]])",
                    FormatResultSetYson(result.GetResultSet(0)));
            }

            {
                auto result = session.ExecuteQuery(Sprintf(R"(
                    UPSERT INTO `%s` (Key, Value) VALUES (11u, "Eleven");
                )", Table.c_str()), TTxControl::Tx(tx)).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // The second flush is chained onto the first
            {
                auto result = session.ExecuteQuery(Sprintf(R"(
                    SELECT Key, Value FROM `%s` WHERE Key IN (10u, 11u) ORDER BY Key;
                )", Table.c_str()), TTxControl::Tx(tx)).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]];[11u;["Eleven"]]])",
                    FormatResultSetYson(result.GetResultSet(0)));
            }

            auto commitResult = tx.Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            {
                auto result = session.ExecuteQuery(Sprintf(R"(
                    SELECT Key, Value FROM `%s` WHERE Key IN (10u, 11u, 4000000010u) ORDER BY Key;
                )", Table.c_str()), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]];[11u;["Eleven"]];[4000000010u;["BigTen"]]])",
                    FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    // Keys 10 and 4000000010 land on different shards, so the commit goes through ValidateLocks.
    Y_UNIT_TEST_TWIN(UncommittedWriteSeqNum, Enabled) {
        TUncommittedWriteSeqNum tester;
        tester.SetEnabled(Enabled);
        tester.SetIsOlap(false);
        tester.Execute();
    }

    // KQP must skip ColumnShard, which does not implement WriteSeqNum
    Y_UNIT_TEST(UncommittedWriteSeqNumOlap) {
        TUncommittedWriteSeqNum tester;
        tester.SetEnabled(true);
        tester.SetIsOlap(true);
        tester.Execute();
    }

    // A resent uncommitted write may be answered twice with the same completed
    // result. The test checks that KQP tolerates this: the write actor drops the
    // second reply as already acknowledged (dedup by message cookie).
    class TUncommittedWriteSeqNumAnsweredTwice : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] {
                return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::SerializableRW())
                    .ExtractValueSync().GetTransaction(); });

            size_t answeredTwice = 0;
            auto answerTwice = [&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    const auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                        && record.GetTxLocks().size() == 1
                        && record.GetTxLocks(0).WriteSeqNumsSize() == 1)
                    {
                        auto again = std::make_unique<NEvents::TDataEvents::TEvWriteResult>();
                        again->Record = record;
                        runtime.Send(new IEventHandle(ev->GetRecipientRewrite(), ev->Sender,
                            again.release(), 0, ev->Cookie));
                        ++answeredTwice;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
            auto saveObserver = runtime.SetObserverFunc(answerTwice);

            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (10u, "Ten");
                )", TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // Forces the flush, whose result is then delivered a second time
            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(R"(
                    SELECT Key, Value FROM `/Root/KV` WHERE Key = 10u;
                )", TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]]])", FormatResultSetYson(result.GetResultSet(0)));
            }

            runtime.SetObserverFunc(saveObserver);
            UNIT_ASSERT_C(answeredTwice > 0, answeredTwice);

            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(R"(
                    SELECT Key, Value FROM `/Root/KV` WHERE Key = 10u;
                )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumAnsweredTwice) {
        TUncommittedWriteSeqNumAnsweredTwice tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A shard echo whose WriteSeqNum for a known writer regresses below what KQP already
    // recorded means the shard's uncommitted write chain collapsed underneath us. KQP must
    // treat that as a broken lock (abort), not crash or silently ignore it.
    class TUncommittedWriteSeqNumRegression : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync().GetTransaction(); });

            // First flush establishes KQP's stored write seq num for the shard's lock.
            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (10u, "Ten");
                    SELECT Key, Value FROM `/Root/KV` WHERE Key = 10u;
                )", TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // Regress the write seq num of the next completed write result: the key is on the
            // same shard/lock as the first flush, so KQP already stored seq 1 and will see the
            // injected 0 as a regression below it.
            bool regressed = false;
            auto regressSeqNum = [&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                        && record.GetTxLocks().size() == 1
                        && record.GetTxLocks(0).WriteSeqNumsSize() == 1)
                    {
                        auto* lock = record.MutableTxLocks(0);
                        lock->MutableWriteSeqNums(0)->SetWriteSeqNum(0);
                        regressed = true;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
            auto saveObserver = runtime.SetObserverFunc(regressSeqNum);

            // The second flush to the same shard must abort with locks invalidated.
            auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(R"(
                UPSERT INTO `/Root/KV` (Key, Value) VALUES (11u, "Eleven");
                SELECT Key, Value FROM `/Root/KV` WHERE Key IN (10u, 11u);
            )", TTxControl::Tx(tx)).ExtractValueSync(); });

            runtime.SetObserverFunc(saveObserver);
            UNIT_ASSERT_C(regressed, "expected a completed write result carrying a WriteSeqNum");
            UNIT_ASSERT_C(result.GetStatus() == EStatus::ABORTED
                    || result.GetStatus() == EStatus::GENERIC_ERROR,
                TStringBuilder() << result.GetStatus() << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED),
                result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumRegression) {
        TUncommittedWriteSeqNumRegression tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A shard reboot (stand-in for a move) while uncommitted writes are in flight
    // must not break the transaction: the new generation restores the writer
    // chain from the locks table and KQP resumes the chain from the restored
    // seq num. The commit must apply every row exactly once.
    class TUncommittedWriteSeqNumRebootBetweenFlushes : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
            // Shorten the paced retries so the delivery problem after the reboot is
            // handled in a bounded, fast way instead of a full default backoff.
            auto& writeActorSettings = *settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
            writeActorSettings.SetStartRetryDelayMs(100);
            writeActorSettings.SetMaxRetryDelayMs(1000);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/KV");
            UNIT_ASSERT_C(!shards.empty(), "expected /Root/KV to have shards");
            // Key 10 is in the first uniform partition; 4000000010 is in a far one.
            const ui64 rebootedShard = shards[0];

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync().GetTransaction(); });

            // Drop the completed write result of the shard we are about to reboot,
            // so that shard's batch stays in flight when the tablet dies.
            bool dropped = false;
            auto observer = [&](TAutoPtr<IEventHandle>& ev) {
                if (!dropped && ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    const auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                        && record.GetOrigin() == rebootedShard)
                    {
                        dropped = true;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
            auto saveObserver = runtime.SetObserverFunc(observer);

            // Flush uncommitted writes to /Root/KV; the rebooted shard's result is dropped.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Sprintf(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (10u, "Ten"), (4000000010u, "BigTen");
                    SELECT Key, Value FROM `/Root/KV` WHERE Key IN (10u, 4000000010u) ORDER BY Key;
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });
            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) { return dropped; });
                runtime.DispatchEvents(opts);
            }
            UNIT_ASSERT(dropped);

            // Restart the shard while its write is still unacknowledged.
            RebootTablet(runtime, rebootedShard, edgeActor);

            // KQP gets a delivery problem, retries the batch; the new generation
            // restores the seq num chain and answers exactly once. The retry settings
            // keep the paced backoff short, so a bounded wait is enough.
            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[10u;["Ten"]];[4000000010u;["BigTen"]]])",
                FormatResultSetYson(result.GetResultSet(0)));

            runtime.SetObserverFunc(saveObserver);

            // Another flush chains a new write onto the restored seq num.
            {
                auto next = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Sprintf(R"(
                        UPSERT INTO `/Root/KV` (Key, Value) VALUES (11u, "Eleven");
                    )"), TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(next.GetStatus(), EStatus::SUCCESS, next.GetIssues().ToString());
            }
            {
                auto next = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Sprintf(R"(
                        SELECT Key, Value FROM `/Root/KV` WHERE Key IN (10u, 11u, 4000000010u) ORDER BY Key;
                    )"), TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(next.GetStatus(), EStatus::SUCCESS, next.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]];[11u;["Eleven"]];[4000000010u;["BigTen"]]])",
                    FormatResultSetYson(next.GetResultSet(0)));
            }

            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Sprintf(R"(
                        SELECT Key, Value FROM `/Root/KV` WHERE Key IN (10u, 11u, 4000000010u) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(R"([[10u;["Ten"]];[11u;["Eleven"]];[4000000010u;["BigTen"]]])",
                    FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumRebootBetweenFlushes) {
        TUncommittedWriteSeqNumRebootBetweenFlushes tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A consistent (seq-num) write whose batch is permanently rejected by one shard must not
    // retry forever: KQP resends a bounded number of times per resolve round, re-resolves with
    // backoff, and after a bounded number of consecutive re-resolves caused by that shard fails
    // the query with UNAVAILABLE (deterministic) instead of hanging the transaction.
    class TUncommittedWriteSeqNumPersistentWrongShardState : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
            // Shrink the shard-retry backoff so the paced retries (1s,2s,4s,... by default)
            // don't dominate the test wall-clock time. With 100ms..1s delays a full retry
            // round takes ~2.5s and all 5 re-resolve rounds fit well under the wait below.
            auto& writeActorSettings = *settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
            writeActorSettings.SetStartRetryDelayMs(100);
            writeActorSettings.SetMaxRetryDelayMs(1000);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/KV");
            UNIT_ASSERT_C(!shards.empty(), "expected /Root/KV to have shards");
            // Key 10 is in the first uniform partition.
            const ui64 stuckShard = shards[0];

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync().GetTransaction(); });

            // Permanently rewrite COMPLETED results from the stuck shard into WRONG_SHARD_STATE,
            // so every resend is rejected again and the shard never acknowledges the batch.
            std::atomic<size_t> rejected{0};
            auto rejectResult = [&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                        && record.GetOrigin() == stuckShard)
                    {
                        record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);
                        ++rejected;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
            auto saveObserver = runtime.SetObserverFunc(rejectResult);

            // The flush to the stuck shard is rejected on every resend; the write actor retries a
            // bounded number of attempts per resolve round and then fails the query with UNAVAILABLE.
            // The SELECT after the UPSERT forces the flush inside the same query.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KV` (Key, Value) VALUES (10u, "Ten");
                    SELECT Key, Value FROM `/Root/KV` WHERE Key = 10u ORDER BY Key;
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });
            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));

            runtime.SetObserverFunc(saveObserver);
            UNIT_ASSERT_C(rejected.load() >= 5,
                "expected several rejected resends before the retry bound was exhausted");
            UNIT_ASSERT_C(result.GetStatus() == EStatus::UNAVAILABLE || result.GetStatus() == EStatus::GENERIC_ERROR,
                TStringBuilder() << result.GetStatus() << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE),
                result.GetIssues().ToString());

            // The cluster stays usable: a fresh session read succeeds.
            auto checkSession = Kikimr->RunCall([&] {
                return client.GetSession().GetValueSync().GetSession(); });
            auto check = Kikimr->RunCall([&] {
                return checkSession.ExecuteQuery(Q_(R"(
                    SELECT Key, Value FROM `/Root/KV` WHERE Key = 10u;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumPersistentWrongShardState) {
        TUncommittedWriteSeqNumPersistentWrongShardState tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // ALTER TABLE during an in-flight InconsistentTx write must fail the query, not retry forever.
    class TSchemeChangedDuringInconsistentWrite : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            // UseRealThreads=false requires GetSession() through RunCall.
            auto session1 = Kikimr->RunCall([&] {
                return client.GetSession().GetValueSync().GetSession();
            });
            auto session2 = Kikimr->RunCall([&] {
                return client.GetSession().GetValueSync().GetSession();
            });

            std::atomic<size_t> evWriteCount{0};
            std::vector<std::unique_ptr<IEventHandle>> held;
            bool queryRequestPatched = false;

            auto grab = [&](TAutoPtr<IEventHandle>& ev) -> TTestActorRuntime::EEventAction {
                // IsStreamingQuery=true makes the sink compile with InconsistentTx=true.
                if (!queryRequestPatched &&
                    ev->GetTypeRewrite() == TEvKqp::TEvQueryRequest::EventType)
                {
                    queryRequestPatched = true;
                    auto* req = ev->Get<TEvKqp::TEvQueryRequest>();
                    auto userCtx = MakeIntrusive<TUserRequestContext>("", "/Root", "");
                    userCtx->IsStreamingQuery = true;
                    req->SetUserRequestContext(std::move(userCtx));
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                    ++evWriteCount;
                    held.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto savedObserver = runtime.SetObserverFunc(grab);
            Y_DEFER { runtime.SetObserverFunc(savedObserver); };

            auto future = Kikimr->RunInThreadPool([&] {
                return session1.ExecuteQuery(
                    Q_(R"(UPSERT INTO `/Root/KV` (Key, Value) VALUES (42u, "test");)"),
                    TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()
                ).ExtractValueSync();
            });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return evWriteCount > 0;
                });
                runtime.DispatchEvents(opts);
                UNIT_ASSERT_C(evWriteCount > 0, "TEvWrite was not intercepted");
            }

            auto alterResult = Kikimr->RunCall([&] {
                return session2.ExecuteQuery(
                    Q_(R"(ALTER TABLE `/Root/KV` ADD COLUMN Extra String;)"),
                    TTxControl::NoTx()
                ).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(
                alterResult.GetStatus(), EStatus::SUCCESS,
                alterResult.GetIssues().ToString());

            for (auto& ev : held) {
                runtime.Send(ev.release());
            }
            held.clear();

            auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL_C(
                result.GetStatus(), EStatus::ABORTED,
                result.GetIssues().ToString());
            UNIT_ASSERT_C(
                result.GetIssues().ToString().contains("Scheme changed"),
                TStringBuilder() << "Expected scheme-mismatch issue, got: "
                    << result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(SchemeChangedDuringInconsistentWrite) {
        TSchemeChangedDuringInconsistentWrite tester;
        tester.SetIsOlap(false);
        tester.SetFillTables(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    static void SetSplitMergePartCountLimit(TTestActorRuntime* runtime, i64 val) {
        TControlBoard::SetValue(val, runtime->GetAppData().Icb->SchemeShardControls.SplitMergePartCountLimit);
    }

    static ui64 AsyncSplitTable(
            Tests::TServer& server,
            TActorId sender,
            const TString& path,
            ui64 sourceTablet,
            ui64 splitKey)
    {
        auto& runtime = *server.GetRuntime();
        // A freshly-created table's shards may not have reported Ready to the
        // scheme shard yet; re-propose the split until it is accepted.
        for (ui32 attempt = 0; attempt < 120; ++attempt) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            request->Record.SetExecTimeoutPeriod(Max<ui64>());

            auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);

            auto& desc = *tx.MutableSplitMergeTablePartitions();
            desc.SetTablePath(path);
            desc.AddSourceTabletId(sourceTablet);
            desc.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(splitKey);

            runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
            if (ev->Get()->Record.GetStatus() == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress) {
                return ev->Get()->Record.GetTxId();
            }
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime.DispatchEvents(opts, TDuration::MilliSeconds(50));
        }
        ythrow yexception() << "split was not accepted within the retry budget";
    }

    static void WaitTxNotification(Tests::TServer& server, TActorId sender, ui64 txId) {
        auto& runtime = *server.GetRuntime();
        auto& settings = server.GetSettings();

        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
        request->Record.SetTxId(txId);
        auto tid = NKikimr::Tests::ChangeStateStorage(NKikimr::Tests::SchemeRoot, settings.Domain);
        runtime.SendToPipe(tid, sender, request.Release(), 0, GetPipeConfigWithRetries());
        runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
    }

    static ui64 AsyncMergeTable(
            Tests::TServer& server,
            TActorId sender,
            const TString& path,
            const TVector<ui64>& sourceTabletIds)
    {
        auto& runtime = *server.GetRuntime();
        // A freshly-created table's shards may not have reported Ready to the
        // scheme shard yet; re-propose the merge until it is accepted.
        for (ui32 attempt = 0; attempt < 120; ++attempt) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            request->Record.SetExecTimeoutPeriod(Max<ui64>());

            auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);

            auto& desc = *tx.MutableSplitMergeTablePartitions();
            desc.SetTablePath(path);
            for (const ui64 tabletId : sourceTabletIds) {
                desc.AddSourceTabletId(tabletId);
            }

            runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
            if (ev->Get()->Record.GetStatus() == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress) {
                return ev->Get()->Record.GetTxId();
            }
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime.DispatchEvents(opts, TDuration::MilliSeconds(50));
        }
        ythrow yexception() << "merge was not accepted within the retry budget";
    }

    static void CompactMergeSources(Tests::TServer& server, TActorId sender, const TString& path,
            const TVector<ui64>& shards) {
        auto& runtime = *server.GetRuntime();
        const auto table = Navigate(runtime, sender, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto pathId = table->ResultSet.at(0).TableId.PathId;
        // The preceding split loaned parts to the children. Wait for their
        // borrowed compaction before proposing another merge.
        for (ui64 shard : shards) {
            runtime.SendToPipe(shard, sender, new TEvDataShard::TEvCompactBorrowed(pathId),
                0, GetPipeConfigWithRetries());
            runtime.GrabEdgeEventRethrow<TEvDataShard::TEvCompactBorrowedResult>(sender);
        }
    }

    static void LoseLockOnShard(TTestActorRuntime& runtime, TActorId sender, ui64 shard, ui64 lockId, ui32 lockNodeId) {
        auto* tablet = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, shard)));
        UNIT_ASSERT(tablet);
        UNIT_ASSERT(tablet->SysLocksTable().GetRawLock(lockId));
        runtime.SendToPipe(shard, sender, new NLongTxService::TEvLongTxService::TEvLockStatus(
            lockId, lockNodeId, NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE));
        // An empty copy has no open user transaction even before it is removed.
        runtime.WaitFor("lock removed on the source shard", [&] { return !tablet->SysLocksTable().GetRawLock(lockId); },
            TDuration::Seconds(30));
    }

    template<class TModify>
    static ui64 SplitWithModifiedRightSnapshot(Tests::TServer& server, TActorId edge, const TString& path,
            ui64 source, ui32 splitKey, TModify modify) {
        auto& runtime = *server.GetRuntime();
        const auto splitBorder = TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(splitKey)});
        ui64 right = 0;
        auto init = runtime.AddObserver<TEvDataShard::TEvInitSplitMergeDestination>([&](auto& ev) {
            const auto& description = ev->Get()->Record.GetSplitDescription();
            if (description.SourceRangesSize() == 1 && description.GetSourceRanges(0).GetTabletID() == source) {
                const auto& range = description.GetDestinationRanges(0);
                if (range.GetKeyRangeBegin() == splitBorder) {
                    right = range.GetTabletID();
                }
            }
        });
        bool modified = false;
        auto snapshot = runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshot>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetSrcTabletId() != source) {
                return;
            }
            auto* tablet = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
            if (tablet && tablet->TabletID() == right) {
                modified |= modify(record);
            }
        });
        WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, source, splitKey));
        UNIT_ASSERT_C(modified, "expected lock state in the right child's snapshot");
        return right;
    }

    // Common setup for the uncommitted-write (WriteSeqNum) split/merge tests: enable
    // the WriteSeqNum protocol and the split lock transfer, keep the paced write
    // retries short so the re-resolve + re-route rounds stay fast.
    static void SetupUncommittedWriteSeqNum(TKikimrSettings& settings) {
        settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        // Split/merge must transfer the tx's write-only locks (with their WriteSeqNum
        // chains) to the new shards: the re-routed batches carry Ancestors and
        // validate against the transferred ancestor chains.
        settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardLocksTransferOnSplit(true);
        auto& writeActorSettings = *settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
        writeActorSettings.SetStartRetryDelayMs(100);
        writeActorSettings.SetMaxRetryDelayMs(1000);
    }

    enum class EProposalDelivery { NotDelivered, Unknown, ShardConfirmed, NonFatalAbort, RetryAfterNonFatalAbort };

    static void CheckCommitCoordinatorDelivery(EProposalDelivery delivery) {
        const auto previous = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previous); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        SetupUncommittedWriteSeqNum(settings);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        const bool retry = delivery == EProposalDelivery::RetryAfterNonFatalAbort;
        settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings()->SetMaxWriteAttempts(retry ? 2 : 1);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCommitRetry(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto created = kikimr.RunCall([&] {
            return session.ExecuteQuery("CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key)) "
                "WITH (PARTITION_AT_KEYS = (10))", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto written = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (1u), (11u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        auto tx = written.GetTransaction();
        UNIT_ASSERT(tx);

        // The final reply must echo the same write cookie as PREPARED, independently of TxId.
        THashMap<ui64, ui64> prepareCookies;
        auto prepared = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
            if (ev->Get()->IsPrepared()) {
                prepareCookies[ev->Get()->Record.GetOrigin()] = ev->Cookie;
            }
        });
        TBlockEvents<TEvPipeCache::TEvForward> proposal(runtime, [](const auto& ev) {
            return ev->Get()->Ev->Type() == TEvTxProxy::TEvProposeTransaction::EventType;
        });
        TKqpCounters counters(runtime.GetAppData().Counters);
        const auto preparesBefore = counters.WriteActorPrepareWrites->Val();
        // The first buckets include zero payload bytes and one covering batch.
        const auto sizesBefore = counters.WriteActorWritesSizeHistogram->Snapshot()->Value(0);
        const auto operationsBefore = counters.WriteActorWritesOperationsHistogram->Snapshot()->Value(0);
        const auto localBefore = counters.WriteActorLocalShardWrites->Val();
        const auto remoteBefore = counters.WriteActorRemoteShardWrites->Val();
        auto checkWriteCounters = [&](ui64 prepares, ui64 replies) {
            UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorPrepareWrites->Val() - preparesBefore, prepares);
            UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorWritesSizeHistogram->Snapshot()->Value(0) - sizesBefore, prepares);
            UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorWritesOperationsHistogram->Snapshot()->Value(0) - operationsBefore, prepares);
            UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorLocalShardWrites->Val() - localBefore, replies);
            UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorRemoteShardWrites->Val(), remoteBefore);
        };
        auto commit = kikimr.RunInThreadPool([&] { return tx->Commit().ExtractValueSync(); });
        runtime.WaitFor("coordinator proposal", [&] { return !proposal.empty(); });
        checkWriteCounters(/* prepares */ 2, /* replies */ 2);
        const auto& request = proposal.front();
        const auto buffer = request->Sender;
        const auto coordinator = request->Get()->TabletId;
        const auto subscription = request->Get()->Options.SubscribeCookie;
        const auto& transaction = static_cast<const TEvTxProxy::TEvProposeTransaction&>(*request->Get()->Ev).Record.GetTransaction();
        const auto txId = transaction.GetTxId();
        UNIT_ASSERT(request->Get()->Options.Subscribe && subscription);

        if (delivery == EProposalDelivery::NonFatalAbort || retry) {
            // Keep T1's proposal blocked and let T2 commit on the actual shards.
            proposal.Stop();
            const auto firstShard = transaction.GetAffectedSet(0).GetTabletId();
            NKqpProto::TKqpTaskExtraStats extra;
            auto captureStats = [&](auto& ev) {
                if (ev->Sender == buffer) {
                    UNIT_ASSERT(ev->Get()->Stats && ev->Get()->Stats->GetExtra().UnpackTo(&extra));
                }
            };
            auto stats = retry ? runtime.AddObserver<TEvKqpBuffer::TEvResult>(captureStats)
                               : runtime.AddObserver<TEvKqpBuffer::TEvError>(captureStats);

            // One shard broke a lock during its local vote before the attempt aborted.
            const auto sender = runtime.AllocateEdgeActor();
            for (const auto& shard : transaction.GetAffectedSet()) {
                auto reply = NEvents::TDataEvents::TEvWriteResult::BuildError(shard.GetTabletId(), txId,
                    NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL, "Non-fatal abort");
                if (shard.GetTabletId() == firstShard) {
                    reply->Record.MutableTxStats()->SetLocksBrokenAsBreaker(1);
                    reply->Record.MutableTxStats()->AddBreakerQuerySpanIds(17);
                }
                runtime.Send(new IEventHandle(buffer, sender, reply.release(), 0, prepareCookies.at(shard.GetTabletId())), 0, true);
            }
            if (retry) {
                auto completedStats = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
                    auto& record = ev->Get()->Record;
                    if (ev->GetRecipientRewrite() == buffer && record.GetOrigin() == firstShard
                            && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED && record.GetTxId()) {
                        UNIT_ASSERT_UNEQUAL(record.GetTxId(), txId);
                        record.MutableTxStats()->SetLocksBrokenAsBreaker(2);
                        record.MutableTxStats()->AddBreakerQuerySpanIds(23);
                    }
                });
                const auto result = runtime.WaitFuture(commit, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                checkWriteCounters(/* prepares */ 4, /* replies */ 8);
            } else {
                const auto result = runtime.WaitFuture(commit, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNAVAILABLE);
            }
            UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().GetBrokenAsBreaker(), retry ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().BreakerQuerySpanIdsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().GetBreakerQuerySpanIds(0), retry ? 23 : 17);
            return;
        }

        THashSet<ui64> cancelled;
        auto cancels = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& fwd = *ev->Get();
            if (fwd.Ev->Type() == TEvDataShard::TEvCancelTransactionProposal::EventType
                    && static_cast<const TEvDataShard::TEvCancelTransactionProposal&>(*fwd.Ev).Record.GetTxId() == txId) {
                cancelled.insert(fwd.TabletId);
            }
        });
        auto sendDeliveryProblem = [&] {
            runtime.Send(IEventHandle::Create(buffer, MakePipePerNodeCacheID(false),
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(coordinator, delivery == EProposalDelivery::NotDelivered),
                0, subscription), 0, true);
        };
        if (delivery == EProposalDelivery::ShardConfirmed) {
            using TStatus = TEvTxProxy::TEvProposeTransactionStatus;
            TBlockEvents<TStatus> planned(runtime, [&](const auto& ev) {
                return ev->Get()->Record.GetTxId() == txId && ev->Get()->GetStatus() == TStatus::EStatus::StatusPlanned;
            });
            size_t completed = 0;
            TBlockEvents<NEvents::TDataEvents::TEvWriteResult> last(runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return record.GetTxId() == txId && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                    && ++completed == 2;
            });
            // Only A's COMPLETED reached the buffer. The coordinator's reply is still in flight.
            proposal.Stop().Unblock();
            runtime.WaitFor("second shard completed", [&] { return !last.empty(); });
            sendDeliveryProblem();
            last.Stop().Unblock();
            const auto result = runtime.WaitFuture(commit, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            checkWriteCounters(/* prepares */ 2, /* replies */ 4);
            UNIT_ASSERT(cancelled.empty());
            return;
        }

        sendDeliveryProblem();
        const auto result = runtime.WaitFuture(commit, TDuration::Seconds(30));
        if (delivery == EProposalDelivery::NotDelivered) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNAVAILABLE);
            UNIT_ASSERT_VALUES_EQUAL(cancelled.size(), 2);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNDETERMINED);
            UNIT_ASSERT(cancelled.empty());
        }
    }

    Y_UNIT_TEST(CommitRetryProposalNotDelivered) { CheckCommitCoordinatorDelivery(EProposalDelivery::NotDelivered); }
    Y_UNIT_TEST(CommitRetryProposalUnknown) { CheckCommitCoordinatorDelivery(EProposalDelivery::Unknown); }
    Y_UNIT_TEST(CommitRetryCompletedBeforePlanned) { CheckCommitCoordinatorDelivery(EProposalDelivery::ShardConfirmed); }
    Y_UNIT_TEST(CommitRetryNonFatalAbortBreakerStats) { CheckCommitCoordinatorDelivery(EProposalDelivery::NonFatalAbort); }
    Y_UNIT_TEST(CommitRetrySuccessBreakerStats) { CheckCommitCoordinatorDelivery(EProposalDelivery::RetryAfterNonFatalAbort); }

    Y_UNIT_TEST(CommitRetryPrepareBackoff) {
        const auto previous = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previous); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        SetupUncommittedWriteSeqNum(settings);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCommitRetry(true);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableReadCommittedIsolation(true);
        config->MutableWriteActorSettings()->SetUnsertaintyRatio(0);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.EnableScheduleForActor(MakeTxProxyID());
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto created = kikimr.RunCall([&] {
            return session.ExecuteQuery("CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key)) "
                "WITH (PARTITION_AT_KEYS = (10))", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto written = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (1u), (11u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        auto tx = written.GetTransaction();
        UNIT_ASSERT(tx);

        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TResult = NKikimrDataEvents::TEvWriteResult;
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), "/Root/Items");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        const auto shard = shards.front();
        TVector<TInstant> sends;
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& fwd = *ev->Get();
            if (fwd.TabletId != shard || fwd.Ev->Type() != TWrite::EventType) {
                return;
            }
            const auto& write = static_cast<const TWrite&>(*fwd.Ev).Record;
            if (!write.GetCommitId() || write.GetTxMode() != NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE) {
                return;
            }
            // Keep the pipe up and reject three attempts without confirming the subscription.
            constexpr TResult::EStatus errors[] = {
                TResult::STATUS_OVERLOADED, TResult::STATUS_WRONG_SHARD_STATE, TResult::STATUS_DISK_GROUP_OUT_OF_SPACE
            };
            sends.push_back(runtime.GetCurrentTime());
            if (sends.size() <= std::size(errors)) {
                auto rejected = NEvents::TDataEvents::TEvWriteResult::BuildError(
                    shard, write.GetTxId(), errors[sends.size() - 1], "Test PREPARE rejection");
                runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), rejected.release(), 0, ev->Cookie), 0, true);
                ev.Reset();
            }
        });
        const auto result = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(sends.size(), 4);
        // With a 100 ms base and no jitter, the first two retries wait 200 and 400 ms.
        const auto firstDelay = sends[1] - sends[0];
        const auto secondDelay = sends[2] - sends[1];
        UNIT_ASSERT(firstDelay >= TDuration::MilliSeconds(200) && firstDelay < TDuration::MilliSeconds(400));
        UNIT_ASSERT(secondDelay >= TDuration::MilliSeconds(400) && secondDelay < TDuration::MilliSeconds(800));
        UNIT_ASSERT(sends[3] - sends[2] < TDuration::MilliSeconds(200));
    }

    enum class EImmediateDelivery {
        NotDelivered, LostReply, Split, SplitAfterUnknownDelivery, Merge, MergeAfterNotDelivered, Overload, ReadyBeforeOverload,
        DisconnectBeforeReady, LatePrepareOverload, OverloadWithoutSubscription, SplitWithoutVolatile, RetryRejected,
    };

    static void CheckImmediateCommitRetry(EImmediateDelivery delivery) {
        const bool latePrepareOverload = delivery == EImmediateDelivery::LatePrepareOverload;
        const bool mergeAfterNotDelivered = delivery == EImmediateDelivery::MergeAfterNotDelivered || latePrepareOverload;
        const bool merge = delivery == EImmediateDelivery::Merge || mergeAfterNotDelivered;
        const bool noVolatile = delivery == EImmediateDelivery::SplitWithoutVolatile;
        const bool backoff = delivery == EImmediateDelivery::OverloadWithoutSubscription;
        const auto previous = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previous); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        SetupUncommittedWriteSeqNum(settings);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCommitRetry(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardVolatileTransactions(!noVolatile);
        if (backoff) {
            settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings()->SetUnsertaintyRatio(0);
        }
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto edge = runtime.AllocateEdgeActor();
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        TString createTable = "CREATE TABLE Items (Key Uint32 NOT NULL, Value Uint32 NOT NULL, PRIMARY KEY (Key))";
        if (merge) {
            // Only the first partition receives a write and participates in the commit.
            createTable += " WITH (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1, UNIFORM_PARTITIONS = 2)";
        }
        auto created = kikimr.RunCall([&] {
            return session.ExecuteQuery(createTable, TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const TString path = "/Root/Items";
        auto shards = GetTableShards(&server, edge, path);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), merge ? 2u : 1u);
        const ui64 source = shards.front();
        auto written = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key, Value) VALUES (11u, 42u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        auto tx = written.GetTransaction();
        UNIT_ASSERT(tx);

        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TResult = NEvents::TDataEvents::TEvWriteResult;
        using TStatus = NKikimrDataEvents::TEvWriteResult;
        const bool splitAfterUnknownDelivery = delivery == EImmediateDelivery::SplitAfterUnknownDelivery;
        const bool splitWithHistory = delivery == EImmediateDelivery::Split || noVolatile;
        const bool split = splitWithHistory || splitAfterUnknownDelivery;
        const bool changeParticipants = split || merge;
        const bool rejectRetry = delivery == EImmediateDelivery::RetryRejected;
        const bool loseReply = splitWithHistory || delivery == EImmediateDelivery::Merge
            || rejectRetry || delivery == EImmediateDelivery::LostReply;
        const bool readyFirst = delivery == EImmediateDelivery::ReadyBeforeOverload;
        const bool resendOnReady = readyFirst || delivery == EImmediateDelivery::Overload;
        const bool disconnectBeforeReady = delivery == EImmediateDelivery::DisconnectBeforeReady;
        TActorId buffer;
        ui64 commitId = 0;
        ui64 firstCookie = 0;
        ui64 originalResultTxId = 0;
        ui64 subscription = 0;
        ui64 retryCookie = 0;
        ui64 retryTxId = 0;
        ui64 rejectedPrepareSubscription = 0;
        THashSet<ui64> retries;
        THashSet<ui64> cleanup;
        ui64 executerTxId = 0;
        auto commits = runtime.AddObserver<TEvKqpBuffer::TEvCommit>([&](auto& ev) {
            executerTxId = ev->Get()->TxId;
        });
        // The cleanup handle is allocated before the first send. Even after a
        // split or merge the first PREPARE can still use the executer's original TxId.
        auto allocations = runtime.AddObserver<TEvTxUserProxy::TEvAllocateTxId>([&](auto& ev) {
            UNIT_ASSERT(!buffer || ev->Sender != buffer);
        });
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& fwd = *ev->Get();
            if (buffer && ev->Sender == buffer && !changeParticipants) {
                UNIT_ASSERT(fwd.Ev->Type() != TEvDataShard::TEvCancelTransactionProposal::EventType);
            }
            if (fwd.Ev->Type() != TWrite::EventType) {
                return;
            }
            const auto& write = static_cast<const TWrite&>(*fwd.Ev).Record;
            if (write.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback) {
                UNIT_ASSERT_VALUES_EQUAL(write.GetCommitId(), commitId);
                cleanup.insert(fwd.TabletId);
                return;
            }
            UNIT_ASSERT(write.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit);
            UNIT_ASSERT_VALUES_EQUAL(write.OperationsSize(), 0);
            UNIT_ASSERT(write.GetCommitId() && ev->Cookie && write.GetLocks().LocksSize());
            if (write.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
                UNIT_ASSERT(!write.HasTxId());
            } else {
                UNIT_ASSERT(write.GetTxId());
                UNIT_ASSERT_VALUES_EQUAL(write.GetTxId(), executerTxId);
            }
            UNIT_ASSERT(fwd.Options.Subscribe && fwd.Options.SubscribeCookie);
            UNIT_ASSERT_VALUES_EQUAL(write.GetOverloadSubscribe(), fwd.Options.SubscribeCookie);
            if (!buffer) {
                buffer = ev->Sender;
                commitId = write.GetCommitId();
                firstCookie = ev->Cookie;
                subscription = fwd.Options.SubscribeCookie;
                UNIT_ASSERT_VALUES_EQUAL(fwd.TabletId, source);
                UNIT_ASSERT_VALUES_EQUAL(write.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
                UNIT_ASSERT(!write.GetMayHaveCommittedBefore());
                if (!loseReply) {
                    ev.Reset();
                }
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, buffer);
            UNIT_ASSERT_VALUES_EQUAL(write.GetCommitId(), commitId);
            // Unknown delivery looks like a lost reply to KQP even when T1 never ran.
            UNIT_ASSERT_VALUES_EQUAL(write.GetMayHaveCommittedBefore(), loseReply || splitAfterUnknownDelivery);
            if (splitAfterUnknownDelivery) {
                UNIT_ASSERT_UNEQUAL(fwd.TabletId, source);
                for (const auto& lock : write.GetLocks().GetLocks()) {
                    UNIT_ASSERT_VALUES_EQUAL(lock.GetDataShard(), source);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(write.GetTxMode(), changeParticipants
                ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            UNIT_ASSERT_UNEQUAL(fwd.Options.SubscribeCookie, subscription);
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie == firstCookie, resendOnReady);
            if (!retryCookie) {
                retryCookie = ev->Cookie;
                retryTxId = write.GetTxId();
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, retryCookie);
            UNIT_ASSERT_VALUES_EQUAL(write.GetTxId(), retryTxId);
            if (latePrepareOverload) {
                if (!rejectedPrepareSubscription) {
                    // Delay the rejection until the resent PREPARE has reached StateCommit.
                    rejectedPrepareSubscription = write.GetOverloadSubscribe();
                    runtime.Send(new IEventHandle(buffer, edge,
                        new TEvDataShard::TEvOverloadReady(fwd.TabletId, rejectedPrepareSubscription)), 0, true);
                    ev.Reset();
                    return;
                }
                UNIT_ASSERT_UNEQUAL(write.GetOverloadSubscribe(), rejectedPrepareSubscription);
            }
            UNIT_ASSERT(retries.insert(fwd.TabletId).second);
            if (rejectRetry) {
                // A dropping shard may reject T2 before looking up T1.
                auto error = TResult::BuildError(source, retryTxId, TStatus::STATUS_INTERNAL_ERROR, "Table is dropping");
                runtime.Send(new IEventHandle(buffer, edge, error.release(), 0, retryCookie), 0, true);
                ev.Reset();
            }
        });

        TActorId right;
        bool leftFinished = false;
        THashSet<ui64> completedOrigins;
        TBlockEvents<TResult> results(runtime, [&](const auto& ev) {
            if (!buffer || ev->GetRecipientRewrite() != buffer) {
                return false;
            }
            const auto& record = ev->Get()->Record;
            if (loseReply && ev->Cookie == firstCookie) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), TStatus::STATUS_COMPLETED);
                originalResultTxId = record.GetTxId();
                UNIT_ASSERT(originalResultTxId);
                return true;
            }
            if (rejectRetry || !retryCookie || ev->Cookie != retryCookie || record.HasOverloadSubscribed()
                    || record.GetStatus() == TStatus::STATUS_PREPARED) {
                return false;
            }
            if (mergeAfterNotDelivered || splitAfterUnknownDelivery) {
                // T1 never reached the source. Each new shard must commit T2 without replay.
                UNIT_ASSERT(IsIn(shards, record.GetOrigin()));
                UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), retryTxId);
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), TStatus::STATUS_COMPLETED);
                UNIT_ASSERT(completedOrigins.insert(record.GetOrigin()).second);
                return latePrepareOverload;
            } else if (record.GetStatus() == TStatus::STATUS_COMPLETED) {
                if (loseReply) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), originalResultTxId);
                }
                UNIT_ASSERT_VALUES_EQUAL(record.GetOrigin(), source);
                // Only the left child delivers the historical success. Keep both T2 finals.
                if (splitWithHistory && ev->Sender == right) {
                    return true;
                }
                UNIT_ASSERT(completedOrigins.insert(record.GetOrigin()).second);
                // Deliver the stale rejection while the resend is still pending.
                return readyFirst;
            } else {
                UNIT_ASSERT(changeParticipants);
                UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), retryTxId);
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), TStatus::STATUS_ABORTED_NOT_FATAL);
                leftFinished |= record.GetOrigin() == shards.front();
            }
            return false;
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> disconnects(runtime, [&](const auto& ev) {
            return buffer && ev->GetRecipientRewrite() == buffer;
        });
        size_t errors = 0;
        auto observeErrors = runtime.AddObserver<TEvKqpBuffer::TEvError>([&](auto& ev) {
            if (ev->Sender == buffer) {
                ++errors;
            }
        });
        auto commit = kikimr.RunInThreadPool([&] { return tx->Commit().ExtractValueSync(); });
        runtime.WaitFor("first immediate commit", [&] { return buffer && (!loseReply || !results.empty()); });
        if (split) {
            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, source, 10u));
            shards = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
            right = ResolveTablet(runtime, shards.back());
        } else if (merge) {
            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncMergeTable(server, edge, path, shards));
            shards = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
            UNIT_ASSERT_UNEQUAL(shards.front(), source);
        }
        TBlockEvents<TResult> lastFinal(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return splitWithHistory && ev->GetRecipientRewrite() == buffer && record.GetOrigin() == shards.back()
                && record.GetTxId() == retryTxId && record.GetStatus() == TStatus::STATUS_ABORTED_NOT_FATAL;
        });
        disconnects.Stop();
        if (delivery == EImmediateDelivery::Overload || disconnectBeforeReady) {
            auto rejected = TResult::BuildError(source, 0, TStatus::STATUS_OVERLOADED, "Test overload");
            rejected->Record.SetOverloadSubscribed(subscription);
            runtime.Send(new IEventHandle(buffer, edge, rejected.release(), 0, firstCookie), 0, true);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(!retryCookie);
        }
        if (backoff) {
            // Without a subscription the buffer must wake itself up and start a new attempt.
            runtime.EnableScheduleForActor(buffer);
            const auto start = runtime.GetCurrentTime();
            auto rejected = TResult::BuildError(source, 0, TStatus::STATUS_OVERLOADED, "Test overload without subscription");
            runtime.Send(new IEventHandle(buffer, edge, rejected.release(), 0, firstCookie), 0, true);
            runtime.WaitFor("immediate commit retry after backoff", [&] { return retryCookie != 0; }, TDuration::Seconds(1));
            const auto delay = runtime.GetCurrentTime() - start;
            UNIT_ASSERT(delay >= TDuration::MilliSeconds(200) && delay < TDuration::MilliSeconds(400));
        } else if (resendOnReady) {
            runtime.Send(new IEventHandle(buffer, edge, new TEvDataShard::TEvOverloadReady(source, subscription)), 0, true);
        } else {
            // A disconnect before Ready loses the notification, not the rejected write.
            const bool notDelivered = delivery == EImmediateDelivery::NotDelivered || mergeAfterNotDelivered;
            runtime.Send(IEventHandle::Create(buffer, MakePipePerNodeCacheID(false),
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(source, notDelivered), 0, subscription), 0, true);
        }

        if (readyFirst || latePrepareOverload) {
            runtime.WaitFor("COMPLETED after resend on Ready alone", [&] { return !results.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
            auto rejected = TResult::BuildError(shards.front(), retryTxId, TStatus::STATUS_OVERLOADED, "Late overload");
            rejected->Record.SetOverloadSubscribed(readyFirst ? subscription : rejectedPrepareSubscription);
            runtime.Send(new IEventHandle(buffer, edge, rejected.release(), 0, retryCookie), 0, true);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(!commit.IsReady());
            results.Unblock();
        }
        if (delivery == EImmediateDelivery::Split) {
            // T1 is confirmed, but KQP must still finish collecting the current attempt.
            runtime.WaitFor("left reply and delayed right final", [&] {
                return !completedOrigins.empty() && leftFinished && !lastFinal.empty();
            }, TDuration::Seconds(30));
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(!commit.IsReady() && cleanup.empty());
            lastFinal.Stop().Unblock();
        }
        const auto outcome = runtime.WaitFuture(commit, TDuration::Seconds(60));
        if (noVolatile || rejectRetry) {
            UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), EStatus::UNDETERMINED, outcome.GetIssues().ToString());
            UNIT_ASSERT_C(HasIssue(outcome.GetIssues(), NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN),
                outcome.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(errors, 1);
            UNIT_ASSERT_VALUES_EQUAL(retries.size(), rejectRetry ? 1u : 0u);
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), EStatus::SUCCESS, outcome.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(completedOrigins.size(), splitAfterUnknownDelivery ? 2u : 1u);
        if (changeParticipants && loseReply) {
            UNIT_ASSERT(leftFinished);
        }
        UNIT_ASSERT_VALUES_EQUAL(results.size(), splitWithHistory ? 2u : loseReply ? 1u : 0u);
        for (ui64 shard : shards) {
            UNIT_ASSERT(retries.contains(shard));
            UNIT_ASSERT(cleanup.contains(shard));
        }
        // Read directly from the current owner of the key, without a snapshot.
        const auto table = Navigate(runtime, edge, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& entry = table->ResultSet.at(0);
        auto read = std::make_unique<TEvDataShard::TEvRead>();
        read->Record.SetReadId(1);
        read->Record.MutableTableId()->SetOwnerId(entry.TableId.PathId.OwnerId);
        read->Record.MutableTableId()->SetTableId(entry.TableId.PathId.LocalPathId);
        read->Record.MutableTableId()->SetSchemaVersion(entry.TableId.SchemaVersion);
        read->Record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
        for (const auto& [id, column] : entry.Columns) {
            if (column.Name == "Value") {
                read->Record.AddColumns(id);
            }
        }
        read->Keys.emplace_back(TVector<TCell>{TCell::Make<ui32>(11)});
        runtime.SendToPipe(shards.back(), edge, read.release(), 0, GetPipeConfigWithRetries());
        auto reply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->GetRowsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->GetCells(0).size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->GetCells(0)[0].AsValue<ui32>(), 42u);
    }

    Y_UNIT_TEST(CommitRetryImmediateNotDelivered) { CheckImmediateCommitRetry(EImmediateDelivery::NotDelivered); }
    Y_UNIT_TEST(CommitRetryImmediateLostReply) { CheckImmediateCommitRetry(EImmediateDelivery::LostReply); }
    Y_UNIT_TEST(CommitRetryImmediateSplit) { CheckImmediateCommitRetry(EImmediateDelivery::Split); }
    Y_UNIT_TEST(CommitRetryImmediateSplitAfterUnknownDelivery) { CheckImmediateCommitRetry(EImmediateDelivery::SplitAfterUnknownDelivery); }
    Y_UNIT_TEST(CommitRetryImmediateMerge) { CheckImmediateCommitRetry(EImmediateDelivery::Merge); }
    Y_UNIT_TEST(CommitRetryImmediateMergeAfterNotDelivered) { CheckImmediateCommitRetry(EImmediateDelivery::MergeAfterNotDelivered); }
    Y_UNIT_TEST(CommitRetryImmediateOverload) { CheckImmediateCommitRetry(EImmediateDelivery::Overload); }
    Y_UNIT_TEST(CommitRetryImmediateReadyBeforeOverload) { CheckImmediateCommitRetry(EImmediateDelivery::ReadyBeforeOverload); }
    Y_UNIT_TEST(CommitRetryImmediateDisconnectBeforeReady) { CheckImmediateCommitRetry(EImmediateDelivery::DisconnectBeforeReady); }
    Y_UNIT_TEST(CommitRetryImmediateLatePrepareOverload) { CheckImmediateCommitRetry(EImmediateDelivery::LatePrepareOverload); }
    Y_UNIT_TEST(CommitRetryImmediateOverloadWithoutSubscription) { CheckImmediateCommitRetry(EImmediateDelivery::OverloadWithoutSubscription); }
    Y_UNIT_TEST(CommitRetryImmediateSplitWithoutVolatile) { CheckImmediateCommitRetry(EImmediateDelivery::SplitWithoutVolatile); }
    Y_UNIT_TEST(CommitRetryImmediateRejectedAfterLostReply) { CheckImmediateCommitRetry(EImmediateDelivery::RetryRejected); }

    enum class ECommitRetryCase {
        Disabled,
        FatalAbort,
        PartialPrepare,
        Overload,
        Reattach,
        LostHistory,
        ResolveFailure,
        Move,
        Split,
        Merge,
        SplitAfterNonFatalAbort,
        SplitElectsArbiter,
        SplitAfterNonFatalAbortWithCdc,
        MergeAfterNonFatalAbort,
        ReplayBrokenLocksAfterSplit,
        CoordinatorMove,
        CoordinatorRestart,
        DelayedCoordinatorRestart,
    };

    static void CheckCommitRetryCdc(TKikimrRunner& kikimr) {
        using TEvent = NTopic::TReadSessionEvent;
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        NTopic::TTopicClient client(kikimr.GetDriver());
        auto reader = client.CreateReadSession(NTopic::TReadSessionSettings()
            .AppendTopics(std::string{"/Root/Items/feed"})
            .ConsumerName("test_consumer"));
        Y_DEFER { reader->Close(TDuration::Zero()); };

        // CDC orders updates per key. Once both later writes arrive, a missing
        // update from the retried commit cannot be explained by delivery lag.
        THashMap<ui64, TVector<ui64>> updates;
        while (!IsIn(updates[1], 11u) || !IsIn(updates[3000000000u], 21u)) {
            runtime.WaitFuture(reader->WaitEvent(), TDuration::Seconds(60));
            auto event = reader->GetEvent(false);
            UNIT_ASSERT(event);
            if (auto* start = std::get_if<TEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm();
            } else if (auto* stop = std::get_if<TEvent::TStopPartitionSessionEvent>(&*event)) {
                stop->Confirm();
            } else if (auto* data = std::get_if<TEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    NJson::TJsonValue json;
                    UNIT_ASSERT(NJson::ReadJsonTree(message.GetData(), &json));
                    updates[json["key"][0].GetUIntegerSafe()].push_back(json["update"]["Value"].GetUIntegerSafe());
                }
            } else if (auto* closed = std::get_if<NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL("CDC read session closed: " << closed->DebugString());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(updates.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(updates.at(3000000000u), (TVector<ui64>{20, 21}));
        UNIT_ASSERT_VALUES_EQUAL(updates.at(1), (TVector<ui64>{10, 11}));
    }

    static void CheckDistributedCommitRetry(ECommitRetryCase scenario) {
        const auto previousWriteSettings = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previousWriteSettings); };
        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TResult = NEvents::TDataEvents::TEvWriteResult;
        using TStatus = NKikimrDataEvents::TEvWriteResult;
        const bool enabled = scenario != ECommitRetryCase::Disabled;
        const bool coordinatorMove = scenario == ECommitRetryCase::CoordinatorMove;
        const bool coordinatorRestart = coordinatorMove || scenario == ECommitRetryCase::CoordinatorRestart
            || scenario == ECommitRetryCase::DelayedCoordinatorRestart;
        const bool partialPrepare = scenario == ECommitRetryCase::PartialPrepare;
        const bool splitElectsArbiter = scenario == ECommitRetryCase::SplitElectsArbiter;
        const bool withCdc = scenario == ECommitRetryCase::SplitAfterNonFatalAbortWithCdc;
        const bool nonFatalAbort = withCdc || splitElectsArbiter || scenario == ECommitRetryCase::SplitAfterNonFatalAbort
            || scenario == ECommitRetryCase::MergeAfterNonFatalAbort;
        const bool replayBrokenLocks = scenario == ECommitRetryCase::ReplayBrokenLocksAfterSplit;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        if (scenario == ECommitRetryCase::Move || coordinatorMove) {
            settings.SetNodeCount(2);
        }
        SetupUncommittedWriteSeqNum(settings);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCommitRetry(enabled);
        if (scenario == ECommitRetryCase::ResolveFailure) {
            settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings()->SetMaxResolveAttempts(1);
        }
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto edge = runtime.AllocateEdgeActor();
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto execute = [&](const TString& query, const TTxControl& control) {
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(query, control).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        const ui32 initialShardCount = splitElectsArbiter ? 4 : 2;
        execute(TStringBuilder() << R"(
            CREATE TABLE Items (Key Uint32 NOT NULL, Value Uint32 NOT NULL, PRIMARY KEY (Key))
                WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED,
                      AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1, UNIFORM_PARTITIONS = )" << initialShardCount << ");",
            TTxControl::NoTx());
        if (withCdc) {
            execute("ALTER TABLE Items ADD CHANGEFEED feed WITH (MODE = 'UPDATES', FORMAT = 'JSON')", TTxControl::NoTx());
            execute("ALTER TOPIC `/Root/Items/feed` ADD CONSUMER test_consumer", TTxControl::NoTx());
        }
        const TString path = "/Root/Items";
        const auto shards = GetTableShards(&server, edge, path);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), initialShardCount);
        const ui64 first = shards.front();
        auto written = execute(splitElectsArbiter
            ? "UPSERT INTO Items (Key, Value) VALUES (1u, 10u), (1100000000u, 20u), (2200000000u, 30u), (3500000000u, 40u)"
            : "UPSERT INTO Items (Key, Value) VALUES (1u, 10u), (3000000000u, 20u)",
            TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
        auto tx = written.GetTransaction();
        UNIT_ASSERT(tx);

        struct TAttempt {
            ui64 TxId;
            ui64 Cookie;
            THashMap<ui64, ui64> Subscriptions;
        };
        TVector<TAttempt> attempts;
        TActorId buffer;
        ui64 commitId = 0;
        ui64 overloadSeqNo = 0;
        THashSet<ui64> cleanup;
        THashSet<ui64> prepared;
        ui64 retryArbiter = 0;
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& fwd = *ev->Get();
            if (buffer && ev->Sender == buffer && fwd.Ev->Type() == TEvDataShard::TEvProposeTransactionAttach::EventType) {
                const auto& attach = static_cast<const TEvDataShard::TEvProposeTransactionAttach&>(*fwd.Ev);
                UNIT_ASSERT_VALUES_EQUAL(attach.Record.GetTxId(), attempts.back().TxId);
                UNIT_ASSERT(fwd.Options.Subscribe && fwd.Options.SubscribeCookie);
                auto& subscription = attempts.back().Subscriptions.at(fwd.TabletId);
                UNIT_ASSERT_UNEQUAL(subscription, fwd.Options.SubscribeCookie);
                subscription = fwd.Options.SubscribeCookie;
                return;
            }
            if (fwd.Ev->Type() != TWrite::EventType) {
                return;
            }
            auto& write = static_cast<TWrite&>(*fwd.Ev).Record;
            if (write.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback) {
                if (write.GetCommitId() == commitId) {
                    UNIT_ASSERT(cleanup.insert(fwd.TabletId).second);
                }
                return;
            }
            if (write.GetLocks().GetOp() != NKikimrDataEvents::TKqpLocks::Commit
                    || (buffer && ev->Sender != buffer && write.GetCommitId() != commitId)) {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(write.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);
            UNIT_ASSERT_VALUES_EQUAL(write.OperationsSize(), 0);
            prepared.insert(fwd.TabletId);
            UNIT_ASSERT_VALUES_EQUAL(bool(write.GetCommitId()), enabled);
            if (!enabled) {
                return;
            }
            if (attempts.empty()) {
                buffer = ev->Sender;
                commitId = write.GetCommitId();
            } else {
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, buffer);
                UNIT_ASSERT_VALUES_EQUAL(write.GetCommitId(), commitId);
            }
            UNIT_ASSERT(fwd.Options.Subscribe && fwd.Options.SubscribeCookie);
            UNIT_ASSERT(write.GetLocks().LocksSize());
            UNIT_ASSERT_UNEQUAL(write.GetLocks().GetLocks(0).GetLockId(), commitId);
            UNIT_ASSERT(IsIn(write.GetLocks().GetSendingShards(), fwd.TabletId));
            UNIT_ASSERT(IsIn(write.GetLocks().GetReceivingShards(), fwd.TabletId));
            if (splitElectsArbiter) {
                const auto& locks = write.GetLocks();
                if (attempts.empty() || write.GetTxId() == attempts.front().TxId) {
                    UNIT_ASSERT(!locks.HasArbiterShard());
                } else {
                    UNIT_ASSERT(locks.HasArbiterShard());
                    if (!retryArbiter) {
                        retryArbiter = locks.GetArbiterShard();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(locks.GetArbiterShard(), retryArbiter);
                }
            }
            if ((scenario == ECommitRetryCase::FatalAbort || replayBrokenLocks) && fwd.TabletId == first) {
                // Make lock validation fail on one shard so it persists STATUS_LOCKS_BROKEN.
                auto* lock = write.MutableLocks()->MutableLocks(0);
                lock->SetCounter(lock->GetCounter() + 1);
            }
            if (attempts.empty() || write.GetTxId() != attempts.back().TxId) {
                for (const auto& past : attempts) {
                    UNIT_ASSERT_UNEQUAL(past.TxId, write.GetTxId());
                    UNIT_ASSERT_UNEQUAL(past.Cookie, ev->Cookie);
                }
                attempts.push_back({write.GetTxId(), ev->Cookie, {}});
            }
            UNIT_ASSERT_VALUES_EQUAL(write.GetMayHaveCommittedBefore(),
                attempts.size() > 1 && !partialPrepare && !nonFatalAbort && !coordinatorMove
                    && scenario != ECommitRetryCase::CoordinatorRestart);
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, attempts.back().Cookie);
            if (attempts.size() > 1) {
                if (const auto* previous = attempts[attempts.size() - 2].Subscriptions.FindPtr(fwd.TabletId)) {
                    UNIT_ASSERT_UNEQUAL(*previous, fwd.Options.SubscribeCookie);
                }
            }
            if (scenario == ECommitRetryCase::Overload && attempts.size() == 2 && fwd.TabletId == first) {
                // Reject T2 before it reaches the shard. The resend must still recover T1.
                if (!overloadSeqNo) {
                    overloadSeqNo = write.GetOverloadSubscribe();
                    UNIT_ASSERT(overloadSeqNo);
                    auto rejected = TResult::BuildError(first, write.GetTxId(), TStatus::STATUS_OVERLOADED, "Test overload");
                    rejected->Record.SetOverloadSubscribed(overloadSeqNo);
                    runtime.Send(new IEventHandle(buffer, ev->GetRecipientRewrite(), rejected.release(), 0, ev->Cookie), 0, true);
                    ev.Reset();
                    return;
                }
                UNIT_ASSERT(write.GetOverloadSubscribe() > overloadSeqNo);
            }
            UNIT_ASSERT(attempts.back().Subscriptions.emplace(fwd.TabletId, fwd.Options.SubscribeCookie).second);
        });

        if (scenario == ECommitRetryCase::FatalAbort) {
            const auto outcome = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), EStatus::ABORTED, outcome.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cleanup, prepared);
            return;
        }

        if (nonFatalAbort || replayBrokenLocks) {
            // Let all shards finish T1, but keep KQP from retrying until the new partitioning is visible.
            TBlockEvents<TResult> replies(runtime, [&](const auto& ev) {
                return buffer && ev->GetRecipientRewrite() == buffer && ev->Cookie == attempts.front().Cookie
                    && ev->Get()->GetStatus() != TStatus::STATUS_PREPARED;
            });
            TBlockEvents<TEvPipeCache::TEvDeliveryProblem> disconnects(runtime, [&](const auto& ev) {
                return buffer && ev->GetRecipientRewrite() == buffer;
            });
            TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(runtime, [&](const auto& ev) {
                const auto& plan = ev->Get()->Record;
                return nonFatalAbort && !attempts.empty() && IsIn(shards, plan.GetTabletID())
                    && AnyOf(plan.GetTransactions(), [&](const auto& item) { return item.GetTxId() == attempts.front().TxId; });
            });
            auto commit = kikimr.RunInThreadPool([&] { return tx->Commit().ExtractValueSync(); });
            if (nonFatalAbort) {
                // Deliver NO_DATA before the local vote. The shard propagates the non-fatal abort to its peer.
                runtime.WaitFor("T1 plan", [&] { return !plans.empty(); });
                auto vote = std::make_unique<TEvTxProcessing::TEvReadSet>(plans.front()->Get()->Record.GetStep(),
                    attempts.front().TxId, shards.back(), first, shards.back());
                vote->Record.SetFlags(NKikimrTx::TEvReadSet::FLAG_NO_DATA | NKikimrTx::TEvReadSet::FLAG_NO_ACK);
                runtime.Send(new IEventHandle(ResolveTablet(runtime, first), edge, vote.release()), 0, /* viaActorSystem */ false);
                plans.Stop().Unblock();
            }
            runtime.WaitFor("all T1 aborts", [&] { return replies.size() == shards.size(); });
            UNIT_ASSERT_UNEQUAL(replies.front()->Get()->Record.GetOrigin(), replies.back()->Get()->Record.GetOrigin());
            for (const auto& reply : replies) {
                const auto& record = reply->Get()->Record;
                const auto expected = nonFatalAbort ? TStatus::STATUS_ABORTED_NOT_FATAL
                    : record.GetOrigin() == first ? TStatus::STATUS_LOCKS_BROKEN : TStatus::STATUS_ABORTED;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), expected);
            }

            SetSplitMergePartCountLimit(&runtime, -1);
            if (scenario == ECommitRetryCase::MergeAfterNonFatalAbort) {
                WaitTxNotification(server, edge, AsyncMergeTable(server, edge, path, shards));
            } else {
                WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, first, 10u));
            }
            const auto current = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(current.size(), scenario == ECommitRetryCase::MergeAfterNonFatalAbort ? 1u : shards.size() + 1);
            UNIT_ASSERT(!IsIn(current, first));
            auto readRows = [&] {
                auto result = kikimr.RunCall([&] {
                    return client.ExecuteQuery("SELECT Key, Value FROM Items ORDER BY Key",
                        TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
                });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return FormatResultSetYson(result.GetResultSet(0));
            };
            CompareYson("[]", readRows());
            disconnects.Stop();

            THashSet<TActorId> replayingShards;
            NKqpProto::TKqpTaskExtraStats extra;
            auto stats = runtime.AddObserver<TEvKqpBuffer::TEvError>([&](auto& ev) {
                if (ev->Sender == buffer) {
                    UNIT_ASSERT(ev->Get()->Stats && ev->Get()->Stats->GetExtra().UnpackTo(&extra));
                }
            });
            // KQP keeps the first fatal error. Let both children replay the original
            // LOCKS_BROKEN before delivering the peer's less specific abort.
            TBlockEvents<TResult> peer(runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (!replayBrokenLocks || ev->GetRecipientRewrite() != buffer || record.GetStatus() == TStatus::STATUS_PREPARED) {
                    return false;
                }
                if (record.GetStatus() == TStatus::STATUS_LOCKS_BROKEN) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, attempts.at(1).Cookie);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), attempts.front().TxId);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetOrigin(), first);
                    UNIT_ASSERT(replayingShards.insert(ev->Sender).second);
                }
                return record.GetOrigin() == shards.back();
            });
            // Both split children must vote, including the one with no rows in the write set.
            THashSet<ui64> senders, receivers;
            auto votes = runtime.AddObserver<TEvTxProcessing::TEvReadSet>([&](auto& ev) {
                const auto& record = ev->Get()->Record;
                if (!splitElectsArbiter || attempts.size() != 2 || record.GetTxId() != attempts.back().TxId
                        || record.GetReadSet().empty()) {
                    return;
                }
                UNIT_ASSERT(record.GetTabletSource() == retryArbiter || record.GetTabletDest() == retryArbiter);
                senders.insert(record.GetTabletSource());
                receivers.insert(record.GetTabletDest());
            });
            if (splitElectsArbiter) {
                TBlockEvents<TEvTxProcessing::TEvReadSet> lastVote(runtime, [&](const auto& ev) {
                    const auto& record = ev->Get()->Record;
                    // The right child has no writes. If it is the arbiter, hold the left child's vote instead.
                    const ui64 voter = current[1] == retryArbiter ? current[0] : current[1];
                    return attempts.size() == 2 && record.GetTxId() == attempts.back().TxId
                        && record.GetTabletSource() == voter && record.GetTabletDest() == retryArbiter
                        && !record.GetReadSet().empty();
                });
                replies.Stop().Unblock();
                runtime.WaitFor("last vote blocked", [&] { return !lastVote.empty(); }, TDuration::Seconds(30));
                auto* arbiter = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, retryArbiter)));
                UNIT_ASSERT(arbiter);
                const auto& blocked = lastVote.front()->Get()->Record;
                runtime.WaitFor("arbiter waiting only for the blocked vote", [&] {
                    UNIT_ASSERT(!senders.contains(retryArbiter));
                    const auto* info = arbiter->GetVolatileTxManager().FindByTxId(blocked.GetTxId());
                    return info && info->AddCommitted && info->Participants.size() == 1
                        && info->Participants.contains(blocked.GetTabletSource());
                }, TDuration::Seconds(30));
                runtime.SimulateSleep(TDuration::MilliSeconds(10));
                UNIT_ASSERT(!senders.contains(retryArbiter));
                UNIT_ASSERT(!commit.IsReady() && cleanup.empty());
                lastVote.Stop().Unblock();
            } else if (nonFatalAbort) {
                replies.Stop().Unblock();
            } else {
                // Lose both fatal replies. The original shard is gone, the other one has completed T1.
                for (ui64 shard : shards) {
                    runtime.Send(IEventHandle::Create(buffer, MakePipePerNodeCacheID(false),
                        NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(shard, /* connected */ shard != first,
                            /* notDelivered */ shard == first, /* isDeleted */ shard == first),
                        0, attempts.front().Subscriptions.at(shard)), 0, true);
                }
                runtime.WaitFor("both children replayed LOCKS_BROKEN", [&] { return replayingShards.size() == 2; });
                peer.Stop().Unblock();
            }
            const auto outcome = runtime.WaitFuture(commit, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), nonFatalAbort ? EStatus::SUCCESS : EStatus::ABORTED,
                outcome.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(attempts.back().Subscriptions.size(), current.size());
            for (ui64 shard : current) {
                UNIT_ASSERT(attempts.back().Subscriptions.contains(shard));
                UNIT_ASSERT(cleanup.contains(shard));
            }
            if (replayBrokenLocks) {
                UNIT_ASSERT_C(HasIssue(outcome.GetIssues(), NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED,
                    [&](const auto& issue) { return issue.GetMessage().contains(path); }), outcome.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(extra.GetLockStats().GetBrokenAsVictim(), 1);
            }
            if (splitElectsArbiter) {
                UNIT_ASSERT(IsIn(current, retryArbiter));
                const THashSet<ui64> expected(current.begin(), current.end());
                UNIT_ASSERT_VALUES_EQUAL(senders, expected);
                UNIT_ASSERT_VALUES_EQUAL(receivers, expected);
                CompareYson("[[1u;10u];[1100000000u;20u];[2200000000u;30u];[3500000000u;40u]]", readRows());
            } else {
                CompareYson(nonFatalAbort ? "[[1u;10u];[3000000000u;20u]]" : "[]", readRows());
            }
            if (withCdc) {
                writes.Remove();
                execute("UPSERT INTO Items (Key, Value) VALUES (1u, 11u), (3000000000u, 21u)",
                    TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx());
                CheckCommitRetryCdc(kikimr);
            }
            return;
        }

        const bool replayFirstAttempt = enabled && !coordinatorRestart && !partialPrepare;
        // Hold proposals until the test has checked the PREPARE or simulated a coordinator failure.
        TBlockEvents<TEvPipeCache::TEvForward> proposals(runtime, [&](const auto& ev) {
            return ev->Sender == buffer && ev->Get()->Ev->Type() == TEvTxProxy::TEvProposeTransaction::EventType
                && ((scenario == ECommitRetryCase::Reattach && attempts.size() == 2) || coordinatorRestart || partialPrepare);
        });
        THashMap<ui64, size_t> replayed;
        TKqpCounters counters(runtime.GetAppData().Counters);
        i64 localBeforeReplay = 0;
        size_t lost = 0;
        bool peerFinished = false;
        bool overloadDelivered = false;
        TBlockEvents<TResult> results(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (!buffer || ev->GetRecipientRewrite() != buffer || record.GetStatus() == TStatus::STATUS_PREPARED) {
                return false;
            }
            const auto& current = attempts.back();
            if (ev->Cookie != current.Cookie) {
                return false;
            }
            if (scenario == ECommitRetryCase::Overload && record.GetStatus() == TStatus::STATUS_OVERLOADED) {
                overloadDelivered = true;
                return false;
            }
            if (record.GetStatus() == TStatus::STATUS_COMPLETED) {
                const auto winner = replayFirstAttempt ? attempts.front().TxId : current.TxId;
                UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), winner);
                if (record.GetTxId() != current.TxId) {
                    ++replayed[record.GetOrigin()];
                }
                if (record.GetOrigin() == first || scenario == ECommitRetryCase::Merge) {
                    if (attempts.size() == 1 || (scenario == ECommitRetryCase::LostHistory && attempts.size() == 2)) {
                        ++lost;
                        return true;
                    }
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), TStatus::STATUS_ABORTED_NOT_FATAL);
                UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), current.TxId);
                peerFinished |= record.GetOrigin() == shards.back();
            }
            return scenario == ECommitRetryCase::Reattach && record.GetOrigin() == first;
        });
        // Hold real pipe notifications until the new partitioning is visible to KQP.
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> disconnects(runtime, [&](const auto& ev) {
            return buffer && ev->GetRecipientRewrite() == buffer;
        });
        auto commit = kikimr.RunInThreadPool([&] { return tx->Commit().ExtractValueSync(); });
        auto disconnect = [&](const TAttempt& attempt, ui64 tabletId) {
            runtime.Send(IEventHandle::Create(buffer, MakePipePerNodeCacheID(false),
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(tabletId, false), 0, attempt.Subscriptions.at(tabletId)), 0, true);
        };
        if (partialPrepare) {
            // Let A prepare in each attempt, but hold both of B's PREPARED replies.
            THashSet<ui64> preparedOnFirst;
            TBlockEvents<TResult> delayed(runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (ev->GetRecipientRewrite() != buffer || record.GetStatus() != TStatus::STATUS_PREPARED) {
                    return false;
                }
                if (record.GetOrigin() == first) {
                    preparedOnFirst.insert(record.GetTxId());
                    return false;
                }
                return record.GetOrigin() == shards.back();
            });
            runtime.WaitFor("A prepared T1, B's reply held", [&] {
                return !delayed.empty() && preparedOnFirst.contains(attempts.front().TxId);
            }, TDuration::Seconds(30));
            bool cancelled = false;
            auto cancels = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                const auto& fwd = *ev->Get();
                if (ev->Sender == buffer && fwd.TabletId == first
                        && fwd.Ev->Type() == TEvDataShard::TEvCancelTransactionProposal::EventType) {
                    const auto& cancel = static_cast<const TEvDataShard::TEvCancelTransactionProposal&>(*fwd.Ev);
                    UNIT_ASSERT_VALUES_EQUAL(cancel.Record.GetTxId(), attempts.front().TxId);
                    cancelled = true;
                }
            });
            disconnects.Stop();
            disconnect(attempts.front(), shards.back());
            runtime.WaitFor("A prepared T2, B's reply held", [&] {
                return attempts.size() == 2 && delayed.size() == 2 && preparedOnFirst.contains(attempts.back().TxId);
            }, TDuration::Seconds(30));
            UNIT_ASSERT(cancelled);
            UNIT_ASSERT_VALUES_EQUAL(delayed.front()->Get()->Record.GetTxId(), attempts.front().TxId);
            // The late T1 reply cannot complete T2's prepare or trigger a proposal for T1.
            delayed.Unblock(1);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(proposals.empty());
            delayed.Stop().Unblock();
            runtime.WaitFor("T2 proposal", [&] { return !proposals.empty(); }, TDuration::Seconds(30));
            const auto& proposal = static_cast<const TEvTxProxy::TEvProposeTransaction&>(*proposals.front()->Get()->Ev);
            UNIT_ASSERT_VALUES_EQUAL(proposal.Record.GetTransaction().GetTxId(), attempts.back().TxId);
            proposals.Stop().Unblock();
        } else if (coordinatorMove) {
            runtime.WaitFor("first proposal", [&] { return !proposals.empty(); });
            const ui64 coordinator = proposals.front()->Get()->TabletId;
            const auto oldSys = ResolveTablet(runtime, coordinator, 0, /* sysTablet */ true);
            const auto oldLeader = ResolveTablet(runtime, coordinator);
            UNIT_ASSERT_VALUES_EQUAL(oldLeader.NodeId(), runtime.GetNodeId(0));

            // Let the proposal pass through the pipe, then deliver it during graceful shutdown.
            TBlockEvents<TEvTxProxy::TEvProposeTransaction> incoming(runtime, [&](const auto& ev) {
                return ev->GetRecipientRewrite() == oldLeader && ev->Get()->Record.GetTransaction().GetTxId() == attempts.front().TxId;
            });
            proposals.Unblock(1);
            runtime.WaitFor("proposal at the old coordinator", [&] { return !incoming.empty(); });
            TBlockEvents<TEvTablet::TEvTabletStopped> stopped(runtime, [&](const auto& ev) {
                return ev->Sender == oldLeader;
            });
            runtime.Send(oldSys, edge, new TEvTablet::TEvTabletStop(coordinator, TEvTablet::TEvTabletStop::ReasonStop));
            runtime.WaitFor("coordinator stopping", [&] { return !stopped.empty(); });
            incoming.Stop().Unblock();
            runtime.WaitFor("retry after StatusRestarting", [&] { return !proposals.empty(); });

            // The root coordinator is bootstrapped outside Hive. Suppress its automatic
            // restart on node 0 and boot the same tablet on node 1.
            TBlockEvents<TEvTablet::TEvTabletDead> restart(runtime, [&](const auto& ev) {
                return ev->Sender == oldSys && ev->GetRecipientRewrite() != oldLeader;
            });
            stopped.Stop().Unblock();
            runtime.WaitFor("old coordinator stopped", [&] { return !restart.empty(); });
            TBlockEvents<TEvTablet::TEvReady> ready(runtime, [&](const auto& ev) {
                return ev->Get()->TabletID == coordinator;
            });
            CreateTestBootstrapper(runtime, CreateTestTabletInfo(coordinator, TTabletTypes::Coordinator),
                &CreateFlatTxCoordinator, /* nodeIndex */ 1);
            runtime.WaitFor("coordinator ready on node 1", [&] { return !ready.empty(); });
            const auto newLeader = ready.front()->Get()->UserTabletActor;
            UNIT_ASSERT_VALUES_EQUAL(newLeader.NodeId(), runtime.GetNodeId(1));
            ready.Stop().Unblock();
            InvalidateTabletResolverCache(runtime, coordinator);
            UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(runtime, coordinator), newLeader);
            using TProposalStatus = TEvTxProxy::TEvProposeTransactionStatus;
            TBlockEvents<TProposalStatus> accepted(runtime, [&](const auto& ev) {
                return ev->Sender == newLeader && ev->Get()->Record.GetTxId() == attempts.back().TxId
                    && ev->Get()->GetStatus() == TProposalStatus::EStatus::StatusAccepted;
            });
            disconnects.Stop().Unblock();
            proposals.Stop().Unblock();
            runtime.WaitFor("retry accepted by the new coordinator", [&] { return !accepted.empty(); });
            accepted.Stop().Unblock();
        } else if (coordinatorRestart) {
            runtime.WaitFor("first proposal", [&] { return !proposals.empty(); });
            const auto coordinator = proposals.front()->Get()->TabletId;
            const auto subscription = proposals.front()->Get()->Options.SubscribeCookie;
            proposals.clear();
            if (scenario == ECommitRetryCase::DelayedCoordinatorRestart) {
                // T1's outcome is still unknown when T2 starts. Its late refusal must not cancel T2.
                disconnects.Stop();
                runtime.Send(IEventHandle::Create(buffer, MakePipePerNodeCacheID(false),
                    NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(coordinator, false), 0, subscription), 0, true);
                runtime.WaitFor("second proposal", [&] { return !proposals.empty(); });
            }
            runtime.Send(buffer, edge, new TEvTxProxy::TEvProposeTransactionStatus(
                TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting, attempts.front().TxId, 0));
            if (scenario == ECommitRetryCase::CoordinatorRestart) {
                runtime.WaitFor("second proposal", [&] { return !proposals.empty(); });
            }
            proposals.Stop().Unblock();
        } else if (enabled) {
            runtime.WaitFor("lost commit replies", [&] { return lost == (scenario == ECommitRetryCase::Merge ? 2u : 1u); });
            if (scenario == ECommitRetryCase::ResolveFailure) {
                // T1 committed, but KQP lost one reply. Fail the resolve before T2 can prepare.
                size_t failures = 0;
                auto failResolve = runtime.AddObserver<TEvTxProxySchemeCache::TEvResolveKeySetResult>([&](auto& ev) {
                    auto& request = *ev->Get()->Request;
                    if (request.ResultSet.size() == 1) {
                        const auto& partitions = request.ResultSet.front().KeyDescription->Partitioning;
                        if (partitions && partitions->Size() && partitions->begin()->ShardId == first) {
                            request.ErrorCount = 1;
                            ++failures;
                        }
                    }
                });
                disconnects.Stop();
                disconnect(attempts.front(), first);
                const auto outcome = runtime.WaitFuture(commit, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), EStatus::UNDETERMINED, outcome.GetIssues().ToString());
                UNIT_ASSERT_C(AnyOf(outcome.GetIssues(), [](const auto& issue) {
                    return issue.GetCode() == NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN
                        && AnyOf(issue.GetSubIssues(), [](const auto& cause) {
                            return cause->GetCode() == NYql::TIssuesIds::KIKIMR_SCHEME_ERROR;
                        });
                }), outcome.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(failures, 2);
                UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 1);
                return;
            }
            // A replay must not overwrite a later write, even on a new tablet.
            auto later = kikimr.RunCall([&] {
                return client.ExecuteQuery("UPSERT INTO Items (Key, Value) VALUES (1u, 11u)",
                    TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(later.IsSuccess(), later.GetIssues().ToString());
            SetSplitMergePartCountLimit(&runtime, -1);
            if (scenario == ECommitRetryCase::Split) {
                WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, first, 10u));
            } else if (scenario == ECommitRetryCase::Merge) {
                WaitTxNotification(server, edge, AsyncMergeTable(server, edge, path, shards));
            } else if (scenario == ECommitRetryCase::Move) {
                const auto node = ResolveTablet(runtime, first).NodeId();
                runtime.SendToPipe(runtime.GetAppData().DomainsInfo->GetHive(), edge,
                    new TEvHive::TEvDrainNode(node), 0, GetPipeConfigWithRetries());
                UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(edge, TDuration::Seconds(30)));
                InvalidateTabletResolverCache(runtime, first);
                UNIT_ASSERT_UNEQUAL(ResolveTablet(runtime, first).NodeId(), node);
            }
            disconnects.Stop();
            disconnect(attempts.front(), first);
            if (scenario == ECommitRetryCase::Merge) {
                disconnect(attempts.front(), shards.back());
            }
            if (scenario == ECommitRetryCase::Overload) {
                runtime.WaitFor("T2 rejected with an overload subscription", [&] { return overloadDelivered; });
                runtime.SimulateSleep(TDuration::MilliSeconds(1));
                UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 2);
                UNIT_ASSERT(!attempts.back().Subscriptions.contains(first));
                UNIT_ASSERT(attempts.back().Subscriptions.contains(shards.back()));

                const auto preparesBefore = counters.WriteActorPrepareWrites->Val();
                const auto sizesBefore = counters.WriteActorWritesSizeHistogram->Snapshot()->Value(0);
                const auto operationsBefore = counters.WriteActorWritesOperationsHistogram->Snapshot()->Value(0);
                runtime.Send(new IEventHandle(buffer, edge, new TEvDataShard::TEvOverloadReady(first, overloadSeqNo)), 0, true);
                runtime.WaitFor("T2 PREPARE resent after OverloadReady", [&] { return attempts[1].Subscriptions.contains(first); });
                UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorPrepareWrites->Val() - preparesBefore, 1);
                UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorWritesSizeHistogram->Snapshot()->Value(0) - sizesBefore, 1);
                UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorWritesOperationsHistogram->Snapshot()->Value(0) - operationsBefore, 1);
            }
            if (scenario == ECommitRetryCase::Reattach) {
                runtime.WaitFor("second proposal", [&] { return !proposals.empty(); });
                runtime.SimulateSleep(TDuration::MilliSeconds(1));
                results.clear();
                const ui64 secondTxId = attempts.back().TxId;
                TBlockEvents<TEvDataShard::TEvProposeTransactionAttachResult> attach(runtime, [&](const auto& ev) {
                    return ev->GetRecipientRewrite() == buffer && ev->Get()->Record.GetTxId() == secondTxId;
                });
                disconnect(attempts.back(), first);
                runtime.WaitFor("attach to prepared T2", [&] { return !attach.empty(); }, TDuration::Seconds(30));
                const auto& ack = attach.front();
                UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), NKikimrProto::OK);
                const ui64 firstAttachCookie = ack->Cookie;
                // Old NODATA with the same attach cookie must not close T2's stream.
                runtime.Send(new IEventHandle(buffer, ack->Sender, new TEvDataShard::TEvProposeTransactionAttachResult(
                    first, attempts.front().TxId, NKikimrProto::NODATA), 0, firstAttachCookie), 0, true);
                disconnect(attempts.front(), first);
                // Inject a stale NODATA for the same TxId. The newer attach cookie
                // must prevent this reply from closing the current attempt's stream.
                ack->Get()->Record.SetStatus(NKikimrProto::NODATA);
                disconnect(attempts.back(), first);
                runtime.WaitFor("second attach to T2", [&] { return attach.size() == 2; }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(attach.back()->Get()->Record.GetStatus(), NKikimrProto::OK);
                const ui64 secondAttachCookie = attach.back()->Cookie;
                UNIT_ASSERT_UNEQUAL(secondAttachCookie, firstAttachCookie);
                attach.Unblock();
                // A successful attach must reset the four-second reattach deadline.
                runtime.SimulateSleep(TDuration::Seconds(5));
                UNIT_ASSERT(attach.empty());
                disconnect(attempts.back(), first);
                runtime.WaitFor("attach after the previous deadline", [&] { return !attach.empty(); }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(attach.front()->Get()->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_UNEQUAL(attach.front()->Cookie, secondAttachCookie);
                attach.Stop().Unblock();
                localBeforeReplay = counters.WriteActorLocalShardWrites->Val();
                proposals.Stop().Unblock();
                runtime.WaitFor("peer finished and first shard's replies held", [&] {
                    return peerFinished && results.size() == 2;
                });
                runtime.SimulateSleep(TDuration::MilliSeconds(200));
                UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 2);
                UNIT_ASSERT(!commit.IsReady());
                results.Stop().Unblock();
            }
        }

        const auto outcome = runtime.WaitFuture(commit, TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL_C(outcome.GetStatus(), EStatus::SUCCESS, outcome.GetIssues().ToString());
        UNIT_ASSERT(prepared.contains(first) && prepared.contains(shards.back()));
        if (enabled) {
            UNIT_ASSERT_VALUES_EQUAL(attempts.size(), scenario == ECommitRetryCase::LostHistory ? 3u : 2u);
            const auto current = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(attempts.back().Subscriptions.size(), current.size());
            for (ui64 shardId : current) {
                UNIT_ASSERT(attempts.back().Subscriptions.contains(shardId));
                UNIT_ASSERT(cleanup.contains(shardId));
            }
            if (scenario == ECommitRetryCase::Reattach) {
                // Both shards replay T1, but only their two final T2 replies count as writes.
                UNIT_ASSERT_VALUES_EQUAL(counters.WriteActorLocalShardWrites->Val() - localBeforeReplay, 2);
            } else if (scenario == ECommitRetryCase::Split || scenario == ECommitRetryCase::LostHistory) {
                UNIT_ASSERT_VALUES_EQUAL(replayed[first], 2);
            } else if (scenario == ECommitRetryCase::Merge) {
                UNIT_ASSERT_VALUES_EQUAL(current.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(replayed[first], 1);
                UNIT_ASSERT_VALUES_EQUAL(replayed[shards.back()], 1);
            }
        }
        auto rows = execute("SELECT Key, Value FROM Items ORDER BY Key", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx());
        CompareYson(replayFirstAttempt
            ? "[[1u;11u];[3000000000u;20u]]" : "[[1u;10u];[3000000000u;20u]]", FormatResultSetYson(rows.GetResultSet(0)));
    }

    Y_UNIT_TEST(CommitRetryDisabled) { CheckDistributedCommitRetry(ECommitRetryCase::Disabled); }
    Y_UNIT_TEST(CommitRetryFatalAbortCleanup) { CheckDistributedCommitRetry(ECommitRetryCase::FatalAbort); }
    Y_UNIT_TEST(CommitRetryPartialPrepare) { CheckDistributedCommitRetry(ECommitRetryCase::PartialPrepare); }
    Y_UNIT_TEST(CommitRetryOverloadedPrepare) { CheckDistributedCommitRetry(ECommitRetryCase::Overload); }
    Y_UNIT_TEST(CommitRetryReattach) { CheckDistributedCommitRetry(ECommitRetryCase::Reattach); }
    Y_UNIT_TEST(CommitRetryLostHistory) { CheckDistributedCommitRetry(ECommitRetryCase::LostHistory); }
    Y_UNIT_TEST(CommitRetryResolveFailure) { CheckDistributedCommitRetry(ECommitRetryCase::ResolveFailure); }
    Y_UNIT_TEST(CommitRetryMove) { CheckDistributedCommitRetry(ECommitRetryCase::Move); }
    Y_UNIT_TEST(CommitRetrySplit) { CheckDistributedCommitRetry(ECommitRetryCase::Split); }
    Y_UNIT_TEST(CommitRetryMerge) { CheckDistributedCommitRetry(ECommitRetryCase::Merge); }
    Y_UNIT_TEST(CommitRetrySplitAfterNonFatalAbort) { CheckDistributedCommitRetry(ECommitRetryCase::SplitAfterNonFatalAbort); }
    Y_UNIT_TEST(CommitRetrySplitElectsArbiter) { CheckDistributedCommitRetry(ECommitRetryCase::SplitElectsArbiter); }
    Y_UNIT_TEST(CommitRetrySplitAfterNonFatalAbortWithCdc) {
        return; // TODO: Re-enable once split transfers pending CDC records with locks after a non-fatal abort.
        CheckDistributedCommitRetry(ECommitRetryCase::SplitAfterNonFatalAbortWithCdc);
    }
    Y_UNIT_TEST(CommitRetryMergeAfterNonFatalAbort) { CheckDistributedCommitRetry(ECommitRetryCase::MergeAfterNonFatalAbort); }
    Y_UNIT_TEST(CommitRetryReplaysBrokenLocksAfterSplit) { CheckDistributedCommitRetry(ECommitRetryCase::ReplayBrokenLocksAfterSplit); }
    Y_UNIT_TEST(CommitRetryCoordinatorMove) { CheckDistributedCommitRetry(ECommitRetryCase::CoordinatorMove); }
    Y_UNIT_TEST(CommitRetryCoordinatorRestart) { CheckDistributedCommitRetry(ECommitRetryCase::CoordinatorRestart); }
    Y_UNIT_TEST(CommitRetryDelayedCoordinatorRestart) { CheckDistributedCommitRetry(ECommitRetryCase::DelayedCoordinatorRestart); }

    // "UPSERT INTO `<table>` (Key, Value) VALUES (1u, "V1"), ..., (<maxKey>, "V<maxKey>"),
    // (3000000000u, "Big")" — the Big key belongs to the second shard of the two-shard
    // tables used by the tests below.
    static TString BuildKvUpsertQuery(const TString& table, const ui32 maxKey) {
        TStringBuilder upsert;
        upsert << "UPSERT INTO `" << table << "` (Key, Value) VALUES ";
        for (ui32 key = 1; key <= maxKey; ++key) {
            if (key > 1) {
                upsert << ", ";
            }
            upsert << "(" << key << "u, \"V" << key << "\")";
        }
        upsert << ", (3000000000u, \"Big\")";
        return upsert;
    }

    // The expected yson of "SELECT Key, Value ... WHERE Key IN (1..maxKey, Big)
    // ORDER BY Key": [[1u;["V1"]];...;[maxKey;["V<maxKey>"]];[3000000000u;["Big"]]],
    // with optional per-key value overrides.
    static TString BuildExpectedKvYson(const ui32 maxKey, const THashMap<ui32, TString>& valueOverrides = {}) {
        TStringBuilder yson;
        yson << "[";
        for (ui32 key = 1; key <= maxKey; ++key) {
            if (key > 1) {
                yson << ";";
            }
            TString value = TStringBuilder() << "V" << key;
            const auto overrideIt = valueOverrides.find(key);
            if (overrideIt != valueOverrides.end()) {
                value = overrideIt->second;
            }
            yson << "[" << key << "u;[\"" << value << "\"]]";
        }
        yson << ";[3000000000u;[\"Big\"]]]";
        return yson;
    }

    // Wire-level observation state for the uncommitted-write (WriteSeqNum) split/merge
    // tests: captures TEvWrite operations (WriteSeqNum, full Ancestors and derived Owner per
    // destination), prepare messages (attached ancestor locks, ReceivingShards) and
    // duplicate TEvWriteResults; optionally suppresses the results of chosen tablets
    // (the write stays applied on the shard, the batch stays pending) and holds the
    // first data EvWrite to chosen tablets instead of delivering it. Installed as the
    // runtime observer for the whole test; the test thread reads the captures under
    // the same mutex. InitialShards / SuppressResultsFrom / CookieTablet must be
    // configured before the observer is installed and are not modified afterwards;
    // HoldWritesTo may be modified later under Mutex. The write actor's SelfId is
    // captured from the first observed data EvWrite.
    struct TUncommittedWriteWire {
        mutable TMutex Mutex;
        // Tablets existing before the partitioning change; data EvWrites to any other
        // tablet are counted in NewShardSends.
        THashSet<ui64> InitialShards;
        // Hide every TEvWriteResult of these tablets.
        THashSet<ui64> SuppressResultsFrom;
        // Hold the first data EvWrite (one that carries rows) to a tablet from this set
        // instead of delivering it; the test re-delivers the held event later. Empty
        // chain-carrying re-routed batches are never held.
        THashSet<ui64> HoldWritesTo;
        std::unique_ptr<IEventHandle> HeldWrite;
        ui64 HeldWriteTablet = 0;
        // Track the send cookies of data EvWrites to this tablet (surviving-shard
        // re-send check); Max<ui64>() disables the tracking.
        ui64 CookieTablet = Max<ui64>();
        THashSet<ui64> ObservedCookies;

        std::atomic<ui64> NewShardSends{0};
        std::atomic<ui64> SuppressedAckCompleted{0};

        // The SelfId of the write actor that sent the first observed data EvWrite
        // (the Sender of the TEvPipeCache::TEvForward to the pipe cache).
        TActorId WriteActorId;

        TActorId WriteActorIdSnapshot() const {
            with_lock(Mutex) {
                return WriteActorId;
            }
        }

        // (destination, WriteSeqNum, Owner, rows, Ancestors) of every data-mode operation.
        // Rows come from the operation payload (0 for the empty re-routed batches that
        // only carry the write chain).
        TVector<std::tuple<ui64, ui64, ui64, ui64, TVector<ui64>>> WriteOps;
        // Prepare destination -> DataShards of the attached ancestor locks.
        THashMap<ui64, THashSet<ui64>> PrepareAncestorLocks;
        // Prepare destination -> the ReceivingShards list of the prepare message.
        THashMap<ui64, THashSet<ui64>> PrepareReceivingShards;
        // Every observed TEvWriteResult with the write chain entries it echoes.
        struct TWriteResultInfo {
            ui64 Origin = 0;
            NKikimrDataEvents::TEvWriteResult::EStatus Status =
                NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED;
            // (DataShard, WriterIndex, WriteSeqNum) of every echoed TxLock chain entry.
            TVector<std::tuple<ui64, ui64, ui64>> ChainEntries;
        };
        TVector<TWriteResultInfo> WriteResults;

        TTestActorRuntime::EEventAction Observe(TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                auto* fwd = ev->Get<TEvPipeCache::TEvForward>();
                if (fwd->Ev && fwd->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                    return ObserveWrite(ev, *fwd);
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                return ObserveWriteResult(ev);
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        }

        TVector<std::tuple<ui64, ui64, ui64, ui64, TVector<ui64>>> WriteOpsSnapshot() const {
            TVector<std::tuple<ui64, ui64, ui64, ui64, TVector<ui64>>> result;
            with_lock(Mutex) {
                result = WriteOps;
            }
            return result;
        }

        THashSet<ui64> ObservedCookiesSnapshot() const {
            THashSet<ui64> result;
            with_lock(Mutex) {
                result = ObservedCookies;
            }
            return result;
        }

        THashMap<ui64, THashSet<ui64>> PrepareAncestorsSnapshot() const {
            THashMap<ui64, THashSet<ui64>> result;
            with_lock(Mutex) {
                result = PrepareAncestorLocks;
            }
            return result;
        }

        THashMap<ui64, THashSet<ui64>> PrepareReceivingSnapshot() const {
            THashMap<ui64, THashSet<ui64>> result;
            with_lock(Mutex) {
                result = PrepareReceivingShards;
            }
            return result;
        }

        TVector<TWriteResultInfo> WriteResultsSnapshot() const {
            TVector<TWriteResultInfo> result;
            with_lock(Mutex) {
                result = WriteResults;
            }
            return result;
        }

    private:
        TTestActorRuntime::EEventAction ObserveWrite(TAutoPtr<IEventHandle>& ev, TEvPipeCache::TEvForward& fwd) {
            // The type of the inner event was checked by the caller.
            const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*fwd.Ev).Record;
            const bool isPrepare = record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_PREPARE
                || record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE;
            if (isPrepare) {
                with_lock(Mutex) {
                    auto& ancestors = PrepareAncestorLocks[fwd.TabletId];
                    for (const auto& lock : record.GetLocks().GetLocks()) {
                        if (lock.GetDataShard() != fwd.TabletId) {
                            ancestors.insert(lock.GetDataShard());
                        }
                    }
                    auto& receiving = PrepareReceivingShards[fwd.TabletId];
                    for (const ui64 shardId : record.GetLocks().GetReceivingShards()) {
                        receiving.insert(shardId);
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            // Failed commit sends lock-only rollback requests to new tablets.
            // They carry no data and must not count as write-chain resends.
            if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            if (!InitialShards.contains(fwd.TabletId)) {
                NewShardSends++;
            }
            bool hasRows = false;
            bool hold = false;
            with_lock(Mutex) {
                if (WriteActorId == TActorId()) {
                    WriteActorId = ev->Sender;
                }
                for (const auto& op : record.GetOperations()) {
                    ui64 rows = 0;
                    if (op.HasPayloadIndex()) {
                        ::NKikimr::NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> payloadReader(
                            static_cast<const NEvents::TDataEvents::TEvWrite&>(*fwd.Ev));
                        TSerializedCellMatrix matrix;
                        if (TSerializedCellMatrix::TryParse(payloadReader.GetDataFromPayload(op.GetPayloadIndex()), matrix)) {
                            rows = matrix.GetRowCount();
                        }
                    }
                    hasRows = hasRows || rows > 0;
                    WriteOps.emplace_back(
                        fwd.TabletId,
                        op.GetWriteSeqNum().GetWriteSeqNum(),
                        (op.AncestorsSize() ? op.GetAncestors(0) : fwd.TabletId),
                        rows,
                        TVector<ui64>(op.GetAncestors().begin(), op.GetAncestors().end()));
                }
                if (CookieTablet == fwd.TabletId) {
                    ObservedCookies.insert(ev->Cookie);
                }
                hold = HoldWritesTo.contains(fwd.TabletId) && !HeldWrite && hasRows;
                if (hold) {
                    HeldWrite.reset(ev.Release());
                    HeldWriteTablet = fwd.TabletId;
                }
            }
            return hold
                ? TTestActorRuntime::EEventAction::DROP
                : TTestActorRuntime::EEventAction::PROCESS;
        }

        TTestActorRuntime::EEventAction ObserveWriteResult(TAutoPtr<IEventHandle>& ev) {
            const auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
            const ui64 origin = record.GetOrigin();
            bool suppress = false;
            with_lock(Mutex) {
                TWriteResultInfo& info = WriteResults.emplace_back();
                info.Origin = origin;
                info.Status = record.GetStatus();
                for (const auto& lock : record.GetTxLocks()) {
                    for (const auto& seqNum : lock.GetWriteSeqNums()) {
                        info.ChainEntries.emplace_back(
                            lock.GetDataShard(), seqNum.GetWriterIndex(), seqNum.GetWriteSeqNum());
                    }
                }
                suppress = SuppressResultsFrom.contains(origin);
            }
            if (suppress) {
                if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                    SuppressedAckCompleted++;
                }
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        }
    };

    // A partition change (split) during an in-flight Inconsistent (streaming) write
    // must affect only the removed and the resulting new shards. The old shard's
    // pending batches are re-routed to the new shards; the in-flight write of a
    // shard whose tablet id survived must stay untouched (its batch is kept unacked
    // for the duration, and re-sending it would surface a new message cookie after
    // the old central v1 `ReshardData()` wipes all shard state).
    class TInconsistentWritePartitioningChangeRoutesOnlyDeletedShards : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            // The split re-route relies on paced retries against the removed shard;
            // keep the backoff short so the re-resolve rounds stay fast.
            auto& writeActorSettings = *settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
            writeActorSettings.SetStartRetryDelayMs(100);
            writeActorSettings.SetMaxRetryDelayMs(1000);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKV` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKV");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKV to have 2 shards");
            const ui64 splitShard = shards[0];
            const ui64 unaffectedShard = shards[1];
            THashSet<ui64> initialShards(shards.begin(), shards.end());

            std::unique_ptr<IEventHandle> heldSplitShardWrite;
            TMutex cookiesMutex;
            THashSet<ui64> observedS2Cookies;
            std::atomic<ui64> newShardSends{0};
            bool queryRequestPatched = false;

            auto observer = [&](TAutoPtr<IEventHandle>& ev) -> TTestActorRuntime::EEventAction {
                // IsStreamingQuery=true makes the sink compile with InconsistentTx=true.
                if (!queryRequestPatched &&
                    ev->GetTypeRewrite() == TEvKqp::TEvQueryRequest::EventType) {
                    queryRequestPatched = true;
                    auto* req = ev->Get<TEvKqp::TEvQueryRequest>();
                    auto userCtx = MakeIntrusive<TUserRequestContext>("", "/Root", "");
                    userCtx->IsStreamingQuery = true;
                    req->SetUserRequestContext(std::move(userCtx));
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                    auto* fwd = ev->Get<TEvPipeCache::TEvForward>();
                    if (fwd->Ev && fwd->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                        if (fwd->TabletId == splitShard && !heldSplitShardWrite) {
                            // Keep the split-shard batch uncommitted: it pins the query
                            // open while the split runs and, once re-delivered to the
                            // removed tablet, forces the re-resolve that re-routes it.
                            heldSplitShardWrite.reset(ev.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        if (fwd->TabletId == unaffectedShard) {
                            with_lock(cookiesMutex) {
                                observedS2Cookies.insert(ev->Cookie);
                            }
                        }
                        if (!initialShards.contains(fwd->TabletId)) {
                            newShardSends++;
                        }
                    }
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

                return TTestActorRuntime::EEventAction::PROCESS;
            };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            TStringBuilder upsert;
            upsert << "UPSERT INTO `/Root/SplitKV` (Key, Value) VALUES ";
            for (ui32 key = 1; key <= 20; ++key) {
                if (key > 1) {
                    upsert << ", ";
                }
                upsert << "(" << key << "u, \"V" << key << "\")";
            }
            upsert << ", (3000000000u, \"Big\")";

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(TString(upsert)), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    bool s2Seen = false;
                    with_lock(cookiesMutex) {
                        s2Seen = !observedS2Cookies.empty();
                    }
                    return heldSplitShardWrite.get() != nullptr && s2Seen;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(heldSplitShardWrite.get() != nullptr, "no write to the split shard was observed");
            }

            THashSet<ui64> initialS2Cookies;
            with_lock(cookiesMutex) {
                initialS2Cookies = observedS2Cookies;
            }
            UNIT_ASSERT_C(!initialS2Cookies.empty(), "no write to the unaffected shard was observed");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Split the shard that owns the small keys: it is replaced by two new
            // shards, while the big-key shard (tablet id) survives untouched.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKV", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            // Re-deliver the intercepted write to the split-shard tablet id: it is gone
            // after the split, so the delivery fails and the write actor falls back to
            // re-resolve. The controller re-routes the batch to the new shards.
            runtime.Send(heldSplitShardWrite.release());

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return newShardSends > 0;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                // Persistently failing writes to the removed shard drive the re-resolve;
                // the re-route then writes to the brand-new shard tablet ids.
                UNIT_ASSERT_C(newShardSends > 0,
                    "no write was re-routed to the new shards after the split");
            }

            {
                with_lock(cookiesMutex) {
                    for (const ui64 cookie : observedS2Cookies) {
                        UNIT_ASSERT_C(initialS2Cookies.contains(cookie),
                            "the unaffected shard was re-written after the partitioning change");
                    }
                }
            }

            runtime.SetObserverFunc(saveObserver);

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKV` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(R"([[1u;["V1"]];[2u;["V2"]];[3u;["V3"]];[4u;["V4"]];[5u;["V5"]];[6u;["V6"]];[7u;["V7"]];[8u;["V8"]];[9u;["V9"]];[10u;["V10"]];[11u;["V11"]];[12u;["V12"]];[13u;["V13"]];[14u;["V14"]];[15u;["V15"]];[16u;["V16"]];[17u;["V17"]];[18u;["V18"]];[19u;["V19"]];[20u;["V20"]];[3000000000u;["Big"]]])",
                    FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(InconsistentWritePartitioningChangeRoutesOnlyDeletedShards) {
        TInconsistentWritePartitioningChangeRoutesOnlyDeletedShards tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A reroute after a split removes the shard's record from the write controller
    // (an inconsistent (streaming) write has no TxManager state to transfer), but
    // events referencing the dead tablet can still arrive afterwards — a pipe
    // delivery problem, a scheduled retry, a stale result. None of them may fail
    // the write: the reroute already re-sent the pending batches to the covering
    // shards, so late events for the dead tablet are stale by definition. The query
    // must succeed and every row must be applied exactly once.
    class TInconsistentWriteLateEventsForRemovedShard : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            // The split re-route relies on paced retries against the removed shard;
            // keep the backoff short so the re-resolve rounds stay fast.
            auto& writeActorSettings = *settings.AppConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
            writeActorSettings.SetStartRetryDelayMs(100);
            writeActorSettings.SetMaxRetryDelayMs(1000);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVInconsistentLate` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVInconsistentLate");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVInconsistentLate to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            with_lock(wire.Mutex) {
                wire.HoldWritesTo = {splitShard};
            }

            bool queryRequestPatched = false;
            auto observer = [&](TAutoPtr<IEventHandle>& ev) -> TTestActorRuntime::EEventAction {
                // IsStreamingQuery=true makes the sink compile with InconsistentTx=true.
                if (!queryRequestPatched &&
                    ev->GetTypeRewrite() == TEvKqp::TEvQueryRequest::EventType) {
                    queryRequestPatched = true;
                    auto* req = ev->Get<TEvKqp::TEvQueryRequest>();
                    auto userCtx = MakeIntrusive<TUserRequestContext>("", "/Root", "");
                    userCtx->IsStreamingQuery = true;
                    req->SetUserRequestContext(std::move(userCtx));
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                return wire.Observe(ev);
            };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(
                    Q_(BuildKvUpsertQuery("/Root/SplitKVInconsistentLate", 20)),
                    TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync(); });

            // The split-shard write is held: it pins the query open while the split runs.
            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    with_lock(wire.Mutex) {
                        return wire.HeldWrite != nullptr;
                    }
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.HeldWrite != nullptr, "no write to the split shard was observed");
            }
            UNIT_ASSERT_C(wire.WriteActorIdSnapshot() != TActorId(), "the write actor id was not observed on a data write");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Quiet split: the removed shard is replaced by two new shards.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVInconsistentLate", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVInconsistentLate");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            // Re-deliver the intercepted write to the split-shard tablet id: it is gone
            // after the split, so the delivery fails and the paced retries fall back to
            // re-resolve, which re-routes the batch to the new shards. Hold the
            // re-routed batch undelivered: the write actor stays in-flight with the
            // reroute fully applied while the late events for the removed shard are
            // injected.
            with_lock(wire.Mutex) {
                wire.HoldWritesTo = newShards;
            }
            runtime.Send(wire.HeldWrite.release());

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    with_lock(wire.Mutex) {
                        return wire.HeldWrite != nullptr;
                    }
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.HeldWrite != nullptr, "the re-routed batch was not observed on a new shard");
            }

            // The reroute is complete: the removed shard is erased from the write
            // controller. Inject the late events for it.
            const TActorId writeActorId = wire.WriteActorIdSnapshot();
            runtime.Send(IEventHandle::Create(
                writeActorId, writeActorId,
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(splitShard, /* notDelivered */ true)));
            auto lateError = NEvents::TDataEvents::TEvWriteResult::BuildError(
                splitShard, 0, NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR,
                "late result for a shard removed by a reroute");
            runtime.Send(new IEventHandle(
                writeActorId, writeActorId, lateError.release(), /*flags*/ 0, /*cookie*/ 1));
            auto lateCompleted = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(splitShard);
            runtime.Send(new IEventHandle(
                writeActorId, writeActorId, lateCompleted.release(), /*flags*/ 0, /*cookie*/ 1));

            // Release the held re-routed batch: the write proceeds to the new shard
            // and the query completes.
            with_lock(wire.Mutex) {
                wire.HoldWritesTo.clear();
            }
            runtime.Send(wire.HeldWrite.release());

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            // Every row is applied exactly once.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVInconsistentLate` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(InconsistentWriteLateEventsForRemovedShard) {
        TInconsistentWriteLateEventsForRemovedShard tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A partition change (split) during an in-flight consistent (WriteSeqNum) write must
    // re-route only the removed shard's pending batch to the new shards (the unaffected
    // shard's in-flight write is never re-sent). The re-routed batch preserves the original
    // WriteSeqNum and carries Owner = the removed shard, validates as a duplicate
    // of the transferred ancestor chain (the rows are not re-applied), the new shards join
    // the distributed commit (their prepare carries the ancestor lock of the removed shard)
    // and the transaction commits with every row applied exactly once.
    class TUncommittedWriteSeqNumPartitioningChangeReroutesOnlyDeletedShards : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVSeq` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSeq");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVSeq to have 2 shards");
            const ui64 splitShard = shards[0];
            const ui64 unaffectedShard = shards[1];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            // The split shard's write is applied but its result is suppressed, so the
            // batch stays pending while the split runs (the shard's lock and WriteSeqNum
            // chain are created and later transferred to the new shards).
            wire.SuppressResultsFrom = {splitShard};
            // The unaffected shard's send cookies prove it is never re-sent.
            wire.CookieTablet = unaffectedShard;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // The SELECT must read only the unaffected shard's key: the split shard's
            // lock has to stay write-only for the split to transfer it. The query is
            // pinned open by the suppressed split-shard write result.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(
                    Q_(BuildKvUpsertQuery("/Root/SplitKVSeq", 20) + "; SELECT Key, Value FROM `/Root/SplitKVSeq` WHERE Key IN (3000000000u);"),
                    TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.SuppressedAckCompleted.load() >= 1 && !wire.ObservedCookiesSnapshot().empty();
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.SuppressedAckCompleted.load() >= 1, "the split shard's write was not applied");
            }
            const THashSet<ui64> initialUnaffectedCookies = wire.ObservedCookiesSnapshot();
            UNIT_ASSERT_C(!initialUnaffectedCookies.empty(), "no write to the unaffected shard was observed");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Split the shard that owns the small keys: it is replaced by two new
            // shards, while the big-key shard (tablet id) survives untouched. The split
            // transfers the tx's write-only lock (with its WriteSeqNum chain) to the new
            // shards, so the re-routed batch can validate later. The removed tablet
            // breaks the pipe of the pending write, driving the paced retries into the
            // re-resolve that re-routes the batch.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSeq", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.NewShardSends.load() > 0;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.NewShardSends.load() > 0,
                    "no write was re-routed to the new shards after the split");
            }

            // The write phase survives the split: the re-routed batch is answered as a
            // duplicate of the transferred chain (the rows were applied on the removed
            // shard before the split and moved to the new shards) and the query completes.
            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // Wire checks: operations to the original shards carry empty Ancestors; the
            // re-routed operations preserve the original WriteSeqNum and carry
            // Owner of the removed shard; the new shards answered as duplicates
            // (the transferred rows are not re-applied); the unaffected shard was never
            // re-sent (its cookie set did not grow).
            const auto writeOps = wire.WriteOpsSnapshot();
            THashSet<ui64> rerouteDestinations;
            for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                if (initialShards.contains(dest)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(originalShard, dest,
                        "operations to the original shards must carry Owner");
                } else {
                    rerouteDestinations.insert(dest);
                    UNIT_ASSERT_VALUES_EQUAL_C(originalShard, splitShard,
                        "a re-routed operation must carry Owner of the removed shard");
                    UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 1u,
                        "the re-routed batch must preserve the original WriteSeqNum");
                    UNIT_ASSERT_C(rows > 0,
                        "an inconsistent reroute must not produce empty batches");
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(rerouteDestinations.size(), 2u,
                "the split must re-route the batch to exactly two new shards");
            {
                for (const ui64 cookie : wire.ObservedCookiesSnapshot()) {
                    UNIT_ASSERT_C(initialUnaffectedCookies.contains(cookie),
                        "the unaffected shard was re-written after the partitioning change");
                }
            }

            // Every covering shard answered the re-routed batch: the delivery
            // completed and echoed the transferred ancestor chain at its position (the
            // rows were applied on the removed shard before the split, so the chain
            // stayed at 1).
            {
                const auto results = wire.WriteResultsSnapshot();
                for (const ui64 dest : rerouteDestinations) {
                    bool answered = false;
                    for (const auto& info : results) {
                        if (info.Origin != dest) {
                            continue;
                        }
                        answered = true;
                        UNIT_ASSERT_VALUES_EQUAL_C(info.Status,
                            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                            "the re-routed batch must complete on every covering shard");
                        bool chainEchoed = false;
                        for (const auto& [shard, writer, seq] : info.ChainEntries) {
                            chainEchoed |= (shard == splitShard && seq == 1u);
                        }
                        UNIT_ASSERT_C(chainEchoed,
                            "the answer must echo the transferred ancestor chain at position 1");
                    }
                    UNIT_ASSERT_C(answered, "the re-routed batch was not answered by a covering shard");
                }
            }

            // Commit participation: the new shards are ReceivingShards of the distributed
            // commit and their prepare carries the ancestor lock of the removed shard.
            // The transaction commits through the split.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                const auto prepareReceiving = wire.PrepareReceivingSnapshot();
                for (const ui64 dest : rerouteDestinations) {
                    UNIT_ASSERT_C(prepareAncestors.contains(dest),
                        "no prepare message was sent to a new shard");
                    UNIT_ASSERT_C(prepareAncestors.at(dest).contains(splitShard),
                        "the new shard's prepare must carry the ancestor lock of the removed shard");
                    bool receivingContainsDest = false;
                    for (const auto& [prepareDest, receiving] : prepareReceiving) {
                        if (receiving.contains(dest)) {
                            receivingContainsDest = true;
                            break;
                        }
                    }
                    UNIT_ASSERT_C(receivingContainsDest,
                        "the new shard must be a ReceivingShard of the distributed commit");
                }
            }

            // Every row is applied exactly once (the re-routed batch was a duplicate).
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVSeq` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumPartitioningChangeReroutesOnlyDeletedShards) {
        TUncommittedWriteSeqNumPartitioningChangeReroutesOnlyDeletedShards tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A split observed only after the first write to the shard has already succeeded must
    // behave like the in-flight case: the next write lands on the brand-new shards through
    // the same re-resolve + re-route path and continues the transferred ancestor WriteSeqNum
    // chain (the write actor persists across the queries of the transaction, so the chain
    // position is not restarted from 1). A subsequent fresh write goes straight to the new
    // shards and starts their own current chains from 1. The transaction commits through the
    // split with every row applied exactly once.
    class TUncommittedWriteSeqNumSplitAfterFirstWrite : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVSeqLocks` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSeqLocks");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVSeqLocks to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            // Read Committed: the pre-prepare re-resolve round runs for this tx, which
            // also flushes the deferred fresh-write batches as observable data-mode
            // messages before the distributed prepare.
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // The first write fully succeeds: both shards acknowledge, recording the tx's
            // lock and WriteSeqNum chain (position 1 for the single multi-row batch) on
            // the shard that is about to be split. The SELECT must read only the
            // unaffected shard's key so the split shard's lock stays write-only for the
            // split to transfer it.
            {
                auto result = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(
                        Q_(BuildKvUpsertQuery("/Root/SplitKVSeqLocks", 20) + "; SELECT Key, Value FROM `/Root/SplitKVSeqLocks` WHERE Key IN (3000000000u);"),
                        TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Split the shard that owns the small keys after its write has already been
            // acknowledged: the removed shard's lock and uncommitted chain move to the
            // new shards.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSeqLocks", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSeqLocks");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            // The second write targets keys of the removed shard through the stale
            // partitioning: the re-route continues the transferred ancestor chain
            // (WriteSeqNum 2 == 1 + 1, the first write's batch took position 1,
            // Owner = the removed shard). The write actor persists across the
            // queries of the transaction, so the chain position is not restarted from 1.
            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/SplitKVSeqLocks` (Key, Value) VALUES
                        (21u, "V21"), (22u, "V22"), (23u, "V23"), (24u, "V24"), (25u, "V25");
                    SELECT Key, Value FROM `/Root/SplitKVSeqLocks` WHERE Key IN (3000000000u);
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            {
                const auto writeOps = wire.WriteOpsSnapshot();
                THashSet<ui64> rerouteDestinations;
                THashSet<ui64> dataDestinations;
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                    if (initialShards.contains(dest)) {
                        UNIT_ASSERT_VALUES_EQUAL_C(originalShard, dest,
                            "operations to the original shards must carry Owner");
                    } else {
                        rerouteDestinations.insert(dest);
                        UNIT_ASSERT_VALUES_EQUAL_C(originalShard, splitShard,
                            "a re-routed operation must carry Owner of the removed shard");
                        UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 2u,
                            "the re-routed batch must continue the transferred chain at 2");
                        if (rows > 0) {
                            dataDestinations.insert(dest);
                        }
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL_C(rerouteDestinations.size(), 2u,
                    "the re-routed chain must be delivered to both covering new shards");
                UNIT_ASSERT_VALUES_EQUAL_C(dataDestinations.size(), 1u,
                    "keys 21..25 must be re-routed to a single new shard");

                // Every covering shard answered the re-routed batch: the delivery
                // completed and the transferred ancestor chain advanced to position 2
                // (the echo reports it on both shards, the data-bearing one and the
                // empty chain-carrier).
                const auto results = wire.WriteResultsSnapshot();
                for (const ui64 dest : rerouteDestinations) {
                    bool answered = false;
                    for (const auto& info : results) {
                        if (info.Origin != dest) {
                            continue;
                        }
                        answered = true;
                        UNIT_ASSERT_VALUES_EQUAL_C(info.Status,
                            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                            "the re-routed batch must complete on every covering shard");
                        bool chainEchoed = false;
                        for (const auto& [shard, writer, seq] : info.ChainEntries) {
                            chainEchoed |= (shard == splitShard && seq == 2u);
                        }
                        UNIT_ASSERT_C(chainEchoed,
                            "the answer must echo the transferred ancestor chain advanced to 2");
                    }
                    UNIT_ASSERT_C(answered, "the re-routed batch was not answered by a covering shard");
                }
            }

            // The third write routes by the updated partitioning straight to the new
            // shards: fresh current chains starting at WriteSeqNum 1 with
            // empty Ancestors (the frozen ancestors accept them because they arrive after
            // all ancestor-continuation batches of the same destination).
            {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/SplitKVSeqLocks` (Key, Value) VALUES (5u, "V5b"), (12u, "V12b");
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // The fresh write (UPSERT-only statement) is buffered and flushed at commit
            // time, so its wire operations are observed during the commit below.

            // The transaction commits through the split: every participant (both new
            // shards and the unaffected one) prepares with the matching ancestor locks.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            // The commit-time flush routed keys 5 and 12 by the updated partitioning
            // straight to the new shards: fresh current chains starting at WriteSeqNum 1
            // with empty Ancestors (the frozen ancestors accept them because they arrive
            // after all ancestor-continuation batches of the same destination).
            {
                const auto writeOps = wire.WriteOpsSnapshot();
                THashSet<ui64> freshDestinations;
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                    if (newShards.contains(dest) && originalShard == dest) {
                        UNIT_ASSERT_C(rows > 0, "a fresh batch must carry rows");
                        freshDestinations.insert(dest);
                        UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 1u,
                            "a fresh batch to a new shard must start its own chain at 1");
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL_C(freshDestinations.size(), 2u,
                    "keys 5 and 12 must land on both new shards as fresh writes");
            }

            runtime.SetObserverFunc(saveObserver);

            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                const auto prepareReceiving = wire.PrepareReceivingSnapshot();
                for (const ui64 dest : newShards) {
                    UNIT_ASSERT_C(prepareAncestors.contains(dest),
                        "no prepare message was sent to a new shard");
                    UNIT_ASSERT_C(prepareAncestors.at(dest).contains(splitShard),
                        "the new shard's prepare must carry the ancestor lock of the removed shard");
                }
                bool receivingContainsNewShards = false;
                for (const auto& [prepareDest, receiving] : prepareReceiving) {
                    if (receiving.contains(*newShards.begin())) {
                        receivingContainsNewShards = true;
                        break;
                    }
                }
                UNIT_ASSERT_C(receivingContainsNewShards,
                    "the new shards must be ReceivingShards of the distributed commit");
            }

            // A fresh session read sees all rows applied exactly once.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVSeqLocks` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,
                            21u,22u,23u,24u,25u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(25, {{5, "V5b"}, {12, "V12b"}}), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumSplitAfterFirstWrite) {
        TUncommittedWriteSeqNumSplitAfterFirstWrite tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // The quiet case of the pre-prepare re-resolve: a Read Committed transaction has
    // all of its writes acknowledged, then the shard splits (nothing is in flight, so
    // no write retry would ever notice the split). The commit must still survive: the
    // pre-prepare re-resolve round (Read Committed only) re-resolves the partitioning,
    // the removed shard is dropped from the participant set and its lock is transferred
    // to the new shards as an ancestor lock, and the distributed commit succeeds.
    class TUncommittedWriteSeqNumQuietSplitBeforeReadCommittedCommit : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVRound` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVRound");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVRound to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // One write query, fully acknowledged (Read Committed flushes every
            // statement's effects immediately and waits for the acknowledgements).
            {
                auto result = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(BuildKvUpsertQuery("/Root/SplitKVRound", 20)),
                        TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
            UNIT_ASSERT_VALUES_EQUAL_C(wire.NewShardSends.load(), 0u, "no re-sends are expected before the split");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Quiet split: all writes are already acknowledged, nothing is in flight.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVRound", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVRound");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            // The commit survives the quiet split through the pre-prepare re-resolve
            // round (Read Committed only).
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            // No data was re-sent anywhere (nothing was pending); both new shards joined
            // the commit and their prepare carries the ancestor lock of the removed shard.
            UNIT_ASSERT_VALUES_EQUAL_C(wire.NewShardSends.load(), 0u, "no data re-send is expected in the quiet split case");
            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                const auto prepareReceiving = wire.PrepareReceivingSnapshot();
                for (const ui64 dest : newShards) {
                    UNIT_ASSERT_C(prepareAncestors.contains(dest),
                        "no prepare message was sent to a new shard");
                    UNIT_ASSERT_C(prepareAncestors.at(dest).contains(splitShard),
                        "the new shard's prepare must carry the ancestor lock of the removed shard");
                    bool receivingContainsDest = false;
                    for (const auto& [prepareDest, receiving] : prepareReceiving) {
                        if (receiving.contains(dest)) {
                            receivingContainsDest = true;
                            break;
                        }
                    }
                    UNIT_ASSERT_C(receivingContainsDest,
                        "the new shard must be a ReceivingShard of the distributed commit");
                }
            }

            // The rows were transferred by the split and committed exactly once.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVRound` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumQuietSplitBeforeReadCommittedCommit) {
        TUncommittedWriteSeqNumQuietSplitBeforeReadCommittedCommit tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    template<bool EnableLockTransfer>
    class TQuietSplitAfterIndexedDeleteLookup : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            auto& featureFlags = *settings.AppConfig.MutableFeatureFlags();
            featureFlags.SetEnableDataShardUncommittedWriteSeqNum(EnableLockTransfer);
            featureFlags.SetEnableDataShardLocksTransferOnSplit(EnableLockTransfer);
            settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        }

        void DoExecute() override {
            auto& server = Kikimr->GetTestServer();
            auto& runtime = *server.GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto execute = [&](const TString& query, const TTxControl& control) {
                auto result = Kikimr->RunCall([&] { return session.ExecuteQuery(query, control).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                return result;
            };
            execute(Q_(R"(
                CREATE TABLE `/Root/IndexedDelete` (
                    Key Uint32 NOT NULL, Value Int64 NOT NULL,
                    PRIMARY KEY (Key), INDEX ByValue GLOBAL SYNC ON (Value)
                ) WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED,
                    UNIFORM_PARTITIONS = 2);
            )"), TTxControl::NoTx());
            execute(Q_(R"(
                UPSERT INTO `/Root/IndexedDelete` (Key, Value) VALUES (3000000000u, 10l), (3000000001u, 20l);
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());

            const auto shards = GetTableShards(&server, edge, "/Root/IndexedDelete");
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
            const auto lookupShard = shards.front();
            const auto writeShard = shards.back();
            const auto indexShard = GetTableShards(&server, edge, "/Root/IndexedDelete/ByValue/indexImplTable").at(0);
            TActorId lookupActor;
            ui64 lookupReadId = 0;
            bool sawEmptyLookup = false;
            THashSet<ui64> preparedShards;
            auto forwardObserver = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                const auto& forward = *ev->Get();
                if (!forward.Ev) {
                    return;
                }
                if (forward.TabletId == lookupShard && forward.Ev->Type() == TEvDataShard::TEvRead::EventType) {
                    const auto& read = static_cast<const TEvDataShard::TEvRead&>(*forward.Ev).Record;
                    UNIT_ASSERT_VALUES_EQUAL(read.GetLockMode(), NKikimrDataEvents::PESSIMISTIC_NONE);
                    lookupReadId = read.GetReadId();
                    lookupActor = ev->Sender;
                }
                if (forward.Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                    const auto& write = static_cast<const NEvents::TDataEvents::TEvWrite&>(*forward.Ev).Record;
                    if (write.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_PREPARE
                            || write.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE) {
                        preparedShards.insert(forward.TabletId);
                    }
                }
            });
            auto readObserver = runtime.AddObserver<TEvDataShard::TEvReadResult>([&](auto& ev) {
                const auto& read = ev->Get()->Record;
                if (lookupActor && ev->GetRecipientRewrite() == lookupActor && read.GetReadId() == lookupReadId
                        && read.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS && read.GetFinished()) {
                    UNIT_ASSERT_VALUES_EQUAL(read.GetRowCount(), 0);
                    UNIT_ASSERT(read.GetTxLocks().empty() && read.GetBrokenTxLocks().empty());
                    sawEmptyLookup = true;
                }
            });

            auto deleted = execute(Q_(R"(
                PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                DELETE FROM `/Root/IndexedDelete` ON (Key) VALUES (1u), (3000000000u);
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
            UNIT_ASSERT(sawEmptyLookup);
            UNIT_ASSERT(preparedShards.empty());
            auto tx = deleted.GetTransaction();
            UNIT_ASSERT(tx);

            // The first shard only looked up the missing key. Split it after
            // the statement finishes so the writer resolves fresh partitioning at commit.
            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncSplitTable(server, edge, "/Root/IndexedDelete", lookupShard, 10u));
            const auto commit = Kikimr->RunCall([&] { return tx->Commit().ExtractValueSync(); });
            const THashSet<ui64> expected{writeShard, indexShard};
            UNIT_ASSERT_VALUES_EQUAL(preparedShards, expected);
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

            auto checked = execute(Q_(R"(
                SELECT Key FROM `/Root/IndexedDelete` ORDER BY Key;
                SELECT Key FROM `/Root/IndexedDelete` VIEW ByValue ORDER BY Key;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx());
            CompareYson("[[3000000001u]]", FormatResultSetYson(checked.GetResultSet(0)));
            CompareYson("[[3000000001u]]", FormatResultSetYson(checked.GetResultSet(1)));
        }
    };

    Y_UNIT_TEST_TWIN(QuietSplitAfterIndexedDeleteLookup, EnableLockTransfer) {
        TQuietSplitAfterIndexedDeleteLookup<EnableLockTransfer> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    template<bool LoseEmptyCopy, bool MergeBeforeCommit = false>
    class TQuietSplitWithEmptyLockCopy : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();
            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/QuietEmptyCopy` (
                        Key Uint32 NOT NULL, Value String, PRIMARY KEY (Key)
                    ) WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED);
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
            const auto edge = runtime.AllocateEdgeActor();
            const auto before = GetTableShards(&Kikimr->GetTestServer(), edge, "/Root/QuietEmptyCopy");
            UNIT_ASSERT_VALUES_EQUAL(before.size(), 1);

            TUncommittedWriteWire wire;
            wire.InitialShards.insert(before[0]);
            ui64 lockId = 0;
            ui32 lockNodeId = 0;
            THashSet<ui64> affectedShards;
            THashMap<ui64, size_t> prepareCounts;
            THashSet<ui64> ancestorCommitTargets;
            auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                    const auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                    if (forward->Ev && forward->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                        const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*forward->Ev).Record;
                        if (record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_PREPARE ||
                                record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE) {
                            ++prepareCounts[forward->TabletId];
                        }
                        if (record.GetLockTxId()) {
                            lockId = record.GetLockTxId();
                            lockNodeId = record.GetLockNodeId();
                        }
                        if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit) {
                            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
                            for (const auto& lock : record.GetLocks().GetLocks()) {
                                if (lock.GetDataShard() == before[0] && lock.GetCreatedOn() == before[0]) {
                                    ancestorCommitTargets.insert(forward->TabletId);
                                }
                            }
                            if (record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
                                return TTestActorRuntime::EEventAction::PROCESS;
                            }
                        }
                    }
                    if (forward->Ev && forward->Ev->Type() == TEvTxProxy::TEvProposeTransaction::EventType) {
                        const auto& transaction = static_cast<const TEvTxProxy::TEvProposeTransaction&>(*forward->Ev).Record.GetTransaction();
                        for (const auto& affected : transaction.GetAffectedSet()) {
                            affectedShards.insert(affected.GetTabletId());
                        }
                    }
                }
                return wire.Observe(ev);
            });
            Y_DEFER { runtime.SetObserverFunc(savedObserver); };
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction();
            });
            auto write = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/QuietEmptyCopy` (Key, Value) VALUES (1u, "one");
                )"), TTxControl::Tx(tx)).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(write.GetStatus(), EStatus::SUCCESS, write.GetIssues().ToString());
            UNIT_ASSERT(lockId);
            SetSplitMergePartCountLimit(&runtime, -1);
            const auto split = AsyncSplitTable(Kikimr->GetTestServer(), edge, "/Root/QuietEmptyCopy", before[0], 100u);
            WaitTxNotification(Kikimr->GetTestServer(), edge, split);
            auto after = GetTableShards(&Kikimr->GetTestServer(), edge, "/Root/QuietEmptyCopy");
            UNIT_ASSERT_VALUES_EQUAL(after.size(), 2);
            if constexpr (LoseEmptyCopy) {
                // Only the empty copy is lost. The data-bearing neighbor still
                // has a valid ancestor and must not hide the missing obligation.
                LoseLockOnShard(runtime, edge, after[1], lockId, lockNodeId);
            }
            if constexpr (MergeBeforeCommit) {
                auto& server = Kikimr->GetTestServer();
                CompactMergeSources(server, edge, "/Root/QuietEmptyCopy", after);
                WaitTxNotification(server, edge, AsyncMergeTable(server, edge, "/Root/QuietEmptyCopy", after));
                after = GetTableShards(&server, edge, "/Root/QuietEmptyCopy");
                UNIT_ASSERT_VALUES_EQUAL(after.size(), 1);
            }
            auto commit = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), LoseEmptyCopy ? EStatus::ABORTED : EStatus::SUCCESS,
                commit.GetIssues().ToString());
            if constexpr (MergeBeforeCommit) {
                UNIT_ASSERT(ancestorCommitTargets.contains(after.front()));
            } else {
                const auto prepares = wire.PrepareAncestorsSnapshot();
                for (const ui64 shard : after) {
                    UNIT_ASSERT(prepares.contains(shard));
                    UNIT_ASSERT(prepares.at(shard).contains(before[0]));
                    if constexpr (!LoseEmptyCopy) {
                        UNIT_ASSERT_VALUES_EQUAL(prepareCounts.at(shard), 1);
                        UNIT_ASSERT(affectedShards.contains(shard));
                    }
                }
            }
            // All data was acknowledged before resharding. The final shards
            // receive a lock-only commit or prepare without replaying the writes.
            UNIT_ASSERT_VALUES_EQUAL(wire.NewShardSends.load(), 0);

            // A failed prepare on the empty shard must also keep the neighbor's
            // row invisible to a fresh transaction.
            auto read = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    SELECT Key, Value FROM `/Root/QuietEmptyCopy` WHERE Key = 1u;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
            CompareYson(LoseEmptyCopy ? "[]" : R"([[1u;["one"]]])", FormatResultSetYson(read.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST_TWIN(QuietSplitEmptyLockCopyParticipatesInCommit, Lost) {
        TQuietSplitWithEmptyLockCopy<Lost> tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(QuietMergeAbortsAfterLosingEmptyLockCopy) {
        TQuietSplitWithEmptyLockCopy<true, true> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    class TSplitDuringTwoTableResolve : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& server = Kikimr->GetTestServer();
            auto& runtime = *server.GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            auto client = Kikimr->GetQueryClient();
            const TString pathA = "/Root/ResolveA";
            const TString pathB = "/Root/ResolveB";
            for (const auto& path : {pathA, pathB}) {
                const auto result = Kikimr->RunCall([&] {
                    return client.ExecuteQuery(Q_(Sprintf(R"(
                        CREATE TABLE `%s` (Key Uint32 NOT NULL, Value Int64, PRIMARY KEY (Key))
                        WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED);
                    )", path.c_str())), TTxControl::NoTx()).ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
            const ui64 shardA = GetTableShards(&server, edge, pathA).at(0);
            const ui64 shardB = GetTableShards(&server, edge, pathB).at(0);
            using TWrite = NEvents::TDataEvents::TEvWrite;
            using TResolveResult = TEvTxProxySchemeCache::TEvResolveKeySetResult;
            THashMap<ui64, TActorId> writers;
            THashSet<ui64> prepareTargets;
            auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
                const auto& forward = *ev->Get();
                if (!forward.Ev || forward.Ev->Type() != TWrite::EventType) {
                    return;
                }
                const auto& record = static_cast<const TWrite&>(*forward.Ev).Record;
                if (record.OperationsSize() && record.GetOperations(0).HasWriteSeqNum()) {
                    writers[forward.TabletId] = ev->Sender;
                }
                if (record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_PREPARE
                        || record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE) {
                    prepareTargets.insert(forward.TabletId);
                }
            });

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction();
            });
            const auto written = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    UPSERT INTO `/Root/ResolveA` (Key, Value) VALUES (1u, 11l);
                    UPSERT INTO `/Root/ResolveB` (Key, Value) VALUES (2u, 22l);
                )"), TTxControl::Tx(tx)).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(written.GetStatus(), EStatus::SUCCESS, written.GetIssues().ToString());
            const auto writerA = writers.at(shardA);
            const auto writerB = writers.at(shardB);
            UNIT_ASSERT(writerA != writerB);
            TBlockEvents<TResolveResult> replies(runtime, [&](const auto& ev) {
                const auto recipient = ev->GetRecipientRewrite();
                return recipient == writerA || recipient == writerB;
            });
            auto commit = Kikimr->RunInThreadPool([&] { return tx.Commit().ExtractValueSync(); });
            runtime.WaitFor("both writers resolved before the split", [&] {
                return replies.size() >= 2 || commit.IsReady();
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(replies.size(), 2);
            if (replies.front()->GetRecipientRewrite() != writerA) {
                std::swap(replies[0], replies[1]);
            }
            UNIT_ASSERT_VALUES_EQUAL(replies[0]->GetRecipientRewrite(), writerA);
            UNIT_ASSERT_VALUES_EQUAL(replies[1]->GetRecipientRewrite(), writerB);
            const auto& partitioning = replies[0]->Get()->Request->ResultSet.at(0).KeyDescription->Partitioning;
            UNIT_ASSERT(partitioning && partitioning->Size() == 1);
            UNIT_ASSERT_VALUES_EQUAL(partitioning->begin()->ShardId, shardA);
            replies.Unblock(1);
            // Dispatch A's response while B still holds the resolve round open.
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(prepareTargets.empty() && !commit.IsReady());

            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncSplitTable(server, edge, pathA, shardA, 100u));
            const auto children = GetTableShards(&server, edge, pathA);
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 2);
            UNIT_ASSERT(prepareTargets.empty() && !commit.IsReady());
            replies.Stop().Unblock();
            const auto result = runtime.WaitFuture(commit, TDuration::Seconds(60));
            const bool committed = result.GetStatus() == EStatus::SUCCESS;
            if (committed) {
                const THashSet<ui64> expected{children[0], children[1], shardB};
                UNIT_ASSERT(prepareTargets == expected);
            } else {
                // A stale routing decision must still abort atomically.
                UNIT_ASSERT_C(result.GetStatus() == EStatus::ABORTED || result.GetStatus() == EStatus::UNAVAILABLE,
                    result.GetStatus() << ": " << result.GetIssues().ToString());
            }
            const auto read = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    SELECT Key, Value FROM `/Root/ResolveA`;
                    SELECT Key, Value FROM `/Root/ResolveB`;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
            CompareYson(committed ? "[[1u;[11]]]" : "[]", FormatResultSetYson(read.GetResultSet(0)));
            CompareYson(committed ? "[[2u;[22]]]" : "[]", FormatResultSetYson(read.GetResultSet(1)));
        }
    };

    Y_UNIT_TEST(SplitAfterOneOfTwoWritersResolvedBeforeCommit) {
        TSplitDuringTwoTableResolve tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    // A split where all of the removed shard's rows land in one of the two new shards
    // leaves the other one lock-only: it holds the transferred ancestor lock and
    // receives no rows, only the empty re-routed batch carrying the write chain, which
    // it answers as a duplicate. The echoed lock makes the shard a participant of the
    // distributed commit, and its prepare must carry the ancestor lock of the removed
    // shard so it is validated and cleaned by the commit.
    class TUncommittedWriteSeqNumLockOnlyShardJoinsCommit : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVLockOnly` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLockOnly");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVLockOnly to have 2 shards");
            const ui64 splitShard = shards[0];
            const ui64 unaffectedShard = shards[1];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            // The split shard's write is applied but its result is suppressed, so the
            // batch stays pending and is re-routed after the split.
            wire.SuppressResultsFrom = {splitShard};
            wire.CookieTablet = unaffectedShard;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(
                    Q_(BuildKvUpsertQuery("/Root/SplitKVLockOnly", 20) + "; SELECT Key, Value FROM `/Root/SplitKVLockOnly` WHERE Key IN (3000000000u);"),
                    TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.SuppressedAckCompleted.load() >= 1;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.SuppressedAckCompleted.load() >= 1, "the split shard's write was not applied");
            }

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Split high: every written key is below the boundary, so all rows land in
            // the left new shard and the right one receives no rows (lock-only).
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLockOnly", splitShard, 100u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.NewShardSends.load() > 0;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.NewShardSends.load() > 0,
                    "no write was re-routed to the new shards after the split");
            }

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // All re-routed rows must land in one new shard; the other one is lock-only.
            const auto writeOps = wire.WriteOpsSnapshot();
            THashSet<ui64> rerouteDestinations;
            THashSet<ui64> dataDestinations;
            for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                if (initialShards.contains(dest)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(originalShard, dest,
                        "operations to the original shards must carry Owner");
                } else {
                    rerouteDestinations.insert(dest);
                    UNIT_ASSERT_VALUES_EQUAL_C(originalShard, splitShard,
                        "a re-routed operation must carry Owner of the removed shard");
                    UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 1u,
                        "the re-routed batch must preserve the original WriteSeqNum");
                    if (rows > 0) {
                        dataDestinations.insert(dest);
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(rerouteDestinations.size(), 2u,
                "the re-routed chain must be delivered to both covering shards");
            UNIT_ASSERT_VALUES_EQUAL_C(dataDestinations.size(), 1u,
                "all rows must be re-routed to a single new shard");

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLockOnly");
            ui64 lockOnlyShard = 0;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId) && !dataDestinations.contains(shardId)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(lockOnlyShard, 0u, "more than one lock-only shard");
                    lockOnlyShard = shardId;
                }
            }
            UNIT_ASSERT_C(lockOnlyShard != 0, "no lock-only shard was found");
            UNIT_ASSERT_C(rerouteDestinations.contains(lockOnlyShard),
                "the lock-only shard must receive the empty re-routed batch");

            // The lock-only shard joins the distributed commit: its prepare carries the
            // ancestor lock of the removed shard, which is validated and cleaned by the
            // commit. The transaction commits through the split.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                UNIT_ASSERT_C(prepareAncestors.contains(lockOnlyShard),
                    "no prepare message was sent to the lock-only shard");
                UNIT_ASSERT_C(prepareAncestors.at(lockOnlyShard).contains(splitShard),
                    "the lock-only shard's prepare must carry the ancestor lock of the removed shard");
                UNIT_ASSERT_C(prepareAncestors.contains(*dataDestinations.begin()),
                    "no prepare message was sent to the data destination shard");
                UNIT_ASSERT_C(prepareAncestors.at(*dataDestinations.begin()).contains(splitShard),
                    "the data destination's prepare must carry the ancestor lock of the removed shard");
            }

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVLockOnly` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumLockOnlyShardJoinsCommit) {
        TUncommittedWriteSeqNumLockOnlyShardJoinsCommit tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    template<bool Conflict>
    class TFinishAfterWriteReroute : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            const TString path = "/Root/RerouteFinish";
            auto& server = Kikimr->GetTestServer();
            auto& runtime = *server.GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            auto client = Kikimr->GetQueryClient();
            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/RerouteFinish` (Key Uint32 NOT NULL, Value Int64, PRIMARY KEY (Key))
                    WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED);
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
            const auto initial = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(initial.size(), 1);
            const ui64 source = initial.front();
            const auto table = Navigate(runtime, edge, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto pathId = table->ResultSet.at(0).TableId.PathId;

            using TWrite = NEvents::TDataEvents::TEvWrite;
            using TWriteResult = NEvents::TDataEvents::TEvWriteResult;
            ui64 lockId = 0;
            bool originalApplied = false;
            bool sentCommit = false;
            THashMap<ui64, ui64> creationShards;
            THashMap<ui64, std::pair<TActorId, ui64>> rollbacks;
            THashSet<ui64> rollbackReplies;

            auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                    const auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                    if (forward->Ev && forward->Ev->Type() == TWrite::EventType) {
                        const auto& record = static_cast<const TWrite&>(*forward->Ev).Record;
                        if (forward->TabletId == source && record.OperationsSize() && record.GetLockTxId()) {
                            lockId = record.GetLockTxId();
                        }
                        for (const auto& lock : record.GetLocks().GetLocks()) {
                            if (lock.GetLockId() != lockId) {
                                continue;
                            }
                            sentCommit |= record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit;
                            if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback) {
                                UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
                                rollbacks[forward->TabletId] = {ev->Sender, ev->Cookie};
                            }
                        }
                    }
                } else if (ev->GetTypeRewrite() == TWriteResult::EventType) {
                    const auto& record = ev->Get<TWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                        const auto origin = record.GetOrigin();
                        for (const auto& lock : record.GetTxLocks()) {
                            if (lock.GetLockId() == lockId && lock.GetDataShard() == source && lock.WriteSeqNumsSize()) {
                                if (origin == source) {
                                    originalApplied = true;
                                    return TTestActorRuntime::EEventAction::DROP;
                                }
                                creationShards[origin] = lock.GetCreatedOn();
                            }
                        }
                        const auto* request = rollbacks.FindPtr(origin);
                        if (request && request->first == ev->GetRecipientRewrite() && request->second == ev->Cookie) {
                            rollbackReplies.insert(origin);
                        }
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
            Y_DEFER { runtime.SetObserverFunc(observer); };

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction();
            });
            auto write = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    UPSERT INTO `/Root/RerouteFinish` (Key, Value) VALUES (1u, 7l);
                )"), TTxControl::Tx(tx)).ExtractValueSync();
            });
            runtime.WaitFor("initial write applied and its ACK discarded", [&] {
                return originalApplied || write.IsReady();
            }, TDuration::Seconds(30));
            UNIT_ASSERT(originalApplied && !write.IsReady());
            SetSplitMergePartCountLimit(&runtime, -1);
            ui64 damagedShard = 0;
            if constexpr (Conflict) {
                damagedShard = SplitWithModifiedRightSnapshot(server, edge, path, source, 100u, [&](auto& record) {
                    for (auto& lock : *record.MutableLocks()) {
                        if (lock.GetLockId() == lockId && lock.AncestorLocksSize()) {
                            // Preserve tracking for borrowed references, but force the empty
                            // child to create its own logical lock when WSN=1 is retried.
                            lock.SetFlags(ui64(NDataShard::ELockFlags::TrackingOnly));
                            lock.ClearAncestorLocks();
                            lock.ClearWriteTables();
                            lock.ClearConflicts();
                            return true;
                        }
                    }
                    return false;
                });
            } else {
                WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, source, 100u));
            }
            const auto children = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 2);
            const ui64 dataShard = children[0];
            const ui64 emptyShard = children[1];
            if constexpr (Conflict) {
                UNIT_ASSERT_VALUES_EQUAL(damagedShard, emptyShard);
            }
            const auto written = runtime.WaitFuture(write, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(creationShards.at(dataShard), source);
            UNIT_ASSERT_VALUES_EQUAL(creationShards.at(emptyShard), Conflict ? emptyShard : source);
            UNIT_ASSERT_VALUES_EQUAL_C(written.GetStatus(), Conflict ? EStatus::ABORTED : EStatus::SUCCESS,
                written.GetIssues().ToString());

            if constexpr (Conflict) {
                UNIT_ASSERT_C(HasIssue(written.GetIssues(), NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED), written.GetIssues().ToString());
            } else {
                auto* emptyTablet = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, emptyShard)));
                UNIT_ASSERT(emptyTablet);
                UNIT_ASSERT(emptyTablet->SysLocksTable().GetRawLock(lockId));
                const auto hasOpenTx = [&](ui64 shard) {
                    runtime.SendToPipe(shard, edge, new TEvDataShard::TEvGetOpenTxs(pathId));
                    return runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(edge)->Get()->OpenTxs.contains(lockId);
                };
                UNIT_ASSERT(hasOpenTx(dataShard));
                UNIT_ASSERT(!hasOpenTx(emptyShard));
                TBlockEvents<TWriteResult> emptyRollback(runtime, [&](const auto& ev) {
                    const auto* request = rollbacks.FindPtr(emptyShard);
                    return request && ev->Get()->Record.GetOrigin() == emptyShard
                        && request->first == ev->GetRecipientRewrite() && request->second == ev->Cookie;
                });
                auto rollback = Kikimr->RunInThreadPool([&] { return tx.Rollback().ExtractValueSync(); });
                runtime.WaitFor("both rollback replies sent", [&] {
                    return (rollbackReplies.contains(dataShard) && !emptyRollback.empty()) || rollback.IsReady();
                }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(rollbacks.size(), 2);
                UNIT_ASSERT(rollbacks.contains(dataShard) && rollbacks.contains(emptyShard));
                UNIT_ASSERT_VALUES_EQUAL(emptyRollback.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(emptyRollback.front()->Get()->Record.GetStatus(),
                    NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
                UNIT_ASSERT(!emptyTablet->SysLocksTable().GetRawLock(lockId));
                UNIT_ASSERT(!hasOpenTx(dataShard));
                UNIT_ASSERT(!rollback.IsReady());
                emptyRollback.Stop().Unblock();
                const auto rolledBack = runtime.WaitFuture(rollback, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL_C(rolledBack.GetStatus(), EStatus::SUCCESS, rolledBack.GetIssues().ToString());
            }
            UNIT_ASSERT(!sentCommit);
            const auto read = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_("SELECT Key, Value FROM `/Root/RerouteFinish`;"),
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
            CompareYson("[]", FormatResultSetYson(read.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(RollbackWaitsForEmptyShardAfterWriteReroute) {
        TFinishAfterWriteReroute<false> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    Y_UNIT_TEST(RejectsConflictingCreationShardsInWriteReplies) {
        TFinishAfterWriteReroute<true> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    // A merge of the transaction's two shards while both of its writes are in flight
    // (applied, results suppressed) must re-route both pending batches to the merged
    // shard: two independent ancestor chains (one per removed shard) are validated in
    // the same destination and the transaction commits with every row applied exactly
    // once.
    class TUncommittedWriteSeqNumMergeReroutesBothShards : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVMerge` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 3
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMerge");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 3u, "expected /Root/SplitKVMerge to have 3 shards");
            const ui64 splitShard = shards[0];
            const ui64 unaffectedShard = shards[1];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            THashSet<ui64> appliedSources;
            auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                const auto action = wire.Observe(ev);
                if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    const auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    const auto origin = record.GetOrigin();
                    // Keep applied batches pending across merge, but let the
                    // writer report errors from either source immediately.
                    if ((origin == splitShard || origin == unaffectedShard)
                            && record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                        appliedSources.insert(origin);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                return action;
            });
            Y_DEFER { runtime.SetObserverFunc(savedObserver); };

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // A read would add read tables to the locks and prevent their transfer.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/SplitKVMerge` (Key, Value) VALUES
                        (1u, "V1"), (2u, "V2"), (3u, "V3"), (4u, "V4"), (5u, "V5"),
                        (6u, "V6"), (7u, "V7"), (8u, "V8"), (9u, "V9"), (10u, "V10"),
                        (2000000000u, "VMid"), (3000000000u, "Big");
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });

            runtime.WaitFor("writes applied on both merge sources", [&] {
                return appliedSources.size() == 2 || future.IsReady();
            }, TDuration::Seconds(30));
            UNIT_ASSERT_C(!future.IsReady(), "Write finished before merge: " << future.GetValue().GetStatus()
                << ". " << future.GetValue().GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(appliedSources.size(), 2);

            // Disable the readiness gate that would otherwise reject a merge of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Merge the two shards holding the pending writes: both are removed,
            // replaced by a single new shard that receives the transferred locks (two
            // ancestor chains) and rows of both. The third shard survives, so the
            // commit stays distributed.
            const ui64 mergeTxId = AsyncMergeTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMerge", {splitShard, unaffectedShard});
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, mergeTxId);

            const auto shardsAfterMerge = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMerge");
            UNIT_ASSERT_VALUES_EQUAL_C(shardsAfterMerge.size(), 2u, "the merge must leave two shards");
            const ui64 mergedShard = *std::find_if(shardsAfterMerge.begin(), shardsAfterMerge.end(),
                [&](ui64 shardId) { return !initialShards.contains(shardId); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.NewShardSends.load() > 0;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.NewShardSends.load() > 0,
                    "no write was re-routed to the merged shard after the merge");
            }

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // Both pending batches were re-routed to the merged shard with their
            // original chains preserved, and answered as duplicates of the transferred
            // ancestor chains.
            {
                const auto writeOps = wire.WriteOpsSnapshot();
                THashSet<ui64> routedOriginalShards;
                THashSet<ui64> routedSeqNums;
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                    if (dest == mergedShard) {
                        UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 1u,
                            "the re-routed batches must preserve the original WriteSeqNums");
                        UNIT_ASSERT_C(rows > 0,
                            "a merge target must receive rows of every removed shard");
                        routedOriginalShards.insert(originalShard);
                        routedSeqNums.insert(seqNum);
                    } else {
                        UNIT_ASSERT_C(initialShards.contains(dest),
                            "no data writes outside the merged shard are expected");
                    }
                }
                UNIT_ASSERT_C(routedOriginalShards.contains(splitShard),
                    "the merged shard must receive the batch of the first removed shard");
                UNIT_ASSERT_C(routedOriginalShards.contains(unaffectedShard),
                    "the merged shard must receive the batch of the second removed shard");
            }

            // The transaction commits through the merge.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                UNIT_ASSERT_C(prepareAncestors.contains(mergedShard),
                    "no prepare message was sent to the merged shard");
                UNIT_ASSERT_C(prepareAncestors.at(mergedShard).contains(splitShard),
                    "the merged shard's prepare must carry the ancestor lock of the first removed shard");
                UNIT_ASSERT_C(prepareAncestors.at(mergedShard).contains(unaffectedShard),
                    "the merged shard's prepare must carry the ancestor lock of the second removed shard");
            }

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVMerge` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,2000000000u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(R"([[1u;["V1"]];[2u;["V2"]];[3u;["V3"]];[4u;["V4"]];[5u;["V5"]];[6u;["V6"]];[7u;["V7"]];[8u;["V8"]];[9u;["V9"]];[10u;["V10"]];[2000000000u;["VMid"]];[3000000000u;["Big"]]])",
                    FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumMergeReroutesBothShards) {
        TUncommittedWriteSeqNumMergeReroutesBothShards tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    enum class EMergeAfterSplit { RetryFirstWrite, RetryTail, LoseIndependentCopy, LoseIndependentWsn, QuietMerge };

    template<EMergeAfterSplit Scenario>
    class TMergeAfterPartialWrite : public TTableDataModificationTester {
        static constexpr bool LoseIndependentWsn = Scenario == EMergeAfterSplit::LoseIndependentWsn;
        static constexpr bool RetryFirstWrite = Scenario == EMergeAfterSplit::RetryFirstWrite || LoseIndependentWsn;
        static constexpr bool FirstWrite = RetryFirstWrite || Scenario == EMergeAfterSplit::LoseIndependentCopy;
        static constexpr bool LoseIndependentCopy = Scenario == EMergeAfterSplit::LoseIndependentCopy;
        static constexpr bool QuietMerge = Scenario == EMergeAfterSplit::QuietMerge;
        static constexpr bool HasPendingRetry = !LoseIndependentCopy && !QuietMerge;

    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
            settings.AppConfig.MutableFeatureFlags()->SetEnableDataShardInMemoryStateMigration(false);
        }

        void DoExecute() override {
            const TString path = "/Root/MergeBranches";
            auto& server = Kikimr->GetTestServer();
            auto& runtime = *server.GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            auto client = Kikimr->GetQueryClient();
            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/MergeBranches` (
                        Key Uint32 NOT NULL, Value Int64 NOT NULL, PRIMARY KEY (Key)
                    ) WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED);
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
            const auto initial = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(initial.size(), 1);
            const ui64 source = initial.front();
            const ui64 tailWsn = FirstWrite ? 1 : 2;
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction();
            });
            if constexpr (!FirstWrite) {
                auto seed = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        UPSERT INTO `/Root/MergeBranches` (Key, Value) VALUES (1u, 10l), (101u, 20l);
                    )"), TTxControl::Tx(tx)).ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(seed.GetStatus(), EStatus::SUCCESS, seed.GetIssues().ToString());
            }

            ui64 left = 0;
            ui64 right = 0;
            ui64 merged = 0;
            ui64 lockId = 0;
            ui32 lockNodeId = 0;
            std::unique_ptr<IEventHandle> heldOriginal;
            std::unique_ptr<IEventHandle> heldLeft;
            bool dropMergedAck = RetryFirstWrite;
            THashSet<ui64> applied;
            THashMap<ui64, THashMap<ui64, ui64>> echoedLocks;
            THashMap<ui64, THashMap<ui64, ui64>> commitLocks;
            TUncommittedWriteWire wire;
            wire.InitialShards.insert(source);
            auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                const auto observed = wire.Observe(ev);
                if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                    auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                    if (forward->Ev && forward->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                        auto& record = static_cast<NEvents::TDataEvents::TEvWrite&>(*forward->Ev).Record;
                        const ui64 dest = forward->TabletId;
                        if (record.OperationsSize() && record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
                            lockId = record.GetLockTxId();
                            lockNodeId = record.GetLockNodeId();
                            // Delivery to a retired shard must reach the pipe cache, which
                            // wakes the writer even if it had no prior subscription.
                            if (dest == source && !right) {
                                if (!heldOriginal) {
                                    heldOriginal.reset(ev.Release());
                                }
                                return TTestActorRuntime::EEventAction::DROP;
                            }
                            if (HasPendingRetry && dest == left && !merged) {
                                if (!heldLeft) {
                                    heldLeft.reset(ev.Release());
                                }
                                return TTestActorRuntime::EEventAction::DROP;
                            }
                            // An increment makes duplicate application visible in the row.
                            for (auto& op : *record.MutableOperations()) {
                                UNIT_ASSERT_VALUES_EQUAL(op.GetType(), NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT);
                                op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT);
                            }
                        }
                        if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit) {
                            for (const auto& lock : record.GetLocks().GetLocks()) {
                                if (lock.GetDataShard() == source) {
                                    UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), 1);
                                    commitLocks[dest][lock.GetCreatedOn()] = lock.GetWriteSeqNums(0).GetWriteSeqNum();
                                }
                            }
                        }
                    }
                } else if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    const auto& record = ev->Get<NEvents::TDataEvents::TEvWriteResult>()->Record;
                    if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED && record.TxLocksSize()) {
                        applied.insert(record.GetOrigin());
                        if (HasPendingRetry && record.GetOrigin() == right) {
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        if (dropMergedAck && record.GetOrigin() != source
                                && record.GetOrigin() != left && record.GetOrigin() != right) {
                            dropMergedAck = false;
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        // Only replies delivered to the writer can establish its commit expectations.
                        for (const auto& lock : record.GetTxLocks()) {
                            if (lock.GetDataShard() == source) {
                                UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), 1);
                                echoedLocks[record.GetOrigin()][lock.GetCreatedOn()] = lock.GetWriteSeqNums(0).GetWriteSeqNum();
                            }
                        }
                    }
                }
                return observed;
            });
            Y_DEFER { runtime.SetObserverFunc(savedObserver); };

            // These first-write cases need a source with no lock. LockRows would
            // leave an abort decision in the snapshot when the source has no WSN.
            const TString pragma = FirstWrite ? "PRAGMA kikimr.KqpDisablePessimisticLocks=\"true\";\n" : "";
            // The left fragment still creates a WSN lock. With no rows there,
            // removing that lock cannot pass a RemoveTx decision to the merged shard.
            const TString rows = LoseIndependentCopy ? "(101u, 7l)" : "(1u, 3l), (101u, 7l)";
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(pragma + "UPSERT INTO `/Root/MergeBranches` (Key, Value) VALUES " + rows + ";"),
                    TTxControl::Tx(tx)).ExtractValueSync();
            });
            const auto checkWriteResultIfReady = [&] {
                if (future.IsReady()) {
                    const auto& result = future.GetValue();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                }
            };
            runtime.WaitFor("write blocked on original shard", [&] { return heldOriginal || future.IsReady(); }, TDuration::Seconds(30));
            checkWriteResultIfReady();
            UNIT_ASSERT(heldOriginal);
            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, source, 100u));
            const auto children = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 2);
            left = children[0];
            right = children[1];
            runtime.Send(heldOriginal.release());
            runtime.WaitFor("right child applied its fragment and left child was reached", [&] {
                return (applied.contains(right) && (!HasPendingRetry || heldLeft)) || future.IsReady();
            }, TDuration::Seconds(30));
            checkWriteResultIfReady();
            UNIT_ASSERT(applied.contains(right) && (!HasPendingRetry || heldLeft));

            if constexpr (!HasPendingRetry) {
                auto written = runtime.WaitFuture(future, TDuration::Seconds(60));
                UNIT_ASSERT_VALUES_EQUAL_C(written.GetStatus(), EStatus::SUCCESS, written.GetIssues().ToString());
                UNIT_ASSERT(applied.contains(left));
                // Both children acknowledged before the writer can observe the merge.
                UNIT_ASSERT_VALUES_EQUAL(echoedLocks.at(left).at(FirstWrite ? left : source), tailWsn);
                UNIT_ASSERT_VALUES_EQUAL(echoedLocks.at(right).at(FirstWrite ? right : source), tailWsn);
            } else {
                UNIT_ASSERT(!applied.contains(left));
                // A cold reboot must preserve the WSN of the branch whose reply was lost.
                RebootTablet(runtime, right, edge);
            }

            if constexpr (LoseIndependentCopy) {
                const auto table = Navigate(runtime, edge, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
                runtime.SendToPipe(left, edge, new TEvDataShard::TEvGetOpenTxs(table->ResultSet.at(0).TableId.PathId));
                const auto open = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(edge);
                UNIT_ASSERT(!open->Get()->OpenTxs.contains(lockId));
                LoseLockOnShard(runtime, edge, left, lockId, lockNodeId);
            }

            CompactMergeSources(server, edge, path, children);
            WaitTxNotification(server, edge, AsyncMergeTable(server, edge, path, children));
            const auto mergedShards = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(mergedShards.size(), 1);
            merged = mergedShards.front();

            if constexpr (LoseIndependentCopy) {
                // The commit must fail on the missing left key even though the
                // merged shard preserved the right key under the same LockTxId.
                auto* tablet = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, merged)));
                UNIT_ASSERT(tablet);
                // Snapshot acknowledgement can precede the final lock checks.
                runtime.WaitFor("merged shard is ready", [&] { return tablet->GetState() == NDataShard::TShardState::Ready; },
                    TDuration::Seconds(30));
                const auto lock = tablet->SysLocksTable().GetRawLock(lockId);
                UNIT_ASSERT(lock && !lock->IsBroken() && !lock->IsTrackingOnly());
                UNIT_ASSERT(!lock->FindAncestorLock({source, left}));
                const auto* surviving = lock->FindAncestorLock({source, right});
                UNIT_ASSERT(surviving && !NDataShard::TSysLocks::TLock::IsError(surviving->Counter));
                UNIT_ASSERT_VALUES_EQUAL(surviving->WriteSeqNumStates.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(surviving->WriteSeqNumStates.begin()->second.WriteSeqNum, tailWsn);
            }

            if constexpr (HasPendingRetry) {
                runtime.Send(heldLeft.release());
                if constexpr (FirstWrite) {
                    runtime.WaitFor("reply lost after applying the merged retry", [&] {
                        return !dropMergedAck || future.IsReady();
                    }, TDuration::Seconds(30));
                    checkWriteResultIfReady();
                    UNIT_ASSERT(!dropMergedAck);
                    // Force another delivery to D with both logical locks already persisted.
                    RebootTablet(runtime, merged, edge);
                }
                auto written = runtime.WaitFuture(future, TDuration::Seconds(60));
                UNIT_ASSERT_VALUES_EQUAL_C(written.GetStatus(), EStatus::SUCCESS, written.GetIssues().ToString());
                THashMap<ui64, size_t> retriedChildren;
                for (const auto& [dest, wsn, owner, rows, ancestors] : wire.WriteOpsSnapshot()) {
                    if (dest == merged) {
                        UNIT_ASSERT_VALUES_EQUAL(owner, source);
                        UNIT_ASSERT_VALUES_EQUAL(wsn, tailWsn);
                        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
                        UNIT_ASSERT_VALUES_EQUAL(ancestors.size(), 2);
                        ++retriedChildren[ancestors.back()];
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(retriedChildren.size(), 2);
                UNIT_ASSERT(retriedChildren.contains(left) && retriedChildren.contains(right));
                const auto& mergedCreationShards = echoedLocks.at(merged);
                if constexpr (FirstWrite) {
                    UNIT_ASSERT_GE(retriedChildren.at(left), 2);
                    UNIT_ASSERT_GE(retriedChildren.at(right), 2);
                    UNIT_ASSERT_VALUES_EQUAL(mergedCreationShards.size(), 2);
                    UNIT_ASSERT(mergedCreationShards.contains(right) && mergedCreationShards.contains(merged));
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(mergedCreationShards.size(), 1);
                    UNIT_ASSERT(mergedCreationShards.contains(source));
                }
            }

            ui64 wsnLossShard = 0;
            if constexpr (LoseIndependentWsn) {
                wsnLossShard = SplitWithModifiedRightSnapshot(server, edge, path, merged, 150u, [&](auto& record) {
                    for (auto& lock : *record.MutableLocks()) {
                        if (lock.GetLockId() == lockId) {
                            for (auto& ancestor : *lock.MutableAncestorLocks()) {
                                if (ancestor.GetTabletId() == source && ancestor.GetCreatedOn() == right) {
                                    // Leave the logical lock, generation and counter intact.
                                    UNIT_ASSERT(ancestor.WriteSeqNumStatesSize());
                                    ancestor.ClearWriteSeqNumStates();
                                    return true;
                                }
                            }
                        }
                    }
                    return false;
                });
            } else if constexpr (RetryFirstWrite || QuietMerge) {
                // Split the merged range with all writes acknowledged. The writer
                // must include the empty right shard in commit. In the quiet case
                // its last known participants are the two original split children.
                WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, merged, 150u));
            }

            const auto final = GetTableShards(&server, edge, path);
            if constexpr (LoseIndependentWsn) {
                UNIT_ASSERT_VALUES_EQUAL(wsnLossShard, final.at(1));
                auto* tablet = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, wsnLossShard)));
                UNIT_ASSERT(tablet);
                runtime.WaitFor("empty destination ready", [&] { return tablet->GetState() == NDataShard::TShardState::Ready; },
                    TDuration::Seconds(30));
                const auto lock = tablet->SysLocksTable().GetRawLock(lockId);
                UNIT_ASSERT(lock && !lock->IsBroken());
                const auto* damaged = lock->FindAncestorLock({source, right});
                const auto* intact = lock->FindAncestorLock({source, merged});
                UNIT_ASSERT(damaged && damaged->WriteSeqNumStates.empty());
                UNIT_ASSERT(!NDataShard::TSysLocks::TLock::IsError(damaged->Counter));
                UNIT_ASSERT(intact && intact->WriteSeqNumStates.size() == 1);
                UNIT_ASSERT_VALUES_EQUAL(intact->WriteSeqNumStates.begin()->second.WriteSeqNum, tailWsn);
            }
            auto commit = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            constexpr bool lostLockState = LoseIndependentCopy || LoseIndependentWsn;
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), lostLockState ? EStatus::ABORTED : EStatus::SUCCESS,
                commit.GetIssues().ToString());
            if constexpr (lostLockState) {
                UNIT_ASSERT_C(HasIssue(commit.GetIssues(), NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED), commit.GetIssues().ToString());
            }
            if constexpr (LoseIndependentCopy) {
                const auto& expected = commitLocks.at(merged);
                UNIT_ASSERT_VALUES_EQUAL(expected.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(expected.at(left), tailWsn);
                UNIT_ASSERT_VALUES_EQUAL(expected.at(right), tailWsn);
            } else if constexpr (FirstWrite || QuietMerge) {
                UNIT_ASSERT_VALUES_EQUAL(final.size(), 2);
                for (ui64 shard : final) {
                    const auto& expected = commitLocks.at(shard);
                    UNIT_ASSERT_VALUES_EQUAL(expected.at(FirstWrite ? merged : source), tailWsn);
                    if constexpr (FirstWrite) {
                        // Both creation ranges cross the last split boundary.
                        UNIT_ASSERT_VALUES_EQUAL(expected.at(right), tailWsn);
                    }
                }
            }
            auto read = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    SELECT Key, Value FROM `/Root/MergeBranches` ORDER BY Key;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
            CompareYson(lostLockState ? "[]" : FirstWrite ? "[[1u;3];[101u;7]]" : "[[1u;13];[101u;27]]",
                FormatResultSetYson(read.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST_TWIN(MergeRetriesPartialSplitWrite, FirstWrite) {
        TMergeAfterPartialWrite<FirstWrite ? EMergeAfterSplit::RetryFirstWrite : EMergeAfterSplit::RetryTail> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    Y_UNIT_TEST(MergeAbortsAfterLosingIndependentAncestorLock) {
        TMergeAfterPartialWrite<EMergeAfterSplit::LoseIndependentCopy> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    Y_UNIT_TEST(SplitAbortsAfterLosingOneAncestorWsnOnEmptyShard) {
        TMergeAfterPartialWrite<EMergeAfterSplit::LoseIndependentWsn> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    Y_UNIT_TEST(QuietMergeAndSplitKeepBothExpectedCopies) {
        TMergeAfterPartialWrite<EMergeAfterSplit::QuietMerge> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    template<bool Lost>
    class TMergeCreatesWideAncestorLock : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            const TString path = "/Root/MergeWideLock";
            auto& server = Kikimr->GetTestServer();
            auto& runtime = *server.GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            auto client = Kikimr->GetQueryClient();
            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/MergeWideLock` (
                        Key Uint32 NOT NULL, Value String NOT NULL, PRIMARY KEY (Key)
                    ) WITH (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1, UNIFORM_PARTITIONS = 2);
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
            const auto sources = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(sources.size(), 2);
            const ui64 owner = sources[0];
            ui64 createdOn = 0;
            ui64 lockId = 0;
            ui32 lockNodeId = 0;
            std::unique_ptr<IEventHandle> held;
            TVector<ui64> firstRetryWsns;
            THashMap<ui64, ui64> prepareWsns;
            THashSet<ui64> affectedShards;
            auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                    auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                    if (forward->Ev && forward->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                        const auto& record = static_cast<const NEvents::TDataEvents::TEvWrite&>(*forward->Ev).Record;
                        if (forward->TabletId == owner && !createdOn && record.OperationsSize()) {
                            if (!held) {
                                lockId = record.GetLockTxId();
                                lockNodeId = record.GetLockNodeId();
                                held.reset(ev.Release());
                            }
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        if (forward->TabletId == createdOn && record.OperationsSize() && firstRetryWsns.empty()) {
                            for (const auto& op : record.GetOperations()) {
                                UNIT_ASSERT_VALUES_EQUAL(op.AncestorsSize(), 1);
                                UNIT_ASSERT_VALUES_EQUAL(op.GetAncestors(0), owner);
                                firstRetryWsns.push_back(op.GetWriteSeqNum().GetWriteSeqNum());
                            }
                        }
                        if (record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit) {
                            UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 0);
                            for (const auto& lock : record.GetLocks().GetLocks()) {
                                if (lock.GetDataShard() == owner && lock.GetCreatedOn() == createdOn) {
                                    UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), 1);
                                    prepareWsns[forward->TabletId] = lock.GetWriteSeqNums(0).GetWriteSeqNum();
                                }
                            }
                        }
                    } else if (forward->Ev && forward->Ev->Type() == TEvTxProxy::TEvProposeTransaction::EventType) {
                        const auto& tx = static_cast<const TEvTxProxy::TEvProposeTransaction&>(*forward->Ev).Record.GetTransaction();
                        for (const auto& affected : tx.GetAffectedSet()) {
                            affectedShards.insert(affected.GetTabletId());
                        }
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
            Y_DEFER { runtime.SetObserverFunc(savedObserver); };

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction();
            });
            // Each value exceeds half the row-batch limit. They get separate WSNs
            // while the writer can still send both batches in a single request.
            auto params = TParamsBuilder().AddParam("$value").String(TString(5 * 1024 * 1024, 'x')).Build().Build();
            // No lock may exist on the source before the merge. The retry must
            // create (Owner, CreatedOn) on a tablet with a wider key range.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    DECLARE $value AS String;
                    UPSERT INTO `/Root/MergeWideLock` (Key, Value) VALUES (1u, $value), (2u, $value);
                )"), TTxControl::Tx(tx), std::move(params)).ExtractValueSync();
            });
            runtime.WaitFor("first request held before merge", [&] { return held || future.IsReady(); }, TDuration::Seconds(30));
            if (future.IsReady()) {
                const auto& result = future.GetValue();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
            UNIT_ASSERT(held);
            SetSplitMergePartCountLimit(&runtime, -1);
            WaitTxNotification(server, edge, AsyncMergeTable(server, edge, path, sources));
            const auto merged = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(merged.size(), 1);
            createdOn = merged.front();
            runtime.Send(held.release());
            auto written = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(written.GetStatus(), EStatus::SUCCESS, written.GetIssues().ToString());
            UNIT_ASSERT(firstRetryWsns == TVector<ui64>({1, 2}));

            // The right destination intersects the creation range on D but
            // lies outside the original A range and has no rows of this write.
            WaitTxNotification(server, edge, AsyncSplitTable(server, edge, path, createdOn, 3000000000u));
            const auto final = GetTableShards(&server, edge, path);
            UNIT_ASSERT_VALUES_EQUAL(final.size(), 2);
            if constexpr (Lost) {
                LoseLockOnShard(runtime, edge, final[1], lockId, lockNodeId);
            }
            auto commit = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), Lost ? EStatus::ABORTED : EStatus::SUCCESS, commit.GetIssues().ToString());
            for (ui64 shard : final) {
                UNIT_ASSERT_VALUES_EQUAL(prepareWsns.at(shard), 2);
                if constexpr (!Lost) {
                    UNIT_ASSERT(affectedShards.contains(shard));
                }
            }
            auto read = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    SELECT Key, CAST(LENGTH(Value) AS Uint64) FROM `/Root/MergeWideLock` ORDER BY Key;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
            CompareYson(Lost ? "[]" : "[[1u;5242880u];[2u;5242880u]]", FormatResultSetYson(read.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST_TWIN(MergeTransfersCompleteTailToWideAncestorLock, Lost) {
        TMergeCreatesWideAncestorLock<Lost> tester;
        tester.SetUseRealThreads(false);
        tester.Execute(/*prepareTables=*/false);
    }

    // A split whose boundary leaves one covering target with no re-routed rows and no
    // transferred locks (a plain UPSERT has no buffer lookup, so the removed shard's
    // TxManager entry is lockless once its write ack is suppressed) must still join the
    // commit: the target holds the DataShard-side transferred chain of the removed
    // shard, so it receives a covering prepare (and the transferred lock is cleaned).
    // Without the empty-target registration the commit waits for the target forever.
    class TUncommittedWriteSeqNumSplitWithEmptyTargetJoinsCommit : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVEmptyTarget` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVEmptyTarget");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVEmptyTarget to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            wire.SuppressResultsFrom = {splitShard};
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // A plain UPSERT without a SELECT: no buffer-table lookup, so no lock echo
            // besides the write ack (suppressed below) reaches the removed shard.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(BuildKvUpsertQuery("/Root/SplitKVEmptyTarget", 20)),
                    TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.SuppressedAckCompleted.load() >= 1;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.SuppressedAckCompleted.load() >= 1, "the split shard's write was not applied");
            }

            SetSplitMergePartCountLimit(&runtime, -1);

            // Split high: every written key is below the boundary, so all rows land in
            // the left new shard and the right one receives nothing (the empty target).
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVEmptyTarget", splitShard, 100u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVEmptyTarget");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.NewShardSends.load() > 0;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.NewShardSends.load() > 0,
                    "no write was re-routed to the new shards after the split");
            }

            // All re-routed rows must land in one target; the other one is the empty
            // target (it receives only the empty chain-carrying batch).
            ui64 emptyTarget = 0;
            {
                THashSet<ui64> dataDestinations;
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : wire.WriteOpsSnapshot()) {
                    if (newShards.contains(dest) && rows > 0) {
                        dataDestinations.insert(dest);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL_C(dataDestinations.size(), 1u,
                    "all rows must be re-routed to a single new shard");
                for (const ui64 shardId : newShards) {
                    if (!dataDestinations.contains(shardId)) {
                        emptyTarget = shardId;
                    }
                }
                UNIT_ASSERT_C(emptyTarget != 0, "no empty target shard was found");
            }

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            {
                const auto writeOps = wire.WriteOpsSnapshot();
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                    UNIT_ASSERT_C(dest != emptyTarget || rows == 0,
                        "the empty target must not receive data writes");
                }
            }

            // The transaction commits through the split: the empty target joins the
            // commit with a covering prepare.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            {
                const auto prepareAncestors = wire.PrepareAncestorsSnapshot();
                UNIT_ASSERT_C(prepareAncestors.contains(emptyTarget),
                    "no prepare message was sent to the empty target shard");
            }

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVEmptyTarget` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumSplitWithEmptyTargetJoinsCommit) {
        TUncommittedWriteSeqNumSplitWithEmptyTargetJoinsCommit tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // An INSERT-only Read Committed statement defers its affected-rows flush to the
    // commit, so the commit takes the Flush path. A split during that flush (the write
    // applied but unacknowledged) must still be survived: the flush's retry re-resolve
    // re-routes the batch and transfers the removed shard, and the pre-prepare resolve
    // round after the flush re-resolves the partitioning before the distributed prepare.
    class TUncommittedWriteSeqNumInsertSplitDuringFlushSurvives : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVInsert` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVInsert");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVInsert to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            wire.SuppressResultsFrom = {splitShard};
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    INSERT INTO `/Root/SplitKVInsert` (Key, Value) VALUES
                        (1u, "V1"), (2u, "V2"), (3u, "V3"), (4u, "V4"), (5u, "V5"),
                        (6u, "V6"), (7u, "V7"), (8u, "V8"), (9u, "V9"), (10u, "V10"),
                        (11u, "V11"), (12u, "V12"), (13u, "V13"), (14u, "V14"), (15u, "V15"),
                        (16u, "V16"), (17u, "V17"), (18u, "V18"), (19u, "V19"), (20u, "V20"),
                        (3000000000u, "Big");
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.SuppressedAckCompleted.load() >= 1;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.SuppressedAckCompleted.load() >= 1, "the split shard's insert was not applied");
            }

            SetSplitMergePartCountLimit(&runtime, -1);

            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVInsert", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // The transaction commits through the split (the commit flush path: the
            // INSERT's flush plus the pre-prepare resolve round).
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVInsert` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumInsertSplitDuringFlushSurvives) {
        TUncommittedWriteSeqNumInsertSplitDuringFlushSurvives tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A single-shard Read Committed transaction (exactly one write action) whose only
    // shard is quietly split after the write was acknowledged: the pre-prepare resolve
    // round transfers the shard's participant state to both covering shards
    // without adding actions, so the transaction stops being
    // single-shard while ActionsCount stays 1. The commit must fall back from the
    // immediate commit to the distributed prepare (both covering shards join) and
    // succeed with every row applied exactly once.
    class TUncommittedWriteSeqNumSingleShardQuietSplitSurvives : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVSingleShard` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSingleShard");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 1u, "expected /Root/SplitKVSingleShard to have a single shard");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // A plain UPSERT touching only the single shard: exactly one write action
            // (ActionsCount == 1). No SELECT: a read would add a second action. The
            // statement completes with its write acknowledged — the split below is
            // quiet (no in-flight traffic, no pending batches).
            auto result = Kikimr->RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/SplitKVSingleShard` (Key, Value) VALUES
                        (1u, "V1"), (2u, "V2"), (3u, "V3"), (4u, "V4"), (5u, "V5"),
                        (6u, "V6"), (7u, "V7"), (8u, "V8"), (9u, "V9"), (10u, "V10"),
                        (11u, "V11"), (12u, "V12"), (13u, "V13"), (14u, "V14"), (15u, "V15"),
                        (16u, "V16"), (17u, "V17"), (18u, "V18"), (19u, "V19"), (20u, "V20");
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            SetSplitMergePartCountLimit(&runtime, -1);

            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSingleShard", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVSingleShard");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            // The commit must survive the quiet split: the resolve round reveals it,
            // The resolve transfers the single shard's state to both covering shards
            // and the commit falls back to the distributed prepare.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            {
                const auto prepareReceiving = wire.PrepareReceivingSnapshot();
                for (const ui64 shardId : newShards) {
                    UNIT_ASSERT_C(prepareReceiving.contains(shardId),
                        "no prepare message was sent to a covering shard");
                }
            }

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVSingleShard` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,
                            11u,12u,13u,14u,15u,16u,17u,18u,19u,20u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(R"([[1u;["V1"]];[2u;["V2"]];[3u;["V3"]];[4u;["V4"]];[5u;["V5"]];[6u;["V6"]];[7u;["V7"]];[8u;["V8"]];[9u;["V9"]];[10u;["V10"]];[11u;["V11"]];[12u;["V12"]];[13u;["V13"]];[14u;["V14"]];[15u;["V15"]];[16u;["V16"]];[17u;["V17"]];[18u;["V18"]];[19u;["V19"]];[20u;["V20"]]])",
                    FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumSingleShardQuietSplitSurvives) {
        TUncommittedWriteSeqNumSingleShardQuietSplitSurvives tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // Multi-hop re-route: the first re-route sends the batch to a brand-new shard with
    // Owner = the original removed shard; the batch is held undelivered there,
    // the intermediate shard is split as well, and the second reroute must preserve
    // Owner and WriteSeqNum and append the intermediate shard to Ancestors. The
    // ancestor chain transferred through the intermediate shard lets the final
    // destination apply the batch as a continuation. A separate pessimistic
    // current lock on the intermediate shard has no WSN and is lost on split;
    // its commit obligation must still reject the transaction.
    template<bool PessimisticLocks>
    class TUncommittedWriteSeqNumMultiHopReroute : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVMultiHop` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMultiHop");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVMultiHop to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            THashSet<ui64> pessimisticOwners;
            auto observer = [&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NEvents::TDataEvents::TEvLockRowsResult::EventType) {
                    with_lock(wire.Mutex) {
                        for (const auto& lock : ev->Get<NEvents::TDataEvents::TEvLockRowsResult>()->Record.GetLocks()) {
                            UNIT_ASSERT_VALUES_EQUAL(lock.GetCreatedOn(), lock.GetDataShard());
                            UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), 0);
                            pessimisticOwners.insert(lock.GetDataShard());
                        }
                    }
                }
                return wire.Observe(ev);
            };
            auto saveObserver = runtime.SetObserverFunc(observer);
            Y_DEFER { runtime.SetObserverFunc(saveObserver); };
            const TString pragma = PessimisticLocks ? TString{} : TString{"PRAGMA kikimr.KqpDisablePessimisticLocks=\"true\";\n"};

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // The first write fully succeeds: the lock and the WriteSeqNum chain (1..20)
            // exist on the shard that is about to be split.
            {
                auto result = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(
                        Q_(pragma + BuildKvUpsertQuery("/Root/SplitKVMultiHop", 20) + "; SELECT Key, Value FROM `/Root/SplitKVMultiHop` WHERE Key IN (3000000000u);"),
                        TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Split #1: the removed shard is replaced by two new shards.
            const ui64 splitTxId1 = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMultiHop", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId1);

            const auto shardsAfterSplit1 = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMultiHop");
            THashSet<ui64> newShards1;
            for (const ui64 shardId : shardsAfterSplit1) {
                if (!initialShards.contains(shardId)) {
                    newShards1.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards1.size(), 2u, "the first split must produce two new shards");

            // Hold the re-routed batch undelivered on whichever new shard it lands on
            // (keys 21..25 all belong to one of them): it stays pending on the
            // intermediate shard.
            with_lock(wire.Mutex) {
                wire.HoldWritesTo = newShards1;
            }

            // The second write targets the removed shard through the stale partitioning
            // and is re-routed to the intermediate shard (held undelivered).
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(pragma + R"(
                    UPSERT INTO `/Root/SplitKVMultiHop` (Key, Value) VALUES
                        (21u, "V21"), (22u, "V22"), (23u, "V23"), (24u, "V24"), (25u, "V25");
                    SELECT Key, Value FROM `/Root/SplitKVMultiHop` WHERE Key IN (3000000000u);
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    with_lock(wire.Mutex) {
                        return wire.HeldWrite != nullptr;
                    }
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.HeldWrite != nullptr, "the re-routed batch was not observed on an intermediate shard");
            }
            const ui64 intermediateShard = wire.HeldWriteTablet;
            UNIT_ASSERT_C(newShards1.contains(intermediateShard),
                "the first re-route must target a new shard");
            with_lock(wire.Mutex) {
                wire.HoldWritesTo.clear();
                UNIT_ASSERT_VALUES_EQUAL(pessimisticOwners.contains(intermediateShard), PessimisticLocks);
            }

            // Split #2: the intermediate shard is removed as well, replaced by two
            // shards; the transferred ancestor chains (including the original removed
            // shard's chain) move to all of its destinations.
            const ui64 splitTxId2 = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMultiHop", intermediateShard, 15u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId2);

            const auto shardsAfterSplit2 = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVMultiHop");
            THashSet<ui64> finalShardCandidates;
            for (const ui64 shardId : shardsAfterSplit2) {
                if (!initialShards.contains(shardId) && shardId != intermediateShard) {
                    finalShardCandidates.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(finalShardCandidates.size(), 3u,
                "the second split must produce two more new shards");

            // Re-deliver the held batch to the now-removed intermediate tablet: the
            // delivery problem drives the paced retries into the re-resolve and the
            // second re-route to the final destination.
            runtime.Send(wire.HeldWrite.release());

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    for (const auto& [dest, seqNum2, originalShard, rows2, ancestors] : wire.WriteOpsSnapshot()) {
                        if (ancestors == TVector<ui64>{splitShard, intermediateShard}
                                && finalShardCandidates.contains(dest)) {
                            return true;
                        }
                    }
                    return false;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
            }
            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto results = wire.WriteResultsSnapshot();
            for (const ui64 shard : finalShardCandidates) {
                bool echoed = false;
                for (const auto& writeResult : results) {
                    if (writeResult.Origin == shard
                            && writeResult.Status == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                        for (const auto& [owner, writer, wsn] : writeResult.ChainEntries) {
                            echoed |= owner == splitShard && wsn == 2;
                        }
                    }
                }
                UNIT_ASSERT_C(echoed, TStringBuilder() << "missing ancestor WSN=2 echo from " << shard);
            }

            // The second reroute extends Ancestors while preserving its first element
            // (Owner) and the original WriteSeqNum.
            {
                const auto writeOps = wire.WriteOpsSnapshot();
                THashSet<ui64> finalDestinations;
                THashSet<ui64> dataFinalDestinations;
                for (const auto& [dest, seqNum, originalShard, rows, ancestors] : writeOps) {
                    if (finalShardCandidates.contains(dest) && originalShard == splitShard) {
                        // The surviving first-split child keeps [source]; children of
                        // the second split must include the intermediate destination.
                        const TVector<ui64> expectedAncestors = newShards1.contains(dest)
                            ? TVector<ui64>{splitShard}
                            : TVector<ui64>{splitShard, intermediateShard};
                        UNIT_ASSERT_VALUES_EQUAL(ancestors.size(), expectedAncestors.size());
                        for (size_t i = 0; i < expectedAncestors.size(); ++i) {
                            UNIT_ASSERT_VALUES_EQUAL(ancestors[i], expectedAncestors[i]);
                        }
                        UNIT_ASSERT_VALUES_EQUAL_C(seqNum, 2u,
                            "the twice re-routed batch must preserve the original WriteSeqNum");
                        finalDestinations.insert(dest);
                        if (rows > 0) {
                            dataFinalDestinations.insert(dest);
                        }
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL_C(finalDestinations.size(), finalShardCandidates.size(),
                    "the twice re-routed chain must be delivered to every covering shard of each re-route");
                UNIT_ASSERT_VALUES_EQUAL_C(dataFinalDestinations.size(), 1u,
                    "keys 21..25 must land on a single final destination");
            }

            // WSN state survives both splits. LockRows also established a
            // separate C,C lock when enabled; it had no current WSN to transfer.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), PessimisticLocks ? EStatus::ABORTED : EStatus::SUCCESS,
                commitResult.GetIssues().ToString());

            if constexpr (PessimisticLocks) {
                UNIT_ASSERT_C(HasIssue(commitResult.GetIssues(), NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED),
                    commitResult.GetIssues().ToString());
                const auto prepares = wire.PrepareAncestorsSnapshot();
                for (const ui64 shard : finalShardCandidates) {
                    if (!newShards1.contains(shard)) {
                        UNIT_ASSERT(prepares.contains(shard));
                        UNIT_ASSERT(prepares.at(shard).contains(intermediateShard));
                    }
                }
                return;
            }

            runtime.SetObserverFunc(saveObserver);

            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVMultiHop` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,
                            21u,22u,23u,24u,25u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(25), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumMultiHopReroute) {
        TUncommittedWriteSeqNumMultiHopReroute<false> tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumMultiHopRejectsLostPessimisticLock) {
        TUncommittedWriteSeqNumMultiHopReroute<true> tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A reroute (split/merge) erases the removed shard's records from the write
    // actor's controller and from the TxManager. Events referencing the dead tablet
    // can still arrive afterwards — a pipe delivery problem, a stale error result,
    // a stale acknowledgement. None of them may fail the transaction: the reroute
    // already transferred the pending batches and the participant state to the
    // covering shards, so late events for the dead tablet are stale by definition.
    // The transaction must commit and every row must be applied exactly once.
    class TUncommittedWriteSeqNumLateEventsForRemovedShard : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVLateEvents` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLateEvents");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVLateEvents to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // The first write fully succeeds: the lock and the WriteSeqNum chain (1..20)
            // exist on the shard that is about to be split.
            {
                auto result = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(
                        Q_(BuildKvUpsertQuery("/Root/SplitKVLateEvents", 20) + "; SELECT Key, Value FROM `/Root/SplitKVLateEvents` WHERE Key IN (3000000000u);"),
                        TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
            const TActorId writeActorId = wire.WriteActorIdSnapshot();
            UNIT_ASSERT_C(writeActorId != TActorId(), "the write actor id was not observed on a data write");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Quiet split: the removed shard is replaced by two new shards.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLateEvents", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            const auto shardsAfterSplit = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVLateEvents");
            THashSet<ui64> newShards;
            for (const ui64 shardId : shardsAfterSplit) {
                if (!initialShards.contains(shardId)) {
                    newShards.insert(shardId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(newShards.size(), 2u, "the split must produce two new shards");

            // Hold the re-routed batch undelivered on the new shards: the write actor
            // stays in-flight with the reroute fully applied while the late events
            // for the removed shard are injected.
            with_lock(wire.Mutex) {
                wire.HoldWritesTo = newShards;
            }

            // The second write targets the removed shard through the stale partitioning
            // and is re-routed to a new shard (held undelivered).
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/SplitKVLateEvents` (Key, Value) VALUES
                        (21u, "V21"), (22u, "V22"), (23u, "V23"), (24u, "V24"), (25u, "V25");
                    SELECT Key, Value FROM `/Root/SplitKVLateEvents` WHERE Key IN (3000000000u);
                )"), TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    with_lock(wire.Mutex) {
                        return wire.HeldWrite != nullptr;
                    }
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.HeldWrite != nullptr, "the re-routed batch was not observed on a new shard");
            }

            // The reroute is complete: the removed shard is erased from the write
            // actor's controller and TxManager state. Inject the late events for it.
            runtime.Send(IEventHandle::Create(
                writeActorId, writeActorId,
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(splitShard, /* notDelivered */ true)));
            auto lateError = NEvents::TDataEvents::TEvWriteResult::BuildError(
                splitShard, 0, NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR,
                "late result for a shard removed by a reroute");
            runtime.Send(new IEventHandle(
                writeActorId, writeActorId, lateError.release(), /*flags*/ 0, /*cookie*/ 1));
            auto lateCompleted = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(splitShard);
            runtime.Send(new IEventHandle(
                writeActorId, writeActorId, lateCompleted.release(), /*flags*/ 0, /*cookie*/ 1));

            // Release the held re-routed batch: the write proceeds to the new shard
            // and the transaction completes.
            with_lock(wire.Mutex) {
                wire.HoldWritesTo.clear();
            }
            runtime.Send(wire.HeldWrite.release());

            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // The transaction commits through the split.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            // Every row is applied exactly once.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVLateEvents` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,
                            21u,22u,23u,24u,25u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(25), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumLateEventsForRemovedShard) {
        TUncommittedWriteSeqNumLateEventsForRemovedShard tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // A Read Committed SELECT over the splitting shard's keys must not prevent the
    // write-stage split handling: RC reads take no read locks (no read-tables on the
    // tx's lock), so the write-only lock still transfers with its uncommitted chain
    // and the re-routed batch validates. The transaction survives with every row
    // applied exactly once.
    class TUncommittedWriteSeqNumReadFromSplittingShardStillTransfers : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVReadBreak` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVReadBreak");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVReadBreak to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            wire.SuppressResultsFrom = {splitShard};
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::ReadCommittedRW()).ExtractValueSync().GetTransaction(); });

            // The SELECT reads a key of the splitting shard; the write's result is
            // suppressed so the batch stays pending for the re-route.
            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(
                    Q_(BuildKvUpsertQuery("/Root/SplitKVReadBreak", 20) + "; SELECT Key, Value FROM `/Root/SplitKVReadBreak` WHERE Key IN (1u, 3000000000u);"),
                    TTxControl::Tx(tx)).ExtractValueSync(); });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return wire.SuppressedAckCompleted.load() >= 1;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
                UNIT_ASSERT_C(wire.SuppressedAckCompleted.load() >= 1, "the split shard's write was not applied");
            }

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVReadBreak", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            // The write phase survives the split: RC reads do not mark the lock with
            // read tables, so the split transfers it and the re-routed batch validates.
            auto result = runtime.WaitFuture(future, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            // The transaction commits through the split.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());

            runtime.SetObserverFunc(saveObserver);

            // Every row is applied exactly once.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVReadBreak` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(BuildExpectedKvYson(20), FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumReadFromSplittingShardStillTransfers) {
        TUncommittedWriteSeqNumReadFromSplittingShardStillTransfers tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // The pre-prepare re-resolve round is gated on Read Committed: for other isolation
    // levels a quiet split between the acknowledged write and the commit still breaks
    // the distributed commit (the removed shard stays a participant and its prepare
    // cannot be delivered). Documented current behavior.
    class TUncommittedWriteSeqNumQuietSplitNonReadCommittedCommitFails : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            SetupUncommittedWriteSeqNum(settings);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();

            auto create = Kikimr->RunCall([&] {
                return client.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/SplitKVNonRC` (
                        Key Uint32 not null,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        AUTO_PARTITIONING_BY_SIZE = DISABLED,
                        AUTO_PARTITIONING_BY_LOAD = DISABLED,
                        UNIFORM_PARTITIONS = 2
                    );
                )"), TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

            auto edgeActor = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVNonRC");
            UNIT_ASSERT_VALUES_EQUAL_C(shards.size(), 2u, "expected /Root/SplitKVNonRC to have 2 shards");
            const ui64 splitShard = shards[0];
            const THashSet<ui64> initialShards(shards.begin(), shards.end());

            TUncommittedWriteWire wire;
            wire.InitialShards = initialShards;
            auto observer = [&wire](TAutoPtr<IEventHandle>& ev) { return wire.Observe(ev); };
            auto saveObserver = runtime.SetObserverFunc(observer);

            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto tx = Kikimr->RunCall([&] {
                return session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync().GetTransaction(); });

            // One write query, fully acknowledged: the SELECT forces the deferred
            // effects flush and reads the unaffected shard only.
            {
                auto result = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(
                        Q_(BuildKvUpsertQuery("/Root/SplitKVNonRC", 20) + "; SELECT Key, Value FROM `/Root/SplitKVNonRC` WHERE Key IN (3000000000u);"),
                        TTxControl::Tx(tx)).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
            UNIT_ASSERT_VALUES_EQUAL_C(wire.NewShardSends.load(), 0u, "no re-sends are expected before the split");

            // Disable the readiness gate that would otherwise reject a split of a
            // freshly created table whose shards have not reported stats yet.
            SetSplitMergePartCountLimit(&runtime, -1);

            // Quiet split of the shard that owns the small keys.
            const ui64 splitTxId = AsyncSplitTable(Kikimr->GetTestServer(), edgeActor, "/Root/SplitKVNonRC", splitShard, 10u);
            WaitTxNotification(Kikimr->GetTestServer(), edgeActor, splitTxId);

            runtime.SetObserverFunc(saveObserver);

            // Without the pre-prepare re-resolve round the commit cannot survive: the
            // covering prepare for the removed shard cannot be delivered.
            auto commitResult = Kikimr->RunCall([&] { return tx.Commit().ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::UNAVAILABLE,
                TStringBuilder() << commitResult.GetStatus() << ": " << commitResult.GetIssues().ToString());

            // The cluster stays usable and the uncommitted rows are not applied.
            {
                auto check = Kikimr->RunCall([&] {
                    return session.ExecuteQuery(Q_(R"(
                        SELECT Key, Value FROM `/Root/SplitKVNonRC` WHERE Key IN (
                            1u,2u,3u,4u,5u,6u,7u,8u,9u,10u,11u,12u,13u,14u,15u,16u,17u,18u,19u,20u,3000000000u
                        ) ORDER BY Key;
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(check.GetStatus(), EStatus::SUCCESS, check.GetIssues().ToString());
                CompareYson(R"([])", FormatResultSetYson(check.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(UncommittedWriteSeqNumQuietSplitNonReadCommittedCommitFails) {
        TUncommittedWriteSeqNumQuietSplitNonReadCommittedCommitFails tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    static void UpdateIndexStreamWriteConfig(TKikimrRunner& kikimr, bool enable) {
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        NKikimrConfig::TAppConfig config = *kikimr.GetTestServer().GetSettings().AppConfig;
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(enable);

        for (const auto& service : {
                MakeKqpProxyID(runtime.GetNodeId()),
                MakeKqpCompileServiceID(runtime.GetNodeId())}) {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            *request->Record.MutableConfig() = config;
            runtime.Send(service, edgeActor, request.Release());
            auto response = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(
                edgeActor, TDuration::Seconds(10));
            UNIT_ASSERT_C(response, "KQP service must acknowledge the EnableIndexStreamWrite update");
        }
    }

    Y_UNIT_TEST(IndexStreamWriteToggleInsideTransaction) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto create = client.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/test` (
                Key Uint32 NOT NULL,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key),
                INDEX idx1 GLOBAL SYNC ON (Value1),
                INDEX idx2 GLOBAL SYNC ON (Value2)
            );
        )"), TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto session = client.GetSession().GetValueSync().GetSession();
        auto txResult = session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(txResult.GetStatus(), EStatus::SUCCESS, txResult.GetIssues().ToString());
        auto tx = txResult.GetTransaction();

        auto result = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPSERT INTO `/Root/test` (Key, Value1, Value2) VALUES (1u, "a1", "b1");
        )"), TTxControl::Tx(tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UpdateIndexStreamWriteConfig(kikimr, false);

        result = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPSERT INTO `/Root/test` (Key, Value1, Value2) VALUES (2u, "a2", "b2");
        )"), TTxControl::Tx(tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
        // The abort must come from the index maintenance mode conflict, not from anything else.
        UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
            [](const NYdb::NIssue::TIssue& issue) {
                return issue.GetMessage().find(
                    "both through the index stream write and through direct writes") != std::string::npos;
            }), result.GetIssues().ToString());

        result = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            SELECT * FROM `/Root/test` ORDER BY Key;
        )"), TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", FormatResultSetYson(result.GetResultSet(0)));
    }
}

} // namespace NKqp
} // namespace NKikimr
