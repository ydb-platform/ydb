#include "index_replication.h"
#include "dst_creator.h"
#include "public_events.h"
#include "private_events.h"

#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/datetime.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {
namespace {

enum class EIndexCreation {
    BeforeReplication,
    BeforeChangefeed,
    AfterChangefeed,
};

struct TReplicationSettings {
    TString Kind;
    bool Global = false;
    EIndexCreation IndexCreation = EIndexCreation::BeforeReplication;
    bool JsonDocument = false;
    bool Finish = false;
    bool CustomKey = false;
    bool PrefixAndCovering = false;
    bool Attach = false;
    bool LegacyTargets = false;
    bool ForceBeforeBackingStream = false;
    bool MismatchedLayout = false;
};

void RunReplication(const TReplicationSettings& settings) {
    const auto& [kind, global, indexCreation, jsonDocument, finish, customKey,
        prefixAndCovering, attach, legacyTargets, forceBeforeBackingStream, mismatchedLayout] = settings;
    const bool createWithIndex = indexCreation == EIndexCreation::BeforeReplication;
    NTestHelpers::TFeatureFlags flags;
    flags.FeatureFlags.SetEnableChangeFeedDrivenIndexBuilds(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
    flags.FeatureFlags.SetEnableCompactFulltextIndex(!mismatchedLayout);
    NTestHelpers::TEnv env(flags, true, finish || !createWithIndex || forceBeforeBackingStream || mismatchedLayout
        ? NTestHelpers::ERuntimeMode::Simulated : NTestHelpers::ERuntimeMode::RealThreads);
    auto& runtime = env.GetRuntime();
    // These integration cases run several CDC workers alongside the full
    // server. The default scheduling budget is sized for smaller actor tests.
    runtime.SetScheduledLimit(5'000'000);
    runtime.SetDispatchedEventsLimit(50'000'000);
    if (attach) {
        runtime.GetAppData().ReplicationConfig.SetInitialScan(false);
    }
    runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
    NYdb::NQuery::TQueryClient db(env.GetDriver());

    auto query = [&](const TString& text) {
        return env.RunCall([&] { return db.ExecuteQuery(text, NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
    };
    auto pause = [&] {
        if (runtime.IsRealThreads()) {
            Sleep(TDuration::MilliSeconds(100));
        } else {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
    };
    auto execute = [&](const TString& text) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        while (true) {
            auto result = query(text);
            if (result.IsSuccess()) {
                return result;
            }
            if (result.GetStatus() != NYdb::EStatus::OVERLOADED && result.GetStatus() != NYdb::EStatus::ABORTED) {
                UNIT_FAIL(text << ": " << result.GetIssues().ToString());
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, text << ": " << result.GetIssues().ToString());
            pause();
        }
    };
    auto waitQuery = [&](const TString& text, const TString& expected) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        TString last;
        do {
            const auto result = query(text);
            last = result.IsSuccess() ? TString(NYdb::FormatResultSetYson(result.GetResultSet(0)))
                : TString(result.GetIssues().ToString());
            if (last == expected) {
                return;
            }
            pause();
        } while (TInstant::Now() < deadline);
        UNIT_FAIL(text << ": expected " << expected << ", got " << last);
    };
    auto compactIndexes = [&](const TString& path) {
        const auto table = env.GetDescription(path).GetPathDescription().GetTable();
        for (const auto& idx : table.GetTableIndexes()) {
            TVector<TString> keys(idx.GetKeyColumnNames().begin(), idx.GetKeyColumnNames().end());
            for (const auto impl : NTableIndex::GetImplTables(idx.GetType(), keys)) {
                const TString implPath = TStringBuilder() << path << "/" << idx.GetName() << "/" << impl;
                const auto desc = env.GetDescription(implPath).GetPathDescription();
                for (const auto& partition : desc.GetTablePartitions()) {
                    const auto deadline = TInstant::Now() + TDuration::Seconds(90);
                    while (true) {
                        const auto result = env.Send<TEvDataShard::TEvCompactTableResult>(partition.GetDatashardId(),
                            new TEvDataShard::TEvCompactTable(env.GetPathId(implPath)));
                        const auto status = result->Get()->Record.GetStatus();
                        if (status == NKikimrTxDataShard::TEvCompactTableResult::OK
                            || status == NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED)
                        {
                            break;
                        }
                        Y_ENSURE(status != NKikimrTxDataShard::TEvCompactTableResult::FAILED && TInstant::Now() < deadline,
                            implPath << ": compaction status " << static_cast<ui32>(status));
                        if (status == NKikimrTxDataShard::TEvCompactTableResult::BORROWED) {
                            env.Send<TEvDataShard::TEvCompactBorrowedResult>(partition.GetDatashardId(),
                                new TEvDataShard::TEvCompactBorrowed(env.GetPathId(implPath)));
                        }
                        pause();
                    }
                }
            }
        }
    };

    const bool json = kind == "json";
    auto keyValue = [customKey](ui64 value) -> TString {
        return customKey ? TString(TStringBuilder() << "'" << value << "'u") : ToString(value);
    };
    auto keyResult = [customKey](ui64 value) -> TString {
        return customKey ? TStringBuilder() << "[[\"" << value << "\"]]" : TStringBuilder() << "[[" << value << "u]]";
    };
    const TString index = TStringBuilder() << "INDEX idx GLOBAL USING " << kind << (prefixAndCovering ? " ON (tenant,value)" : " ON (value)")
        << (prefixAndCovering && !json ? " COVER (payload)" : "")
        << (json ? "" : " WITH (tokenizer=standard, use_filter_lowercase=true)");
    execute(TStringBuilder() << "CREATE TABLE `/Root/source` (key " << (customKey ? "Utf8" : "Uint64") << " NOT NULL, value "
        << (json ? (jsonDocument ? "JsonDocument" : "Json") : "Utf8") << ", tenant Uint32, payload Utf8, PRIMARY KEY (key)"
        << (createWithIndex ? TString(TStringBuilder() << ", " << index) : TString()) << ");");
    const TString jsonType = jsonDocument ? "JsonDocument" : "Json";
    const TString original = json ? TString(TStringBuilder() << "CAST(@@{\"tag\":\"cats\"}@@ AS " << jsonType << ")") : TString("'cats chase mice'u");
    const TString updated = json ? TString(TStringBuilder() << "CAST(@@{\"tag\":\"dogs\"}@@ AS " << jsonType << ")") : TString("'dogs chase mice'u");
    execute(TStringBuilder() << "UPSERT INTO `/Root/source` (key,value,tenant,payload) VALUES (" << keyValue(1) << "," << original << ",42,'cover'u);");
    if (createWithIndex) {
        compactIndexes("/Root/source");
    }
    if (mismatchedLayout) {
        runtime.GetAppData().FeatureFlags.SetEnableCompactFulltextIndex(true);
    }
    if (attach) {
        NYdb::NTable::TTableClient tables(env.GetDriver());
        auto session = env.RunCall([&] { return tables.GetSession().GetValueSync(); });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        auto copied = env.RunCall([&] { return session.GetSession().CopyTable("/Root/source", "/Root/replica").GetValueSync(); });
        UNIT_ASSERT_C(copied.IsSuccess(), copied.GetIssues().ToString());
        // Consistent copies stand in for imported data. Bootstrap now requires
        // IMPORTED replica metadata on the base and every backing table before
        // the controller can attach and enter STANDBY.
        TVector<TString> paths{"/Root/replica"};
        const auto table = env.GetDescription("/Root/replica").GetPathDescription().GetTable();
        for (const auto& idx : table.GetTableIndexes()) {
            TVector<TString> keys(idx.GetKeyColumnNames().begin(), idx.GetKeyColumnNames().end());
            for (const auto impl : NTableIndex::GetImplTables(idx.GetType(), keys)) {
                paths.emplace_back(TStringBuilder() << "/Root/replica/" << idx.GetName() << "/" << impl);
            }
        }
        ui64 importTxId = 100500;
        for (const auto& path : paths) {
            const auto schemeShardId = env.GetSchemeshardId(path);
            auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(++importTxId, schemeShardId);
            auto& tx = *request->Record.AddTransaction();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
            tx.SetInternal(true);
            env.GetPathId(path).ToProto(tx.MutableAlterTable()->MutablePathId());
            auto& config = *tx.MutableAlterTable()->MutableReplicationConfig();
            FillReplicationConfig(config, EReplicationMode::ReadOnly,
                global ? EConsistencyLevel::Global : EConsistencyLevel::Row);
            config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
            const auto result = env.Send<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShardId,
                std::move(request));
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
                result->Get()->Record.GetReason());
            env.Send<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShardId,
                new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(importTxId));
        }
    }
    TAutoPtr<IEventHandle> heldDescribe;
    TAutoPtr<IEventHandle> heldBootstrapDescribe;
    size_t blockedBackingRequests = 0;
    auto streamObserver = runtime.AddObserver<TEvYdbProxy::TEvAlterTableRequest>(
        [&](TEvYdbProxy::TEvAlterTableRequest::TPtr& ev) {
            const auto& [path, settings] = ev->Get()->GetArgs();
            if (forceBeforeBackingStream && path == "/Root/source/idx/indexImplTable" && !settings.AddChangefeeds_.empty()) {
                ++blockedBackingRequests;
                ev.Reset();
            }
        });
    auto discoveryObserver = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableResponse>(
        [&](TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
            if (indexCreation != EIndexCreation::BeforeChangefeed || heldDescribe
                || !ev->Get()->Result.IsSuccess()
                || !ev->Get()->Result.GetTableDescription().GetIndexDescriptions().empty())
            {
                return;
            }
            const auto* actor = runtime.FindActor(ev->GetRecipientRewrite());
            if (actor && actor->GetActivityType() == NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DISCOVERER) {
                heldDescribe.Reset(ev.Release());
            }
        });
    auto bootstrapObserver = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableRequest>(
        [&](TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
            if (indexCreation != EIndexCreation::AfterChangefeed || heldBootstrapDescribe
                || std::get<0>(ev->Get()->GetArgs()) != "/Root/source")
            {
                return;
            }
            const auto* actor = runtime.FindActor(ev->Sender);
            if (actor && actor->GetActivityType() == NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR) {
                heldBootstrapDescribe.Reset(ev.Release());
            }
        });
    execute(TStringBuilder() << "CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`"
        << " WITH ("
        << "CONNECTION_STRING='grpc://" << env.GetEndpoint() << "/?database=/Root', TOKEN='root@builtin'"
        << (global ? ", CONSISTENCY_LEVEL='GLOBAL', COMMIT_INTERVAL=Interval('PT1S')" : "") << ");");
    if (indexCreation == EIndexCreation::BeforeChangefeed) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        while (!heldDescribe) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Replication did not describe the source");
            pause();
        }
        const auto streams = env.GetDescription("/Root/source").GetPathDescription().GetTable().CdcStreamsSize();
        UNIT_ASSERT_VALUES_EQUAL(streams, 0);
        execute(TStringBuilder() << "ALTER TABLE `/Root/source` ADD " << index << ";");
        discoveryObserver.Remove();
        runtime.Send(heldDescribe.Release());
    }
    if (indexCreation == EIndexCreation::AfterChangefeed) {
        runtime.WaitFor("destination creator describing the source", [&] { return bool(heldBootstrapDescribe); },
            TDuration::Seconds(60));
        const auto source = env.GetDescription("/Root/source").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(source.CdcStreamsSize(), 1);
        UNIT_ASSERT(source.GetCdcStreams(0).GetSchemaChanges());
        execute(TStringBuilder() << "ALTER TABLE `/Root/source` ADD " << index << ";");
        bootstrapObserver.Remove();
        runtime.Send(heldBootstrapDescribe.Release());
    }
    if (indexCreation == EIndexCreation::AfterChangefeed || mismatchedLayout) {
        const auto controllerId = env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        const auto pathId = env.GetPathId("/Root/replication");
        runtime.WaitFor("replication reporting a bootstrap error", [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            pathId.ToProto(request->Record.MutablePathId());
            const auto result = env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
            const auto& state = result->Get()->Record.GetState();
            if (!state.HasError()) {
                return false;
            }
            UNIT_ASSERT_STRING_CONTAINS(state.DebugString(), mismatchedLayout
                ? "index layouts differ for backing table /Root/replica/idx/indexImplTable"
                : "schema replay cannot build this index");
            return true;
        }, TDuration::Seconds(60));
        if (!mismatchedLayout) {
            UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/replica").GetSchemeStatus(),
                NKikimrScheme::StatusPathDoesNotExist);
        }
        return;
    }
    if (forceBeforeBackingStream) {
        const auto controllerId = env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        const auto pathId = env.GetPathId("/Root/replication");
        runtime.WaitFor("backing table stream creation", [&] { return blockedBackingRequests != 0; }, TDuration::Seconds(60));
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        while (true) {
            const auto backing = env.GetDescription("/Root/replica/idx/indexImplTable").GetPathDescription();
            if (backing.HasTable()) {
                UNIT_ASSERT_VALUES_EQUAL(backing.GetTable().GetReplicationConfig().GetMode(),
                    NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Destination backing table was not created");
            pause();
        }
        const auto beforeReboot = blockedBackingRequests;
        RebootTablet(runtime, controllerId, env.GetSender());
        runtime.WaitFor("restarted backing table stream creation",
            [&] { return blockedBackingRequests > beforeReboot; }, TDuration::Seconds(60));

        execute("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE='DONE', FAILOVER_MODE='FORCE');");
        runtime.WaitFor("forced completion", [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            pathId.ToProto(request->Record.MutablePathId());
            const auto result = env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
            const auto& state = result->Get()->Record.GetState();
            UNIT_ASSERT_C(!state.HasError(), result->Get()->Record.DebugString());
            return state.HasDone();
        }, TDuration::Seconds(60));
        const auto backing = env.GetDescription("/Root/replica/idx/indexImplTable").GetPathDescription();
        UNIT_ASSERT(backing.HasTable());
        UNIT_ASSERT_VALUES_EQUAL(backing.GetTable().GetReplicationConfig().GetMode(),
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
        execute("UPSERT INTO `/Root/replica` (key,value) VALUES (9,'zebra'u);");
        waitQuery("SELECT key FROM `/Root/replica` VIEW idx WHERE FulltextMatch(value,'zebra') ORDER BY key;", keyResult(9));
        execute("DROP ASYNC REPLICATION `/Root/replication`;");
        return;
    }
    if (attach) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        TVector<TString> paths{"/Root/source"};
        const auto table = env.GetDescription("/Root/source").GetPathDescription().GetTable();
        for (const auto& idx : table.GetTableIndexes()) {
            TVector<TString> keys(idx.GetKeyColumnNames().begin(), idx.GetKeyColumnNames().end());
            for (const auto impl : NTableIndex::GetImplTables(idx.GetType(), keys)) {
                paths.emplace_back(TStringBuilder() << "/Root/source/" << idx.GetName() << "/" << impl);
            }
        }
        for (const auto& path : paths) {
            while (!env.GetDescription(path).GetPathDescription().GetTable().CdcStreamsSize()) {
                UNIT_ASSERT_C(TInstant::Now() < deadline, "Attachment stream was not created: " << path);
                pause();
            }
        }
        execute("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE='STANDBY');");
    }
    waitQuery("SELECT key FROM `/Root/replica` ORDER BY key;", keyResult(1));

    const TString predicate = json ? "JSON_VALUE(value,'$.tag' RETURNING Utf8) = 'cats'u"
        : "FulltextMatch(value,'cats')";
    const TString search = TStringBuilder() << "SELECT key FROM `/Root/replica` VIEW idx WHERE " << (prefixAndCovering ? "tenant=42 AND " : "") << predicate << " ORDER BY key;";
    waitQuery(search, keyResult(1));
    if (prefixAndCovering && !json) {
        const TString covered = TStringBuilder() << "SELECT key,payload FROM `/Root/replica` VIEW idx WHERE tenant=42 AND "
            << predicate << " ORDER BY key;";
        waitQuery(covered, "[[1u;[\"cover\"]]]");
    }
    execute(TStringBuilder() << "UPSERT INTO `/Root/source` (key,value,tenant,payload) VALUES (" << keyValue(1) << "," << updated << ",42,'cover'u),(" << keyValue(2) << "," << original << ",42,'cover'u);");
    waitQuery(search, keyResult(2));
    if (kind == "fulltext_relevance") {
        const TString score = "SELECT key, FulltextScore(value,'cats') AS score FROM `%s` VIEW idx "
            "WHERE %sFulltextScore(value,'cats') > 0 ORDER BY key;";
        const auto source = execute(Sprintf(score.c_str(), "/Root/source", prefixAndCovering ? "tenant=42 AND " : ""));
        waitQuery(Sprintf(score.c_str(), "/Root/replica", prefixAndCovering ? "tenant=42 AND " : ""), TString(NYdb::FormatResultSetYson(source.GetResultSet(0))));
    }
    compactIndexes("/Root/replica");
    compactIndexes("/Root/source");
    waitQuery(search, keyResult(2));
    execute(TStringBuilder() << "DELETE FROM `/Root/source` WHERE key=" << keyValue(2) << ";");
    waitQuery(search, "[]");

    const auto description = env.GetDescription("/Root/replica").GetPathDescription().GetTable();
    UNIT_ASSERT_VALUES_EQUAL(description.TableIndexesSize(), customKey ? 2 : 1);
    bool foundIndex = false;
    for (const auto& idx : description.GetTableIndexes()) {
        foundIndex |= NTableIndex::IsFulltextOrJsonIndex(idx.GetType());
    }
    UNIT_ASSERT(foundIndex);
    if (finish) {
        const auto controllerId = env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        const auto replicationPathId = env.GetPathId("/Root/replication");
        const auto replicationState = [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            replicationPathId.ToProto(request->Record.MutablePathId());
            const auto result = env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
            UNIT_ASSERT_C(!result->Get()->Record.GetState().HasError(), result->Get()->Record.DebugString());
            return result->Get()->Record.GetState();
        };
        const TString localWrite = TStringBuilder()
            << "UPSERT INTO `/Root/replica` (key,value,tenant,payload) VALUES (" << keyValue(3) << ","
            << original << ",42,'cover'u);";
        if (legacyTargets) {
            execute("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE='PAUSED');");
            runtime.WaitFor("paused replication", [&] { return replicationState().HasPaused(); }, TDuration::Seconds(60));
            // This fixture has one base target and one compact full-text backing target.
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, R"((
                (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '2))))
                (return (AsList (UpdateRow 'Targets key '(
                    '('RowIdIndex (Null))
                    '('FulltextOrJsonIndex (Null))))))
            ))", result), NKikimrProto::OK);
            RebootTablet(runtime, controllerId, env.GetSender());

            const auto backing = env.GetPathId("/Root/replica/idx/indexImplTable");
            const auto base = env.GetPathId("/Root/replica");
            bool baseDetachProposed = false;
            TAutoPtr<IEventHandle> heldDetach;
            auto observer = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
                [&](NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                    for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                        const auto& alter = tx.GetAlterTable();
                        if (!alter.HasReplicationConfig()
                            || alter.GetReplicationConfig().GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE)
                        {
                            continue;
                        }
                        const auto pathId = TPathId::FromProto(alter.GetPathId());
                        baseDetachProposed |= pathId == base;
                        if (pathId == backing) {
                            heldDetach.Reset(ev.Release());
                            return;
                        }
                    }
                });
            execute("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE='DONE', FAILOVER_MODE='FORCE');");
            runtime.WaitFor("backing table detach", [&] { return bool(heldDetach); }, TDuration::Seconds(60));
            UNIT_ASSERT(!query(localWrite).IsSuccess());
            heldDetach.Reset();
            RebootTablet(runtime, controllerId, env.GetSender());
            runtime.WaitFor("retried backing table detach", [&] { return bool(heldDetach); }, TDuration::Seconds(60));
            UNIT_ASSERT(!query(localWrite).IsSuccess());
            UNIT_ASSERT(!baseDetachProposed);
            observer.Remove();
            runtime.Send(heldDetach.Release());
        } else {
            execute("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE='DONE', FAILOVER_MODE='FORCE');");
        }
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        while (!replicationState().HasDone()) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Replication did not finish detaching its destination tables");
            pause();
        }
        while (true) {
            const auto result = query(localWrite);
            if (result.IsSuccess()) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, result.GetIssues().ToString());
            pause();
        }
        if (legacyTargets) {
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, R"((
                (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '2))))
                (return (AsList (SetResult 'Target (SelectRow 'Targets key '('FulltextOrJsonIndex)))))
            ))", result), NKikimrProto::OK);
            const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT(row.GetStruct(0).GetOptional().GetBool());
        }
        if (customKey) {
            const auto rows = execute("SELECT key,__ydb_row_id FROM `/Root/replica` ORDER BY key;");
            const auto unique = execute("SELECT key,__ydb_row_id FROM `/Root/replica` VIEW `__ydb_unique_row_id` ORDER BY key;");
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(rows.GetResultSet(0)),
                NYdb::FormatResultSetYson(unique.GetResultSet(0)));
        }
        waitQuery(search, keyResult(3));
        execute(TStringBuilder() << "UPSERT INTO `/Root/replica` (key,value,tenant,payload) VALUES (" << keyValue(3) << "," << updated << ",42,'cover'u);");
        waitQuery(search, "[]");
    }
    execute("DROP ASYNC REPLICATION `/Root/replication`;");
}

} // namespace

Y_UNIT_TEST_SUITE(FulltextReplication) {
    Y_UNIT_TEST(SourceIndexWaitIsVisibleDuringDiscovery) {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChangeFeedDrivenIndexBuilds(true);
        NTestHelpers::TEnv env(flags, true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        NYdb::NQuery::TQueryClient client(env.GetDriver());
        const auto execute = [&](const TString& text) {
            const auto result = env.RunCall([&] {
                return client.ExecuteQuery(text, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        execute(R"(
            CREATE TABLE `/Root/source` (key Uint64 NOT NULL, value Utf8, PRIMARY KEY(key),
                INDEX idx GLOBAL USING fulltext_plain ON (value) WITH (tokenizer=standard));
        )");
        bool building = true;
        auto observer = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableResponse>(
            [&](TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
                const auto* actor = runtime.FindActor(ev->GetRecipientRewrite());
                if (!building || !actor || !ev->Get()->Result.IsSuccess()
                    || actor->GetActivityType() != NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DISCOVERER)
                {
                    return;
                }
                auto table = NYdb::TProtoAccessor::GetProto(ev->Get()->Result.GetTableDescription());
                table.mutable_indexes(0)->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);
                TEvYdbProxy::TEvDescribeTableResponse replacement(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}),
                    std::move(table), NYdb::NTable::TDescribeTableSettings());
                ev->Get()->Result = std::move(replacement.Result);
            });
        execute(TStringBuilder() << "CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica` WITH ("
            << "CONNECTION_STRING='grpc://" << env.GetEndpoint() << "/?database=/Root', TOKEN='root@builtin');");
        const auto controller = env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        const auto monitoring = [&] {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(HTTP_METHOD_GET);
            request.SetPath("/app");
            return env.Send<NMon::TEvRemoteHttpInfoRes>(controller,
                new NMon::TEvRemoteHttpInfo(std::move(request)))->Get()->Html;
        };
        const TString reason = "Waiting for source fulltext/JSON index builds on /Root/source: idx";
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (!monitoring().Contains(reason)) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Source index wait was not visible in controller monitoring");
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        // Completion must clear the diagnostic even if a transient progress
        // notification is lost or belongs to a retired discoverer.
        auto clearObserver = runtime.AddObserver<TEvPrivate::TEvSourceStatus>(
            [&](TEvPrivate::TEvSourceStatus::TPtr& ev) {
                if (!ev->Get()->TargetId && ev->Get()->Issue.empty()) {
                    ev.Reset();
                }
            });
        building = false;
        while (env.GetDescription("/Root/replica").GetSchemeStatus() != NKikimrScheme::StatusSuccess) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Destination creation did not resume after the source index became ready");
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT(!monitoring().Contains(reason));
    }

    Y_UNIT_TEST(ExistingIndexes) {
        RunReplication({.Kind = "fulltext_plain"});
        RunReplication({.Kind = "fulltext_relevance", .Global = true});
        RunReplication({.Kind = "json", .Global = true});
    }

    Y_UNIT_TEST(IndexAddedAfterDiscoveryBeforeStream) {
        RunReplication({.Kind = "fulltext_relevance", .Global = true, .IndexCreation = EIndexCreation::BeforeChangefeed});
        RunReplication({.Kind = "json", .IndexCreation = EIndexCreation::BeforeChangefeed});
    }

    Y_UNIT_TEST(IndexAddedAfterSchemaAwareChangefeed) {
        RunReplication({.Kind = "fulltext_plain", .IndexCreation = EIndexCreation::AfterChangefeed});
        RunReplication({.Kind = "json", .IndexCreation = EIndexCreation::AfterChangefeed});
    }

    Y_UNIT_TEST(DiscoveredIndexLayoutMismatch) {
        RunReplication({.Kind = "fulltext_plain", .MismatchedLayout = true});
    }

    Y_UNIT_TEST(ForceDoneBeforeReconciledBackingStream) {
        RunReplication({.Kind = "fulltext_plain", .IndexCreation = EIndexCreation::BeforeChangefeed, .ForceBeforeBackingStream = true});
    }

    Y_UNIT_TEST(ForceDoneBeforeDiscoveredBackingStream) {
        RunReplication({.Kind = "fulltext_plain", .ForceBeforeBackingStream = true});
    }

    Y_UNIT_TEST(CustomPrimaryKey) {
        RunReplication({.Kind = "fulltext_plain", .Finish = true, .CustomKey = true});
    }

    Y_UNIT_TEST(ExistingPrefixAndCoveringColumns) {
        RunReplication({.Kind = "fulltext_relevance", .Global = true, .PrefixAndCovering = true});
    }

    Y_UNIT_TEST(LegacyTargetsCompleteFromPausedAfterRestart) {
        RunReplication({.Kind = "fulltext_plain", .Finish = true, .LegacyTargets = true});
    }

    Y_UNIT_TEST(CopiedIndexAttachment) {
        RunReplication({.Kind = "fulltext_relevance", .Global = true,
            .Finish = true, .Attach = true});
        RunReplication({.Kind = "json",
            .JsonDocument = true, .Finish = true, .Attach = true});
    }
}

} // namespace NKikimr::NReplication::NController
