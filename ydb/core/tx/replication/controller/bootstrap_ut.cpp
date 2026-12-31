#include "private_events.h"
#include "public_events.h"
#include "replication.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <optional>

namespace NKikimr::NReplication::NController {
namespace {

using TReplicationConfig = NKikimrSchemeOp::TTableReplicationConfig;

template <typename TPredicate>
void WaitFor(TPredicate&& predicate, TStringBuf description) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    do {
        if (predicate()) {
            return;
        }
        Sleep(TDuration::MilliSeconds(100));
    } while (TInstant::Now() < deadline);
    UNIT_FAIL("Timed out waiting for " << description);
}

template <typename TOperation>
void WaitForOperation(NYdb::NOperation::TOperationClient& client, const TOperation& operation) {
    UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
    WaitFor([&] {
        const auto result = client.Get<TOperation>(operation.Id()).ExtractValueSync();
        UNIT_ASSERT_C(result.Status().IsSuccess(), result.Status().GetIssues().ToString());
        return result.Ready();
    }, "S3 operation");
}

enum class EBloom { None, Named, Legacy, LegacyWithFeed };

void TestBootstrap(bool withIndex, bool materialized, bool directImport,
        bool globalConsistency = true, bool dropCascade = false, EBloom bloomMode = EBloom::None) {
    const bool withBloom = bloomMode != EBloom::None;
    const bool legacy = bloomMode == EBloom::Legacy || bloomMode == EBloom::LegacyWithFeed;
    const bool importFeeds = bloomMode != EBloom::Legacy;
    const char* bloomName = legacy ? (importFeeds ? "idx_bloom_1_1" : "idx_bloom_1") : "ix";
    InitAwsAPI();
    Y_DEFER { ShutdownAwsAPI(); };
    TPortManager ports;
    const auto port = ports.GetPort();
    NWrappers::NTestHelpers::TS3Mock s3({}, NWrappers::NTestHelpers::TS3Mock::TSettings(port));
    UNIT_ASSERT_C(s3.Start(), s3.GetError());
    TDataShardExportFactory exportFactory;

    NTestHelpers::TFeatureFlags flags;
    flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
    flags.FeatureFlags.SetEnableIndexMaterialization(true);
    flags.FeatureFlags.SetEnableChangefeedsExport(true);
    flags.FeatureFlags.SetEnableChangefeedsImport(importFeeds);
    flags.FeatureFlags.SetEnableDataShardDirectPartImport(directImport);
    if (withBloom) {
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(false);
    }
    NTestHelpers::TEnv env(flags);
    auto& runtime = env.GetRuntime();
    runtime.GetAppData().DataShardExportFactory = &exportFactory;
    const auto service = runtime.Register(CreateReplicationService());
    runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);

    NYdb::NTable::TTableClient tableClient(env.GetDriver());
    auto sessionResult = tableClient.CreateSession().ExtractValueSync();
    UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
    auto session = sessionResult.GetSession();
    const auto scheme = [&](const TString& query) {
        const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    };
    const auto execute = [&](const TString& query) {
        auto result = session.ExecuteDataQuery(query,
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    const auto read = [&](const TString& table, TStringBuf columns = "key, value, payload", TStringBuf view = "PRIMARY KEY") {
        const auto result = execute(TStringBuilder() << "SELECT " << columns << " FROM " << table << " VIEW " << view << " ORDER BY key;");
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    };

    if (legacy) {
        // A physical-only prefix has no child path, so the stream can use its public name.
        NKikimrSchemeOp::TIndexedTableCreationConfig create;
        auto* table = create.MutableTableDescription();
        NTestHelpers::TTestTableDescription{
            .Name = "source",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Utf8"},
                {.Name = "payload", .Type = "Utf8"},
            },
            .ReplicationConfig = Nothing(),
        }.SerializeTo(*table);
        auto* prefix = table->MutablePartitionConfig()->AddByKeyFilterPrefixes();
        prefix->SetPrefixLength(1);
        prefix->SetFalsePositiveProbability(0.02);
        auto* index = create.AddIndexDescription();
        index->SetName("by_value");
        index->SetType(NKikimrSchemeOp::EIndexTypeGlobal);
        index->AddKeyColumnNames("value");
        UNIT_ASSERT_VALUES_EQUAL(env.CreateIndexedTable("/Root", create), NMsgBusProxy::MSTATUS_OK);
        scheme(R"(ALTER TABLE `/Root/source` ADD CHANGEFEED idx_bloom_1 WITH (MODE='UPDATES', FORMAT='JSON');)");
    } else {
        scheme(Sprintf(R"(
            CREATE TABLE `/Root/source` (
                key Uint32, value Utf8, payload Utf8, PRIMARY KEY (key)%s%s
            );
        )", withIndex ? ", INDEX by_value GLOBAL SYNC ON (value)" : "",
            withBloom ? ", INDEX ix LOCAL USING bloom_filter ON (key) WITH (false_positive_probability=0.02)" : ""));
    }

    NYdb::NTopic::TTopicClient topicClient(env.GetDriver());
    if (!withIndex) {
        scheme(R"(ALTER TABLE `/Root/source` ADD CHANGEFEED updates WITH (MODE='UPDATES', FORMAT='JSON');)");
        const auto result = topicClient.AlterTopic("/Root/source/updates", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }
    execute(R"(UPSERT INTO `/Root/source` (key, value, payload) VALUES
        (1u, "old"u, "keep"u), (2u, "deleted"u, "remove"u);)");
    const auto snapshot = read("`/Root/source`");

    scheme(Sprintf(R"(
        CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
        WITH (CONNECTION_STRING="grpc://%s/?database=/Root", TOKEN="root@builtin",
              CONSISTENCY_LEVEL="%s"%s, INITIAL_SCAN=FALSE);
    )", env.GetEndpoint().c_str(), globalConsistency ? "GLOBAL" : "ROW",
        globalConsistency ? ", COMMIT_INTERVAL=Interval(\"PT1S\")" : ""));

    const auto checkConfig = [&](const TString& path, auto state) {
        const auto description = env.GetDescription(path);
        const auto& config = description.GetPathDescription().GetTable().GetReplicationConfig();
        return config.GetMode() == TReplicationConfig::REPLICATION_MODE_READ_ONLY
            && config.GetConsistencyLevel() == (globalConsistency
                ? TReplicationConfig::CONSISTENCY_LEVEL_GLOBAL : TReplicationConfig::CONSISTENCY_LEVEL_ROW)
            && config.GetImportState() == state;
    };
    WaitFor([&] {
        return checkConfig("/Root/replica", TReplicationConfig::WAITING_IMPORT)
            && (!withIndex || checkConfig("/Root/replica/by_value/indexImplTable", TReplicationConfig::WAITING_IMPORT));
    }, "WAITING_IMPORT placeholders");
    const auto placeholderId = env.GetPathId("/Root/replica");
    UNIT_ASSERT_VALUES_EQUAL(read("`/Root/replica`"), "[]");

    NYdb::NOperation::TOperationClient operationClient(env.GetDriver());
    NYdb::NExport::TExportClient exportClient(env.GetDriver());
    auto exportSettings = NYdb::NExport::TExportToS3Settings()
        .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
        .Bucket("bucket").AccessKey("key").SecretKey("secret")
        .IncludeIndexData(materialized);
    exportSettings.AppendItem({.Src = "/Root/source", .Dst = "snapshot"});
    WaitForOperation(operationClient, exportClient.ExportToS3(exportSettings).ExtractValueSync());

    // The backup contains the old value. UPDATES must preserve the untouched payload,
    // and index replication must remove the old index entry after attachment.
    execute(R"(UPDATE `/Root/source` SET value="new"u WHERE key=1u;
        DELETE FROM `/Root/source` WHERE key=2u;
        UPSERT INTO `/Root/source` (key, value, payload) VALUES (3u, "inserted"u, "fresh"u);)");

    NYdb::NImport::TImportClient importClient(env.GetDriver());
    auto importSettings = NYdb::NImport::TImportFromS3Settings()
        .Endpoint(Sprintf("localhost:%u", port)).Scheme(NYdb::ES3Scheme::HTTP)
        .Bucket("bucket").AccessKey("key").SecretKey("secret")
        .IndexPopulationMode(materialized ? NYdb::NImport::EIndexPopulationMode::Import
                                         : NYdb::NImport::EIndexPopulationMode::Build);
    importSettings.AppendItem({.Src = "snapshot", .Dst = "/Root/replica"});
    WaitForOperation(operationClient, importClient.ImportFromS3(importSettings).ExtractValueSync());

    UNIT_ASSERT(env.GetPathId("/Root/replica") != placeholderId);
    UNIT_ASSERT(checkConfig("/Root/replica", TReplicationConfig::IMPORTED));
    UNIT_ASSERT_VALUES_EQUAL(read("`/Root/replica`"), snapshot);
    const auto checkRestoredObjects = [&](TStringBuf phase) {
        if (withBloom) {
            const auto description = env.GetDescription("/Root/replica");
            const auto& table = description.GetPathDescription().GetTable();
            if (legacy) {
                UNIT_ASSERT_VALUES_EQUAL(AnyOf(table.GetCdcStreams(), [](const auto& stream) {
                    return stream.GetName() == "idx_bloom_1";
                }), importFeeds);
            }
            const auto& prefixes = table.GetPartitionConfig().GetByKeyFilterPrefixes();
            UNIT_ASSERT_VALUES_EQUAL_C(prefixes.size(), 1, phase);
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetFalsePositiveProbability(), 0.02);
            const auto result = session.DescribeTable("/Root/replica").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto indexes = result.GetTableDescription().GetIndexDescriptions();
            const auto* bloom = FindIfPtr(indexes, [&](const auto& index) { return index.GetIndexName() == bloomName; });
            UNIT_ASSERT_C(bloom, phase);
            UNIT_ASSERT_VALUES_EQUAL(bloom->GetIndexType(), NYdb::NTable::EIndexType::LocalBloomFilter);
            const auto& settings = std::get<NYdb::NTable::TLocalBloomFilterSettings>(bloom->GetIndexSettings());
            UNIT_ASSERT(settings.FalsePositiveProbability);
            UNIT_ASSERT_VALUES_EQUAL(*settings.FalsePositiveProbability, 0.02);
        }
        if (withIndex) {
            const auto description = env.GetDescription("/Root/replica/by_value/indexImplTable");
            const auto& config = description.GetPathDescription().GetTable().GetReplicationConfig();
            UNIT_ASSERT_C(config.GetMode() == TReplicationConfig::REPLICATION_MODE_READ_ONLY
                && config.GetConsistencyLevel() == TReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
                && config.GetImportState() == TReplicationConfig::IMPORTED,
                phase << ": index replication config: " << config.DebugString());
            // Read only covered columns so a lookup into the base table cannot hide stale index entries.
            UNIT_ASSERT_VALUES_EQUAL(read("`/Root/replica`", "key, value", "by_value"),
                read("`/Root/replica`", "key, value"));
        } else {
            const auto table = session.DescribeTable("/Root/replica").ExtractValueSync();
            UNIT_ASSERT_C(table.IsSuccess(), table.GetIssues().ToString());
            bool found = false;
            for (const auto& feed : table.GetTableDescription().GetChangefeedDescriptions()) {
                if (feed.GetName() == "updates") {
                    found = true;
                    UNIT_ASSERT_VALUES_EQUAL(feed.GetMode(), NYdb::NTable::EChangefeedMode::Updates);
                    UNIT_ASSERT_VALUES_EQUAL(feed.GetFormat(), NYdb::NTable::EChangefeedFormat::Json);
                }
            }
            UNIT_ASSERT_C(found, "Imported table has no updates changefeed");
            const auto topic = topicClient.DescribeTopic("/Root/replica/updates").ExtractValueSync();
            UNIT_ASSERT_C(topic.IsSuccess(), topic.GetIssues().ToString());
            const auto& consumers = topic.GetTopicDescription().GetConsumers();
            UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(consumers.front().GetConsumerName(), "consumer");
        }
    };
    checkRestoredObjects("after import");

    // The final ALTER must persist IMPORTED before import completion.
    // Attachment must observe IMPORTED even after SchemeShard restarts.
    const auto schemeShardId = env.GetPathId("/Root/replica").OwnerId;
    const auto previousSchemeShard = ResolveTablet(runtime, schemeShardId);
    env.SendAsync(schemeShardId, new TEvents::TEvPoisonPill());
    WaitFor([&] {
        InvalidateTabletResolverCache(runtime, schemeShardId);
        return ResolveTablet(runtime, schemeShardId) != previousSchemeShard;
    }, "SchemeShard restart after import");
    UNIT_ASSERT(checkConfig("/Root/replica", TReplicationConfig::IMPORTED));
    checkRestoredObjects("after SchemeShard restart");

    const auto replicationId = env.GetPathId("/Root/replication");
    const auto controllerId = env.GetDescription("/Root/replication").GetPathDescription()
        .GetReplicationDescription().GetControllerId();
    scheme(R"(ALTER ASYNC REPLICATION `/Root/replication` SET (STATE="STANDBY");)");
    const auto waitForData = [&] {
        const auto expected = read("`/Root/source`");
        WaitFor([&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            replicationId.ToProto(request->Record.MutablePathId());
            const auto description = env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
            const auto& record = description->Get()->Record;
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            return record.GetState().HasStandBy() && read("`/Root/replica`") == expected;
        }, "replication to apply source changes");
        checkRestoredObjects("after replication");
    };
    waitForData();

    // Also exercise changes produced after attachment, rather than just replaying the backlog.
    execute(R"(UPDATE `/Root/source` SET value="after-standby"u WHERE key=1u;)");
    waitForData();
    UNIT_ASSERT(checkConfig("/Root/replica", TReplicationConfig::IMPORTED));

    if (dropCascade) {
        // A restored CDC stream is removed with its replica, but cannot be
        // removed independently while the table is attached.
        const auto dropCdc = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/replica` DROP CHANGEFEED updates;
        )").ExtractValueSync();
        UNIT_ASSERT(!dropCdc.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(dropCdc.GetIssues().ToString(), "path is an async replica table");

        scheme("DROP ASYNC REPLICATION `/Root/replication` CASCADE;");
        for (const auto* path : {
                "/Root/replication",
                "/Root/replica",
                "/Root/replica/updates",
                "/Root/replica/updates/streamImpl"}) {
            const auto description = env.GetDescription(path);
            UNIT_ASSERT_VALUES_EQUAL_C(
                description.GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist,
                "CASCADE left a destination path: " << path << ": " << description.DebugString());
        }
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(BootstrapImport) {
    Y_UNIT_TEST_QUAD(SourceWithIndex, Materialized, DirectImport) {
        TestBootstrap(true, Materialized, DirectImport);
    }

    Y_UNIT_TEST_TWIN(SourceWithNamedBloom, Materialized) {
        TestBootstrap(true, Materialized, false, true, false, EBloom::Named);
    }

    Y_UNIT_TEST_TWIN(LegacyBloomWithChangefeed, ImportFeeds) {
        TestBootstrap(true, false, false, true, false, ImportFeeds ? EBloom::LegacyWithFeed : EBloom::Legacy);
    }

    Y_UNIT_TEST_TWIN(SourceWithCdc, DirectImport) {
        TestBootstrap(false, false, DirectImport);
    }

    Y_UNIT_TEST_TWIN(DropCascadeWithDestinationCdc, GlobalConsistency) {
        TestBootstrap(false, false, false, GlobalConsistency, true);
    }
}

Y_UNIT_TEST_SUITE(AttachmentCompatibility) {
    Y_UNIT_TEST_TWIN(ShouldRejectGlobalInitialScanWhenReplicaLeftByDrop, ByDirectory) {
        // given
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        NTestHelpers::TTestEnv env(flags);
        auto& runtime = env.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
        auto client = NTestHelpers::CreateTableClient(env);
        auto session = NTestHelpers::CreateTableSession(env, client);
        const auto scheme = [&](const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const auto createQuery = [&](const char* name) {
            const char* suffix = ByDirectory ? "" : "/t";
            return Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/%s` FOR `/Root/src%s` AS `/Root/copy%s`
                WITH (CONNECTION_STRING="grpc://%s/?database=/Root", TOKEN="root@builtin", INITIAL_SCAN=TRUE,
                    CONSISTENCY_LEVEL="GLOBAL", COMMIT_INTERVAL=Interval("PT1S"));
            )", name, suffix, suffix, env.GetEndpoint().c_str());
        };
        const auto execute = [&](const TString& query) {
            std::optional<NYdb::NTable::TDataQueryResult> result;
            const auto status = client.RetryOperationSync([&](NYdb::NTable::TSession retrySession) {
                result.emplace(retrySession.ExecuteDataQuery(query,
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync());
                return NYdb::TStatus(*result);
            });
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            return std::move(*result);
        };
        const auto read = [&](const TString& path) {
            const auto result = execute("SELECT key, value FROM `" + path + "` ORDER BY key;");
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };
        const auto secondState = [&] {
            NTestHelpers::TReplicationTestInfo info;
            info.PathId = env.GetPathId("/Root/second");
            info.ControllerId = env.GetDescription("/Root/second").GetPathDescription()
                .GetReplicationDescription().GetControllerId();
            return NTestHelpers::DescribeReplication(env, info)->Get()->Record.GetState();
        };

        UNIT_ASSERT_VALUES_EQUAL(env.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
        scheme("CREATE TABLE `/Root/src/t` (key Uint32, value Utf8, PRIMARY KEY (key));");
        execute(R"(UPSERT INTO `/Root/src/t` (key, value) VALUES (1u, "old"u), (2u, "old"u);)");
        scheme(createQuery("first"));
        const auto copied = read("/Root/src/t");
        WaitFor([&] {
            return env.GetDescription("/Root/copy/t").GetPathDescription().GetSelf().GetCreateFinished()
                && read("/Root/copy/t") == copied;
        }, "replica to match the source");
        const auto copyId = env.GetPathId("/Root/copy/t");
        scheme("DROP ASYNC REPLICATION `/Root/first`;");
        execute(R"(DELETE FROM `/Root/src/t` WHERE key = 1u; UPSERT INTO `/Root/src/t` (key, value) VALUES (2u, "new"u);)");

        // when
        scheme(createQuery("second"));

        // then
        WaitFor([&] { return secondState().HasError(); }, "replication to reject the old replica");
        UNIT_ASSERT_STRING_CONTAINS(secondState().GetError().ShortDebugString(), "owned by another replication");
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/copy/t"), copyId);
        UNIT_ASSERT_VALUES_EQUAL(read("/Root/copy/t"), copied);
    }

    Y_UNIT_TEST_TWIN(LegacyAttachingFailsValidationAndCanBeDropped, MissingConfig) {
        NTestHelpers::TEnv env;
        auto& runtime = env.GetRuntime();
        const auto service = runtime.Register(CreateReplicationService());
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);
        NYdb::NTable::TTableClient client(env.GetDriver());
        auto sessionResult = client.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto scheme = [&](const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const auto execute = [&](const TString& query) {
            auto result = session.ExecuteDataQuery(query,
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        scheme(R"(CREATE TABLE `/Root/source` (key Uint32, value Utf8, PRIMARY KEY(key));)");
        execute(R"(UPSERT INTO `/Root/source` (key, value) VALUES (1u, "before"u);)");
        scheme(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/legacy` FOR `/Root/source` AS `/Root/legacy_replica`
            WITH (CONNECTION_STRING="grpc://%s/?database=/Root", TOKEN="root@builtin", INITIAL_SCAN=FALSE);
        )", env.GetEndpoint().c_str()));
        WaitFor([&] {
            return env.GetDescription("/Root/legacy_replica").GetPathDescription().GetTable()
                .GetReplicationConfig().GetImportState() == TReplicationConfig::WAITING_IMPORT;
        }, "legacy destination placeholder");

        const auto pathId = env.GetPathId("/Root/legacy");
        const auto controllerId = env.GetDescription("/Root/legacy").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
        const auto describe = [&] {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            pathId.ToProto(request->Record.MutablePathId());
            // A pipe waits for tablet activation; resolving the actor alone is insufficient after reboot.
            runtime.SendToPipe(controllerId, env.GetSender(), request.Release(), 0,
                NTabletPipe::TClientRetryPolicy::WithRetries());
            auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(env.GetSender());
            UNIT_ASSERT_C(result->Get()->Record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS,
                result->Get()->Record.DebugString());
            return result->Get()->Record;
        };
        const auto initial = describe();
        UNIT_ASSERT_VALUES_EQUAL(initial.TargetsSize(), 1);
        const auto targetId = initial.GetTargets(0).GetId();
        const auto readDestinationState = [&] {
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '%lu))))
                (return (AsList (SetResult 'State (SelectRow 'Targets key '('DstState)))))
            ))", targetId), result), NKikimrProto::OK);
            return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32();
        };
        WaitFor([&] {
            return readDestinationState() == static_cast<ui32>(TReplication::EDstState::WaitingImport);
        }, "controller to persist destination creation");

        if (MissingConfig) {
            scheme(R"(DROP TABLE `/Root/legacy_replica`;)");
            scheme(R"(CREATE TABLE `/Root/legacy_replica` (key Uint32, value Utf8, PRIMARY KEY(key));)");
        }
        const auto destinationId = env.GetPathId("/Root/legacy_replica");

        // Reproduce the on-disk layout of an older controller interrupted during attachment.
        // Use the old numeric values so changing the enum cannot silently change the fixture.
        NKikimrMiniKQL::TResult result;
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, Sprintf(R"((
            (let targetKey '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '%lu))))
            (let replicationKey '('('Id (Uint64 '1))))
            (return (AsList
                (UpdateRow 'Targets targetKey '(
                    '('DstState (Uint8 '6))
                    '('DstPathOwnerId (Uint64 '%lu))
                    '('DstPathLocalId (Uint64 '%lu))
                    '('PendingDstPathOwnerId (Uint64 '%lu))
                    '('PendingDstPathLocalId (Uint64 '%lu))))
                (UpdateRow 'Replications replicationKey '(
                    '('State (Uint8 '0)) '('DesiredState (Uint8 '0))))))
        ))", targetId, InvalidOwnerId, InvalidLocalPathId, destinationId.OwnerId, destinationId.LocalPathId), result),
            NKikimrProto::OK);

        const auto previousActor = ResolveTablet(runtime, controllerId);
        env.SendAsync(controllerId, new TEvents::TEvPoisonPill());
        WaitFor([&] {
            InvalidateTabletResolverCache(runtime, controllerId);
            return ResolveTablet(runtime, controllerId) != previousActor;
        }, "legacy controller restart");
        WaitFor([&] {
            return describe().GetState().HasError();
        }, "legacy attachment validation error");
        const auto error = describe().GetState().GetError().ShortDebugString();
        UNIT_ASSERT_STRING_CONTAINS(error, MissingConfig
            ? "replication configuration is missing"
            : "Destination table import is not complete (expected IMPORTED)");
        if (MissingConfig) {
            UNIT_ASSERT_STRING_CONTAINS(error, "/Root/legacy_replica");
            UNIT_ASSERT_STRING_CONTAINS(error, "Recreate the replication and import data");
        }
        const auto restartedActor = ResolveTablet(runtime, controllerId);

        // A failed legacy target must not interfere with other replications using the same service and source.
        scheme(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/healthy` FOR `/Root/source` AS `/Root/healthy_replica`
            WITH (CONNECTION_STRING="grpc://%s/?database=/Root", TOKEN="root@builtin", INITIAL_SCAN=TRUE);
        )", env.GetEndpoint().c_str()));
        WaitFor([&] {
            return env.GetDescription("/Root/healthy_replica").HasPathDescription();
        }, "healthy destination creation");
        const auto waitForData = [&] {
            const auto expected = NYdb::FormatResultSetYson(execute(
                "SELECT * FROM `/Root/source` ORDER BY key;").GetResultSet(0));
            WaitFor([&] {
                UNIT_ASSERT(describe().GetState().HasError());
                return NYdb::FormatResultSetYson(execute(
                    "SELECT * FROM `/Root/healthy_replica` ORDER BY key;").GetResultSet(0)) == expected;
            }, "healthy replication data");
        };
        waitForData();
        execute(R"(UPDATE `/Root/source` SET value="after"u WHERE key=1u;)");
        waitForData();

        // Validation must not modify the destination or cause a controller restart loop.
        InvalidateTabletResolverCache(runtime, controllerId);
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(runtime, controllerId), restartedActor);
        UNIT_ASSERT_VALUES_EQUAL(env.GetPathId("/Root/legacy_replica"), destinationId);
        const auto table = env.GetDescription("/Root/legacy_replica").GetPathDescription().GetTable();
        if (MissingConfig) {
            UNIT_ASSERT(!table.HasReplicationConfig());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(table.GetReplicationConfig().GetImportState(), TReplicationConfig::WAITING_IMPORT);
        }
        UNIT_ASSERT_VALUES_EQUAL(readDestinationState(), static_cast<ui32>(TReplication::EDstState::Error));
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(execute(
            "SELECT * FROM `/Root/legacy_replica`;").GetResultSet(0)), "[]");

        scheme(R"(DROP ASYNC REPLICATION `/Root/legacy`;)");
        UNIT_ASSERT_VALUES_EQUAL(env.GetDescription("/Root/legacy").GetSchemeStatus(),
            static_cast<int>(NKikimrScheme::StatusPathDoesNotExist));
        // Dropping one replication must not remove the other one's source stream.
        execute(R"(UPDATE `/Root/source` SET value="after-drop"u WHERE key=1u;)");
        const auto expected = NYdb::FormatResultSetYson(execute(
            "SELECT * FROM `/Root/source` ORDER BY key;").GetResultSet(0));
        WaitFor([&] {
            return NYdb::FormatResultSetYson(execute(
                "SELECT * FROM `/Root/healthy_replica` ORDER BY key;").GetResultSet(0)) == expected;
        }, "healthy replication after legacy DROP");
    }
}

Y_UNIT_TEST_SUITE(StreamNameAssignment) {
    using namespace NTestHelpers;

    Y_UNIT_TEST(CreatorWaitsForAssignedName) {
        TTestEnv env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        CreateSourceTable(env, "bootstrap");

        TAutoPtr<IEventHandle> assign;
        bool hold = true;
        TVector<TString> failures;
        bool created = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            // TEvPrivate ids are shared with other components: match by type.
            if (!ev->HasEvent()) {
                return;
            }
            if (hold && dynamic_cast<TEvPrivate::TEvAssignStreamName*>(ev->GetBase())) {
                UNIT_ASSERT(!assign);
                assign = std::move(ev);
            } else {
                const auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase());
                if (result && !result->IsSuccess()) {
                    failures.push_back(result->ToString());
                } else if (result) {
                    created = true;
                }
            }
        });

        const auto info = StartReplication(env);
        runtime.WaitFor("held stream name assignment", [&] { return bool(assign); });

        // The alter completes with a Progress while the name is still unassigned.
        auto alter = MakeHolder<TEvController::TEvAlterReplication>();
        info.PathId.ToProto(alter->Record.MutablePathId());
        alter->Record.MutableConfig()->CopyFrom(info.Config);
        alter->Record.MutableConfig()->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("root@builtin");
        alter->Record.MutableConfig()->MutableMetricsConfig()->SetLevel(
            NKikimrProto::NMetricsConfig::TMetricsConfig::LEVEL_DETAILED);
        alter->Record.MutableOperationId()->SetTxId(161);
        const auto altered = env.Send<TEvController::TEvAlterReplicationResult>(info.ControllerId, std::move(alter));
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(), NKikimrReplication::TEvAlterReplicationResult::SUCCESS);

        hold = false;
        runtime.Send(assign.Release());
        runtime.WaitFor("source stream result", [&] { return !failures.empty() || created; });
        UNIT_ASSERT_C(failures.empty(), failures[0]);

        const auto description = DescribeReplication(env, info);
        UNIT_ASSERT(!description->Get()->Record.GetState().HasError());
        const TString stream = description->Get()->Record.GetTargets(0).GetSrcStreamName();
        UNIT_ASSERT(stream);
        const auto table = env.GetDescription("/Root/table1").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(table.GetCdcStreams(0).GetName(), stream);
    }
}

} // namespace NKikimr::NReplication::NController
