#include "bootstrapper.h"
#include "private_events.h"
#include "public_events.h"
#include "replication.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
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
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/system/guard.h>
#include <util/system/mutex.h>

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

void TestBootstrap(bool withIndex, bool materialized, bool directImport,
        bool globalConsistency = true, bool dropCascade = false) {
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
    flags.FeatureFlags.SetEnableChangefeedsImport(true);
    flags.FeatureFlags.SetEnableDataShardDirectPartImport(directImport);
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
    const auto read = [&](const TString& table, TStringBuf columns = "key, value, payload") {
        const auto result = execute(TStringBuilder() << "SELECT " << columns << " FROM " << table << " ORDER BY key;");
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    };

    scheme(Sprintf(R"(
        CREATE TABLE `/Root/source` (
            key Uint32, value Utf8, payload Utf8, PRIMARY KEY (key)%s
        );
    )", withIndex ? ", INDEX by_value GLOBAL SYNC ON (value)" : ""));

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
        if (withIndex) {
            const auto description = env.GetDescription("/Root/replica/by_value/indexImplTable");
            const auto& config = description.GetPathDescription().GetTable().GetReplicationConfig();
            UNIT_ASSERT_C(config.GetMode() == TReplicationConfig::REPLICATION_MODE_READ_ONLY
                && config.GetConsistencyLevel() == TReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
                && config.GetImportState() == TReplicationConfig::IMPORTED,
                phase << ": index replication config: " << config.DebugString());
            // Read only covered columns so a lookup into the base table cannot hide stale index entries.
            UNIT_ASSERT_VALUES_EQUAL(read("`/Root/replica` VIEW by_value", "key, value"),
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


// Holds or fails matching S3 requests, so a test can park the bootstrap in one phase.
class TS3Gate {
    struct TRule {
        TString Method;
        TString PathPart;
        TString Reply; // empty: hold the request until the rule is removed
    };

public:
    void Hold(const TString& method, const TString& pathPart) {
        Set(method, pathPart, {});
    }

    void Fail(const TString& method, const TString& pathPart) {
        Set(method, pathPart, Denied());
    }

    static TString Denied() {
        const TString body = "<Error><Code>AccessDenied</Code><Message>denied by the test</Message></Error>";
        return Sprintf("HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\n"
            "Content-Length: %zu\r\n\r\n%s", body.size(), body.c_str());
    }

    void Clear() {
        with_lock (Lock) {
            Rules.clear();
        }
    }

    // Refuses every request signed with this access key id, as a bucket would after a key rotation.
    void RejectKey(const TString& keyId) {
        with_lock (Lock) {
            RejectedKey = keyId;
        }
    }

    void Remove(const TString& method) {
        with_lock (Lock) {
            EraseIf(Rules, [&](const TRule& rule) { return rule.Method == method; });
        }
    }

    TString operator()(TStringBuf method, TStringBuf path, const THttpHeaders& headers) {
        with_lock (Lock) {
            const auto* auth = headers.FindHeader("Authorization");
            if (RejectedKey && auth && auth->Value().Contains(TStringBuilder() << "Credential=" << RejectedKey << "/")) {
                return Denied();
            }
        }
        for (;;) {
            with_lock (Lock) {
                const auto it = FindIf(Rules, [&](const TRule& rule) {
                    return rule.Method == method && path.Contains(rule.PathPart);
                });
                if (it == Rules.end()) {
                    return {};
                }
                if (it->Reply) {
                    return it->Reply;
                }
            }
            Sleep(TDuration::MilliSeconds(50));
        }
    }

private:
    void Set(const TString& method, const TString& pathPart, const TString& reply) {
        with_lock (Lock) {
            EraseIf(Rules, [&](const TRule& rule) { return rule.Method == method; });
            Rules.push_back({method, pathPart, reply});
        }
    }

    TMutex Lock;
    TVector<TRule> Rules;
    TString RejectedKey;
};

using EBootstrapPhase = NKikimrReplication::TBootstrapState;

struct TAutoImportOptions {
    bool WithIndex = false;
    bool TwoTables = false;
    TString Prefix = "seed";
    bool VectorIndex = false;
    bool FulltextIndex = false;
    bool Topic = false;
    bool Row = false;
};

class TAutoImportEnv {
public:
    using TOptions = TAutoImportOptions;

    explicit TAutoImportEnv(const TOptions& options = {})
        : Options(options)
        , Port(Ports.GetPort())
        , Gate(std::make_shared<TS3Gate>())
        , S3({}, MakeS3Settings(Port, Gate))
        , Env(MakeFlags())
        , Session(MakeSession())
        , OperationClient(Env.GetDriver())
    {
        UNIT_ASSERT_C(S3.Start(), S3.GetError());
        auto& runtime = Env.GetRuntime();
        runtime.GetAppData().DataShardExportFactory = &ExportFactory;
        // A held S3 request must outlive the test's hold, not time out into a failed export.
        runtime.GetAppData().AwsClientConfig.SetRequestTimeoutMs(600000);
        runtime.GetAppData().AwsClientConfig.SetHttpRequestTimeoutMs(600000);
        const auto service = runtime.Register(CreateReplicationService());
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);
        runtime.SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_DEBUG);
    }

    ~TAutoImportEnv() {
        Gate->Clear();
    }

    TS3Gate& GetGate() {
        return *Gate;
    }

    NTestHelpers::TEnv<>& GetEnv() {
        return Env;
    }

    void Scheme(const TString& query) {
        const auto result = Session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), query << " -> " << result.GetIssues().ToString());
    }

    NYdb::TAsyncStatus SchemeAsync(const TString& query) {
        return Session.ExecuteSchemeQuery(query);
    }

    // On a session of its own, so it can run while another statement is still in flight.
    NYdb::TAsyncStatus SchemeInParallel(const TString& query) {
        Sessions.push_back(MakeSession());
        return Sessions.back().ExecuteSchemeQuery(query);
    }

    TVector<TString> StorageKeys(const TString& part) const {
        TVector<TString> keys;
        for (const auto& [key, _] : S3.GetData()) {
            if (key.Contains(part)) {
                keys.push_back(key);
            }
        }
        Sort(keys);
        return keys;
    }

    // Arming a changefeed invalidates queries compiled a moment earlier, so writes are retried.
    NYdb::NTable::TDataQueryResult Execute(const TString& query) {
        for (int attempt = 0;; ++attempt) {
            auto result = Session.ExecuteDataQuery(query,
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            if (result.IsSuccess()) {
                return result;
            }
            const auto issues = result.GetIssues().ToOneLineString();
            const bool invalidated = issues.contains("schemaversion")
                || issues.contains("Query invalidated");
            UNIT_ASSERT_C(invalidated && attempt < 30, query << " -> " << issues);
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    TString Read(const TString& table, TStringBuf columns = "key, value, payload") {
        const auto result = Execute(TStringBuilder() << "SELECT " << columns << " FROM " << table << " ORDER BY key;");
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    }

    void CreateSource() {
        Scheme(Sprintf(R"(
            CREATE TABLE `/Root/source` (
                key Uint32, value Utf8, payload Utf8, PRIMARY KEY (key)%s
            );
        )", Options.WithIndex ? ", INDEX by_value GLOBAL SYNC ON (value)" : ""));
        Execute(R"(UPSERT INTO `/Root/source` (key, value, payload) VALUES
            (1u, "old"u, "keep"u), (2u, "deleted"u, "remove"u);)");
        if (Options.TwoTables) {
            Scheme(R"(CREATE TABLE `/Root/source2` (key Uint32, value Utf8, payload Utf8, PRIMARY KEY (key));)");
            Execute(R"(UPSERT INTO `/Root/source2` (key, value, payload) VALUES (7u, "seven"u, "x"u);)");
        }
        if (Options.VectorIndex) {
            Scheme(R"(
                CREATE TABLE `/Root/vectors` (
                    key Uint32, embedding String, PRIMARY KEY (key),
                    INDEX by_embedding GLOBAL USING vector_kmeans_tree ON (embedding)
                        WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=1, clusters=2)
                );
            )");
            Execute(R"(UPSERT INTO `/Root/vectors` (key, embedding) VALUES
                (1u, "\x03\x30\x02"), (2u, "\x13\x31\x02"), (3u, "\x23\x32\x02"), (4u, "\x33\x33\x02");)");
        }
        if (Options.FulltextIndex) {
            Scheme(R"(
                CREATE TABLE `/Root/texts` (
                    key Uint32, text String, PRIMARY KEY (key),
                    INDEX by_text GLOBAL USING fulltext_plain ON (text)
                        WITH (tokenizer=whitespace, use_filter_lowercase=true)
                );
            )");
            Execute(R"(UPSERT INTO `/Root/texts` (key, text) VALUES
                (1u, "red fox"), (2u, "Lazy dog"), (3u, "red dog"), (4u, "quick fox");)");
        }
        if (Options.Topic) {
            Scheme(R"(CREATE TOPIC `/Root/topic`;)");
        }
    }

    // Through a fresh client per call, which is all a test write needs.
    void WriteTopic(const TString& topic, const TString& message) {
        NYdb::NTopic::TTopicClient client(Env.GetDriver());
        auto writer = client.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
            .Path(topic).MessageGroupId("producer").ProducerId("producer"));
        UNIT_ASSERT_C(writer->Write(message), "write to " << topic);
        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
    }

    // Reads without a consumer from the first offset, so nothing is consumed or skipped.
    TVector<TString> ReadTopic(const TString& topic, size_t count) {
        using namespace NYdb::NTopic;
        TTopicClient client(Env.GetDriver());
        auto reader = client.CreateReadSession(TReadSessionSettings().WithoutConsumer()
            .AppendTopics(TTopicReadSettings(topic).AppendPartitionIds(0)));
        TVector<TString> messages;
        WaitFor([&] {
            while (auto event = reader->GetEvent(false)) {
                if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    start->Confirm(0);
                } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    for (const auto& message : data->GetMessages()) {
                        messages.push_back(TString(message.GetData()));
                    }
                } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                    UNIT_FAIL(closed->DebugString());
                }
            }
            return messages.size() >= count;
        }, "topic messages");
        reader->Close(TDuration::Seconds(10));
        return messages;
    }

    void CreateSecrets() {
        Scheme(R"(CREATE SECRET `/Root/s3_key_id` WITH (value = "key");)");
        Scheme(R"(CREATE SECRET `/Root/s3_key_secret` WITH (value = "secret");)");
    }

    void CreateStorage() {
        CreateSecrets();
        WriteStorage("CREATE", "bucket", "/Root/s3_key_id", "/Root/s3_key_secret");
    }

    void WriteStorage(const TString& verb, const TString& bucket, const TString& keyIdSecret, const TString& keySecret) {
        const auto result = WriteStorageAt(verb, Sprintf("http://localhost:%u/%s", Port, bucket.c_str()), keyIdSecret, keySecret);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NYdb::TStatus WriteStorageAt(const TString& verb, const TString& location, const TString& keyIdSecret,
            const TString& keySecret)
    {
        return SchemeAsync(Sprintf(R"(
            %s EXTERNAL DATA SOURCE `/Root/bootstrap_storage` WITH (
                SOURCE_TYPE = "ObjectStorage",
                LOCATION = "%s",
                AUTH_METHOD = "AWS",
                AWS_ACCESS_KEY_ID_SECRET_NAME = "%s",
                AWS_SECRET_ACCESS_KEY_SECRET_NAME = "%s",
                AWS_REGION = "ru-central1"
            );
        )", verb.c_str(), location.c_str(), keyIdSecret.c_str(), keySecret.c_str())).ExtractValueSync();
    }

    // Another bucket or endpoint is refused while the bootstrap may still use the storage.
    void ExpectStorageLocked(const TString& keyIdSecret = "/Root/s3_key_id", const TString& keySecret = "/Root/s3_key_secret") {
        for (const auto& location : {Sprintf("http://localhost:%u/other", Port), Sprintf("http://localhost:%u/bucket", Port + 1)}) {
            const auto result = WriteStorageAt("CREATE OR REPLACE", location, keyIdSecret, keySecret);
            UNIT_ASSERT_C(!result.IsSuccess(), location);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Cannot change the storage location", location);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "/Root/replication", location);
        }
    }

    void CreateReplication() {
        CreateReplicationFor(TStringBuilder() << "`/Root/source` AS `/Root/replica`"
            << (Options.TwoTables ? ", `/Root/source2` AS `/Root/replica2`" : "")
            << (Options.VectorIndex ? ", `/Root/vectors` AS `/Root/replica_vectors`" : "")
            << (Options.FulltextIndex ? ", `/Root/texts` AS `/Root/replica_texts`" : "")
            << (Options.Topic ? ", `/Root/topic` AS `/Root/replica_topic`" : ""));
    }

    void CreateReplicationFor(const TString& targets) {
        // Topic replication requires ROW consistency.
        const bool row = Options.Topic || Options.Row;
        Scheme(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR %s
            WITH (CONNECTION_STRING="grpc://%s/?database=/Root", TOKEN="root@builtin",
                  %s
                  BOOTSTRAP="AUTO_IMPORT", BOOTSTRAP_STORAGE="/Root/bootstrap_storage",
                  BOOTSTRAP_PREFIX="%s");
        )", targets.c_str(), Env.GetEndpoint().c_str(),
            row ? "CONSISTENCY_LEVEL=\"ROW\"," : "CONSISTENCY_LEVEL=\"GLOBAL\", COMMIT_INTERVAL=Interval(\"PT1S\"),",
            Options.Prefix.c_str()));
        ReplicationId = Env.GetPathId("/Root/replication");
        ControllerId = Env.GetDescription("/Root/replication").GetPathDescription()
            .GetReplicationDescription().GetControllerId();
    }

    void Setup() {
        CreateSource();
        CreateStorage();
        CreateReplication();
    }

    // Through a retrying pipe, so a describe also waits out a controller restart.
    NKikimrReplication::TEvDescribeReplicationResult Describe() {
        auto& runtime = Env.GetRuntime();
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        ReplicationId.ToProto(request->Record.MutablePathId());
        runtime.SendToPipe(ControllerId, Env.GetSender(), request.Release(), 0,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        auto result = runtime.GrabEdgeEvent<TEvController::TEvDescribeReplicationResult>(Env.GetSender());
        return result->Get()->Record;
    }

    static int Phase(const NKikimrReplication::TEvDescribeReplicationResult& record) {
        return record.GetBootstrapState().GetPhase();
    }

    // Fails on a replication error unless one is expected.
    NKikimrReplication::TEvDescribeReplicationResult WaitPhase(int phase,
            TDuration timeout = TDuration::Seconds(90))
    {
        const auto deadline = TInstant::Now() + timeout;
        for (;;) {
            const auto record = Describe();
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            // EXPORTING is persisted before the create; callers want the export itself.
            if (Phase(record) == phase && (phase != EBootstrapPhase::EXPORTING || record.GetBootstrapState().GetExportId())) {
                return record;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "The bootstrap never reached phase "
                << EBootstrapPhase::EPhase_Name(static_cast<EBootstrapPhase::EPhase>(phase))
                << ": " << record.DebugString());
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    NKikimrReplication::TEvDescribeReplicationResult WaitStandBy(TDuration timeout = TDuration::Seconds(90)) {
        const auto deadline = TInstant::Now() + timeout;
        for (;;) {
            const auto record = Describe();
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            if (record.GetState().HasStandBy()) {
                return record;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "The bootstrap never handed over: " << record.DebugString());
            Sleep(TDuration::MilliSeconds(200));
        }
    }

    NKikimrReplication::TEvDescribeReplicationResult WaitError() {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        for (;;) {
            const auto record = Describe();
            if (record.GetState().HasError()) {
                return record;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "The bootstrap never reported an error: "
                << record.DebugString());
            Sleep(TDuration::MilliSeconds(200));
        }
    }

    static TString Issue(const NKikimrReplication::TEvDescribeReplicationResult& record) {
        return record.GetState().GetError().ShortDebugString();
    }

    void RestartController() {
        auto& runtime = Env.GetRuntime();
        const auto previous = ResolveTablet(runtime, ControllerId);
        Env.SendAsync(ControllerId, new TEvents::TEvPoisonPill());
        WaitFor([&] {
            InvalidateTabletResolverCache(runtime, ControllerId);
            return ResolveTablet(runtime, ControllerId) != previous;
        }, "controller restart");
    }

    void ExpectStateChangeRefused() {
        for (const auto* state : {R"(STATE = "STANDBY")", R"(STATE = "DONE")", R"(STATE = "DONE", FAILOVER_MODE = "FORCE")"}) {
            const auto result = SchemeAsync(TStringBuilder() << "ALTER ASYNC REPLICATION `/Root/replication` SET (" << state << ");")
                .ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), state);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "until its snapshot is imported", state);
        }
    }

    void ConfigOnlyAlter() {
        Scheme(R"(ALTER ASYNC REPLICATION `/Root/replication` SET (TOKEN = "root@builtin");)");
    }

    // A token the source refuses fails every source call; the endpoint of AUTO_IMPORT cannot change.
    void BreakSource() {
        auto& runtime = Env.GetRuntime();
        for (ui32 i = 0; i < runtime.GetNodeCount(); ++i) {
            runtime.GetAppData(i).EnforceUserTokenCheckRequirement = true; // a token given must be valid
        }
        Scheme(R"(ALTER ASYNC REPLICATION `/Root/replication` SET (TOKEN = "refused-token");)");
    }

    void RepairSource() {
        ConfigOnlyAlter();
    }

    void WaitDropping() {
        // Straight to SchemeShard: the test client's describe waits out a path under operation.
        WaitFor([&] {
            auto& runtime = Env.GetRuntime();
            runtime.SendToPipe(ReplicationId.OwnerId, Env.GetSender(),
                new NSchemeShard::TEvSchemeShard::TEvDescribeScheme("/Root/replication"), 0,
                NTabletPipe::TClientRetryPolicy::WithRetries());
            const auto result = runtime.GrabEdgeEvent<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(Env.GetSender());
            const auto& record = result->Get()->GetRecord();
            return record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist
                || record.GetPathDescription().GetSelf().GetPathState() == NKikimrSchemeOp::EPathStateDrop;
        }, "the DROP to reach the replication");
    }

    size_t CountExports() {
        const auto result = OperationClient.List<NYdb::NExport::TExportToS3Response>().ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        return result.GetList().size();
    }

    size_t CountImports() {
        const auto result = OperationClient.List<NYdb::NImport::TImportFromS3Response>().ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        return result.GetList().size();
    }

    void WaitNoOperations() {
        WaitFor([&] { return CountExports() == 0 && CountImports() == 0; },
            "the bootstrap's export and import to be forgotten");
    }

    void WaitForData() {
        const auto expected = Read("`/Root/source`");
        WaitFor([&] { return Read("`/Root/replica`") == expected; }, "the replica to match the source");
    }

    NYdb::NOperation::TOperationClient& GetOperationClient() {
        return OperationClient;
    }

    ui16 GetPort() const {
        return Port;
    }

    const TPathId& GetReplicationId() const {
        return ReplicationId;
    }

private:
    static NWrappers::NTestHelpers::TS3Mock::TSettings MakeS3Settings(ui16 port, std::shared_ptr<TS3Gate> gate) {
        NWrappers::NTestHelpers::TS3Mock::TSettings settings(port);
        settings.WithHttpOptions(THttpServer::TOptions(port).SetThreads(8));
        settings.ErrorResponseWithHeaders = [gate](TStringBuf method, TStringBuf path, const THttpHeaders& headers) {
            return (*gate)(method, path, headers);
        };
        return settings;
    }

    static NTestHelpers::TFeatureFlags MakeFlags() {
        NTestHelpers::TFeatureFlags flags;
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableChangefeedsExport(true);
        flags.FeatureFlags.SetEnableChangefeedsImport(true);
        flags.FeatureFlags.SetEnableAsyncReplicationBootstrap(true);
        flags.FeatureFlags.SetEnableSchemaSecrets(true);
        flags.FeatureFlags.SetEnableIndexMaterialization(true);
        flags.FeatureFlags.SetEnableTopicReplication(true);
        return flags;
    }

    NYdb::NTable::TSession MakeSession() {
        NYdb::NTable::TTableClient client(Env.GetDriver());
        auto result = client.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result.GetSession();
    }

    struct TAwsGuard {
        TAwsGuard() {
            InitAwsAPI();
        }
        ~TAwsGuard() {
            ShutdownAwsAPI();
        }
    };

    const TOptions Options;
    TAwsGuard AwsGuard;
    TPortManager Ports;
    const ui16 Port;
    std::shared_ptr<TS3Gate> Gate;
    NWrappers::NTestHelpers::TS3Mock S3;
    TDataShardExportFactory ExportFactory;
    NTestHelpers::TEnv<> Env;
    NYdb::NTable::TSession Session;
    TVector<NYdb::NTable::TSession> Sessions;
    NYdb::NOperation::TOperationClient OperationClient;
    TPathId ReplicationId;
    ui64 ControllerId = 0;
};

// Restored, not rebuilt: every impl table is IMPORTED and holds exactly the source's rows.
void CheckRestoredIndex(TAutoImportEnv& env, const TString& table, const TString& index, const TString& column,
        const TString& change)
{
    const TString src = "/Root/" + table;
    const TString dst = "/Root/replica_" + table;
    const auto replica = env.GetEnv().GetDescription(dst + "/" + index);
    UNIT_ASSERT_C(replica.GetPathDescription().ChildrenSize() > 0, replica.DebugString());
    for (const auto& child : replica.GetPathDescription().GetChildren()) {
        const auto path = TStringBuilder() << dst << "/" << index << "/" << child.GetName();
        const auto& config = env.GetEnv().GetDescription(path).GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL_C(config.GetImportState(), TReplicationConfig::IMPORTED, path);
    }
    const auto implTables = [&](const TString& root) {
        TStringBuilder out;
        for (const auto& child : replica.GetPathDescription().GetChildren()) {
            const auto result = env.Execute(TStringBuilder() << "SELECT * FROM `" << root << "/" << index << "/"
                << child.GetName() << "`;");
            out << child.GetName() << ": " << NYdb::FormatResultSetYson(result.GetResultSet(0)) << "\n";
        }
        return TString(out);
    };
    const TString columns = "key, " + column;
    WaitFor([&] { return implTables(dst) == implTables(src); }, "the impl tables to match the source");
    env.Execute(change);
    WaitFor([&] { return env.Read("`" + dst + "`", columns) == env.Read("`" + src + "`", columns); },
        "table changes after the hand-over");
    WaitFor([&] { return implTables(dst) == implTables(src); }, "index changes after the hand-over");
}

void TestAutoImport(const TAutoImportEnv::TOptions& options) {
    TAutoImportEnv env(options);
    env.CreateSource();
    env.CreateStorage();
    if (options.Topic) {
        env.WriteTopic("/Root/topic", "before");
    }
    // Parked once the export is done, so the changes below are past the snapshot.
    env.GetGate().Hold("HEAD", "export_complete.json");
    env.CreateReplication();
    if (options.Topic) {
        env.WriteTopic("/Root/topic", "during");
    }
    env.WaitPhase(EBootstrapPhase::VERIFYING);

    // Only the changefeeds can carry these: they precede the snapshot, the import does not have them.
    env.Execute(R"(UPDATE `/Root/source` SET value="new"u WHERE key=1u;
        DELETE FROM `/Root/source` WHERE key=2u;
        UPSERT INTO `/Root/source` (key, value, payload) VALUES (3u, "inserted"u, "fresh"u);)");
    if (options.TwoTables) {
        env.Execute(R"(UPSERT INTO `/Root/source2` (key, value, payload) VALUES (7u, "changed"u, "y"u), (8u, "eight"u, "z"u);)");
    }
    if (options.VectorIndex) {
        env.Execute(R"(UPSERT INTO `/Root/vectors` (key, embedding) VALUES (6u, "\x53\x35\x02");
            DELETE FROM `/Root/vectors` WHERE key=2u;)");
    }
    if (options.FulltextIndex) {
        env.Execute(R"(UPSERT INTO `/Root/texts` (key, text) VALUES (6u, "brown fox"); DELETE FROM `/Root/texts` WHERE key=2u;)");
    }
    env.GetGate().Clear();

    env.WaitStandBy();
    const auto record = env.Describe();
    UNIT_ASSERT_VALUES_EQUAL(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::COMPLETED));
    UNIT_ASSERT(record.GetBootstrapState().GetBootstrapId());
    UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 1);
    UNIT_ASSERT(record.GetBootstrapState().GetExportId());
    UNIT_ASSERT(record.GetBootstrapState().GetImportId());

    env.WaitForData();
    env.Execute(R"(UPDATE `/Root/source` SET value="after-standby"u WHERE key=1u;)");
    env.WaitForData();

    if (options.TwoTables) {
        WaitFor([&] { return env.Read("`/Root/replica2`") == env.Read("`/Root/source2`"); }, "the second table");
        env.Execute(R"(DELETE FROM `/Root/source2` WHERE key=8u;)");
        WaitFor([&] { return env.Read("`/Root/replica2`") == env.Read("`/Root/source2`"); }, "the second table's feed");
    }

    if (options.WithIndex) {
        const auto description = env.GetEnv().GetDescription("/Root/replica/by_value/indexImplTable");
        const auto& config = description.GetPathDescription().GetTable().GetReplicationConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.GetImportState(), TReplicationConfig::IMPORTED);
        UNIT_ASSERT_VALUES_EQUAL(env.Read("`/Root/replica` VIEW by_value", "key, value"),
            env.Read("`/Root/replica`", "key, value"));
    }

    if (options.VectorIndex) {
        CheckRestoredIndex(env, "vectors", "by_embedding", "embedding",
            R"(UPSERT INTO `/Root/vectors` (key, embedding) VALUES (5u, "\x43\x34\x02");)");
    }
    if (options.FulltextIndex) {
        CheckRestoredIndex(env, "texts", "by_text", "text",
            R"(UPSERT INTO `/Root/texts` (key, text) VALUES (5u, "new words here");)");
    }

    if (options.Topic) {
        env.WriteTopic("/Root/topic", "after");
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", env.ReadTopic("/Root/replica_topic", 3)), "before,during,after");
    }

    // Neither cluster may keep the bucket keys once the bootstrap is over.
    UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);
    UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 0);
}

void TestDropDuring(int phase) {
    TAutoImportEnv env;
    if (phase == EBootstrapPhase::EXPORTING) {
        env.GetGate().Hold("PUT", "/bucket/");
    } else {
        env.GetGate().Hold("GET", "/data_");
    }
    env.Setup();
    const auto record = env.WaitPhase(phase);
    UNIT_ASSERT(record.GetBootstrapState().GetExportId());
    if (phase == EBootstrapPhase::IMPORTING) {
        WaitFor([&] { return env.Describe().GetBootstrapState().GetImportId() != 0; }, "the import id");
    }

    // A held S3 request would also hold the cancellation, so let it go once the DROP is in.
    auto drop = env.SchemeAsync("DROP ASYNC REPLICATION `/Root/replication` CASCADE;");
    env.WaitDropping();
    env.GetGate().Clear();
    const auto dropped = drop.ExtractValueSync();
    UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());
    for (const auto* path : {"/Root/replication", "/Root/replica"}) {
        const auto description = env.GetEnv().GetDescription(path);
        UNIT_ASSERT_VALUES_EQUAL_C(description.GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist,
            "DROP left a path behind: " << path << ": " << description.DebugString());
    }
    // Cancelled and forgotten on both sides, not left holding the bucket keys.
    env.WaitNoOperations();
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(BootstrapAutoImport) {
    Y_UNIT_TEST(OneStatementReachesStandBy) {
        TestAutoImport({});
    }

    Y_UNIT_TEST(SourceWithIndex) {
        TestAutoImport({.WithIndex = true});
    }

    // Vector and fulltext impl tables are replicated, so they are restored with their data.
    Y_UNIT_TEST(SourceWithVectorIndex) {
        TestAutoImport({.VectorIndex = true});
    }

    Y_UNIT_TEST(SourceWithFulltextIndex) {
        TestAutoImport({.FulltextIndex = true});
    }

    // Topics need no snapshot; they are attached at the hand-over and copy every message.
    Y_UNIT_TEST(TableAndTopic) {
        TestAutoImport({.Topic = true});
    }

    // Two tables put the completion marker at the attempt prefix, not at the item's own prefix.
    Y_UNIT_TEST(TwoTables) {
        TestAutoImport({.TwoTables = true});
    }

    // The marker key must be built from the prefix exactly as the source export normalizes it.
    Y_UNIT_TEST(UnnormalizedPrefix) {
        TestAutoImport({.TwoTables = true, .Prefix = "/seed//nested/"});
    }

    Y_UNIT_TEST(DropDuringExporting) {
        TestDropDuring(EBootstrapPhase::EXPORTING);
    }

    Y_UNIT_TEST(DropDuringImporting) {
        TestDropDuring(EBootstrapPhase::IMPORTING);
    }

    // Resumes after a controller restart in every phase it can be parked in, reusing the operations.
    Y_UNIT_TEST(RestartInEveryPhase) {
        TAutoImportEnv env;
        auto& gate = env.GetGate();
        gate.Hold("PUT", "/bucket/");
        env.Setup();

        const auto exporting = env.WaitPhase(EBootstrapPhase::EXPORTING);
        const auto exportId = exporting.GetBootstrapState().GetExportId();
        UNIT_ASSERT(exportId);
        env.RestartController();
        UNIT_ASSERT_VALUES_EQUAL(TAutoImportEnv::Phase(env.Describe()), static_cast<int>(EBootstrapPhase::EXPORTING));

        gate.Hold("HEAD", "export_complete.json");
        gate.Remove("PUT");
        env.WaitPhase(EBootstrapPhase::VERIFYING);
        env.RestartController();

        gate.Hold("GET", "/data_");
        gate.Remove("HEAD");
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        WaitFor([&] { return env.Describe().GetBootstrapState().GetImportId() != 0; }, "the import id");
        const auto importId = env.Describe().GetBootstrapState().GetImportId();
        env.RestartController();

        gate.Clear();
        const auto record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetExportId(), exportId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetImportId(), importId);
        env.WaitForData();
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 0);
    }

    // A config-only ALTER recreates the source connection; the bootstrap must survive it.
    Y_UNIT_TEST(AlterDuringBootstrapResumes) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        env.ConfigOnlyAlter();
        env.GetGate().Clear();
        const auto record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 1);
        env.WaitForData();
    }

    // A missing secret is reported on the replication, and a config-only ALTER retries it.
    Y_UNIT_TEST(MissingSecretIsReportedAndRetried) {
        TAutoImportEnv env;
        env.CreateSource();
        env.CreateStorage();
        env.Scheme("DROP SECRET `/Root/s3_key_secret`;");
        env.CreateReplication();
        auto record = env.WaitError();
        UNIT_ASSERT_STRING_CONTAINS(TAutoImportEnv::Issue(record), "Cannot read the storage credentials");
        UNIT_ASSERT_VALUES_EQUAL(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::PREPARING));

        env.Scheme(R"(CREATE SECRET `/Root/s3_key_secret` WITH (value = "secret");)");
        env.ConfigOnlyAlter();
        record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 2);
        env.WaitForData();
    }

    // A failed export is terminal; the retry is a fresh attempt, not the failed export again.
    Y_UNIT_TEST(RetryAfterExportFailure) {
        TAutoImportEnv env;
        env.GetGate().Fail("PUT", "/bucket/");
        env.Setup();
        auto record = env.WaitError();
        UNIT_ASSERT_STRING_CONTAINS(TAutoImportEnv::Issue(record), "export");
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 1);
        const auto failedExportId = record.GetBootstrapState().GetExportId();
        UNIT_ASSERT(failedExportId);
        // The failed attempt released its export before reporting.
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);

        env.GetGate().Clear();
        env.ConfigOnlyAlter();
        record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 2);
        UNIT_ASSERT_VALUES_UNEQUAL(record.GetBootstrapState().GetExportId(), failedExportId);
        UNIT_ASSERT_STRING_CONTAINS(record.GetBootstrapState().GetPrefix(), "/attempt-2");
        env.WaitForData();
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 0);
    }

    // An export cancelled on the source is reported, not polled forever.
    Y_UNIT_TEST(CancelledExportIsReported) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);

        const auto exports = env.GetOperationClient().List<NYdb::NExport::TExportToS3Response>().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(exports.GetList().size(), 1);
        const auto cancelled = env.GetOperationClient().Cancel(exports.GetList()[0].Id()).ExtractValueSync();
        UNIT_ASSERT_C(cancelled.IsSuccess(), cancelled.GetIssues().ToString());
        env.GetGate().Clear();

        const auto record = env.WaitError();
        UNIT_ASSERT_STRING_CONTAINS(TAutoImportEnv::Issue(record), "The export did not complete");
    }

    // Only the controller's own hand-over ends the bootstrap; it then completes by itself.
    Y_UNIT_TEST(UserStateChangeRefusedDuringExport) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        const auto placeholder = env.GetEnv().GetPathId("/Root/replica");

        env.ExpectStateChangeRefused();
        const auto record = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::EXPORTING), record.DebugString());
        UNIT_ASSERT_C(record.GetState().HasPaused(), record.DebugString());

        env.GetGate().Clear();
        env.WaitStandBy();
        env.WaitForData();
        UNIT_ASSERT_VALUES_UNEQUAL(env.GetEnv().GetPathId("/Root/replica"), placeholder);
        env.WaitNoOperations();
    }

    Y_UNIT_TEST(UserStateChangeRefusedDuringImport) {
        TAutoImportEnv env;
        env.GetGate().Hold("GET", "/data_");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        WaitFor([&] { return env.Describe().GetBootstrapState().GetImportId() != 0; }, "the import id");

        env.ExpectStateChangeRefused();
        const auto record = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL_C(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::IMPORTING), record.DebugString());

        env.GetGate().Clear();
        env.WaitStandBy();
        env.WaitForData();
        env.WaitNoOperations();
    }

    // A full export quota is waited out: once a slot frees, the same attempt resumes with the same uid.
    Y_UNIT_TEST(ExportQuotaIsWaitedOut) {
        TAutoImportEnv env;
        env.CreateSource();
        env.CreateStorage();
        NYdb::NExport::TExportClient exportClient(env.GetEnv().GetDriver());
        TVector<NYdb::TOperation::TOperationId> occupied;
        for (;;) {
            auto settings = NYdb::NExport::TExportToS3Settings()
                .Endpoint(Sprintf("localhost:%u", env.GetPort())).Scheme(NYdb::ES3Scheme::HTTP)
                .Bucket("bucket").AccessKey("key").SecretKey("secret");
            settings.AppendItem({.Src = "/Root/source", .Dst = TStringBuilder() << "other/" << occupied.size()});
            const auto result = exportClient.ExportToS3(settings).ExtractValueSync();
            if (!result.Status().IsSuccess()) {
                // Pins the text the bootstrapper tells a full quota by.
                UNIT_ASSERT_VALUES_EQUAL_C(result.Status().GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, result.Status().GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "exports count limit exceeded");
                break;
            }
            WaitForOperation(env.GetOperationClient(), result);
            occupied.push_back(result.Id());
            UNIT_ASSERT(occupied.size() < 100);
        }

        env.CreateReplication();
        WaitFor([&] { return TAutoImportEnv::Phase(env.Describe()) == static_cast<int>(EBootstrapPhase::EXPORTING); }, "EXPORTING");
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline) {
            const auto record = env.Describe();
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetBootstrapState().GetExportId(), 0, record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), occupied.size());
            Sleep(TDuration::MilliSeconds(500));
        }

        const auto forgotten = env.GetOperationClient().Forget(occupied.back()).ExtractValueSync();
        UNIT_ASSERT_C(forgotten.IsSuccess(), forgotten.GetIssues().ToString());
        occupied.pop_back();
        const auto record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 1);
        env.WaitForData();
        // The bootstrap's own export was the only one added, and it is forgotten.
        WaitFor([&] { return env.CountExports() == occupied.size() && env.CountImports() == 0; }, "the bootstrap's operations to be forgotten");
    }

    // A failure after some tables were imported is retried over those tables.
    Y_UNIT_TEST(RetryAfterImportFailure) {
        TAutoImportEnv env({.TwoTables = true});
        env.GetGate().Fail("GET", "/attempt-1/2/data_");
        env.Setup();
        auto record = env.WaitError();
        UNIT_ASSERT_VALUES_EQUAL_C(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::IMPORTING), record.DebugString());

        env.GetGate().Clear();
        env.ConfigOnlyAlter();
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        for (;;) {
            record = env.Describe();
            UNIT_ASSERT_C(!record.GetState().HasError(), record.DebugString()
                << " storage: " << JoinSeq(", ", env.StorageKeys("/attempt-2/")));
            if (record.GetState().HasStandBy() || TInstant::Now() > deadline) {
                break;
            }
            Sleep(TDuration::MilliSeconds(200));
        }
        UNIT_ASSERT_C(record.GetState().HasStandBy(), record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(record.GetBootstrapState().GetAttempt(), 2);
        env.WaitForData();
        WaitFor([&] { return env.Read("`/Root/replica2`") == env.Read("`/Root/source2`"); }, "the second table");
        env.WaitNoOperations();
    }

    // The import replaced the placeholders, so CASCADE must drop the tables a failed attempt left.
    Y_UNIT_TEST(DropCascadeAfterImportFailure) {
        TAutoImportEnv env({.TwoTables = true});
        env.GetGate().Fail("GET", "/attempt-1/2/data_");
        env.Setup();
        const auto record = env.WaitError();
        UNIT_ASSERT_VALUES_EQUAL_C(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::IMPORTING), record.DebugString());
        env.Scheme("DROP ASYNC REPLICATION `/Root/replication` CASCADE;");
        for (const auto* path : {"/Root/replication", "/Root/replica", "/Root/replica2"}) {
            const auto description = env.GetEnv().GetDescription(path);
            UNIT_ASSERT_VALUES_EQUAL_C(description.GetSchemeStatus(), NKikimrScheme::StatusPathDoesNotExist,
                "CASCADE left a path behind: " << path << ": " << description.DebugString());
        }
    }

    // The hand-over needs neither the storage nor its secrets, which an operator may drop once the data is in.
    Y_UNIT_TEST(SecretDroppedBeforeHandOver) {
        TAutoImportEnv env;
        env.GetGate().Hold("GET", "/data_");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        env.Scheme("DROP SECRET `/Root/s3_key_secret`;");
        env.GetGate().Clear();
        env.WaitStandBy();
        env.WaitForData();
    }

    // A failure that could not release its export keeps the ids; the retry releases them first, on a repaired source.
    Y_UNIT_TEST(RetryReleasesWhatAFailureLeft) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        // The running bootstrapper read the secrets already; the one the ALTER restarts cannot.
        env.Scheme("DROP SECRET `/Root/s3_key_secret`;");
        env.BreakSource();
        // The failed attempt cannot reach the source to forget its export, and says so.
        auto record = env.WaitError();
        UNIT_ASSERT_STRING_CONTAINS(TAutoImportEnv::Issue(record), "storage credentials");
        UNIT_ASSERT(record.GetBootstrapState().GetExportId());

        env.ConfigOnlyAlter();
        Sleep(TDuration::Seconds(2));
        // Replaces the source connection under the release that the retry started.
        env.RepairSource();
        env.GetGate().Clear();
        env.WaitNoOperations();
    }

    // SchemeShard keeps the location until the bootstrap hands over, which is after its export and import are forgotten.
    Y_UNIT_TEST(StorageLocationIsLocked) {
        TAutoImportEnv env;
        env.GetGate().Hold("GET", "/data_");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        env.ExpectStorageLocked();
        // Credentials may be rotated at any time.
        env.Scheme(R"(CREATE SECRET `/Root/s3_key_id2` WITH (value = "key");)");
        env.Scheme(R"(CREATE SECRET `/Root/s3_key_secret2` WITH (value = "secret");)");
        env.WriteStorage("CREATE OR REPLACE", "bucket", "/Root/s3_key_id2", "/Root/s3_key_secret2");

        // Parked in HANDING_OVER by a source that refuses to forget the export.
        env.BreakSource();
        env.GetGate().Clear();
        env.WaitPhase(EBootstrapPhase::HANDING_OVER);
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 1);
        env.ExpectStorageLocked("/Root/s3_key_id2", "/Root/s3_key_secret2");

        env.RepairSource();
        env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 0);
        // The controller sees STANDBY a moment before SchemeShard completes the hand-over.
        WaitFor([&] {
            const auto result = env.WriteStorageAt("CREATE OR REPLACE", Sprintf("http://localhost:%u/other", env.GetPort()),
                "/Root/s3_key_id2", "/Root/s3_key_secret2");
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), result.IsSuccess() ? "" : "Cannot change the storage location",
                result.GetIssues().ToString());
            return result.IsSuccess();
        }, "the location to be released");
        env.WaitForData();
    }

    // Credentials are not locked: new secret names on the same location are used by the retry.
    Y_UNIT_TEST(StorageSecretNamesCanChange) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        env.Scheme(R"(CREATE SECRET `/Root/s3_key_id2` WITH (value = "key2");)");
        env.Scheme(R"(CREATE SECRET `/Root/s3_key_secret2` WITH (value = "secret2");)");
        env.WriteStorage("CREATE OR REPLACE", "bucket", "/Root/s3_key_id2", "/Root/s3_key_secret2");
        env.GetGate().RejectKey("key");
        env.GetGate().Clear();
        env.WaitError();
        env.ConfigOnlyAlter();
        env.WaitStandBy();
        env.WaitForData();
    }

    // A secret rotated in place is read again by the retry, not reused from the failed attempt.
    Y_UNIT_TEST(SecretRotationIsPickedUpOnRetry) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        env.Scheme(R"(ALTER SECRET `/Root/s3_key_id` WITH (value = "key2");)");
        env.GetGate().RejectKey("key");
        env.GetGate().Clear();
        env.WaitError();
        env.ConfigOnlyAlter();
        env.WaitStandBy();
        env.WaitForData();
    }

    // FORCE is the way out of a DROP stuck on a source that refuses it, also for the bootstrap's export.
    Y_UNIT_TEST(ForceAfterStuckDrop) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        env.BreakSource();
        auto drop = env.SchemeAsync("DROP ASYNC REPLICATION `/Root/replication` CASCADE;");
        env.WaitDropping();
        Sleep(TDuration::Seconds(3));
        UNIT_ASSERT(!drop.HasValue());
        auto force = env.SchemeInParallel("DROP ASYNC REPLICATION `/Root/replication` CASCADE FORCE;");
        UNIT_ASSERT_C(drop.Wait(TDuration::Seconds(60)), "FORCE did not unblock the DROP");
        UNIT_ASSERT_C(drop.GetValue().IsSuccess(), drop.GetValue().GetIssues().ToString());
        force.Wait(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(env.GetEnv().GetDescription("/Root/replication").GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

    // Parked in HANDING_OVER by a source that refuses the release, restarted there, then finished.
    Y_UNIT_TEST(RestartDuringHandingOver) {
        TAutoImportEnv env;
        env.GetGate().Hold("GET", "/data_");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        env.BreakSource();
        env.GetGate().Clear();
        env.WaitPhase(EBootstrapPhase::HANDING_OVER);
        env.RestartController();
        UNIT_ASSERT_VALUES_EQUAL(TAutoImportEnv::Phase(env.Describe()), static_cast<int>(EBootstrapPhase::HANDING_OVER));
        env.RepairSource();
        env.WaitStandBy();
        env.WaitForData();
        env.WaitNoOperations();
    }

    // A release that lost the export id finds the export on the real source by its attempt prefix.
    Y_UNIT_TEST(LostExportIsFoundOnSource) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        const auto listed = env.GetOperationClient().List<NYdb::NExport::TExportToS3Response>().ExtractValueSync();
        UNIT_ASSERT_C(listed.IsSuccess(), listed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listed.GetList().size(), 1);
        const TString dst(listed.GetList()[0].Metadata().Settings.Item_.at(0).Dst);
        const auto slash = dst.rfind('/');
        const auto targetId = FromString<ui64>(dst.substr(slash + 1));

        auto& runtime = env.GetEnv().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto proxy = runtime.Register(CreateYdbProxy(env.GetEnv().GetEndpoint(), "/Root", false, {}, "root@builtin"));
        runtime.Register(CreateBootstrapReleaser(edge, proxy, 1, 0, "/Root", 0, 0,
            {.Cancel = true, .ExportAttemptPrefix = dst.substr(0, slash), .Sources = {{targetId, "/Root/source"}},
                .StorageEndpoint = Sprintf("localhost:%u", env.GetPort()), .StorageBucket = "bucket"}));
        env.GetGate().Clear(); // a held upload would hold the cancellation too
        const auto released = runtime.GrabEdgeEvent<TEvPrivate::TEvBootstrapReleased>(edge, TDuration::Seconds(60));
        UNIT_ASSERT(released);
        UNIT_ASSERT_C(!released->Get()->Error, released->Get()->Error);
        WaitFor([&] { return env.CountExports() == 0; }, "the found export to be forgotten");
    }

    // SchemeShard returns the import labeled with the attempt's uid, and an unknown uid creates nothing.
    Y_UNIT_TEST(LostImportIsFoundByUid) {
        TAutoImportEnv env;
        env.GetGate().Hold("GET", "/data_");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::IMPORTING);
        WaitFor([&] { return env.Describe().GetBootstrapState().GetImportId() != 0; }, "the import id");
        const auto state = env.Describe().GetBootstrapState();
        const auto listed = env.GetOperationClient().List<NYdb::NImport::TImportFromS3Response>().ExtractValueSync();
        UNIT_ASSERT_C(listed.IsSuccess(), listed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listed.GetList().size(), 1);
        const TString src(listed.GetList()[0].Metadata().Settings.Item_.at(0).Src);
        const auto targetId = FromString<ui64>(src.substr(src.rfind('/') + 1));

        auto& runtime = env.GetEnv().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto release = [&](const TString& uid, const TString& bucket = "bucket") {
            runtime.Register(CreateBootstrapReleaser(edge, {}, 1, env.GetReplicationId().OwnerId, "/Root", 0, 0,
                {.Cancel = true, .Abandon = true, .Destinations = {{targetId, "/Root/replica"}},
                    .ReplicationPathId = env.GetReplicationId(), .ImportUid = uid, .AttemptPrefix = state.GetPrefix(),
                    .StorageEndpoint = Sprintf("localhost:%u", env.GetPort()), .StorageBucket = bucket}));
            const auto released = runtime.GrabEdgeEvent<TEvPrivate::TEvBootstrapReleased>(edge, TDuration::Seconds(60));
            UNIT_ASSERT(released);
            UNIT_ASSERT_C(!released->Get()->Error, released->Get()->Error);
        };
        release(BootstrapUid(state.GetBootstrapId(), state.GetAttempt() + 1));
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 1);
        release(BootstrapUid(state.GetBootstrapId(), state.GetAttempt()), "other-bucket"); // the real import, checked against its storage
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 1);
        env.GetGate().Clear(); // a held download would hold the cancellation too
        release(BootstrapUid(state.GetBootstrapId(), state.GetAttempt()));
        WaitFor([&] { return env.CountImports() == 0; }, "the found import to be forgotten");
    }

    // The source's owner and grants name principals of another cluster, so the replica gets neither.
    Y_UNIT_TEST(SourceAclIsNotImported) {
        TAutoImportEnv env;
        env.CreateSource();
        env.Scheme("GRANT 'ydb.tables.read' ON `/Root/source` TO `analyst@builtin`;");
        UNIT_ASSERT(TString(env.GetEnv().GetDescription("/Root/source").GetPathDescription().GetSelf().GetACL()).Contains("analyst@builtin"));
        env.CreateStorage();
        env.CreateReplication();
        env.WaitStandBy();
        const auto replica = env.GetEnv().GetDescription("/Root/replica").GetPathDescription().GetSelf();
        const auto replication = env.GetEnv().GetDescription("/Root/replication").GetPathDescription().GetSelf();
        UNIT_ASSERT_VALUES_EQUAL(replica.GetOwner(), replication.GetOwner());
        UNIT_ASSERT_C(!TString(replica.GetACL()).Contains("analyst@builtin"), replica.ShortDebugString());
    }

    Y_UNIT_TEST(RowConsistencyTablesOnly) {
        TestAutoImport({.TwoTables = true, .Row = true});
    }

    // The external data source's AWS_REGION signs the source's export as well as the local requests.
    Y_UNIT_TEST(ExportCarriesStorageRegion) {
        TAutoImportEnv env;
        env.GetGate().Hold("PUT", "/bucket/");
        env.Setup();
        env.WaitPhase(EBootstrapPhase::EXPORTING);
        const auto result = env.GetOperationClient().List<NYdb::NExport::TExportToS3Response>().ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetList().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetList()[0].Metadata().Settings.Region_.value_or(""), "ru-central1");
        env.GetGate().Clear();
        env.WaitStandBy();
    }

    // As without a bootstrap, an empty directory is replicated as nothing: the hand-over completes at once.
    Y_UNIT_TEST(EmptyDirectorySource) {
        TAutoImportEnv env;
        env.Scheme(R"(CREATE TABLE `/Root/empty/t` (key Uint32, value Utf8, PRIMARY KEY (key));)");
        env.Scheme(R"(DROP TABLE `/Root/empty/t`;)");
        env.CreateStorage();
        env.CreateReplicationFor("`/Root/empty` AS `/Root/dst`");
        const auto record = env.WaitStandBy();
        UNIT_ASSERT_VALUES_EQUAL(TAutoImportEnv::Phase(record), static_cast<int>(EBootstrapPhase::COMPLETED));
        UNIT_ASSERT(!record.GetBootstrapState().GetExportId());
        UNIT_ASSERT_VALUES_EQUAL(env.CountExports(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.CountImports(), 0);
    }

    // A directory source is expanded into its leaf tables, nested destinations included.
    Y_UNIT_TEST(DirectorySource) {
        TAutoImportEnv env;
        env.Scheme(R"(CREATE TABLE `/Root/dir/a` (key Uint32, value Utf8, PRIMARY KEY (key));)");
        env.Scheme(R"(CREATE TABLE `/Root/dir/sub/b` (key Uint32, value Utf8, PRIMARY KEY (key));)");
        env.Execute(R"(UPSERT INTO `/Root/dir/a` (key, value) VALUES (1u, "a1"u);
            UPSERT INTO `/Root/dir/sub/b` (key, value) VALUES (2u, "b2"u);)");
        env.CreateStorage();
        env.CreateReplicationFor("`/Root/dir` AS `/Root/dst`");
        env.WaitStandBy();
        env.Execute(R"(UPSERT INTO `/Root/dir/a` (key, value) VALUES (3u, "a3"u);
            UPSERT INTO `/Root/dir/sub/b` (key, value) VALUES (4u, "b4"u);)");
        for (const auto& [src, dst] : TVector<std::pair<TString, TString>>{
                {"`/Root/dir/a`", "`/Root/dst/a`"}, {"`/Root/dir/sub/b`", "`/Root/dst/sub/b`"}}) {
            WaitFor([&] { return env.Read(dst, "key, value") == env.Read(src, "key, value"); }, dst);
        }
        env.WaitNoOperations();
    }
}

Y_UNIT_TEST_SUITE(BootstrapImport) {
    Y_UNIT_TEST_QUAD(SourceWithIndex, Materialized, DirectImport) {
        TestBootstrap(true, Materialized, DirectImport);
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
