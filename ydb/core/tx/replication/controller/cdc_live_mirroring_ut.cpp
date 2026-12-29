#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication::NController {
namespace {
using namespace NTestHelpers;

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

    static void RegisterReplicationService(TEnv<>& env) {
        auto& runtime = env.GetRuntime();
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), runtime.Register(CreateReplicationService()));
    }

    static void WaitForRow(TEnv<>& env, ui32 key, ui32 value) {
        const auto query = Sprintf("SELECT key FROM `/Root/replica` WHERE key = %uu AND value = %uu;", key, value);
        WaitForReplication(env, [&] {
            return env.RunCall([&] { return Execute(env, query).GetResultSet(0).RowsCount() == 1; });
        }, query);
    }

    static void CreateReplication(TEnv<>& destination, const TString& sourceEndpoint, bool global = false) {
        const char* options = global
            ? R"(CONSISTENCY_LEVEL = "GLOBAL", ALLOW_ROW_CONSISTENCY_FOR_TOPICS = TRUE, AVAILABILITY_PERIOD = Interval('PT2H'))"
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

    void CheckTableReplicationWithoutChangefeed() {
        ReplicateInitialRow("/Root/replica");
        UNIT_ASSERT_VALUES_EQUAL(Destination.GetDescription(DestinationFeed).GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist);
    }

private:
    TEnv<> Source;
    TEnv<> Destination;
};

Y_UNIT_TEST_SUITE(CdcLiveMirroring) {
    Y_UNIT_TEST(InitialScanSkipsChangefeedsByDefault) {
        TLiveCdcMirror test{TopicReplicationFlags()};
        test.CheckTableReplicationWithoutChangefeed();
    }
}
}
}
