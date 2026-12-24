#include <ydb/public/lib/ydb_cli/common/describe.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

using namespace NYdb;
using namespace NYdb::NConsoleClient;

namespace {

TString PrintPretty(Ydb::Replication::DescribeReplicationResult proto) {
    proto.mutable_connection_params()->set_database("/src_db");
    if (!proto.has_running()) {
        proto.mutable_running();
    }
    TDriver driver(TDriverConfig().SetEndpoint("localhost:2135"));
    TStringStream out;
    TDescribeLogic logic(driver, out);
    TDescribeOptions options;
    options.Database = "/dst_db";
    NReplication::TDescribeReplicationResult result(TStatus(EStatus::SUCCESS, {}), std::move(proto));
    UNIT_ASSERT_VALUES_EQUAL(logic.PrintReplicationResponsePretty(result, options), EXIT_SUCCESS);
    driver.Stop(true);
    return out.Str();
}

}

Y_UNIT_TEST_SUITE(DescribeReplication) {
    Y_UNIT_TEST(NoSchemaSync) {
        const auto out = PrintPretty({});
        UNIT_ASSERT_C(!out.Contains("Schema sync"), out);
    }

    Y_UNIT_TEST(RunningWarnings) {
        UNIT_ASSERT_C(!PrintPretty({}).Contains("Warnings"), PrintPretty({}));
        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_running()->add_issues()->set_message("Schema sync degraded: 1 target(s) failed");
        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("Warnings: ") && out.Contains("Schema sync degraded: 1 target(s) failed"), out);
    }

    Y_UNIT_TEST(SchemaSync) {
        using TObject = Ydb::Replication::DescribeReplicationResult::SchemaSync::Object;
        Ydb::Replication::DescribeReplicationResult proto;
        auto& sync = *proto.mutable_schema_sync();
        sync.set_initial_round_done(true);
        sync.mutable_last_round_time()->set_seconds(1700000000);
        sync.mutable_round_issues()->Add()->set_message("listing failed");
        sync.set_object_count(3);
        auto& object = *sync.add_objects();
        object.set_source_path("/src_db/app/a");
        object.set_destination_path("/dst_db/app/a");
        object.set_state(TObject::STATE_BLOCKED);
        object.add_issues()->set_message("occupied");
        object.set_kind(TObject::KIND_TOPIC);
        auto& table = *sync.add_objects();
        table.set_source_path("/src_db/app/c");
        table.set_state(TObject::STATE_PENDING);
        table.set_kind(TObject::KIND_TABLE);
        auto& kept = *sync.add_objects(); // an active table kept at DONE
        kept.set_source_path("/src_db/app/b");
        kept.set_state(TObject::STATE_ACTIVE);
        kept.set_kind(TObject::KIND_TABLE);
        sync.add_not_replicated_objects()->set_source_path("/src_db/app/b/by_vector");

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("Schema sync:"), out);
        UNIT_ASSERT_C(out.Contains("Initial round: done"), out);
        UNIT_ASSERT_C(out.Contains("Last round: 2023-11-14T22:13:20Z"), out);
        UNIT_ASSERT_C(out.Contains("Last walk: never"), out);
        UNIT_ASSERT_C(out.Contains("Objects: 3"), out);
        UNIT_ASSERT_C(out.Contains("Round issues: ") && out.Contains("listing failed"), out);
        UNIT_ASSERT_C(out.Contains("Objects not active or kept at DONE:"), out);
        UNIT_ASSERT_C(out.Contains("Active"), out);
        UNIT_ASSERT_C(out.Contains("app/a"), out);
        UNIT_ASSERT_C(!out.Contains("/src_db/app/a"), out);
        UNIT_ASSERT_C(out.Contains("Blocked"), out);
        UNIT_ASSERT_C(out.Contains("occupied"), out);
        UNIT_ASSERT_C(out.Contains("Kind"), out);
        UNIT_ASSERT_C(out.Contains("Topic"), out);
        UNIT_ASSERT_C(out.Contains("Table"), out);
        UNIT_ASSERT_C(out.Contains("Pending"), out);
        UNIT_ASSERT_C(out.Contains("Not replicated objects:\n  app/b/by_vector"), out);
    }

    Y_UNIT_TEST(SchemaSyncNotReplicatedReasons) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& sync = *proto.mutable_schema_sync();
        for (const auto& [path, reason] : {std::pair{"/src_db/app/b/by_vector", "unsupported"}, {"/src_db/app/topic", ""}}) {
            auto& skipped = *sync.add_not_replicated_objects();
            skipped.set_source_path(path);
            skipped.set_reason(reason);
        }

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("Not replicated objects:\n  app/b/by_vector — unsupported\n  app/topic\n"), out);
    }
}
