#include <ydb/public/lib/ydb_cli/common/describe.h>
#include <ydb/public/lib/ydb_cli/common/print_utils.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/accessor.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

using namespace NYdb;
using namespace NYdb::NConsoleClient;

namespace {

TString PrintPretty(Ydb::Replication::DescribeReplicationResult proto, bool showStats = false) {
    proto.mutable_connection_params()->set_database("/src_db");
    if (proto.state_case() == Ydb::Replication::DescribeReplicationResult::STATE_NOT_SET) {
        proto.mutable_running();
    }
    TDriver driver(TDriverConfig().SetEndpoint("localhost:2135"));
    TStringStream out;
    TDescribeLogic logic(driver, out);
    TDescribeOptions options;
    options.Database = "/dst_db";
    options.ShowStats = showStats;
    NReplication::TDescribeReplicationResult result(TStatus(EStatus::SUCCESS, {}), std::move(proto));
    UNIT_ASSERT_VALUES_EQUAL(logic.PrintReplicationResponsePretty(result, options), EXIT_SUCCESS);
    driver.Stop(true);
    return out.Str();
}

}

Y_UNIT_TEST_SUITE(DescribeReplication) {
    Y_UNIT_TEST(NoChecksumStatus) {
        Ydb::Replication::DescribeReplicationResult proto;
        proto.add_items()->set_id(1);

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(!out.Contains("Latest checksum result"), out);
    }

    // Fork these tests so TPrettyTable sees captured stdout and keeps cells unwrapped.
    SIMPLE_UNIT_FORKED_TEST(ChecksumPending) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto* unchecked = proto.add_items();
        unchecked->set_id(1);
        unchecked->set_source_changefeed_name("users_stream");
        auto* item = proto.add_items();
        item->set_id(2);
        item->set_source_path("/src_db/app/orders");
        item->set_destination_path("/dst_db/replica/orders");
        item->set_source_changefeed_name("order_stream");
        item->mutable_checksum_status();

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("Latest checksum result"), out);
        UNIT_ASSERT_C(out.Contains("users_stream │ n/a"), out);
        UNIT_ASSERT_C(out.Contains("order_stream │ n/a"), out);
        UNIT_ASSERT_C(!out.Contains("Checksum status for item #1"), out);
        UNIT_ASSERT_C(out.Contains("Checksum status for item #2 (replica/orders):"), out);
        UNIT_ASSERT_C(out.Contains("Latest attempt: Pending"), out);
        UNIT_ASSERT_C(!out.Contains("Finished at:"), out);
        UNIT_ASSERT_C(!out.Contains("Comparisons:"), out);
        UNIT_ASSERT_C(!out.Contains("│ Finished at"), out);
    }

    SIMPLE_UNIT_FORKED_TEST(ChecksumMismatch) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto* status = proto.add_items()->mutable_checksum_status();
        status->set_status(Ydb::StatusIds::SUCCESS);
        auto* result = status->add_last_results();
        result->set_matches(false);
        result->mutable_source()->set_row_count(12345);
        result->mutable_source()->set_hash("0000000000000001");
        result->mutable_destination()->set_row_count(12346);
        result->mutable_destination()->set_hash("0000000000000002");

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("Latest attempt: SUCCESS"), out);
        UNIT_ASSERT_C(out.Contains("  Comparisons:\n┌"), out);
        const auto history = out.find("│ Finished at │ Result");
        UNIT_ASSERT_C(history != TString::npos && out.find("│ MISMATCH ") < history, out);
        UNIT_ASSERT_C(out.Contains("│ Source snapshot │ Source rows │ Destination rows │ Source hash"), out);
        UNIT_ASSERT_C(out.Contains("│ Destination hash │"), out);
        UNIT_ASSERT_C(out.find("│ n/a ", history) != TString::npos, out);
        UNIT_ASSERT_C(out.Contains("│ MISMATCH │ n/a "), out);
        UNIT_ASSERT_C(out.Contains("│ 12345 "), out);
        UNIT_ASSERT_C(out.Contains("│ 12346 "), out);
        UNIT_ASSERT_C(out.Contains("│ 0000000000000001 │ 0000000000000002 │"), out);
    }

    SIMPLE_UNIT_FORKED_TEST(ChecksumHistoryAfterFailure) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto* status = proto.add_items()->mutable_checksum_status();
        status->set_status(Ydb::StatusIds::ABORTED);
        status->mutable_finished_at()->set_seconds(1700000010);
        status->add_issues()->set_message("Latest attempt failed");
        auto* newest = status->add_last_results();
        newest->set_matches(true);
        newest->mutable_finished_at()->set_seconds(1700000000);
        newest->mutable_source_snapshot()->set_plan_step(100);
        newest->mutable_source_snapshot()->set_tx_id(2);
        newest->mutable_destination_snapshot()->set_plan_step(200);
        newest->mutable_destination_snapshot()->set_tx_id(10);
        newest->set_algorithm("CityHash64");
        auto* older = status->add_last_results();
        older->set_matches(false);
        older->mutable_finished_at()->set_seconds(1699999990);

        const auto out = PrintPretty(std::move(proto));
        const auto history = out.find("│ Finished at");
        UNIT_ASSERT_C(history != TString::npos && history == out.rfind("│ Finished at"), out);
        UNIT_ASSERT_C(out.find("│ MATCH ") < history, out);
        UNIT_ASSERT_C(out.find("│ MISMATCH ") > history, out);
        UNIT_ASSERT_C(out.Contains("Latest attempt: ABORTED"), out);
        UNIT_ASSERT_C(out.Contains("Finished at: 2023-11-14T22:13:30Z"), out);
        UNIT_ASSERT_C(out.Contains("Latest attempt failed"), out);
        const auto first = out.find("2023-11-14T22:13:20Z │ MATCH");
        const auto second = out.find("2023-11-14T22:13:10Z │ MISMATCH");
        UNIT_ASSERT_C(history < first && first < second && second != TString::npos, out);
        UNIT_ASSERT_C(out.Contains("│ { plan_step: 100, tx_id: 2 } │"), out);
        UNIT_ASSERT_C(!out.Contains("Destination snapshot"), out);
        UNIT_ASSERT_C(!out.Contains("plan_step: 200"), out);
        UNIT_ASSERT_C(!out.Contains("CityHash64"), out);
    }

    Y_UNIT_TEST(ChecksumHistoryJson) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto* status = proto.add_items()->mutable_checksum_status();
        auto* comparison = status->add_last_results();
        comparison->set_matches(true);
        comparison->mutable_source_snapshot()->set_plan_step(100);
        comparison->mutable_destination_snapshot()->set_plan_step(200);
        comparison->set_algorithm("CityHash64");
        NReplication::TDescribeReplicationResult result(TStatus(EStatus::SUCCESS, {}), std::move(proto));
        TStringStream json;
        UNIT_ASSERT_VALUES_EQUAL(PrintProtoJsonBase64(NDraft::TProtoAccessor::GetProto(result), json), EXIT_SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(json.Str(), "\"last_results\":[");
        UNIT_ASSERT_STRING_CONTAINS(json.Str(), "\"source_snapshot\":");
        UNIT_ASSERT_STRING_CONTAINS(json.Str(), "\"destination_snapshot\":");
        UNIT_ASSERT_STRING_CONTAINS(json.Str(), "\"algorithm\":\"CityHash64\"");
        UNIT_ASSERT(!json.Str().Contains("\"last_result\":"));
    }

    Y_UNIT_TEST(NoSchemaSync) {
        const auto out = PrintPretty({});
        UNIT_ASSERT_C(!out.Contains("Schema sync"), out);
    }

    SIMPLE_UNIT_FORKED_TEST(RunningWarnings) {
        const auto healthy = PrintPretty({});
        UNIT_ASSERT_C(!healthy.Contains("Warnings"), healthy);

        Ydb::Replication::DescribeReplicationResult proto;
        proto.mutable_running()->add_issues()->set_message("Schema sync degraded: 1 target(s) failed");
        const auto plain = PrintPretty(proto);
        UNIT_ASSERT_C(plain.Contains("Warnings: ") && plain.Contains("Schema sync degraded: 1 target(s) failed"), plain);

        proto.mutable_running()->mutable_stats()->set_initial_scan_progress(25);
        proto.mutable_availability_period()->mutable_duration()->set_seconds(3600);
        auto* item = proto.add_items();
        item->set_source_path("/src_db/orders");
        item->set_destination_path("/dst_db/replica");
        item->add_issues()->set_message("Target occupied");

        const auto out = PrintPretty(std::move(proto), /*showStats=*/true);
        UNIT_ASSERT_C(out.Contains("State: Initial scan (25.00%)"), out);
        UNIT_ASSERT_C(out.Contains("Availability period: 3600.000000s"), out);
        UNIT_ASSERT_C(out.Contains("Warnings: ") && out.Contains("Schema sync degraded: 1 target(s) failed"), out);
        UNIT_ASSERT_C(out.Contains("Progress") && out.Contains("Issues"), out);
        const auto row = out.find("│ orders ");
        UNIT_ASSERT_C(row != TString::npos, out);
        const auto cells = out.substr(row, out.find('\n', row) - row);
        UNIT_ASSERT_C(cells.Contains("replica") && cells.Contains("n/a") && cells.Contains("Target occupied"), cells);
    }

    Y_UNIT_TEST(FailedReplicationShowsSourceCredentialsAndCause) {
        Ydb::Replication::DescribeReplicationResult proto;
        auto& connection = *proto.mutable_connection_params();
        connection.set_endpoint("source.example.test:2135");
        connection.mutable_static_credentials()->set_user("reader");
        connection.mutable_static_credentials()->set_password_secret_name("replication-password");
        proto.mutable_error()->add_issues()->set_message("Source access denied");

        const auto out = PrintPretty(std::move(proto));
        UNIT_ASSERT_C(out.Contains("State: Error: ") && out.Contains("Source access denied"), out);
        UNIT_ASSERT_C(out.Contains("User: reader") && out.Contains("Password (SECRET): replication-password"), out);
        UNIT_ASSERT_C(!out.Contains("Warnings:"), out);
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
