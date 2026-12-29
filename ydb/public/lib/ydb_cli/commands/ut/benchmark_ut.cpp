#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/public/lib/ydb_cli/commands/benchmark_utils.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NConsoleClient::BenchmarkUtils {

Y_UNIT_TEST_SUITE(BenchmarkResults) {
    Y_UNIT_TEST(CompareStreamedPostgresReceipts) {
        // A PG result can use text format even for numeric values. A stream
        // can split a single query result at any row boundary.
        auto part = [](const char* receipt, const char* method, const char* total) {
            Ydb::ResultSet data;
            auto* row = data.add_rows();
            auto field = [&](const char* name, const char* type, const char* text) {
                auto* column = data.add_columns();
                column->set_name(name);
                column->mutable_type()->mutable_pg_type()->set_type_name(type);
                if (text) {
                    row->add_items()->set_text_value(text);
                } else {
                    row->add_items()->set_null_flag_value(google::protobuf::NULL_VALUE);
                }
            };
            field("store", "pgint2", "42");
            field("terminal", "pgint4", "70001");
            field("receipt", "pgint8", receipt);
            field("method", "pgtext", method);
            field("rate", "pgfloat4", "0.075");
            field("total", "pgfloat8", total);
            return TResultSet(std::move(data));
        };
        auto compare = [&](TStringBuf expected) {
            TQueryBenchmarkResult::TRawResults results;
            results[0] = {{part("5000000001", "card", "99.99"), part("5000000002", nullptr, "-2.50")}, 2};
            return TQueryBenchmarkResult::Result(std::move(results), {}, {}, {}, {}, {}, expected);
        };
        const TString first = "receipt,store,terminal,method,rate,total\n5000000001,42,70001,card,0.075,100+-0.02\n";
        const auto matched = compare(first + "5000000002,42,70001,,0.075,-2.5\n");
        UNIT_ASSERT_C(matched.GetDiffErrors().empty(), matched.GetDiffErrors());

        const auto changed = compare(first + "5000000002,42,70001,,0.075,-2.00\n");
        UNIT_ASSERT_STRING_CONTAINS(changed.GetDiffErrors(), "-2.50");
        UNIT_ASSERT_STRING_CONTAINS(changed.GetDiffErrors(), "-2.00");
        UNIT_ASSERT_STRING_CONTAINS(compare(first).GetDiffErrors(), "2 in result, but 1 expected");
    }
}

} // namespace NYdb::NConsoleClient::BenchmarkUtils
