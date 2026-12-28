#include <ydb/public/lib/ydb_cli/commands/ydb_service_import.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NConsoleClient {
namespace {

template <typename TCommand>
ui64 ParseInFlightLimit(TVector<TString> args) {
    struct TTestCommand : TCommand {
        using TCommand::MaxInFlightRequests;
    };
    args.insert(args.end(), {"--path", "target"});
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    TClientCommand::TConfig config(argv.size(), argv.data());
    TTestCommand command;
    command.Prepare(config);
    return command.MaxInFlightRequests;
}

} // namespace

Y_UNIT_TEST_SUITE(ImportFileInFlight) {
    Y_UNIT_TEST(UseLowerDefaultForProtobufBatchesOnly) {
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>({"csv"}), 50);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromTsv>({"tsv", "--send-format", "tvalue"}), 50);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>({"csv", "--send-format", "arrow"}), 100);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromParquet>({"parquet"}), 100);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromJson>({"json"}), 100);
    }

    Y_UNIT_TEST(NewlineDelimitedUsesProtobufLimitEvenWithArrowRequested) {
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>(
            {"csv", "--newline-delimited", "--send-format", "arrow"}), 50);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromTsv>(
            {"tsv", "--send-format", "arrow", "--newline-delimited", "data.tsv"}), 50);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromTsv>(
            {"tsv", "--send-format", "arrow", "data.tsv"}), 100);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>(
            {"csv", "--max-in-flight", "23", "--send-format", "arrow", "--newline-delimited"}), 23);
    }

    Y_UNIT_TEST(RespectExplicitLimit) {
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>({"csv", "--max-in-flight", "100"}), 100);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromTsv>({"tsv", "--max-in-flight", "1"}), 1);
        UNIT_ASSERT_VALUES_EQUAL(ParseInFlightLimit<TCommandImportFromCsv>(
            {"csv", "--max-in-flight", "64", "--send-format", "arrow"}), 64);
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseInFlightLimit<TCommandImportFromCsv>(
            {"csv", "--max-in-flight", "0"}), yexception, "--max-in-flight must be greater than zero");
    }
}

} // namespace NYdb::NConsoleClient
