#include <ydb/public/lib/ydb_cli/common/print_operation.h>
#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/api/protos/ydb_query.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/string/split.h>
#include <util/string/strip.h>
#include <util/system/tempfile.h>

namespace NYdb::NConsoleClient {
namespace {

NQuery::TScriptExecutionOperation MakeScriptOperation(const char* id, Ydb::Query::ExecStatus state,
    Ydb::Query::ExecMode mode, EStatus status)
{
    Ydb::Query::ExecuteScriptMetadata metadata;
    metadata.set_execution_id(id);
    metadata.set_exec_status(state);
    metadata.set_exec_mode(mode);
    Ydb::Operations::Operation operation;
    operation.set_id(std::string("ydb://scriptexec/9?id=") + id);
    operation.set_ready(status != EStatus::STATUS_UNDEFINED);
    operation.set_status(static_cast<Ydb::StatusIds::StatusCode>(status));
    operation.mutable_metadata()->PackFrom(metadata);
    return NQuery::TScriptExecutionOperation(TStatus(status, {}), std::move(operation));
}

TString PrintPage(const NOperation::TOperationsList<NQuery::TScriptExecutionOperation>& page, EDataFormat format) {
    auto redirect = [](const TFile& file) {
        TFileHandle handle(file.GetHandle());
        Y_DEFER { handle.Release(); };
        UNIT_ASSERT(handle.Duplicate2Posix(1) != -1);
    };
    Cout.Flush();
    TFile saved = Duplicate(stdout);
    TTempFileHandle captured;
    Y_DEFER {
        Cout.Flush();
        redirect(saved);
    };
    redirect(captured);
    PrintOperationsList(page, format);
    Cout.Flush();
    return TFileInput(captured.Name()).ReadAll();
}

} // namespace

Y_UNIT_TEST_SUITE(PrintOperations) {
    SIMPLE_UNIT_FORKED_TEST(ListScriptsWithPendingAndFailedExecutions) {
        using namespace Ydb::Query;
        NOperation::TOperationsList<NQuery::TScriptExecutionOperation> page(TStatus(EStatus::SUCCESS, {}), {
            MakeScriptOperation("load", EXEC_STATUS_RUNNING, EXEC_MODE_EXECUTE, EStatus::STATUS_UNDEFINED),
            MakeScriptOperation("check", EXEC_STATUS_FAILED, EXEC_MODE_VALIDATE, EStatus::BAD_REQUEST),
            MakeScriptOperation("plan", EXEC_STATUS_CANCELLED, EXEC_MODE_EXPLAIN, EStatus::CANCELLED),
        }, "page2");

        const auto pretty = PrintPage(page, EDataFormat::Pretty);
        UNIT_ASSERT_STRING_CONTAINS(pretty, "Next page token: page2");
        TVector<TVector<TString>> rows;
        for (const auto& line : StringSplitter(pretty).Split('\n')) {
            if (line.Token().Contains("ydb://scriptexec/")) {
                auto& row = rows.emplace_back();
                for (const auto& cell : StringSplitter(line.Token()).SplitByString("│").SkipEmpty()) {
                    row.emplace_back(StripString(cell.Token()));
                }
            }
        }
        const TVector<TVector<TString>> expected = {
            {"ydb://scriptexec/9?id=load", "false", "", "load", "running", "execute"},
            {"ydb://scriptexec/9?id=check", "true", "BAD_REQUEST", "check", "failed", "validate"},
            {"ydb://scriptexec/9?id=plan", "true", "CANCELLED", "plan", "canceled", "explain"},
        };
        UNIT_ASSERT_C(rows == expected, pretty);

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(PrintPage(page, EDataFormat::ProtoJsonBase64), &json));
        UNIT_ASSERT_VALUES_EQUAL(json["nextPageToken"].GetString(), "page2");
        const auto& operations = json["operations"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(operations.size(), rows.size());
        for (size_t i = 0; i < rows.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(operations[i]["id"].GetString(), rows[i][0]);
            UNIT_ASSERT_VALUES_EQUAL(operations[i]["metadata"]["executionId"].GetString(), rows[i][3]);
        }
    }
}

} // namespace NYdb::NConsoleClient
