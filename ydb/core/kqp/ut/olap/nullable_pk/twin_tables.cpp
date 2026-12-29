#include "twin_tables.h"

#include <util/string/subst.h>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

TKikimrSettings MakeSettings(const TOptions& options) {
    auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
    settings.SetColumnShardReaderClassName(options.Reader);
    settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
    auto& columnShardConfig = *settings.AppConfig.MutableColumnShardConfig();
    columnShardConfig.SetAllowNullableColumnsInPK(options.AllowNullableKeys);
    if (options.IntervalTreeForMetadataSelect) {
        columnShardConfig.SetEnableIntervalTreeForMetadataSelect(*options.IntervalTreeForMetadataSelect);
    }
    if (options.LimitSortedStartInFlight) {
        columnShardConfig.SetLimitSortedStartInFlight(*options.LimitSortedStartInFlight);
    }
    return settings;
}

NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> MakeController() {
    auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
    controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
    controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
    return controller;
}

}   // namespace

TTwinTables::TTwinTables(const TOptions& options)
    : Controller(MakeController())
    , Helper(MakeSettings(options))
    , Client(Helper.GetKikimr().GetQueryClient())
{
}

TString TTwinTables::For(const TString& sqlTemplate, const TString& path) {
    TString sql = sqlTemplate;
    SubstGlobal(sql, "$T", TStringBuilder() << "`" << path << "`");
    return sql;
}

void TTwinTables::Ddl(const TString& sql) {
    const auto result = Client.ExecuteQuery(sql, TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), sql << "\n" << result.GetIssues().ToString());
}

TExecuteQueryResult TTwinTables::Run(const TString& sql) {
    return Client.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).GetValueSync();
}

TTwinTables::TSelected TTwinTables::TrySelect(const TString& sql, const TParams* params) {
    const auto result = params ? Client.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx(), *params).GetValueSync() : Run(sql);
    if (!result.IsSuccess()) {
        return { false, {}, result.GetIssues().ToString() };
    }
    if (result.GetResultSets().empty()) {
        return { false, {}, "no result set" };
    }
    return { true, ReformatYson(FormatResultSetYson(result.GetResultSet(0))), {} };
}

TString TTwinTables::Select(const TString& sql) {
    const TSelected selected = TrySelect(sql, nullptr);
    UNIT_ASSERT_C(selected.Success, sql << "\n" << selected.Issues);
    return selected.Yson;
}

TTwins TTwinTables::Create(
    const TString& name, const TString& columnsAndKey, const TString& hashColumns, const std::vector<ui32>& shardCounts) {
    TTwins twins;
    twins.Row = "/Root/" + name + "_ds";
    Ddl(TStringBuilder() << "CREATE TABLE `" << twins.Row << "` (" << columnsAndKey << ");");
    for (const ui32 shards : shardCounts) {
        const TString path = TStringBuilder() << "/Root/" << name << "_cs" << shards;
        Ddl(TStringBuilder() << "CREATE TABLE `" << path << "` (" << columnsAndKey << ") PARTITION BY HASH(" << hashColumns << ")"
                             << " WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << shards << ");");
        twins.Column.push_back(path);
    }
    return twins;
}

std::vector<TString> TTwins::All() const {
    std::vector<TString> paths = { Row };
    paths.insert(paths.end(), Column.begin(), Column.end());
    return paths;
}

void TTwinTables::Write(const TTwins& twins, const TString& sqlTemplate) {
    for (const TString& path : twins.All()) {
        const auto result = Run(For(sqlTemplate, path));
        UNIT_ASSERT_C(result.IsSuccess(), path << ": " << sqlTemplate << "\n" << result.GetIssues().ToString());
    }
}

void TTwinTables::WriteFails(const TTwins& twins, const TString& sqlTemplate, const TString& messagePart) {
    for (const TString& path : twins.All()) {
        const auto result = Run(For(sqlTemplate, path));
        UNIT_ASSERT_C(!result.IsSuccess(), path << " accepted: " << sqlTemplate);
        if (messagePart) {
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), messagePart, path << ": " << sqlTemplate);
        }
    }
}

void TTwinTables::CheckSame(const TTwins& twins, const std::vector<TString>& queries, const TString& pragmas, const TString& stage,
    const TParams* params) {
    TStringBuilder problems;
    ui32 problemsCount = 0;
    for (const TString& query : queries) {
        const TSelected expected = TrySelect(For(query, twins.Row), params);
        if (!expected.Success) {
            ++problemsCount;
            problems << "\n--- the row table rejects the query: " << query << "\n" << expected.Issues;
            continue;
        }
        for (const TString& path : twins.Column) {
            const TSelected actual = TrySelect(pragmas + For(query, path), params);
            if (!actual.Success) {
                ++problemsCount;
                problems << "\n--- " << path << " rejects: " << pragmas << query << "\n" << actual.Issues;
            } else if (actual.Yson != expected.Yson) {
                ++problemsCount;
                problems << "\n--- " << path << " differs: " << pragmas << query << "\n    row table:    " << expected.Yson
                         << "\n    column table: " << actual.Yson;
            }
        }
    }
    UNIT_ASSERT_C(!problemsCount, stage << ": " << problemsCount << " problem(s) in " << queries.size() << " queries" << problems);
}

void TTwinTables::CheckSame(const TTwins& twins, const TString& query, const TString& pragmas, const TString& stage) {
    CheckSame(twins, std::vector<TString>{ query }, pragmas, stage);
}

void TTwinTables::Expect(const TTwins& twins, const TString& sqlTemplate, const TString& expectedYson, const TString& pragmas) {
    CompareYson(expectedYson, Select(For(sqlTemplate, twins.Row)), TStringBuilder() << twins.Row << ": " << sqlTemplate);
    for (const TString& path : twins.Column) {
        CompareYson(expectedYson, Select(pragmas + For(sqlTemplate, path)), TStringBuilder() << path << ": " << pragmas << sqlTemplate);
    }
}

ui64 TTwinTables::CountPortions(const TString& path) {
    const auto result = Run(TStringBuilder() << "SELECT COUNT(*) FROM `" << path << "/.sys/primary_index_portion_stats` WHERE Activity = 1;");
    UNIT_ASSERT_C(result.IsSuccess(), path << ": " << result.GetIssues().ToString());
    TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT(parser.TryNextRow());
    return parser.ColumnParser(0).GetUint64();
}

void TTwinTables::Compact(const TTwins& twins) {
    Controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
    for (const TString& path : twins.Column) {
        CompactColumnTable(GetKikimr(), path);
    }
    Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
}

void TTwinTables::Reboot(const TTwins& twins) {
    for (const TString& path : twins.Column) {
        Helper.RebootTablets(path);
        const TInstant deadline = TInstant::Now() + TDuration::Seconds(60);
        while (true) {
            const auto result = Run(TStringBuilder() << "SELECT COUNT(*) FROM `" << path << "`;");
            if (result.IsSuccess()) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, path << " does not answer after the restart: " << result.GetIssues().ToString());
            Sleep(TDuration::MilliSeconds(500));
        }
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
