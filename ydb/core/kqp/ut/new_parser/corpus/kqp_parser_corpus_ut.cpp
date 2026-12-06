#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>

#include <library/cpp/json/json_reader.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <util/stream/file.h>

namespace NKikimr::NKqp {
namespace {

TString ReadData(const TString& path) {
    return TIFStream(SRC_("data/" + path)).ReadAll();
}

void ExplainQueries(const NJson::TJsonValue& fixture) {
    // Each runner reuses path IDs; column-shard schema caches are process-wide.
    NOlap::TSchemaCachesManager::DropCaches();
    NKikimrConfig::TAppConfig config;
    auto* tableService = config.MutableTableServiceConfig();
    tableService->SetEnableNewRBO(true);
    tableService->SetEnableFallbackOnRowTables(false);
    tableService->SetEnableFallbackOnDML(false);
    tableService->SetEnableFallbackOnMultipleStatements(false);
    // The prototype corpus includes frontend constructs that still use fallback.
    tableService->SetEnableFallbackToYqlOptimizer(true);
    tableService->SetAllowOlapDataQuery(true);
    tableService->SetCompileTimeoutMs(TDuration::Minutes(1).MilliSeconds());
    tableService->SetDefaultLangVer(NYql::GetMaxLangVersion());
    tableService->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    auto settings = TKikimrSettings(config).SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
    settings.FeatureFlags.SetEnableTablePgTypes(true);
    settings.FeatureFlags.SetDisablePgCompatibility(false);
    settings.FeatureFlags.SetEnableGeneratedStored(true);
    settings.FeatureFlags.SetEnableDefaultFromExpression(true);
    TKikimrRunner kikimr(settings);
    auto sessionResult = kikimr.GetQueryClient().GetSession().GetValueSync();
    UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
    auto session = sessionResult.GetSession();

    const TString schemaPath = fixture["schema"].GetStringSafe();
    const TString schema = ReadData(schemaPath);
    if (!schema.empty()) {
        auto result = session.ExecuteQuery(schema, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), schemaPath << ": " << result.GetIssues().ToString());
    }

    TString errors;
    for (const auto& entry : fixture["queries"].GetArraySafe()) {
        const TString path = entry["query"].GetStringSafe();
        Cerr << "Explaining " << path << Endl;
        auto result = session.ExecuteQuery(ReadData(path), NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
        if (!result.IsSuccess()) {
            errors += TStringBuilder() << path << ": " << result.GetIssues().ToString() << "\n";
            continue;
        }
        if (!result.GetStats() || !result.GetStats()->GetPlan() || result.GetStats()->GetPlan()->empty()) {
            errors += TStringBuilder() << path << ": missing EXPLAIN plan\n";
        }
    }
    UNIT_ASSERT_C(errors.empty(), errors);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpParserCorpus) {
    // Register the file-based fixtures as independently filterable tests. Adding
    // a query to the manifest does not require editing or rebuilding the harness.
    struct TRegisterCorpus {
        TRegisterCorpus() {
            NJson::TJsonValue manifest;
            NJson::ReadJsonTree(ReadData("manifest.json"), &manifest, true);
            for (const auto& [name, fixture] : manifest.GetMapSafe()) {
                TCurrentTest::AddTest([name, fixture] {
                    return MakeHolder<NUnitTest::TBaseTestCase>(name.c_str(),
                        [fixture](NUnitTest::TTestContext&) { ExplainQueries(fixture); }, false);
                });
            }
        }
    };
    static const TRegisterCorpus RegisterCorpus;
}

} // namespace NKikimr::NKqp
