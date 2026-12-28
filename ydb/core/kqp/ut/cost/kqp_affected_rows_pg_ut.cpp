#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

NKikimrConfig::TAppConfig GetAppConfig() {
    auto app = NKikimrConfig::TAppConfig();
    app.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
    return app;
}

NYdb::NQuery::TExecuteQuerySettings GetQuerySettingsBasic() {
    NYdb::NQuery::TExecuteQuerySettings execSettings;
    execSettings.StatsMode(NYdb::NQuery::EStatsMode::Basic);
    execSettings.CollectAffectedRows(true);
    return execSettings;
}

NYdb::NQuery::TExecuteQuerySettings GetQuerySettingsFull() {
    NYdb::NQuery::TExecuteQuerySettings execSettings;
    execSettings.StatsMode(NYdb::NQuery::EStatsMode::Full);
    execSettings.CollectAffectedRows(true);
    return execSettings;
}

NYdb::NQuery::TExecuteQuerySettings GetQuerySettingsNone() {
    NYdb::NQuery::TExecuteQuerySettings execSettings;
    execSettings.StatsMode(NYdb::NQuery::EStatsMode::None);
    // The flag is explicitly requested here to verify that it is silently
    // suppressed in None stats mode (see TKqpQueryState::GetCollectAffectedRows).
    execSettings.CollectAffectedRows(true);
    return execSettings;
}

NYdb::NQuery::TExecuteQuerySettings GetQuerySettingsBasicNoAffectedRows() {
    NYdb::NQuery::TExecuteQuerySettings execSettings;
    execSettings.StatsMode(NYdb::NQuery::EStatsMode::Basic);
    return execSettings;
}

NYdb::NQuery::TTxControl BeginReadCommittedRW() {
    return NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW())
        .CommitTx();
}

NYdb::NQuery::TTxControl BeginSerializableRW() {
    return NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW())
        .CommitTx();
}

NYdb::NQuery::TTxControl BeginSnapshotRW() {
    return NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW())
        .CommitTx();
}

void CreateTestTable(TSession session) {
    auto result = session.ExecuteQuery(R"(
        CREATE TABLE `/Root/TestTable` (
            Group Uint32,
            Name String,
            Amount Uint32,
            Comment String,
            PRIMARY KEY (Group, Name)
        );
    )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

uint64_t GetAffectedRowsForTable(const NYdb::NQuery::TExecuteQueryResult& result, const TString& tableName) {
    auto stats = result.GetStats();
    if (!stats) {
        return 0;
    }
    const auto& proto = NYdb::TProtoAccessor::GetProto(*stats);
    uint64_t total = 0;
    for (const auto& phase : proto.query_phases()) {
        for (const auto& tableAccess : phase.table_access()) {
            if (tableAccess.name() == tableName) {
                total += tableAccess.affected_rows();
            }
        }
    }
    return total;
}

uint64_t GetTableReadRows(const NYdb::NQuery::TExecuteQueryResult& result, const TString& tableName) {
    auto stats = result.GetStats();
    if (!stats) {
        return 0;
    }
    const auto& proto = NYdb::TProtoAccessor::GetProto(*stats);
    uint64_t total = 0;
    for (const auto& phase : proto.query_phases()) {
        for (const auto& tableAccess : phase.table_access()) {
            if (tableAccess.name() == tableName) {
                total += tableAccess.reads().rows();
            }
        }
    }
    return total;
}

bool HasAnyAffectedRows(const NYdb::NQuery::TExecuteQueryResult& result) {
    auto stats = result.GetStats();
    if (!stats) {
        return false;
    }
    const auto& proto = NYdb::TProtoAccessor::GetProto(*stats);
    for (const auto& phase : proto.query_phases()) {
        for (const auto& tableAccess : phase.table_access()) {
            if (tableAccess.affected_rows() > 0) {
                return true;
            }
        }
    }
    return false;
}

bool HasAnyAffectedRowsField(const NYdb::NQuery::TExecuteQueryResult& result, TStringBuf tableName = {}) {
    auto stats = result.GetStats();
    if (!stats) {
        return false;
    }
    const auto& proto = NYdb::TProtoAccessor::GetProto(*stats);
    for (const auto& phase : proto.query_phases()) {
        for (const auto& tableAccess : phase.table_access()) {
            if (tableAccess.has_affected_rows() && (tableName.empty() || tableAccess.name() == tableName)) {
                return true;
            }
        }
    }
    return false;
}

}

Y_UNIT_TEST_SUITE(KqpAffectedRowsPg) {
    Y_UNIT_TEST(ReadCommittedRW_InsertSingleRow) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            VALUES (1u, "Anna", 3500u, "None");
        )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
    }

    Y_UNIT_TEST(ReadCommittedRW_InsertMultipleRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
        )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 3u);
    }

    Y_UNIT_TEST(ReadCommittedRW_Upsert) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 4000u, "Updated");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_Replace) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                REPLACE INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 5000u, "Replaced");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_Update) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` ON SELECT 1u AS Group, "Anna" AS Name, 4000u AS Amount, "None" AS Comment;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_UpdateNoMatch) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` ON SELECT 999u AS Group, "Nobody" AS Name, 4000u AS Amount, "None" AS Comment;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT(HasAnyAffectedRowsField(result, "/Root/TestTable"));
            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 0u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_Delete) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` ON SELECT 1u AS Group, "Anna" AS Name;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_DeleteNoMatch) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` ON SELECT 999u AS Group, "Nobody" AS Name;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT(HasAnyAffectedRowsField(result, "/Root/TestTable"));
            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 0u);
        }
    }

    Y_UNIT_TEST_TWIN(ReadCommittedRW_EmptyDmlInput, NewRbo) {
        auto config = GetAppConfig();
        auto* tableConfig = config.MutableTableServiceConfig();
        tableConfig->SetEnableNewRBO(NewRbo);
        DisableRowTableDmlFallbacks(*tableConfig);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        CreateTestTable(session);

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/EmptySource` (Group Uint32, Name String, Amount Uint32, Comment String,
                PRIMARY KEY (Group, Name));
        )"), TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto result = session.ExecuteQuery(Q_(R"(
            UPSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            SELECT Group, Name, Amount, Comment FROM `/Root/EmptySource`;
        )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(HasAnyAffectedRowsField(result, "/Root/TestTable"));
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(result, "/Root/TestTable"), 0u);
    }

    Y_UNIT_TEST(ReadCommittedRW_ReadOnlyQuery) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/TestTable`;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 0u);
            UNIT_ASSERT_C(HasAnyAffectedRowsField(result),
                "affected_rows field should be present (with 0) for read-only query when collect_affected_rows is enabled");
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_MultiStatement) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (1u, "Anna", 3500u, "None");
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (2u, "Bob", 4000u, "None");
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (3u, "Carl", 5000u, "None");
        )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 3u);
    }

    Y_UNIT_TEST(ReadCommittedRW_FullStatsMode) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            VALUES (1u, "Anna", 3500u, "None");
        )"), BeginReadCommittedRW(), GetQuerySettingsFull()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
    }

    Y_UNIT_TEST(ReadCommittedRW_FullStatsMode_MultiRowInsertAndDelete) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsFull()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 3u);
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group >= 2u;
            )"), BeginReadCommittedRW(), GetQuerySettingsFull()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_NoneStatsMode) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            VALUES (1u, "Anna", 3500u, "None");
        )"), BeginReadCommittedRW(), GetQuerySettingsNone()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_C(!HasAnyAffectedRows(result), "affected_rows field should NOT be present with None stats mode");
    }

    Y_UNIT_TEST(SerializableRW_AffectedRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto result = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
            VALUES (1u, "Anna", 3500u, "None");
        )"), BeginSerializableRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
    }

    Y_UNIT_TEST(ReadCommittedRW_InsertFromSelect) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                SELECT Group + 100u, Name, Amount, Comment FROM `/Root/TestTable`;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 3u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_UpdateWithWhere) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` SET Amount = 9999u WHERE Group = 1u;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_DeleteWithWhere) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group >= 2u;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_ReturningDoesNotChangeCount) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` SET Amount = Amount + 1u RETURNING Group, Name;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_FailedQuery) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());

            // Failed queries may still report table_access stats with affected_rows
            // from the attempted write.
            UNIT_ASSERT_C(!HasAnyAffectedRows(result), "affected_rows field should NOT be present with failed single insert");
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_WithSecondaryIndex) {
        auto config = GetAppConfig();
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(config);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();
        const TString indexTable = "/Root/TestTable/IdxAmount/indexImplTable";

        {
            auto result = session.ExecuteQuery(R"(
                CREATE TABLE `/Root/TestTable` (
                    Group Uint32,
                    Name String,
                    Amount Uint32,
                    Comment String,
                    PRIMARY KEY (Group, Name),
                    INDEX IdxAmount GLOBAL ON (Amount)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None"), (2u, "Bob", 4000u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
            UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(result, indexTable), 0u);
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` SET Amount = 5000u WHERE Group = 1u;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
            UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(result, indexTable), 0u);
        }

        {
            // UPDATE sets the same value (no-op at data level, but still counts as affected)
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` SET Amount = 5000u WHERE Group = 1u;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
            UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(result, indexTable), 0u);
        }
    }

    Y_UNIT_TEST(ColumnShardDoesNotSupportCollectAffectedRows) {
        auto config = GetAppConfig();
        config.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        TKikimrRunner kikimr(config);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();
        auto create = session.ExecuteQuery(R"(
            CREATE TABLE `/Root/AffectedRowsColumnTable` (
                k Int32 NOT NULL,
                v Int32 NOT NULL,
                PRIMARY KEY (k)
            ) PARTITION BY HASH(k) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        for (const auto* query : {"SELECT v FROM `/Root/AffectedRowsColumnTable`",
                "UPSERT INTO `/Root/AffectedRowsColumnTable` (k, v) VALUES (1, 10)"}) {
            auto result = session.ExecuteQuery(query, BeginSerializableRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "ColumnShard does not support affected rows statistics");
        }

        auto read = session.ExecuteQuery("SELECT v FROM `/Root/AffectedRowsColumnTable`",
            BeginSerializableRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(read.GetStatus(), EStatus::SUCCESS, read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), 0u);
    }

    Y_UNIT_TEST_TWIN(CreateTableAsRejectsCollectAffectedRows, IsColumnTable) {
        auto settings = TKikimrSettings(GetAppConfig());
        settings.SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        const char* storage = IsColumnTable
            ? " PARTITION BY HASH(k) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)"
            : "";
        const TString create = TStringBuilder()
            << "CREATE TABLE `/Root/AffectedRowsCreate` (k Uint64 NOT NULL, v Int32, PRIMARY KEY (k))"
            << storage;
        const TString ctas = TStringBuilder() << "CREATE TABLE `/Root/AffectedRowsCtas` (PRIMARY KEY (k))"
            << storage << " AS SELECT 1u AS k, 10 AS v";
        AssertSuccessResult(session.ExecuteQuery(create, TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync());
        auto result = session.ExecuteQuery(ctas, TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "CREATE TABLE AS SELECT does not support affected rows statistics");

        auto root = kikimr.GetSchemeClient().ListDirectory("/Root").ExtractValueSync();
        AssertSuccessResult(root);
        for (const auto& entry : root.GetChildren()) {
            UNIT_ASSERT_UNEQUAL(entry.Name, "AffectedRowsCtas");
        }

        AssertSuccessResult(session.ExecuteQuery(ctas, TTxControl::NoTx(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync());
    }

    Y_UNIT_TEST(CreateExternalTableWithCollectAffectedRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        AssertSuccessResult(session.ExecuteQuery(R"(
            CREATE EXTERNAL DATA SOURCE `/Root/AffectedRowsDataSource` WITH (
                SOURCE_TYPE = "ObjectStorage",
                LOCATION = "https://storage.example/bucket/",
                AUTH_METHOD = "NONE"
            );
        )", TTxControl::NoTx()).ExtractValueSync());
        AssertSuccessResult(session.ExecuteQuery(R"(
            CREATE EXTERNAL TABLE `/Root/AffectedRowsExternalTable` (id Uint64 NOT NULL) WITH (
                DATA_SOURCE = "/Root/AffectedRowsDataSource",
                VALIDATE = "false",
                LOCATION = "/objects/",
                FORMAT = "csv_with_names"
            );
        )", TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync());
    }

    Y_UNIT_TEST_TWIN(TruncateRejectsCollectAffectedRows, IsColumnTable) {
        auto settings = TKikimrSettings(GetAppConfig());
        settings.FeatureFlags.SetEnableTruncateColumnTable(true);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        const TString create = TStringBuilder() << R"(
            CREATE TABLE `/Root/AffectedRowsTruncate` (
                k Int32 NOT NULL,
                v Int32 NOT NULL,
                PRIMARY KEY (k)
            )
        )" << (IsColumnTable ? " PARTITION BY HASH(k) WITH (STORE = COLUMN, PARTITION_COUNT = 1)" : "");
        AssertSuccessResult(session.ExecuteQuery(create, TTxControl::NoTx()).ExtractValueSync());
        AssertSuccessResult(session.ExecuteQuery("UPSERT INTO `/Root/AffectedRowsTruncate` (k, v) VALUES (1, 10)",
            BeginSerializableRW()).ExtractValueSync());

        const auto* query = "TRUNCATE TABLE `/Root/AffectedRowsTruncate`";
        auto result = session.ExecuteQuery(query, TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TRUNCATE TABLE does not support affected rows statistics");

        if (!IsColumnTable) {
            auto unsafe = session.ExecuteQuery(R"(
                PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
                TRUNCATE TABLE `/Root/AffectedRowsTruncate` WITH (unsafe = true);
            )", TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(unsafe.GetStatus(), EStatus::UNSUPPORTED, unsafe.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(unsafe.GetIssues().ToString(), "TRUNCATE TABLE does not support affected rows statistics");
        }

        auto read = session.ExecuteQuery("SELECT k, v FROM `/Root/AffectedRowsTruncate`",
            BeginSerializableRW()).ExtractValueSync();
        AssertSuccessResult(read);
        CompareYson("[[1;10]]", FormatResultSetYson(read.GetResultSet(0)));

        AssertSuccessResult(session.ExecuteQuery(query, TTxControl::NoTx(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync());
    }

    Y_UNIT_TEST(ReadCommittedRW_NoOpUpdate) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/TestTable` SET Amount = Amount;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);
        }
    }

    Y_UNIT_TEST_TWIN(ReadCommittedRW_CollectAffectedRows, AffectedRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"),
                BeginReadCommittedRW(),
                AffectedRows
                ? GetQuerySettingsBasic()
                : GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, static_cast<ui64>(AffectedRows));
            UNIT_ASSERT_VALUES_EQUAL(HasAnyAffectedRowsField(result), static_cast<bool>(AffectedRows));
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group = 1u;
            )"), 
                BeginReadCommittedRW(),
                AffectedRows
                ? GetQuerySettingsBasic()
                : GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, static_cast<ui64>(AffectedRows));
            UNIT_ASSERT_VALUES_EQUAL(HasAnyAffectedRowsField(result), static_cast<bool>(AffectedRows));
        }
    }

    Y_UNIT_TEST(ReadCommittedRW_InteractiveTx_InsertThenDeleteSameKey) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_empty` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto insert = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_empty` (id) VALUES (1);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(insert, "/Root/repro_affected_empty");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto tx = insert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "INSERT did not return a transaction handle");

        auto del = session.ExecuteQuery(Q_(R"(
            DELETE FROM `/Root/repro_affected_empty` WHERE id = 1;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(del, "/Root/repro_affected_empty");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto leftover = session.ExecuteQuery(Q_(R"(
            SELECT id FROM `/Root/repro_affected_empty`;
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(leftover.GetStatus(), EStatus::SUCCESS, leftover.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(leftover.GetResultSet(0).RowsCount(), 0u);
    }

    Y_UNIT_TEST(ReadCommittedRW_InteractiveTx_InsertThenDeletePriorAndNewKeys) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_prior` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto seed = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_prior` (id) VALUES (1), (2);
        )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(seed.GetStatus(), EStatus::SUCCESS, seed.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(seed, "/Root/repro_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);

        auto insert = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_prior` (id) VALUES (3);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(insert, "/Root/repro_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto tx = insert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "INSERT did not return a transaction handle");

        auto delNew = session.ExecuteQuery(Q_(R"(
            DELETE FROM `/Root/repro_affected_prior` WHERE id = 3;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(delNew.GetStatus(), EStatus::SUCCESS, delNew.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(delNew, "/Root/repro_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto delPrior = session.ExecuteQuery(Q_(R"(
            DELETE FROM `/Root/repro_affected_prior` WHERE id = 1;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(delPrior.GetStatus(), EStatus::SUCCESS, delPrior.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(delPrior, "/Root/repro_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto leftover = session.ExecuteQuery(Q_(R"(
            SELECT id FROM `/Root/repro_affected_prior` ORDER BY id;
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(leftover.GetStatus(), EStatus::SUCCESS, leftover.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(leftover.GetResultSet(0).RowsCount(), 1u);
    }

    Y_UNIT_TEST(ReadCommittedRW_InteractiveTx_FdwStyleInsertWithoutAffectedThenDelete) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_fdw` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto insert = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_fdw` (id) VALUES (1);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(insert), "no affected_rows expected without CollectAffectedRows");

        auto tx = insert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "INSERT did not return a transaction handle");

        auto del = session.ExecuteQuery(Q_(R"(
            DELETE FROM `/Root/repro_affected_fdw` WHERE id = 1;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(del, "/Root/repro_affected_fdw");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto leftover = session.ExecuteQuery(Q_(R"(
            SELECT id FROM `/Root/repro_affected_fdw`;
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(leftover.GetStatus(), EStatus::SUCCESS, leftover.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(leftover.GetResultSet(0).RowsCount(), 0u);
    }

    Y_UNIT_TEST(CollectAffectedRows_NonMatchingDelete_PresentWithZero) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group = 999u;
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 0u);
            UNIT_ASSERT_C(HasAnyAffectedRowsField(result),
                "affected_rows field should be present (with 0) for non-matching DML when collect_affected_rows is enabled");
        }
    }

    Y_UNIT_TEST(CollectAffectedRows_BatchUpdate) {
        NKikimrConfig::TAppConfig app = GetAppConfig();
        app.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetMaxBatchSize(10000);
        app.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetPartitionExecutionLimit(10);
        TKikimrRunner kikimr(app);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "a", 0u, ""), (2u, "b", 0u, ""), (3u, "c", 0u, "");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            // Regression: TKqpPartitionedExecuter::FillRequestFrom must propagate CollectAffectedRows
            auto result = session.ExecuteQuery(Q_(R"(
                BATCH UPDATE `/Root/TestTable`
                    SET Amount = 100u
                    WHERE Group < 3u;
            )"), NYdb::NQuery::TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                BATCH UPDATE `/Root/TestTable`
                    SET Amount = 200u
                    WHERE Group < 3u;
            )"), NYdb::NQuery::TTxControl::NoTx(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!HasAnyAffectedRowsField(result),
                "affected_rows field must be absent when collect_affected_rows is disabled");
        }
    }

    Y_UNIT_TEST(CollectAffectedRows_BatchDelete) {
        NKikimrConfig::TAppConfig app = GetAppConfig();
        app.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetMaxBatchSize(10000);
        app.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetPartitionExecutionLimit(10);
        TKikimrRunner kikimr(app);
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "a", 0u, ""), (2u, "b", 0u, ""), (3u, "c", 0u, "");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                BATCH DELETE FROM `/Root/TestTable` WHERE Group < 3u;
            )"), NYdb::NQuery::TTxControl::NoTx(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                BATCH DELETE FROM `/Root/TestTable` WHERE Group < 3u;
            )"), NYdb::NQuery::TTxControl::NoTx(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!HasAnyAffectedRowsField(result),
                "affected_rows field must be absent when collect_affected_rows is disabled");
        }
    }

    Y_UNIT_TEST(CollectAffectedRows_EraseExistenceReadIsAccounted) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        constexpr ui64 rowCount = 3;

        auto insertRows = [&]() {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "a", 0u, ""), (2u, "b", 0u, ""), (3u, "c", 0u, "");
            )"), BeginReadCommittedRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        };

        auto deleteRows = [&](bool collectAffectedRows) {
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group <= 3u;
            )"), BeginReadCommittedRW(),
                collectAffectedRows ? GetQuerySettingsBasic() : GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            return result;
        };

        insertRows();
        const auto deleteOff = deleteRows(false);

        insertRows();
        const auto deleteOn = deleteRows(true);

        const auto affectedRows = GetAffectedRowsForTable(deleteOn, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, rowCount);

        // The extra per-row existence check under collect_affected_rows is a real
        // read and must be accounted in the reads stats, symmetric to UPDATE.
        const auto readsOff = GetTableReadRows(deleteOff, "/Root/TestTable");
        const auto readsOn = GetTableReadRows(deleteOn, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(readsOn - readsOff, rowCount);
    }

    Y_UNIT_TEST(CollectAffectedRows_EraseReadAccounted_SerializableAndSnapshotRW) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        constexpr ui64 rowCount = 3;

        auto runCase = [&](NYdb::NQuery::TTxControl begin, const TString& modeName) {
            auto insertRows = [&]() {
                auto result = session.ExecuteQuery(Q_(R"(
                    INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                    VALUES (1u, "a", 0u, ""), (2u, "b", 0u, ""), (3u, "c", 0u, "");
                )"), begin, GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
                    modeName + ": " + result.GetIssues().ToString());
            };

            insertRows();

            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group <= 3u;
            )"), begin, GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
                modeName + ": " + result.GetIssues().ToString());

            const auto affectedRows = GetAffectedRowsForTable(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(affectedRows, rowCount);

            // Under both SerializableRW and SnapshotRW the DELETE plan reads
            // the erased rows themselves ( rowCount reads ), and the per-row
            // existence check performed by the erase is a real read accounted
            // in the reads stats symmetrically to UPDATE ( another rowCount reads ).
            const auto readRows = GetTableReadRows(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(readRows, 2 * rowCount);
        };

        runCase(BeginSerializableRW(), "SerializableRW");
        runCase(BeginSnapshotRW(), "SnapshotRW");
    }

    Y_UNIT_TEST(CollectAffectedRows_MixedSettingsOneFlushWindow) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_flush` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto seed = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_flush` (id) VALUES (1), (2), (3);
        )"), BeginReadCommittedRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(seed.GetStatus(), EStatus::SUCCESS, seed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(seed, "/Root/repro_affected_flush"), 0u);
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(seed),
            "affected_rows must be absent for a statement without collect_affected_rows");

        auto del = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            DELETE FROM `/Root/repro_affected_flush` WHERE id <= 3;
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(del, "/Root/repro_affected_flush"), 3u);
        UNIT_ASSERT_C(HasAnyAffectedRowsField(del),
            "affected_rows must be present for a statement with collect_affected_rows");

        auto tx = del.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "DELETE did not return a transaction handle");

        auto ins = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_affected_flush` (id) VALUES (1), (2), (3);
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ins.GetStatus(), EStatus::SUCCESS, ins.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(ins, "/Root/repro_affected_flush"), 0u);
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(ins),
            "affected_rows must be absent for a statement without collect_affected_rows");

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
    }

    Y_UNIT_TEST(SnapshotRW_Erase_ExistenceCheckReadAccountedWithoutCollectAffectedRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        constexpr ui64 rowCount = 3;

        {
            auto result = session.ExecuteQuery(Q_(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "a", 0u, ""), (2u, "b", 0u, ""), (3u, "c", 0u, "");
            )"), BeginSnapshotRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            // Under SnapshotRW the erase per-row existence check is always
            // performed (it guards the write itself), so it is a real read
            // and must be accounted in the reads stats even when
            // collect_affected_rows is disabled.
            auto result = session.ExecuteQuery(Q_(R"(
                DELETE FROM `/Root/TestTable` WHERE Group <= 3u;
            )"), BeginSnapshotRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto readRows = GetTableReadRows(result, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(readRows, 2 * rowCount);
        }

        {
            auto result = session.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/TestTable`;
            )"), BeginSnapshotRW(), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0u);
        }
    }

    Y_UNIT_TEST(SnapshotRW_AffectedRows) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        CreateTestTable(session);

        auto execute = [&](const TString& query) {
            auto result = session.ExecuteQuery(Q_(query), BeginSnapshotRW(), GetQuerySettingsBasic()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            return result;
        };

        auto assertAffectedRows = [&](const NYdb::NQuery::TExecuteQueryResult& result, uint64_t expectedAffectedRows) {
            UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(result, "/Root/TestTable"), expectedAffectedRows);
            UNIT_ASSERT_C(HasAnyAffectedRowsField(result),
                "affected_rows field should be present (with 0) for a query when collect_affected_rows is enabled");
        };

        {
            // INSERT, single row
            assertAffectedRows(execute(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 3500u, "None");
            )"), 1u);
        }

        {
            // INSERT, multiple rows
            assertAffectedRows(execute(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (2u, "Bob", 4000u, "None"), (3u, "Carl", 5000u, "None");
            )"), 2u);
        }

        {
            // UPSERT of an existing row
            assertAffectedRows(execute(R"(
                UPSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 4000u, "Updated");
            )"), 1u);
        }

        {
            // REPLACE of an existing row
            assertAffectedRows(execute(R"(
                REPLACE INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                VALUES (1u, "Anna", 5000u, "Replaced");
            )"), 1u);
        }

        {
            // UPDATE of an existing row
            assertAffectedRows(execute(R"(
                UPDATE `/Root/TestTable` SET Amount = 4000u WHERE Group = 1u;
            )"), 1u);
        }

        {
            // UPDATE without matching rows
            assertAffectedRows(execute(R"(
                UPDATE `/Root/TestTable` SET Amount = 4000u WHERE Group = 999u;
            )"), 0u);
        }

        {
            // DELETE without matching rows
            assertAffectedRows(execute(R"(
                DELETE FROM `/Root/TestTable` WHERE Group = 999u;
            )"), 0u);
        }

        {
            // DELETE of an existing row
            assertAffectedRows(execute(R"(
                DELETE FROM `/Root/TestTable` WHERE Group = 1u;
            )"), 1u);
        }

        {
            // Multi-statement query
            assertAffectedRows(execute(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (4u, "Dave", 1000u, "None");
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (5u, "Eve", 2000u, "None");
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment) VALUES (6u, "Fay", 3000u, "None");
            )"), 3u);
        }

        {
            // Read-only query
            assertAffectedRows(execute(R"(
                SELECT * FROM `/Root/TestTable`;
            )"), 0u);
        }

        {
            // INSERT FROM SELECT
            assertAffectedRows(execute(R"(
                INSERT INTO `/Root/TestTable` (Group, Name, Amount, Comment)
                SELECT Group + 100u, Name, Amount, Comment FROM `/Root/TestTable`;
            )"), 5u);
        }
    }

    Y_UNIT_TEST(SnapshotRW_InteractiveTx_InsertThenDeleteSameKey) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_snapshot_affected_empty` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto insert = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            INSERT INTO `/Root/repro_snapshot_affected_empty` (id) VALUES (1);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(insert, "/Root/repro_snapshot_affected_empty");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto tx = insert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "INSERT did not return a transaction handle");

        auto del = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            DELETE FROM `/Root/repro_snapshot_affected_empty` WHERE id = 1;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(del, "/Root/repro_snapshot_affected_empty");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto leftover = session.ExecuteQuery(Q_(R"(
            SELECT id FROM `/Root/repro_snapshot_affected_empty`;
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(leftover.GetStatus(), EStatus::SUCCESS, leftover.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(leftover.GetResultSet(0).RowsCount(), 0u);
    }

    Y_UNIT_TEST(SnapshotRW_InteractiveTx_InsertThenDeletePriorAndNewKeys) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_snapshot_affected_prior` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto seed = session.ExecuteQuery(Q_(R"(
            INSERT INTO `/Root/repro_snapshot_affected_prior` (id) VALUES (1), (2);
        )"), BeginSnapshotRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(seed.GetStatus(), EStatus::SUCCESS, seed.GetIssues().ToString());

        auto affectedRows = GetAffectedRowsForTable(seed, "/Root/repro_snapshot_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 2u);

        auto insert = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            INSERT INTO `/Root/repro_snapshot_affected_prior` (id) VALUES (3);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(insert, "/Root/repro_snapshot_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto tx = insert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "INSERT did not return a transaction handle");

        auto delNew = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            DELETE FROM `/Root/repro_snapshot_affected_prior` WHERE id = 3;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(delNew.GetStatus(), EStatus::SUCCESS, delNew.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(delNew, "/Root/repro_snapshot_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto delPrior = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            DELETE FROM `/Root/repro_snapshot_affected_prior` WHERE id = 1;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(delPrior.GetStatus(), EStatus::SUCCESS, delPrior.GetIssues().ToString());

        affectedRows = GetAffectedRowsForTable(delPrior, "/Root/repro_snapshot_affected_prior");
        UNIT_ASSERT_VALUES_EQUAL(affectedRows, 1u);

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto leftover = session.ExecuteQuery(Q_(R"(
            SELECT id FROM `/Root/repro_snapshot_affected_prior` ORDER BY id;
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(leftover.GetStatus(), EStatus::SUCCESS, leftover.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(leftover.GetResultSet(0).RowsCount(), 1u);
    }

    Y_UNIT_TEST(CollectAffectedRows_DeferredEffects_FalseUpsertFlushedByTrueStatement) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_deferred` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto upsert = session.ExecuteQuery(Q_(R"(
            UPSERT INTO `/Root/repro_affected_deferred` (id) VALUES (1), (2), (3);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW()), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(upsert, "/Root/repro_affected_deferred"), 0u);
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(upsert),
            "affected_rows must be absent for a statement without collect_affected_rows");

        auto tx = upsert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "UPSERT did not return a transaction handle");

        auto del = session.ExecuteQuery(Q_(R"(
            DELETE FROM `/Root/repro_affected_deferred` WHERE id <= 3;
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(del, "/Root/repro_affected_deferred"), 6u);
        UNIT_ASSERT_C(HasAnyAffectedRowsField(del),
            "affected_rows must be present for the statement that flushes the deferred batch");

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
    }

    Y_UNIT_TEST(CollectAffectedRows_DeferredEffects_TrueUpsertFlushedByFalseStatement) {
        TKikimrRunner kikimr(GetAppConfig());
        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto create = session.ExecuteQuery(Q_(R"(
            CREATE TABLE `/Root/repro_affected_deferred2` (
                id Int32 NOT NULL,
                PRIMARY KEY (id)
            );
        )"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto upsert = session.ExecuteQuery(Q_(R"(
            UPSERT INTO `/Root/repro_affected_deferred2` (id) VALUES (1), (2), (3);
        )"), NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW()), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(upsert, "/Root/repro_affected_deferred2"), 0u);
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(upsert),
            "affected_rows must be absent for a deferred statement flushed by a later one");

        auto tx = upsert.GetTransaction();
        UNIT_ASSERT_C(tx.has_value(), "UPSERT did not return a transaction handle");

        auto upsert2 = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPSERT INTO `/Root/repro_affected_deferred2` (id) VALUES (1), (2), (3);
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasicNoAffectedRows()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(upsert2.GetStatus(), EStatus::SUCCESS, upsert2.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(upsert2, "/Root/repro_affected_deferred2"), 0u);
        UNIT_ASSERT_C(!HasAnyAffectedRowsField(upsert2),
            "affected_rows must be absent for a statement without collect_affected_rows");

        auto ctrl = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPSERT INTO `/Root/repro_affected_deferred2` (id) VALUES (4), (5), (6);
        )"), NYdb::NQuery::TTxControl::Tx(*tx), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ctrl.GetStatus(), EStatus::SUCCESS, ctrl.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(ctrl, "/Root/repro_affected_deferred2"), 3u);
        UNIT_ASSERT_C(HasAnyAffectedRowsField(ctrl),
            "affected_rows must be present for a statement with collect_affected_rows");

        auto commit = tx->Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        auto finalResult = session.ExecuteQuery(Q_(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPSERT INTO `/Root/repro_affected_deferred2` (id) VALUES (7), (8), (9);
        )"), BeginSerializableRW(), GetQuerySettingsBasic()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(finalResult.GetStatus(), EStatus::SUCCESS, finalResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetAffectedRowsForTable(finalResult, "/Root/repro_affected_deferred2"), 3u);
        UNIT_ASSERT_C(HasAnyAffectedRowsField(finalResult),
            "affected_rows must be present for a statement with collect_affected_rows");
    }
}

} // namespace NKqp
} // namespace NKikimr
