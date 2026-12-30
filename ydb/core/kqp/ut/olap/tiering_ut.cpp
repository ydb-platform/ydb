#include "helpers/get_value.h"
#include "helpers/local.h"
#include "helpers/query_executor.h"
#include "helpers/writer.h"
#include "tiering_test_enums.h"

#include <ydb/core/kqp/ut/common/columnshard.h>
#include <util/generic/size_literals.h>
#include <ydb/core/kqp/ut/common/olap_indexes_enums.h>
#include <ydb/core/tx/columnshard/data_locks/locks/list.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/scheme/abstract/index_info.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/fake_storage.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/services/scheme_secret/service.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/builder.h>

#include <library/cpp/testing/hook/hook.h>

#include <util/string/join.h>

namespace NKikimr::NKqp {

static const TString DEFAULT_TABLE_PATH = "/Root/olapStore/olapTable";
static const TString DEFAULT_TIER_NAME = "tier1";
static const TString DEFAULT_TIER_PATH = "/Root/tier1";
static const TString DEFAULT_COLUMN_NAME = "timestamp";

class TAbortedWriteCounterController final: public NOlap::TWaitCompactionController {
public:
    ui64 GetAbortedWrites() const {
        return AbortedWrites.load();
    }

protected:
    bool DoOnWriteIndexComplete(const NOlap::TColumnEngineChanges& change, const ::NKikimr::NColumnShard::TColumnShard& shard) override {
        if (change.IsAborted()) {
            ++AbortedWrites;
        }

        return NOlap::TWaitCompactionController::DoOnWriteIndexComplete(change, shard);
    }

private:
    std::atomic<ui64> AbortedWrites{ 0 };
};

// Wraps the real schema secrets service: while `Fail` is set, every resolution request is answered with UNAVAILABLE
// (as if scheme shard / scheme cache were unreachable), otherwise the request is forwarded to the real service.
class TFlakySchemaSecretsService: public TActorBootstrapped<TFlakySchemaSecretsService> {
public:
    struct TState {
        std::atomic<bool> Fail = false;
        std::atomic<ui32> FailedRequests = 0;
    };

private:
    std::shared_ptr<TState> State;
    TActorId Inner;

public:
    TFlakySchemaSecretsService(std::shared_ptr<TState> state)
        : State(std::move(state)) {
    }

    void Bootstrap() {
        Inner = Register(NSecret::TDescribeSchemaSecretsServiceFactory().CreateService());
        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        if (ev->GetTypeRewrite() == NSecret::TDescribeSchemaSecretsService::TEvResolveSecret::EventType && State->Fail.load()) {
            auto* msg = ev->Get<NSecret::TDescribeSchemaSecretsService::TEvResolveSecret>();
            msg->Promise.SetValue(NKqp::TEvDescribeSecretsResponse::TDescription(
                Ydb::StatusIds::UNAVAILABLE, { NYql::TIssue("scheme shard is unavailable") }));
            ++State->FailedRequests;
            return;
        }
        Forward(ev, Inner);
    }
};

class TFlakySchemaSecretsServiceFactory: public NSecret::IDescribeSchemaSecretsServiceFactory {
private:
    std::shared_ptr<TFlakySchemaSecretsService::TState> State = std::make_shared<TFlakySchemaSecretsService::TState>();

public:
    const std::shared_ptr<TFlakySchemaSecretsService::TState>& GetState() const {
        return State;
    }

    NActors::IActor* CreateService() override {
        return new TFlakySchemaSecretsService(State);
    }
};

template <class TCtrl = NOlap::TWaitCompactionController>
class TTieringTestHelper {
private:
    using TCtrlGuard = NYDBTest::TControllers::TGuard<TCtrl>;
    std::optional<TTestHelper> TestHelper;
    std::optional<TLocalHelper> OlapHelper;
    std::optional<TCtrlGuard> CsController;

    YDB_ACCESSOR(TString, TablePath, DEFAULT_TABLE_PATH);

public:
    TTieringTestHelper(bool enableLocalIndexAsSchemeObject = true, std::function<void(TKikimrSettings&)> patchSettings = {}) {
        CsController.emplace(NYDBTest::TControllers::RegisterCSControllerGuard<TCtrl>());
        (*CsController)->SetSkipSpecialCheckForEvict(true);

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        runnerSettings.SetColumnShardAlterObjectEnabled(true);
        runnerSettings.FeatureFlags.SetEnableColumnshardBool(true);
        runnerSettings.FeatureFlags.SetEnableColumnStore(true);
        runnerSettings.FeatureFlags.SetEnableLocalIndexAsSchemeObject(enableLocalIndexAsSchemeObject);
        if (patchSettings) {
            patchSettings(runnerSettings);
        }

        TestHelper.emplace(runnerSettings);
        // Shorten LongTx delays directly on AppData so MinSnapshotForNewReads advances quickly
        // for tier blob GC to run within the test's WaitCondition window.
        // Total delay = 1+1+1+10 = 13s (same pattern as ut_scan_snapshot_guard_integration.cpp).
        // Must be set after construction because AppConfig.LongTxServiceConfig is not propagated
        // through the test server setup path; AppData is read dynamically by the LongTx service.
        auto& longTxConfig = TestHelper->GetRuntime().GetAppData().LongTxServiceConfig;
        longTxConfig.SetLocalSnapshotPromotionTimeSeconds(1);
        longTxConfig.SetSnapshotsExchangeIntervalSeconds(1);
        longTxConfig.SetSnapshotsRegistryUpdateIntervalSeconds(1);
        OlapHelper.emplace(TestHelper->GetKikimr());
        TestHelper->GetRuntime().SetLogPriority(NKikimrServices::TX_TIERING, NActors::NLog::PRI_DEBUG);
        TestHelper->GetRuntime().SetLogPriority(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, NActors::NLog::PRI_DEBUG);
        TestHelper->GetRuntime().SetLogPriority(NKikimrServices::TX_COLUMNSHARD_BLOBS_TIER, NActors::NLog::PRI_DEBUG);
        Tests::NCommon::TLoggerInit(TestHelper->GetKikimr()).Initialize();
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->SetSecretKey("fakeSecret");
    }

    TTestHelper& GetTestHelper() {
        AFL_VERIFY(TestHelper);
        return *TestHelper;
    }

    TLocalHelper& GetOlapHelper() {
        AFL_VERIFY(OlapHelper);
        return *OlapHelper;
    }

    TCtrlGuard& GetCsController() {
        AFL_VERIFY(CsController);
        return *CsController;
    }

    void WriteSampleData() {
        for (ui64 i = 0; i < 400; ++i) {
            WriteTestData(TestHelper->GetKikimr(), TablePath, 0, 3600000000 + i * 10000, 1000);
            WriteTestData(TestHelper->GetKikimr(), TablePath, 0, 3600000000 + i * 10000, 1000);
        }
    }

    void CheckAllDataInTier(const TString& tierName, const bool onlyActive = true) {
        NYdb::NTable::TTableClient tableClient = TestHelper->GetKikimr().GetTableClient();

        auto selectQuery = TStringBuilder();
        selectQuery << R"(
            SELECT
                TierName, SUM(ColumnRawBytes) AS RawBytes, SUM(Rows) AS Rows
            FROM `)" << TablePath
                    << R"(/.sys/primary_index_portion_stats`)";
        if (onlyActive) {
            selectQuery << " WHERE Activity == 1";
        }
        selectQuery << " GROUP BY TierName";

        auto rows = ExecuteScanQuery(tableClient, selectQuery);
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("TierName")), tierName);
    }
};

Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
    NKikimr::InitAwsAPI();
}

Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
    NKikimr::ShutdownAwsAPI();
}

Y_UNIT_TEST_SUITE(KqpOlapTiering) {
    Y_UNIT_TEST(TieringNeedActualization, ETieringTableKind, ETieringReboot) {
        const bool inStore = Arg<0>() == ETieringTableKind::InStore;
        const bool reboot = Arg<1>() == ETieringReboot::Reboot;
        using namespace NWrappers::NExternalStorage;
        auto* storage = Singleton<TFakeExternalStorage>();
        storage->Clear();
        TTieringTestHelper tieringHelper{true, [](TKikimrSettings& settings) {
            settings.FeatureFlags.SetEnableTieringObjectKeyTree(true);
        }};
        auto& testHelper = tieringHelper.GetTestHelper();
        auto& controller = tieringHelper.GetCsController();
        controller->SetOverrideMaxReadStaleness(TDuration::Seconds(1));
        controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        const TString tablePath = inStore ? DEFAULT_TABLE_PATH : TString("/Root/olapTable");
        const TString objectPath = inStore ? TString("/Root/olapStore") : tablePath;
        const TString objectType = inStore ? "TABLESTORE" : "TABLE";
        tieringHelper.SetTablePath(tablePath);
        if (inStore) {
            tieringHelper.GetOlapHelper().CreateTestOlapTable("olapTable", "olapStore", 1, 1);
        } else {
            tieringHelper.GetOlapHelper().CreateTestOlapStandaloneTable("olapTable", 1);
        }

        const auto alterOptions = [&](const TString& options) {
            return testHelper.GetSession().ExecuteSchemeQuery(TStringBuilder()
                << "ALTER OBJECT `" << objectPath << "` (TYPE " << objectType << ") SET (ACTION=UPSERT_OPTIONS, " << options << ");")
                .GetValueSync();
        };

        const auto setActualization = [&](const bool enabled) {
            const auto result = alterOptions(TStringBuilder() << "TIERING_NEED_ACTUALIZATION=`" << (enabled ? "true" : "false") << "`");
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        const auto checkOption = [&](const bool expected) {
            auto desc = testHelper.GetKikimr().GetTestClient().Ls(objectPath);
            UNIT_ASSERT(desc);
            const auto& path = desc->Record.GetPathDescription();
            const auto& schema = inStore ? path.GetColumnStoreDescription().GetSchemaPresets(0).GetSchema()
                                        : path.GetColumnTableDescription().GetSchema();
            UNIT_ASSERT_VALUES_EQUAL(schema.GetOptions().GetTieringNeedActualization(), expected);
        };

        const auto alterPrefix = [&](const TString& prefix) {
            const auto result = testHelper.GetSession().ExecuteSchemeQuery(TStringBuilder()
                << "ALTER TABLE `" << tablePath << "` SET TTL Interval(\"P1D\") TO EXTERNAL DATA SOURCE `"
                << DEFAULT_TIER_PATH << "`.`" << prefix << "` ON " << DEFAULT_COLUMN_NAME << ";").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        const auto checkRows = [&]() {
            auto client = testHelper.GetKikimr().GetTableClient();
            const auto rows = ExecuteScanQuery(client, TStringBuilder() << "SELECT COUNT(*) AS cnt FROM `" << tablePath << "`;");
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("cnt")), 2000);
        };

        const auto waitMigrated = [&](const TString& prefix) {
            controller->WaitCondition(TDuration::Seconds(60), [&]() {
                const auto keys = storage->GetBucket("olap-tier1").GetObjectKeys();
                if (keys.empty()) {
                    return false;
                }

                for (const auto& key : keys) {
                    if (!key.StartsWith(prefix + "/")) {
                        return false;
                    }
                }

                return true;
            });

            checkRows();
        };

        checkOption(false);
        const auto invalid = alterOptions("TIERING_NEED_ACTUALIZATION=`notabool`");
        UNIT_ASSERT(!invalid.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "TIERING_NEED_ACTUALIZATION");
        setActualization(false);
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        WriteTestData(testHelper.GetKikimr(), tablePath, 0, 3600000000, 2000);
        testHelper.SetTiering(tablePath, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        controller->WaitActualization(TDuration::Seconds(5), true);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);
        checkRows();

        const auto oldKeys = storage->GetBucket("olap-tier1").GetObjectKeys();
        UNIT_ASSERT(!oldKeys.empty());
        for (const auto& key : oldKeys) {
            UNIT_ASSERT_C(!key.Contains('/'), key);
        }

        const auto writesBefore = storage->GetWritesCount();
        alterPrefix("archive/data");
        controller->WaitActualization(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(storage->GetWritesCount(), writesBefore);
        UNIT_ASSERT(storage->GetBucket("olap-tier1").GetObjectKeys() == oldKeys);
        checkRows();

        if (reboot) {
            controller->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        }

        setActualization(true);
        const auto unrelated = alterOptions("SCAN_READER_POLICY_NAME=`SIMPLE`");
        UNIT_ASSERT_C(unrelated.IsSuccess(), unrelated.GetIssues().ToString());
        checkOption(true);
        if (reboot) {
            testHelper.RebootTablets(tablePath);
            controller->EnableBackground(NYDBTest::ICSController::EBackground::TTL);
        }

        waitMigrated("archive/data");

        const auto writesBeforeAlter = storage->GetWritesCount();
        alterPrefix("archive/migrated");
        waitMigrated("archive/migrated");
        UNIT_ASSERT(storage->GetWritesCount() > writesBeforeAlter);

        setActualization(false);
        checkOption(false);
        const auto writesAfter = storage->GetWritesCount();
        alterPrefix("another/path");
        controller->WaitActualization(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(storage->GetWritesCount(), writesAfter);
        checkRows();
    }

    Y_UNIT_TEST(EvictionResetTiering) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        csController->WaitCompactions(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");
    }

    Y_UNIT_TEST(EvictionIncreaseDuration) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        {
            const TString query =
                R"(ALTER TABLE `/Root/olapStore/olapTable` SET TTL Interval("P30000D") TO EXTERNAL DATA SOURCE `/Root/tier1` ON timestamp)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        csController->WaitCompactions(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");
    }

    Y_UNIT_TEST(LoadTtlSettings) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        tieringHelper.SetTablePath("/Root/olapTable");
        tieringHelper.GetTestHelper().GetKikimr().GetTestServer().GetRuntime()->GetAppData().ColumnShardConfig.SetBulkUpsertRequireAllColumns(false);
        olapHelper.CreateTestOlapStandaloneTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        testHelper.SetTiering("/Root/olapTable", DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);

        {
            const TString query = R"(ALTER TABLE `/Root/olapTable` ADD COLUMN f Int32)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }

        for (ui64 i = 0; i < 100; ++i) {
            WriteTestData(testHelper.GetKikimr(), "/Root/olapTable", 0, 3600000000 + i * 10000, 1000);
            WriteTestData(testHelper.GetKikimr(), "/Root/olapTable", 0, 3600000000 + i * 10000, 1000);
        }

        testHelper.RebootTablets("/Root/olapTable");
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));

        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
        auto selectQuery = TStringBuilder();
        selectQuery << R"(
            SELECT
                TierName, SUM(ColumnRawBytes) AS RawBytes, SUM(Rows) AS Rows
            FROM `/Root/olapTable/.sys/primary_index_portion_stats`
            WHERE Activity == 1
            GROUP BY TierName)";

        auto rows = ExecuteScanQuery(tableClient, selectQuery);
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("TierName")), DEFAULT_TIER_PATH);
    }

    Y_UNIT_TEST(EvictionWithStrippedEdsPath) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);
    }

    Y_UNIT_TEST(TieringValidation) {
        TTieringTestHelper tieringHelper;
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);

        {
            const TString query =
                R"(ALTER TABLE `/Root/olapStore/olapTable` SET TTL Interval("P10D") TO EXTERNAL DATA SOURCE `/Root/tier1` ON unknown_column;)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
        }

        {
            const TString query =
                R"(ALTER TABLE `/Root/olapStore/olapTable` SET TTL Interval("P10D") TO EXTERNAL DATA SOURCE `/Root/tier1` ON uid;)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
        }

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
    }

    Y_UNIT_TEST(DeletedTier) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        testHelper.GetKikimr().GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_TRACE);
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));

        csController->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        testHelper.RebootTablets(DEFAULT_TABLE_PATH);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        TString selectQuery = R"(SELECT MAX(level) AS level FROM `/Root/olapStore/olapTable`)";
        ui64 scanResult;
        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            scanResult = GetInt32(rows[0].at("level"));
        }

        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(DROP EXTERNAL DATA SOURCE `/Root/tier1`)").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        testHelper.RebootTablets(DEFAULT_TABLE_PATH);

        {
            auto it = tableClient.StreamExecuteScanQuery(selectQuery, NYdb::NTable::TStreamExecScanQuerySettings()).GetValueSync();
            auto streamPart = it.ReadNext().GetValueSync();
            UNIT_ASSERT(!streamPart.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(streamPart.GetIssues().ToString(), "/Root/tier1");
        }

        testHelper.CreateTier(DEFAULT_TIER_NAME);
        testHelper.RebootTablets(DEFAULT_TABLE_PATH);

        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetInt32(rows[0].at("level")), scanResult);
        }
    }

    Y_UNIT_TEST(DeletedTierLookup) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        testHelper.GetKikimr().GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_TRACE);
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));

        csController->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        testHelper.RebootTablets(DEFAULT_TABLE_PATH);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        TString selectQuery = R"(SELECT MAX(level) AS level FROM `/Root/olapStore/olapTable`)";
        ui64 scanResult;
        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            scanResult = GetInt32(rows[0].at("level"));
        }

        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(DROP EXTERNAL DATA SOURCE `/Root/tier1`)").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        testHelper.RebootTablets(DEFAULT_TABLE_PATH);

        {
            auto it = tableClient.StreamExecuteScanQuery(selectQuery, NYdb::NTable::TStreamExecScanQuerySettings()).GetValueSync();
            auto streamPart = it.ReadNext().GetValueSync();
            UNIT_ASSERT(!streamPart.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(streamPart.GetIssues().ToString(), "/Root/tier1");
        }

        testHelper.CreateTier(DEFAULT_TIER_NAME);

        Cerr << "Wait for 40 seconds for tiers to be fetched" << Endl;
        Sleep(TDuration::Seconds(40));
        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetInt32(rows[0].at("level")), scanResult);
        }
    }

    Y_UNIT_TEST(ReadAfterRestartWithTransientSchemaSecretsFailure) {
        auto secretsServiceFactory = std::make_shared<TFlakySchemaSecretsServiceFactory>();
        TTieringTestHelper tieringHelper(true, [&](TKikimrSettings& settings) {
            settings.SetDescribeSchemaSecretsServiceFactory(secretsServiceFactory);
        });
        auto& secretsService = *secretsServiceFactory->GetState();
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable();
        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(
                CREATE SECRET `/Root/tier1-access-key` WITH (value = "secretAccessKey");
                CREATE SECRET `/Root/tier1-secret-key` WITH (value = "fakeSecret");
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(
                CREATE EXTERNAL DATA SOURCE `)" + DEFAULT_TIER_PATH + R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="http://fake.fake/olap-)" + DEFAULT_TIER_NAME + R"(",
                    AUTH_METHOD="AWS",
                    AWS_ACCESS_KEY_ID_SECRET_PATH="/Root/tier1-access-key",
                    AWS_SECRET_ACCESS_KEY_SECRET_PATH="/Root/tier1-secret-key",
                    AWS_REGION="ru-central1"
                );
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        tieringHelper.WriteSampleData();
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        csController->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        const TString selectQuery = R"(SELECT MAX(level) AS level FROM `/Root/olapStore/olapTable`)";
        i32 expectedLevel;
        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            expectedLevel = GetInt32(rows[0].at("level"));
        }

        std::vector<ui64> tableShards;
        {
            auto* runtime = testHelper.GetKikimr().GetTestServer().GetRuntime();
            const auto describeResult = DescribeTable(&testHelper.GetKikimr().GetTestServer(), runtime->AllocateEdgeActor(), DEFAULT_TABLE_PATH);
            for (const auto shard : describeResult.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards()) {
                tableShards.push_back(shard);
            }
        }
        UNIT_ASSERT(!tableShards.empty());
        const auto allTableShardsActive = [&]() {
            for (const auto shard : tableShards) {
                if (!csController->IsActiveTablet(shard)) {
                    return false;
                }
            }
            return true;
        };
        UNIT_ASSERT(allTableShardsActive());

        // Fail every secret resolution while the shards are restarting
        secretsService.Fail = true;
        testHelper.RebootTablets(DEFAULT_TABLE_PATH);
        const TInstant rebootDeadline = TInstant::Now() + TDuration::Seconds(30);
        while (TInstant::Now() < rebootDeadline && (secretsService.FailedRequests.load() < tableShards.size() || !allTableShardsActive())) {
            Sleep(TDuration::MilliSeconds(200));
        }
        UNIT_ASSERT_GE(secretsService.FailedRequests.load(), tableShards.size());
        UNIT_ASSERT(allTableShardsActive());

        // Secrets are resolvable again: the shard must restore access to the tier on its own
        secretsService.Fail = false;

        bool restored = false;
        TString lastError;
        const TInstant deadline = TInstant::Now() + TDuration::Seconds(60);
        while (TInstant::Now() < deadline) {
            auto it = tableClient.StreamExecuteScanQuery(selectQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto part = it.ReadNext().GetValueSync();
            if (part.IsSuccess()) {
                UNIT_ASSERT(part.HasResultSet());
                auto resultSet = part.ExtractResultSet();
                NYdb::TResultSetParser parser(resultSet);
                UNIT_ASSERT(parser.TryNextRow());
                UNIT_ASSERT_VALUES_EQUAL(GetInt32(parser.GetValue("level")), expectedLevel);
                restored = true;
                break;
            }
            lastError = part.GetIssues().ToString();
            Cerr << "read from tier failed: " << lastError << Endl;
            Sleep(TDuration::Seconds(3));
        }
        UNIT_ASSERT_C(restored, "tier access was not restored after a transient secret resolution failure: " << lastError);
    }

    Y_UNIT_TEST(InFlightReadRetriesAfterTransientSchemaSecretsFailure) {
        auto secretsServiceFactory = std::make_shared<TFlakySchemaSecretsServiceFactory>();
        TTieringTestHelper tieringHelper(true, [&](TKikimrSettings& settings) {
            settings.SetDescribeSchemaSecretsServiceFactory(secretsServiceFactory);
            // Keep the same TReadingAction alive long enough for secrets to recover and the holder to pick up the new operator.
            auto* policy = settings.AppConfig.MutableColumnShardConfig()->MutableReadRetryPolicy();
            policy->SetInitialRetryDelayMs(50);
            policy->SetMaxRetryDelayMs(500);
            policy->SetMaxRetries(200);
        });
        auto& secretsService = *secretsServiceFactory->GetState();
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable();
        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(
                CREATE SECRET `/Root/tier1-access-key` WITH (value = "secretAccessKey");
                CREATE SECRET `/Root/tier1-secret-key` WITH (value = "fakeSecret");
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(
                CREATE EXTERNAL DATA SOURCE `)" + DEFAULT_TIER_PATH + R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="http://fake.fake/olap-)" + DEFAULT_TIER_NAME + R"(",
                    AUTH_METHOD="AWS",
                    AWS_ACCESS_KEY_ID_SECRET_PATH="/Root/tier1-access-key",
                    AWS_SECRET_ACCESS_KEY_SECRET_PATH="/Root/tier1-secret-key",
                    AWS_REGION="ru-central1"
                );
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        tieringHelper.WriteSampleData();
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        csController->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        const TString selectQuery = R"(SELECT MAX(level) AS level FROM `/Root/olapStore/olapTable`)";
        i32 expectedLevel;
        {
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            expectedLevel = GetInt32(rows[0].at("level"));
        }

        std::vector<ui64> tableShards;
        {
            auto* runtime = testHelper.GetKikimr().GetTestServer().GetRuntime();
            const auto describeResult = DescribeTable(&testHelper.GetKikimr().GetTestServer(), runtime->AllocateEdgeActor(), DEFAULT_TABLE_PATH);
            for (const auto shard : describeResult.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards()) {
                tableShards.push_back(shard);
            }
        }
        UNIT_ASSERT(!tableShards.empty());
        const auto allTableShardsActive = [&]() {
            for (const auto shard : tableShards) {
                if (!csController->IsActiveTablet(shard)) {
                    return false;
                }
            }
            return true;
        };
        UNIT_ASSERT(allTableShardsActive());

        secretsService.Fail = true;
        testHelper.RebootTablets(DEFAULT_TABLE_PATH);
        const TInstant rebootDeadline = TInstant::Now() + TDuration::Seconds(30);
        while (TInstant::Now() < rebootDeadline && (secretsService.FailedRequests.load() < tableShards.size() || !allTableShardsActive())) {
            Sleep(TDuration::MilliSeconds(200));
        }
        UNIT_ASSERT_GE(secretsService.FailedRequests.load(), tableShards.size());
        UNIT_ASSERT(allTableShardsActive());

        auto it = tableClient.StreamExecuteScanQuery(selectQuery).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto partFuture = it.ReadNext();

        // The scan must start while the operator is still unavailable and keep retrying on the same TReadingAction.
        const TInstant startedReadDeadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < startedReadDeadline && !partFuture.HasValue()) {
            Sleep(TDuration::MilliSeconds(50));
        }
        UNIT_ASSERT_C(!partFuture.HasValue(), "in-flight scan finished before the tier recovered");

        secretsService.Fail = false;

        const TInstant deadline = TInstant::Now() + TDuration::Seconds(60);
        while (!partFuture.HasValue() && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(200));
        }
        UNIT_ASSERT_C(partFuture.HasValue(), "in-flight scan did not finish after secrets were restored");
        auto part = partFuture.GetValueSync();
        UNIT_ASSERT_C(part.IsSuccess(), part.GetIssues().ToString());
        UNIT_ASSERT(part.HasResultSet());
        auto resultSet = part.ExtractResultSet();
        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(GetInt32(parser.GetValue("level")), expectedLevel);
    }

    Y_UNIT_TEST(TtlBorders) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable("olapTable", "olapStore", 1, 1);

        {
            const TDuration tsInterval = TDuration::Days(3650);
            const ui64 rows = 10000;
            WriteTestData(testHelper.GetKikimr(), DEFAULT_TABLE_PATH, 0, (TInstant::Now() - tsInterval).MicroSeconds(), rows, false,
                tsInterval.MicroSeconds() / rows);
        }

        //         {
        //             auto selectQuery = TString(R"(
        //                 SELECT MAX(timestamp) AS timestamp FROM `/Root/olapStore/olapTable`
        //             )");
        //
        //             auto rows = ExecuteScanQuery(tableClient, selectQuery);
        //             UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        //             UNIT_ASSERT_GT(GetTimestamp(rows[0].at(DEFAULT_COLUMN_NAME)), TInstant::Now() - TDuration::Days(100));
        //         }

        {
            auto selectQuery = TString(R"(
                SELECT COUNT(*) AS count FROM `/Root/olapStore/olapTable/.sys/primary_index_portion_stats`
            )");

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 1);
        }

        {
            const TString query = R"(ALTER TABLE `/Root/olapStore/olapTable` SET TTL Interval("P300D") ON timestamp)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));

        {
            auto selectQuery = TString(R"(
                SELECT COUNT(*) AS count FROM `/Root/olapStore/olapTable`
            )");

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_GT(GetUint64(rows[0].at("count")), 0);
        }
    }

    Y_UNIT_TEST(LocksInterference) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        const auto& kikimr = testHelper.GetKikimr();
        NYdb::NTable::TTableClient tableClient = kikimr.GetTableClient();

        olapHelper.CreateTestOlapTable();
        const auto describeResult = kikimr.GetTestClient().Describe(kikimr.GetTestServer().GetRuntime(), "Root/olapStore/olapTable");
        const auto tablePathId = NColumnShard::TSchemeShardLocalPathId::FromRawValue(describeResult.GetPathId());

        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        THashSet<NColumnShard::TInternalPathId> pathsToLock;
        for (const auto& [_, pathIdTranslator] : csController->GetActiveTablets()) {
            if (auto internalPathId = pathIdTranslator->ResolveInternalPathId(tablePathId, false)) {
                pathsToLock.insert(*internalPathId);
            }
        };

        csController->RegisterLock("table",
            std::make_shared<NOlap::NDataLocks::TListTablesLock>("table", std::move(pathsToLock), NOlap::NDataLocks::ELockCategory::Compaction));
        {
            const TString query = R"(ALTER TABLE `/Root/olapStore/olapTable` SET TTL Interval("PT1S") ON timestamp)";
            auto result = testHelper.GetSession().ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");

        csController->UnregisterLock("table");
        csController->EnableBackground(NYDBTest::ICSController::EBackground::TTL);
        csController->WaitActualization(TDuration::Seconds(5));
        csController->WaitTtl(TDuration::Seconds(5));
        {
            auto selectQuery = TString(R"(
                SELECT *
                FROM `/Root/olapStore/olapTable/.sys/primary_index_portion_stats`
                WHERE Activity == 1
            )");

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 0);
        }
    }

    Y_UNIT_TEST(TieringGC) {
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->Clear();
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        csController->SetOverrideMaxReadStaleness(TDuration::Seconds(1));
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH, false);
        UNIT_ASSERT_GT(Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("olap-tier1").GetSize(), 0);

        csController->DisableBackground(NYDBTest::ICSController::EBackground::GC);
        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        csController->WaitActualization(TDuration::Seconds(5));

        tieringHelper.CheckAllDataInTier("__DEFAULT", false);
        UNIT_ASSERT_GT(Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("olap-tier1").GetSize(), 0);

        csController->EnableBackground(NYDBTest::ICSController::EBackground::GC);
        csController->SetExternalStorageUnavailable(true);
        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        csController->WaitCleaning(TDuration::Seconds(5));
        UNIT_ASSERT_GT(Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("olap-tier1").GetSize(), 0);

        csController->SetExternalStorageUnavailable(false);
        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        csController->WaitCondition(TDuration::Seconds(60), []() {
            return Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("olap-tier1").GetSize() == 0;
        });
    }

    Y_UNIT_TEST(NoBackoffUnavailableS3) {
        TTieringTestHelper<TAbortedWriteCounterController> tieringHelper;
        auto& putController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        putController->WaitCompactions(TDuration::Seconds(5));

        putController->SetExternalStorageUnavailable(true);
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);

        putController->WaitActualization(TDuration::Seconds(5));
        Sleep(TDuration::Seconds(5));

        UNIT_ASSERT_C(putController->GetAbortedWrites() < 10,
                      "Expected reduced load, but was "
                      << putController->GetAbortedWrites() << " PutObject requests recorded");
    }

    Y_UNIT_TEST(ReconfigureTier) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        testHelper.ResetTiering(DEFAULT_TABLE_PATH);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier("__DEFAULT");

        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(DROP EXTERNAL DATA SOURCE `/Root/tier1`)").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(R"(
                UPSERT OBJECT `accessKey` (TYPE SECRET) WITH (value = `secretAccessKey`);
                UPSERT OBJECT `secretKey` (TYPE SECRET) WITH (value = `fakeSecret`);
                CREATE EXTERNAL DATA SOURCE `)" + DEFAULT_TIER_PATH + R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="http://fake.fake/olap-another-bucket",
                    AUTH_METHOD="AWS",
                    AWS_ACCESS_KEY_ID_SECRET_NAME="accessKey",
                    AWS_SECRET_ACCESS_KEY_SECRET_NAME="secretKey",
                    AWS_REGION="ru-central1"
            );
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);
        UNIT_ASSERT_GT(Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("olap-another-bucket").GetSize(), 0);
    }

    Y_UNIT_TEST(TieringForIndexes, ELocalIndexAsSchemeObject) {
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        TTieringTestHelper tieringHelper{localIndexAsSchemeObject};
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);

        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
        
        {
            auto alterQuery =
                R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_uid, TYPE=MAX,
                    FEATURES=`{"inherit_portion_storage" : true, "column_name" : "level"}`);
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        {
            auto selectQuery = TStringBuilder() << R"(
                SELECT *
                FROM `/Root/olapStore/olapTable/.sys/primary_index_stats`
                WHERE Activity == 1 AND EntityName == "index_ngramm_uid"
            )";

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            for (auto& row: rows) {
                UNIT_ASSERT_VALUES_EQUAL(*NYdb::TValueParser(row.find("TierName")->second).GetOptionalUtf8(), DEFAULT_TIER_PATH);
            }
        }

        ExecuteScanQuery(tableClient, "SELECT *  FROM `/Root/olapStore/olapTable`");
    }

    // Issue #26733: a ngramm bloom index whose rebuilt filter exceeds the storage MaxBlobSize used to abort
    // the tablet with "blob size for secondary data ... bigger than limit" during tiering actualization.
    Y_UNIT_TEST(OversizedNGrammIndexOnTiering) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);

        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        {
            auto alterQuery =
                R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_uid, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "uid", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 512, "records_count" : 1024}`);
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        tieringHelper.WriteSampleData();
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        ExecuteScanQuery(tableClient, "SELECT * FROM `/Root/olapStore/olapTable`");
    }

    // 257 x 1 MiB inplace indexes on a single-shard table: schema creation and writes succeed, the
    // aggregate is guarded by nothing.
    Y_UNIT_TEST(LocalIndexesAboveCommitRedoLimitOneShard) {
        constexpr ui32 IndexesCount = 257;
        constexpr ui32 FilterSize = 1_MB;
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        testHelper.GetRuntime().GetAppData().FeatureFlags.SetEnableOlapRejectProbability(false);
        olapHelper.CreateTestOlapTable("olapTable", "olapStore", 1, 1);

        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < IndexesCount; ++i) {
            auto alterQuery = TStringBuilder()
                << "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_local_" << i
                << ", TYPE=BLOOM_NGRAMM_FILTER, FEATURES=`{\"column_name\" : \"uid\", \"ngramm_size\" : 3, \"hashes_count\" : 2, "
                << "\"filter_size_bytes\" : " << FilterSize << ", \"records_count\" : 1000000, "
                << "\"storage_id\" : \"__LOCAL_METADATA\", \"inherit_portion_storage\" : false}`);";
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        WriteTestData(testHelper.GetKikimr(), DEFAULT_TABLE_PATH, 0, 3600000000, 1000);
        auto rows = ExecuteScanQuery(tableClient, "SELECT COUNT(*) AS Cnt FROM `/Root/olapStore/olapTable`");
        UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("Cnt")), 1000);

        // TODO(#26733): enable after the aggregate inplace-index budget check in AppendIndexes. The load below
        // wedges the shard: the first CS::GENERAL compaction persists 257 MiB of index rows in one TTxWriteIndex
        // ("fatal commit failure: Redo commit of 269515307 bytes is more than the allowed limit",
        // MaxCommitRedoMB = 256 MiB), the tablet dies, replays into the same compaction and restarts forever.
        // for (ui64 i = 1; i < 10; ++i) {
        //     WriteTestData(testHelper.GetKikimr(), DEFAULT_TABLE_PATH, 0, 3600000000 + i * 10000, 1000);
        // }
        // csController->WaitCompactions(TDuration::Seconds(5));
        // csController->WaitActualization(TDuration::Seconds(5));
        // testHelper.CreateTier(DEFAULT_TIER_NAME);
        // testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        // csController->WaitCompactions(TDuration::Seconds(5));
        // csController->WaitActualization(TDuration::Seconds(5));
        // tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);
    }

    Y_UNIT_TEST_DUO(MinMaxIndexInheritsTiering, InheritPortionStorage) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& olapHelper = tieringHelper.GetOlapHelper();
        auto& testHelper = tieringHelper.GetTestHelper();

        olapHelper.CreateTestOlapTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);

        NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();

        {
            auto alterQuery = InheritPortionStorage ? 
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_level, TYPE=MIN_MAX,
                    FEATURES=`{"storage_id": "__DEFAULT", "inherit_portion_storage": true, "column_name": "level"}`);
                )" : 
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_level, TYPE=MIN_MAX,
                    FEATURES=`{"storage_id": "__DEFAULT", "inherit_portion_storage": false, "column_name": "level"}`);
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        tieringHelper.WriteSampleData();

        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);
        csController->WaitCompactions(TDuration::Seconds(10));
        csController->WaitActualization(TDuration::Seconds(10));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        // After tiering: index chunks must follow the portion to the external tier if inherit_portion_storage is set to true, and stay in BS otherwise
        {
            auto selectQuery = TStringBuilder() << R"(
                SELECT *
                FROM `)" << DEFAULT_TABLE_PATH << R"(/.sys/primary_index_stats`
                WHERE Activity == 1 AND EntityName == "index_minmax_level"
            )";
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_GT(rows.size(), 0);
            for (auto& row : rows) {
                if (InheritPortionStorage) {
                    UNIT_ASSERT_VALUES_EQUAL(GetUtf8(row.at("TierName")), DEFAULT_TIER_PATH);
                    UNIT_ASSERT_VALUES_EQUAL(GetUtf8(row.at("Kind")), "EVICTED");
                    UNIT_ASSERT_VALUES_UNEQUAL(GetUtf8(row.at("ChunkDetails")), "");
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(GetUtf8(row.at("TierName")), "__DEFAULT");
                    UNIT_ASSERT_VALUES_EQUAL(GetUtf8(row.at("Kind")), "EVICTED");
                    UNIT_ASSERT_VALUES_UNEQUAL(GetUtf8(row.at("ChunkDetails")), "");
                }
            }
        }
    }
    
    // Portions written before `ts` existed are compacted after `ts` and a min_max index on it were added:
    // the index is built without the column data. TTL on `ts` then reads that index for every portion.
    Y_UNIT_TEST(TtlOnMinMaxIndexColumnAddedAfterData) {
        TTieringTestHelper tieringHelper{true, [](TKikimrSettings& settings) {
            settings.FeatureFlags.SetEnableForcedColumnCompactions(true);
        }};
        auto& helper = tieringHelper.GetTestHelper();
        auto& controller = tieringHelper.GetCsController();
        auto tableClient = helper.GetKikimr().GetTableClient();
        const TString path = "/Root/ttl_added_column";

        const auto create = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "CREATE TABLE `" << path << "` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY(id)) "
            << "PARTITION BY HASH(id) WITH (STORE=COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=1);").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), NYdb::EStatus::SUCCESS, create.GetIssues().ToString());

        // The two portions must survive until `ts` and its index exist: compaction merging them earlier would leave
        // nothing for the later compaction to index.
        controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        for (ui32 i = 1; i <= 2; ++i) {
            helper.ExecuteQuery(TStringBuilder() << "UPSERT INTO `" << path << "` (id, value) VALUES (" << i << "ul, \"v" << i << "\");");
        }

        for (const TString& alterQuery : { TStringBuilder() << "ALTER TABLE `" << path << "` ADD COLUMN ts Timestamp;",
                 TStringBuilder() << "ALTER TABLE `" << path << "` ADD INDEX ttl_minmax LOCAL USING min_max ON(ts);" }) {
            const auto alter = helper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alter.GetStatus(), NYdb::EStatus::SUCCESS, alter.GetIssues().ToString());
        }

        controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        const auto compact = helper.GetSession().ExecuteSchemeQuery(
            TStringBuilder() << "ALTER TABLE `" << path << "` COMPACT;").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(compact.GetStatus(), NYdb::EStatus::SUCCESS, compact.GetIssues().ToString());

        const TString indexChunksQuery = TStringBuilder()
            << "SELECT Rows, BlobRangeSize FROM `" << path << "/.sys/primary_index_stats` "
            << "WHERE Activity == 1 AND EntityName == \"ttl_minmax\";";
        {
            // The compacted portion carries a min_max chunk for `ts` although no portion had `ts` data: both an empty
            // min_max ("0") and the absent-column placeholder are 1 byte long, so the size alone cannot tell them apart.
            const auto indexChunks = ExecuteScanQuery(tableClient, indexChunksQuery);
            UNIT_ASSERT_VALUES_EQUAL(indexChunks.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(indexChunks[0].at("Rows")), 2);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(indexChunks[0].at("BlobRangeSize")), 1);
        }

        // TTL on `ts` makes the tiering actualizer parse the min_max chunk of every portion. The actualizer reports
        // the index it picked (OnStatisticsUsage) right before parsing it, so the counter proves the chunk was read.
        const i64 statisticsUsage = controller->GetStatisticsUsageCount().Val();
        const auto ttl = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `" << path << "` SET TTL Interval(\"PT1S\") ON ts;").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ttl.GetStatus(), NYdb::EStatus::SUCCESS, ttl.GetIssues().ToString());
        controller->WaitCondition(TDuration::Seconds(30), [&]() {
            return controller->GetStatisticsUsageCount().Val() > statisticsUsage;
        });
        controller->WaitTtl(TDuration::Seconds(5));

        // `ts` is null in every row: nothing expires.
        const auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "` ORDER BY id;");
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        // ChunkDetails parses the same chunk as the actualizer.
        const auto details = ExecuteScanQuery(tableClient, TStringBuilder()
            << "SELECT ChunkDetails FROM `" << path << "/.sys/primary_index_stats` "
            << "WHERE Activity == 1 AND EntityName == \"ttl_minmax\";");
        UNIT_ASSERT_VALUES_EQUAL(details.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUtf8(details[0].at("ChunkDetails")), R"({"min":"null","max":"null"})");
    }

    Y_UNIT_TEST_DUO(ExtendedTtlTypes, UseIndex) {
        TTieringTestHelper tieringHelper{true, [](TKikimrSettings& settings) {
            settings.FeatureFlags.SetEnableColumnShardExtendedTtlTypes(true);
        }};
        auto& helper = tieringHelper.GetTestHelper();
        auto& controller = tieringHelper.GetCsController();
        auto tableClient = helper.GetKikimr().GetTableClient();
        for (const TString type : {"DyNumber", "Date32", "Datetime64", "Timestamp64"}) {
            for (const bool expired : {true, false}) {
                const TString path = "/Root/ttl_" + type + (expired ? "_expired" : "_future");
                const auto create = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
                    << "CREATE TABLE `" << path << "` (id Uint64 NOT NULL, ts " << type << " NOT NULL, PRIMARY KEY("
                    << (UseIndex ? "id" : "ts, id") << ")) "
                    << "PARTITION BY HASH(id) WITH (STORE=COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=1);"
                    << (UseIndex ? TStringBuilder() << "ALTER TABLE `" << path << "` ADD INDEX ttl_max LOCAL USING min_max ON(ts);" : TString()))
                    .GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), NYdb::EStatus::SUCCESS, create.GetIssues().ToString());
                const TString value = expired ? (type == "DyNumber" ? TString("DyNumber(\"-1\")") : TStringBuilder() << "Unwrap(CAST(-1 AS " << type << "))")
                    : type == "DyNumber" ? TString("DyNumber(\"1e125\")")
                    : TStringBuilder() << type << "(\"2100-01-01" << (type == "Date32" ? "" : "T00:00:00Z") << "\")";
                const auto planner = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
                    << "ALTER OBJECT `" << path << "` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, "
                    << R"sql(`COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`{"levels":[
                        {"class_name":"Zero","portions_live_duration":"1s","expected_blobs_size":1572864,"portions_count_available":2},
                        {"class_name":"Zero"}]}`);)sql"
                    ).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(planner.GetStatus(), NYdb::EStatus::SUCCESS, planner.GetIssues().ToString());
                const auto compactionsBefore = controller->GetCompactionFinishedCounter().Val();
                for (ui32 i = 0; i < 2; ++i) {
                    helper.ExecuteQuery(TStringBuilder() << "UPSERT INTO `" << path << "` (id, ts) VALUES (1ul, " << value << ");");
                }
                controller->WaitCondition(TDuration::Seconds(60), [&]() {
                    return controller->GetCompactionFinishedCounter().Val() > compactionsBefore;
                });
                const auto before = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "`;");
                UNIT_ASSERT_VALUES_EQUAL(before.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(GetUint64(before[0].at("id")), 1);
                const auto alter = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
                    << "ALTER TABLE `" << path << "` SET TTL Interval(\"PT1S\") ON ts"
                    << (type == "DyNumber" ? " AS SECONDS" : "") << ";").GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alter.GetStatus(), NYdb::EStatus::SUCCESS, alter.GetIssues().ToString());
                controller->WaitTtl(TDuration::Seconds(5));
                controller->WaitCondition(TDuration::Seconds(60), [&]() {
                    const auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "`;");
                    if (expired) {
                        return rows.empty();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("id")), 1);
                    return true;
                });
            }
        }
    }

<<<<<<< HEAD
=======
    Y_UNIT_TEST_DUO(TtlPreservesNullsInMixedPortion, UseIndex) {
        TTieringTestHelper tieringHelper{true, [](TKikimrSettings& settings) {
            settings.AppConfig.MutableColumnShardConfig()->SetAllowNullableColumnsInPK(true);
        }};
        auto& helper = tieringHelper.GetTestHelper();
        auto& controller = tieringHelper.GetCsController();
        auto tableClient = helper.GetKikimr().GetTableClient();
        const TString path = "/Root/ttl_mixed_nulls";

        const auto create = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "CREATE TABLE `" << path << "` (id Uint64 NOT NULL, deleted_at Timestamp, "
            << "INDEX idx LOCAL USING min_max ON (deleted_at), PRIMARY KEY ("
            << (UseIndex ? "id" : "deleted_at, id") << ")) PARTITION BY HASH(id) "
            << "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), NYdb::EStatus::SUCCESS, create.GetIssues().ToString());

        controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        helper.ExecuteQuery(R"(
            UPSERT INTO `/Root/ttl_mixed_nulls` (id, deleted_at) VALUES (1ul, NULL);
        )");
        helper.ExecuteQuery(R"(
            UPSERT INTO `/Root/ttl_mixed_nulls` (id, deleted_at) VALUES (2ul, Timestamp("2020-01-01T00:00:00Z"));
        )");
        controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        CompactColumnTable(helper.GetKikimr(), path);

        // Both rows must share the indexed portion before TTL is enabled.
        const auto chunks = ExecuteScanQuery(tableClient, TStringBuilder()
            << "SELECT Rows FROM `" << path << "/.sys/primary_index_stats` WHERE Activity == 1 AND EntityName == \"idx\";");
        UNIT_ASSERT_VALUES_EQUAL(chunks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUint64(chunks[0].at("Rows")), 2);

        const auto getMetadataUsage = [&]() {
            return UseIndex ? controller->GetStatisticsUsageCount().Val() : controller->GetMaxValueUsageCount().Val();
        };
        const i64 metadataUsage = getMetadataUsage();
        const auto ttl = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `" << path << "` SET TTL Interval(\"PT24H\") ON deleted_at;").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ttl.GetStatus(), NYdb::EStatus::SUCCESS, ttl.GetIssues().ToString());
        controller->WaitCondition(TDuration::Seconds(30), [&]() {
            return getMetadataUsage() > metadataUsage;
        });
        controller->WaitTtl(TDuration::Seconds(5));

        // TTL removes whole portions: a NULL makes this portion non-expiring.
        const auto checkRows = [&]() {
            const auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "` ORDER BY id;");
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("id")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("id")), 2);
            const auto datedRows = ExecuteScanQuery(tableClient, TStringBuilder()
                << "SELECT id FROM `" << path << "` WHERE deleted_at == Timestamp(\"2020-01-01T00:00:00Z\");");
            UNIT_ASSERT_VALUES_EQUAL(datedRows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(datedRows[0].at("id")), 2);
        };
        checkRows();

        const i64 metadataUsageBeforeReboot = getMetadataUsage();
        helper.RebootTablets(path);
        controller->WaitCondition(TDuration::Seconds(30), [&]() {
            return getMetadataUsage() > metadataUsageBeforeReboot;
        });
        controller->WaitTtl(TDuration::Seconds(5));
        checkRows();

        if (UseIndex) {
            // Replacing the NULL must allow the rebuilt portion to expire.
            controller->DisableBackground(NYDBTest::ICSController::EBackground::TTL);
            helper.ExecuteQuery(R"(
                UPSERT INTO `/Root/ttl_mixed_nulls` (id, deleted_at)
                VALUES (1ul, Timestamp("2020-01-01T00:00:00Z"));
            )");
            CompactColumnTable(helper.GetKikimr(), path);
            const auto updatedChunks = ExecuteScanQuery(tableClient, TStringBuilder()
                << "SELECT Rows FROM `" << path << "/.sys/primary_index_stats` WHERE Activity == 1 AND EntityName == \"idx\";");
            UNIT_ASSERT_VALUES_EQUAL(updatedChunks.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(updatedChunks[0].at("Rows")), 2);
            UNIT_ASSERT(ExecuteScanQuery(tableClient, TStringBuilder()
                << "SELECT id FROM `" << path << "` WHERE deleted_at IS NULL;").empty());
            controller->EnableBackground(NYDBTest::ICSController::EBackground::TTL);
            controller->WaitCondition(TDuration::Seconds(60), [&]() {
                return ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "`;").empty();
            });
        }
    }

    // Portions written before `ts` existed are compacted after `ts` and a min_max index on it were added:
    // the index is built without the column data. TTL on `ts` then reads that index for every portion.
    Y_UNIT_TEST(TtlOnMinMaxIndexColumnAddedAfterData) {
        TTieringTestHelper tieringHelper{true};
        auto& helper = tieringHelper.GetTestHelper();
        auto& controller = tieringHelper.GetCsController();
        auto tableClient = helper.GetKikimr().GetTableClient();
        const TString path = "/Root/ttl_added_column";

        const auto create = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "CREATE TABLE `" << path << "` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY(id)) "
            << "PARTITION BY HASH(id) WITH (STORE=COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=1);").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), NYdb::EStatus::SUCCESS, create.GetIssues().ToString());

        // The two portions must survive until `ts` and its index exist: compaction merging them earlier would leave
        // nothing for the later compaction to index.
        controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        for (ui32 i = 1; i <= 2; ++i) {
            helper.ExecuteQuery(TStringBuilder() << "UPSERT INTO `" << path << "` (id, value) VALUES (" << i << "ul, \"v" << i << "\");");
        }

        for (const TString& alterQuery : { TStringBuilder() << "ALTER TABLE `" << path << "` ADD COLUMN ts Timestamp;",
                 TStringBuilder() << "ALTER TABLE `" << path << "` ADD INDEX ttl_minmax LOCAL USING min_max ON(ts);" }) {
            const auto alter = helper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alter.GetStatus(), NYdb::EStatus::SUCCESS, alter.GetIssues().ToString());
        }

        controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        CompactColumnTable(helper.GetKikimr(), path);

        const TString indexChunksQuery = TStringBuilder()
            << "SELECT Rows, BlobRangeSize FROM `" << path << "/.sys/primary_index_stats` "
            << "WHERE Activity == 1 AND EntityName == \"ttl_minmax\";";
        {
            // The compacted portion carries a min_max chunk for `ts` although no portion had `ts` data: both an empty
            // min_max ("0") and the absent-column placeholder are 1 byte long, so the size alone cannot tell them apart.
            const auto indexChunks = ExecuteScanQuery(tableClient, indexChunksQuery);
            UNIT_ASSERT_VALUES_EQUAL(indexChunks.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(indexChunks[0].at("Rows")), 2);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(indexChunks[0].at("BlobRangeSize")), 1);
        }

        // TTL on `ts` makes the tiering actualizer parse the min_max chunk of every portion. The actualizer reports
        // the index it picked (OnStatisticsUsage) right before parsing it, so the counter proves the chunk was read.
        const i64 statisticsUsage = controller->GetStatisticsUsageCount().Val();
        const auto ttl = helper.GetSession().ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `" << path << "` SET TTL Interval(\"PT1S\") ON ts;").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ttl.GetStatus(), NYdb::EStatus::SUCCESS, ttl.GetIssues().ToString());
        controller->WaitCondition(TDuration::Seconds(30), [&]() {
            return controller->GetStatisticsUsageCount().Val() > statisticsUsage;
        });
        controller->WaitTtl(TDuration::Seconds(5));

        // `ts` is null in every row: nothing expires.
        const auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT id FROM `" << path << "` ORDER BY id;");
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        // ChunkDetails parses the same chunk as the actualizer.
        const auto details = ExecuteScanQuery(tableClient, TStringBuilder()
            << "SELECT ChunkDetails FROM `" << path << "/.sys/primary_index_stats` "
            << "WHERE Activity == 1 AND EntityName == \"ttl_minmax\";");
        UNIT_ASSERT_VALUES_EQUAL(details.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUtf8(details[0].at("ChunkDetails")), R"({"min":"null","max":"null"})");
    }

>>>>>>> 53633ec53b7 (ttl, dictionary, min/max have been fixed or improved (#64189))
    Y_UNIT_TEST(TieringViaIndex, ELocalIndexAsSchemeObject) {
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        TTieringTestHelper tieringHelper{localIndexAsSchemeObject};
        auto& csController = tieringHelper.GetCsController();
        auto& testHelper = tieringHelper.GetTestHelper();

        // "inherit_portion_storage": false(defaults to true in alter object ddl) and 
        // "storage_id": "__LOCAL_METADATA"(defaults to "__LOCAL_METADATA" in alter object ddl) 
        // are mandatory because ttl only works with min_max index stored in local database, 
        // and both of these options move data out of local db            
        auto createStatus = testHelper.GetSession().ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/ColumnWithTTLAndMinMaxIndex` (
            id Int32 NOT NULL,
            ts Timestamp NOT NULL,
            PRIMARY KEY(id)
        ) PARTITION BY HASH (`id`) 
        WITH ( STORE = COLUMN );
        ALTER TABLE `/Root/ColumnWithTTLAndMinMaxIndex` ADD INDEX `min_max_ts` LOCAL USING min_max ON(`ts`);
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createStatus.GetStatus(), NYdb::EStatus::SUCCESS, createStatus.GetIssues().ToString());

        testHelper.CreateTier(DEFAULT_TIER_NAME);
        TString tablePath = "/Root/ColumnWithTTLAndMinMaxIndex";
        testHelper.SetTiering(tablePath, DEFAULT_TIER_PATH, "ts");

        testHelper.ExecuteQuery(R"(
            $prev_year = Unwrap(DateTime::MakeTimestamp(
                DateTime::ShiftYears(DateTime::Split(CurrentUtcTimestamp()), -1)
            ));
            $data1 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/ColumnWithTTLAndMinMaxIndex` (`id`, `ts`)
            SELECT CAST(item AS Int32) AS `id`, $prev_year as `ts` FROM AS_TABLE($data1);
            UPSERT INTO `/Root/ColumnWithTTLAndMinMaxIndex` (`id`, `ts`)
            SELECT CAST(item+1 AS Int32) AS `id`, $prev_year as `ts` FROM AS_TABLE($data1);
            )");
        csController->WaitCompactions(TDuration::Seconds(10));
        csController->WaitActualization(TDuration::Seconds(10));
        tieringHelper.SetTablePath(tablePath);
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);
        {
            NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
            auto selectQuery = TStringBuilder();
            selectQuery << R"(
                SELECT TierName, SUM(ColumnRawBytes) as RawBytes, SUM(Rows) AS Rows
                FROM `)" << tablePath << R"(/.sys/primary_index_portion_stats`
                WHERE Activity == 1
                GROUP BY TierName)";

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("TierName")), DEFAULT_TIER_PATH);
        }
        {
            NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT COUNT(*) AS cnt FROM `" << tablePath << "`");
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("cnt")), 1500001);
        }

    }

    Y_UNIT_TEST(TieringDoesntWorkForMinMaxIndexStoredOutsideOfLocalDB, ELocalIndexAsSchemeObject) {
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        TTieringTestHelper tieringHelper{localIndexAsSchemeObject};
        auto& testHelper = tieringHelper.GetTestHelper();
        {
            auto createStatus = testHelper.GetSession().ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/ColumnWithTTLAndMinMaxIndex` (
                id Int32 NOT NULL,
                ts Timestamp NOT NULL,
                PRIMARY KEY(id)
            ) PARTITION BY HASH (`id`) 
            WITH ( STORE = COLUMN );
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(createStatus.GetStatus(), NYdb::EStatus::SUCCESS, createStatus.GetIssues().ToString());            
        }
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        {
            auto addBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_ts, TYPE=MIN_MAX,
                        FEATURES=`{"storage_id": "__DEFAULT", "inherit_portion_storage": false, "column_name": "ts"}`);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(addBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, addBadIndex.GetIssues().ToString());
            auto addTTL = testHelper.GetSession().ExecuteSchemeQuery(
                TStringBuilder() << "ALTER TABLE `/Root/ColumnWithTTLAndMinMaxIndex` SET TTL Interval(\"P10D\") TO EXTERNAL DATA SOURCE `" << DEFAULT_TIER_PATH << "` ON `ts`;"
            ).GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(addTTL.GetStatus(), NYdb::EStatus::SUCCESS, addTTL.GetIssues().ToString());   
            auto dropBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=index_minmax_ts);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(dropBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, dropBadIndex.GetIssues().ToString());
        }

        {
            auto addBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_ts, TYPE=MIN_MAX,
                        FEATURES=`{"storage_id": "__DEFAULT", "inherit_portion_storage": true, "column_name": "ts"}`);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(addBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, addBadIndex.GetIssues().ToString());
            auto addTTL = testHelper.GetSession().ExecuteSchemeQuery(
                TStringBuilder() << "ALTER TABLE `/Root/ColumnWithTTLAndMinMaxIndex` SET TTL Interval(\"P10D\") TO EXTERNAL DATA SOURCE `" << DEFAULT_TIER_PATH << "` ON `ts`;"
            ).GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(addTTL.GetStatus(), NYdb::EStatus::SUCCESS, addTTL.GetIssues().ToString());   
            auto dropBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=index_minmax_ts);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(dropBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, dropBadIndex.GetIssues().ToString());
        }

        {
            auto addBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_ts, TYPE=MIN_MAX,
                        FEATURES=`{"storage_id": "__LOCAL_METADATA", "inherit_portion_storage": true, "column_name": "ts"}`);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(addBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, addBadIndex.GetIssues().ToString());
            auto addTTL = testHelper.GetSession().ExecuteSchemeQuery(
                TStringBuilder() << "ALTER TABLE `/Root/ColumnWithTTLAndMinMaxIndex` SET TTL Interval(\"P10D\") TO EXTERNAL DATA SOURCE `" << DEFAULT_TIER_PATH << "` ON `ts`;"
            ).GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(addTTL.GetStatus(), NYdb::EStatus::SUCCESS, addTTL.GetIssues().ToString());   
            auto dropBadIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=index_minmax_ts);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(dropBadIndex.GetStatus(), NYdb::EStatus::SUCCESS, dropBadIndex.GetIssues().ToString());
        }

        {
            auto addFirstIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_ts, TYPE=MIN_MAX,
                        FEATURES=`{"storage_id": "__LOCAL_METADATA", "inherit_portion_storage": false, "column_name": "ts"}`);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(addFirstIndex.GetStatus(), NYdb::EStatus::SUCCESS, addFirstIndex.GetIssues().ToString());
            auto addTTL = testHelper.GetSession().ExecuteSchemeQuery(
                TStringBuilder() << "ALTER TABLE `/Root/ColumnWithTTLAndMinMaxIndex` SET TTL Interval(\"P10D\") TO EXTERNAL DATA SOURCE `" << DEFAULT_TIER_PATH << "` ON `ts`;"
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(addTTL.GetStatus(), NYdb::EStatus::SUCCESS, addTTL.GetIssues().ToString()); 
            // A second min_max index on column `ts`, which already has `index_minmax_ts`, must be
            // rejected: a column cannot have two indexes of the same type.
            auto addDuplicateIndex = testHelper.GetSession().ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/ColumnWithTTLAndMinMaxIndex` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_ts2, TYPE=MIN_MAX,
                        FEATURES=`{"storage_id": "__LOCAL_METADATA", "inherit_portion_storage": true, "column_name": "ts"}`);
            )").GetValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(addDuplicateIndex.GetStatus(), NYdb::EStatus::SUCCESS, addDuplicateIndex.GetIssues().ToString());

        }
        
    }


    Y_UNIT_TEST(TieringBoolToS3) {
        TTieringTestHelper tieringHelper;
        auto& csController = tieringHelper.GetCsController();
        auto& testHelper = tieringHelper.GetTestHelper();

        TVector<NKikimr::NKqp::TTestHelper::TColumnSchema> schema = {
            NKikimr::NKqp::TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            NKikimr::NKqp::TTestHelper::TColumnSchema().SetName("ts").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false),
            NKikimr::NKqp::TTestHelper::TColumnSchema().SetName("flag").SetType(NScheme::NTypeIds::Bool),
        };

        NKikimr::NKqp::TTestHelper::TColumnTable col;
        col.SetName(DEFAULT_TABLE_PATH).SetPrimaryKey({"ts", "id"}).SetSharding({"ts"}).SetSchema(schema);
        testHelper.CreateTable(col);

        {
            arrow::Int64Builder id;
            auto tsType = arrow::timestamp(arrow::TimeUnit::MICRO);
            arrow::TimestampBuilder ts(tsType, arrow::default_memory_pool());
            arrow::UInt8Builder flag;

            const i64 tsMicros = (TInstant::Now() - TDuration::Days(365)).MicroSeconds();
            Y_ABORT_UNLESS(id.Append(1).ok());
            Y_ABORT_UNLESS(ts.Append(tsMicros).ok());
            Y_ABORT_UNLESS(flag.Append(1).ok());

            Y_ABORT_UNLESS(id.Append(2).ok());
            Y_ABORT_UNLESS(ts.Append(tsMicros).ok());
            Y_ABORT_UNLESS(flag.Append(0).ok());

            Y_ABORT_UNLESS(id.Append(3).ok());
            Y_ABORT_UNLESS(ts.Append(tsMicros).ok());
            Y_ABORT_UNLESS(flag.Append(1).ok());

            Y_ABORT_UNLESS(id.Append(4).ok());
            Y_ABORT_UNLESS(ts.Append(tsMicros).ok());
            Y_ABORT_UNLESS(flag.Append(0).ok());

            std::shared_ptr<arrow::Array> idArr;
            Y_ABORT_UNLESS(id.Finish(&idArr).ok());

            std::shared_ptr<arrow::Array> tsArr;
            Y_ABORT_UNLESS(ts.Finish(&tsArr).ok());

            std::shared_ptr<arrow::Array> fArr;
            Y_ABORT_UNLESS(flag.Finish(&fArr).ok());

            auto aSchema = arrow::schema({
                arrow::field("id", arrow::int64(), /*nullable=*/ false),
                arrow::field("ts", tsType, /*nullable*/ false),
                arrow::field("flag", arrow::uint8())
            });

            auto batch = arrow::RecordBatch::Make(aSchema, 4, { idArr, tsArr, fArr });
            testHelper.BulkUpsert(col, batch);
        }

        testHelper.CreateTier(DEFAULT_TIER_NAME);
        testHelper.SetTiering(DEFAULT_TABLE_PATH, DEFAULT_TIER_PATH, "ts");

        csController->WaitCompactions(TDuration::Seconds(5));
        csController->WaitActualization(TDuration::Seconds(5));
        tieringHelper.CheckAllDataInTier(DEFAULT_TIER_PATH);

        {
            NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
            auto selectQuery = TStringBuilder();
            selectQuery << R"(
                SELECT TierName, SUM(ColumnRawBytes) as RawBytes, SUM(Rows) AS Rows
                FROM `)" << DEFAULT_TABLE_PATH << R"(/.sys/primary_index_portion_stats`
                WHERE Activity == 1
                GROUP BY TierName)";

            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("TierName")), DEFAULT_TIER_PATH);
        }

        {
            NYdb::NTable::TTableClient tableClient = testHelper.GetKikimr().GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, TStringBuilder() << "SELECT COUNT(*) AS cnt FROM `" << DEFAULT_TABLE_PATH << "`");
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_GT(GetUint64(rows[0].at("cnt")), 0);
        }
    }

    Y_UNIT_TEST(MoveTableWithTieringRejected) {
        TTieringTestHelper tieringHelper;
        auto& testHelper = tieringHelper.GetTestHelper();
        const TString tablePath = "/Root/olapTable";

        tieringHelper.GetOlapHelper().CreateTestOlapStandaloneTable();
        testHelper.CreateTier(DEFAULT_TIER_NAME);
        testHelper.SetTiering(tablePath, DEFAULT_TIER_PATH, DEFAULT_COLUMN_NAME);

        {
            auto result = testHelper.GetSession().ExecuteSchemeQuery(
                "ALTER TABLE `" + tablePath + "` RENAME TO `/Root/renamedTable`;"
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "tiering");
        }
    }

}

}   // namespace NKikimr::NKqp
