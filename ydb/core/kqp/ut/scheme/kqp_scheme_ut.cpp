#include <yql/essentials/public/udf/udf_data_type.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include "tiering_test_enums.h"

#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/gateway/actors/scheme.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/kqp/ut/common/olap_indexes_enums.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/testlib/cs_helper.h>
#include <ydb/core/testlib/common_helper.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/yql/providers/pq/proto/dq_io.pb.h>
#include <ydb/library/yql/utils/actor_log/log.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/arrow/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_backup.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/lexer.h>
#include <yql/essentials/types/uuid/uuid.h>
#include <yql/essentials/types/binary_json/write.h>

#include <library/cpp/protobuf/interop/cast.h>
#include <library/cpp/threading/local_executor/local_executor.h>

#include <util/generic/serialized_enum.h>
#include <util/generic/size_literals.h>
#include <util/string/printf.h>
#include <util/system/sanitizers.h>

#include <fmt/format.h>
#include <google/protobuf/util/message_differencer.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <string>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NTopic;
using namespace NYdb::NReplication;
using namespace fmt::literals;

namespace {

using TTable = Ydb::Table::V1::TableService::Stub;

template <class TResult, class TRequest, class TResponse>
TResult Describe(
    TTable& stub, grpc::Status (TTable::*method)(grpc::ClientContext*, const TRequest&, TResponse*), TStringBuf database, TStringBuf path)
{
    grpc::ClientContext context;
    context.AddMetadata("x-ydb-database", std::string(database.data(), database.size()));
    context.AddMetadata("x-ydb-auth-ticket", "root@builtin");
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));

    TRequest request;
    request.set_path(std::string(path.data(), path.size()));
    request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
    TResponse response;
    const auto status = (stub.*method)(&context, request, &response);
    UNIT_ASSERT_C(status.ok(), status.error_message());
    UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
    UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());

    TResult result;
    UNIT_ASSERT_C(response.operation().result().UnpackTo(&result), response.DebugString());
    return result;
}

template<bool UseQueryService>
TStatus ExecuteGeneric(NYdb::NQuery::TQueryClient& queryClient, TSession& session, const TString& query) {
    if constexpr (UseQueryService) {
        Y_UNUSED(session);
        return queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    } else {
        Y_UNUSED(queryClient);
        return session.ExecuteSchemeQuery(query).ExtractValueSync();
    }
}

NYdb::NTopic::TTopicDescription DescribeTopic(NYdb::NTopic::TTopicClient& pq, const TString& path) {
    const auto result = pq.DescribeTopic(path).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result.GetTopicDescription();
}

template<bool UseSchemaSecrets>
void CreateSecret(const TString& secretName, const TString& secretValue, TSession& session) {
    TString query;
    if constexpr (UseSchemaSecrets) {
        query = Sprintf("CREATE SECRET `%s` WITH (value=\"%s\")", secretName.c_str(), secretValue.c_str());
    } else {
        query = Sprintf("CREATE OBJECT %s (TYPE SECRET) WITH value=\"%s\"", secretName.c_str(), secretValue.c_str());
    }
    const auto queryResult = session.ExecuteSchemeQuery(query).GetValueSync();
    UNIT_ASSERT_EQUAL_C(NYdb::EStatus::SUCCESS, queryResult.GetStatus(), queryResult.GetIssues().ToString());
}

void TestTruncateTable(const TString& tablePath, bool useQueryClient = false, bool createSecondaryIndex = false) {
    NKikimrConfig::TFeatureFlags featureFlags;
    TKikimrRunner kikimr(featureFlags);
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto queryClient = kikimr.GetQueryClient();

    {
        TString query = Sprintf(R"(
            CREATE TABLE %s (
                k Uint32,
                v String,
                PRIMARY KEY(k)
            );
        )"
        , tablePath.c_str());

        auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    }

    if (createSecondaryIndex) {
        TString query = Sprintf(R"(
            ALTER TABLE %s ADD INDEX value_index GLOBAL SYNC ON (`v`);
        )"
        , tablePath.c_str());

        auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = Sprintf(R"(
            UPSERT INTO %s (k, v) VALUES
                (1, "Hello1"),
                (2, "Hello2"),
                (3, "Hello3"),
                (4, "Hello4");
        )"
        , tablePath.c_str());

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    }

    {
        TString query = Sprintf(R"(
            TRUNCATE TABLE %s;
        )"
        , tablePath.c_str());

        if (useQueryClient) {
            auto result = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        } else {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    {
        TString query = Sprintf(R"(
            SELECT COUNT(*) FROM %s;
        )"
        , tablePath.c_str());

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        auto count = parser.ColumnParser(0).GetUint64();
        UNIT_ASSERT_VALUES_EQUAL(count, 0);
    }

    if (createSecondaryIndex) {
        TString query = Sprintf(R"(
            SELECT * FROM %s
            WHERE v = "Hello2";
        )"
        , tablePath.c_str());

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpScheme) {
    Y_UNIT_TEST(UseUnauthorizedTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("test_user@builtin"));
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL_C(
            result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());

        result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/NonExistent`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL_C(
            result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateTableWithMultiColumnStatistics) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Orders` (
                    order_id Uint64,
                    customer_id Uint64,
                    order_date Date,
                    status Utf8,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_stats ON (customer_id, order_date) WITH (COUNT_MIN_SKETCH)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // DescribeTable round-trip: the declared statistics must come back.
        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_stats");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns()[0], "customer_id");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns()[1], "order_date");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetTypes().size(), 1);
            UNIT_ASSERT(statistics[0].GetTypes()[0] == EMultiColumnStatisticsType::CountMinSketch);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS cust_status ON (customer_id, status) WITH (COUNT_MIN_SKETCH),
                    ADD STATISTICS cust_date ON (customer_id, order_date) WITH (COUNT_MIN_SKETCH);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders` DROP STATISTICS cust_status;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // After ADD (x2) and DROP (x1): orders_stats and cust_date remain.
        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 2);
            TSet<std::string> names;
            for (const auto& s : statistics) {
                names.insert(s.GetName());
            }
            UNIT_ASSERT(names.contains("orders_stats"));
            UNIT_ASSERT(names.contains("cust_date"));
            UNIT_ASSERT(!names.contains("cust_status"));
        }

        // Unknown statistic type must be rejected
        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS bad_stats ON (customer_id) WITH (HISTOGRAM);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Unknown column must be rejected
        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS bad_col ON (missing_column) WITH (COUNT_MIN_SKETCH);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Dropping a non-existent statistics must be rejected
        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders` DROP STATISTICS cust_status;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(MultiColumnStatisticsWithoutWithMeansAllTypes) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Orders` (
                    order_id Uint64,
                    customer_id Uint64,
                    order_date Date,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_stats ON (customer_id, order_date)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_stats");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetTypes().size(), 0);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS cust_only ON (customer_id);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 2);
            for (const auto& stat : statistics) {
                if (stat.GetName() == "cust_only") {
                    UNIT_ASSERT_VALUES_EQUAL(stat.GetTypes().size(), 0);
                }
            }
        }
    }

    Y_UNIT_TEST(CreateTableWithMultiColumnStatisticsDisabled) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(false);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Orders` (
                order_id Uint64,
                customer_id Uint64,
                PRIMARY KEY (order_id),
                STATISTICS orders_stats ON (customer_id) WITH (COUNT_MIN_SKETCH)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateColumnTableWithMultiColumnStatistics) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/ColumnOrders` (
                    order_id Uint64 NOT NULL,
                    customer_id Uint64,
                    order_date Date,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_stats ON (customer_id, order_date) WITH (COUNT_MIN_SKETCH)
                )
                WITH (STORE = COLUMN);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // DescribeTable round-trip for a column table.
        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_stats");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns().size(), 2);
            UNIT_ASSERT(statistics[0].GetTypes().size() == 1
                && statistics[0].GetTypes()[0] == EMultiColumnStatisticsType::CountMinSketch);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/ColumnOrders`
                    ADD STATISTICS cust_date ON (customer_id, order_date) WITH (COUNT_MIN_SKETCH);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetMultiColumnStatisticsDescriptions().size(), 2);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/ColumnOrders` DROP STATISTICS cust_date;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_stats");
        }
    }

    Y_UNIT_TEST(CreateTableWithEqHeightHistogram) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Orders` (
                    order_id Uint64,
                    customer_id Uint64,
                    order_date Date,
                    status Utf8,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_hist ON (customer_id, order_date) WITH (EQ_HEIGHT_HISTOGRAM)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_hist");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns()[0], "customer_id");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumns()[1], "order_date");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetTypes().size(), 1);
            UNIT_ASSERT(statistics[0].GetTypes()[0] == EMultiColumnStatisticsType::EqHeightHistogram);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS status_hist ON (status) WITH (EQ_HEIGHT_HISTOGRAM);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/Orders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 2);
            TSet<std::string> names;
            for (const auto& s : statistics) {
                names.insert(s.GetName());
                UNIT_ASSERT_VALUES_EQUAL(s.GetTypes().size(), 1);
                UNIT_ASSERT(s.GetTypes()[0] == EMultiColumnStatisticsType::EqHeightHistogram);
            }
            UNIT_ASSERT(names.contains("orders_hist"));
            UNIT_ASSERT(names.contains("status_hist"));
        }

        {
            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = qSession.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/Orders`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(showResult.GetStatus(), EStatus::SUCCESS, showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("EQ_HEIGHT_HISTOGRAM"),
                "SHOW CREATE should render EQ_HEIGHT_HISTOGRAM, got: " << createText);
            UNIT_ASSERT_C(createText.Contains("orders_hist") && createText.Contains("status_hist"),
                "SHOW CREATE should list both histograms, got: " << createText);
        }
    }

    Y_UNIT_TEST(EqHeightHistogramRejectsUnencodableType) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Orders` (
                    order_id Uint64,
                    payload Json,
                    PRIMARY KEY (order_id),
                    STATISTICS payload_hist ON (payload) WITH (EQ_HEIGHT_HISTOGRAM)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains(
                "EQ_HEIGHT_HISTOGRAM is not supported for column 'payload' of type Json"),
                result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Orders` (
                    order_id Uint64,
                    payload Json,
                    status Utf8,
                    PRIMARY KEY (order_id)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/Orders`
                    ADD STATISTICS payload_hist ON (payload) WITH (EQ_HEIGHT_HISTOGRAM);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains(
                "EQ_HEIGHT_HISTOGRAM is not supported for column 'payload' of type Json"),
                result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/ColumnOrders` (
                    order_id Uint64 NOT NULL,
                    payload Json,
                    PRIMARY KEY (order_id),
                    STATISTICS payload_hist ON (payload) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                WITH (STORE = COLUMN);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains(
                "EQ_HEIGHT_HISTOGRAM is not supported for column 'payload' of type Json"),
                result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/ColumnOrders` (
                    order_id Uint64 NOT NULL,
                    payload Json,
                    PRIMARY KEY (order_id)
                )
                WITH (STORE = COLUMN);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/ColumnOrders`
                    ADD STATISTICS payload_hist ON (payload) WITH (EQ_HEIGHT_HISTOGRAM);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains(
                "EQ_HEIGHT_HISTOGRAM is not supported for column 'payload' of type Json"),
                result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateColumnTableWithEqHeightHistogram) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/ColumnOrders` (
                    order_id Uint64 NOT NULL,
                    customer_id Uint64,
                    order_date Date,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_hist ON (customer_id, order_date) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                WITH (STORE = COLUMN);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "orders_hist");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetTypes().size(), 1);
            UNIT_ASSERT(statistics[0].GetTypes()[0] == EMultiColumnStatisticsType::EqHeightHistogram);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/ColumnOrders`
                    ADD STATISTICS date_hist ON (order_date) WITH (EQ_HEIGHT_HISTOGRAM);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetMultiColumnStatisticsDescriptions().size(), 2);
        }

        {
            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = qSession.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/ColumnOrders`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(showResult.GetStatus(), EStatus::SUCCESS, showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("EQ_HEIGHT_HISTOGRAM"),
                "SHOW CREATE should render EQ_HEIGHT_HISTOGRAM, got: " << createText);
        }
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreatePartition, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "PARTITION");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        const auto metrics = describe.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metrics.has_value());
        UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Partition);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreateNumeric, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = 2);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        const auto metrics = describe.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metrics.has_value());
        UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Table);

        auto resultSuffixed = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTableSuffixed` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = 2u);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resultSuffixed.GetStatus(), EStatus::SUCCESS, resultSuffixed.GetIssues().ToString());

        auto describeSuffixed = session.DescribeTable("/Root/MetricsTableSuffixed").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describeSuffixed.GetStatus(), EStatus::SUCCESS, describeSuffixed.GetIssues().ToString());
        const auto metricsSuffixed = describeSuffixed.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metricsSuffixed.has_value());
        UNIT_ASSERT(metricsSuffixed->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Table);

        auto resultDatabase = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTableNumericDatabase` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = 1);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resultDatabase.GetStatus(), EStatus::SUCCESS, resultDatabase.GetIssues().ToString());

        auto describeDatabase = session.DescribeTable("/Root/MetricsTableNumericDatabase").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describeDatabase.GetStatus(), EStatus::SUCCESS, describeDatabase.GetIssues().ToString());
        const auto metricsDatabase = describeDatabase.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metricsDatabase.has_value());
        UNIT_ASSERT(metricsDatabase->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Database);

        // 3 is the top of the numeric range: PARTITION must be reachable numerically,
        // not only by literal.
        auto resultPartition = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTableNumericPartition` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = 3);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resultPartition.GetStatus(), EStatus::SUCCESS, resultPartition.GetIssues().ToString());

        auto describePartition = session.DescribeTable("/Root/MetricsTableNumericPartition").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describePartition.GetStatus(), EStatus::SUCCESS, describePartition.GetIssues().ToString());
        const auto metricsPartition = describePartition.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metricsPartition.has_value());
        UNIT_ASSERT(metricsPartition->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Partition);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreateLowerCase, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (metrics_level = "table");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        const auto metrics = describe.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metrics.has_value());
        UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Table);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelAlterSetAndReset, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto create = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        // ALTER TABLE whose only action is METRICS_LEVEL must succeed
        // (regression check for GetAlterOperationKinds).
        auto alterSet = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            ALTER TABLE `/Root/MetricsTable` SET (METRICS_LEVEL = "PARTITION");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(alterSet.GetStatus(), EStatus::SUCCESS, alterSet.GetIssues().ToString());

        {
            auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto metrics = describe.GetTableDescription().GetMetricsSettings();
            UNIT_ASSERT(metrics.has_value());
            UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Partition);
        }

        auto alterReset = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            ALTER TABLE `/Root/MetricsTable` RESET (METRICS_LEVEL);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(alterReset.GetStatus(), EStatus::SUCCESS, alterReset.GetIssues().ToString());

        {
            auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            UNIT_ASSERT(!describe.GetTableDescription().GetMetricsSettings().has_value());
        }
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelAlterSetDatabase, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto create = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        // DATABASE preserves an explicit override that disables detailed metrics.
        auto alter = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            ALTER TABLE `/Root/MetricsTable` SET (METRICS_LEVEL = "DATABASE");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(alter.GetStatus(), EStatus::SUCCESS, alter.GetIssues().ToString());

        auto describe = session.DescribeTable("/Root/MetricsTable").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        const auto metrics = describe.GetTableDescription().GetMetricsSettings();
        UNIT_ASSERT(metrics.has_value());
        UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Database);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelInvalidValue, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto create = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsAlter` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        for (const auto* level : {"\"DISABLED\"", "0", "\"NOPE\"", "9"}) {
            auto badCreate = ExecuteGeneric<UseQueryService>(queryClient, session, TStringBuilder() << R"(
                CREATE TABLE `/Root/MetricsInvalidCreate` (
                    Key Uint64,
                    Value Utf8,
                    PRIMARY KEY (Key)
                )
                WITH (METRICS_LEVEL = )" << level << ");"
            );
            UNIT_ASSERT_VALUES_UNEQUAL_C(badCreate.GetStatus(), EStatus::SUCCESS, level);
            UNIT_ASSERT_STRING_CONTAINS(badCreate.GetIssues().ToString(), "METRICS_LEVEL is invalid:");

            auto badAlter = ExecuteGeneric<UseQueryService>(queryClient, session, TStringBuilder()
                << "ALTER TABLE `/Root/MetricsAlter` SET (METRICS_LEVEL = " << level << ");"
            );
            UNIT_ASSERT_VALUES_UNEQUAL_C(badAlter.GetStatus(), EStatus::SUCCESS, level);
            UNIT_ASSERT_STRING_CONTAINS(badAlter.GetIssues().ToString(), "METRICS_LEVEL is invalid:");

            auto describe = session.DescribeTable("/Root/MetricsAlter").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto metrics = describe.GetTableDescription().GetMetricsSettings();
            UNIT_ASSERT(metrics.has_value());
            UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Table);
        }
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelFeatureFlagOff, UseQueryService) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        for (const auto* level : {"TABLE", "DATABASE"}) {
            auto create = ExecuteGeneric<UseQueryService>(queryClient, session, TStringBuilder() << R"(
                CREATE TABLE `/Root/MetricsFlagOff` (
                    Key Uint64,
                    Value Utf8,
                    PRIMARY KEY (Key)
                )
                WITH (METRICS_LEVEL = ")" << level << "\");"
            );
            UNIT_ASSERT_VALUES_UNEQUAL(create.GetStatus(), EStatus::SUCCESS);
            UNIT_ASSERT_STRING_CONTAINS(create.GetIssues().ToString(),
                "METRICS_LEVEL is not supported: EnableDataShardDetailedMetrics");
        }

        auto createNoMetrics = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsFlagOff` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(createNoMetrics.GetStatus(), EStatus::SUCCESS, createNoMetrics.GetIssues().ToString());

        for (const auto* level : {"TABLE", "DATABASE"}) {
            auto alter = ExecuteGeneric<UseQueryService>(queryClient, session, TStringBuilder()
                << "ALTER TABLE `/Root/MetricsFlagOff` SET (METRICS_LEVEL = \"" << level << "\");"
            );
            UNIT_ASSERT_VALUES_UNEQUAL(alter.GetStatus(), EStatus::SUCCESS);
            UNIT_ASSERT_STRING_CONTAINS(alter.GetIssues().ToString(),
                "METRICS_LEVEL is not supported: EnableDataShardDetailedMetrics");
        }

        auto reset = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            ALTER TABLE `/Root/MetricsFlagOff` RESET (METRICS_LEVEL);
        )");
        UNIT_ASSERT_VALUES_UNEQUAL(reset.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(reset.GetIssues().ToString(),
            "METRICS_LEVEL is not supported: EnableDataShardDetailedMetrics");
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelColumnTableRejected, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsColumnTable` (
                Key Uint64 NOT NULL,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (STORE = COLUMN, METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "METRICS_LEVEL is not supported for column tables");
    }

    // The level configured on the table itself, std::nullopt when the table has none.
    std::optional<TMetricsSettings::EMetricsLevel> GetConfiguredMetricsLevel(TSession& session, const TString& path) {
        auto describe = session.DescribeTable(path).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        const auto metrics = describe.GetTableDescription().GetMetricsSettings();
        if (!metrics) {
            return std::nullopt;
        }
        return metrics->GetMetricsLevel();
    }

    void AssertTableMissing(TSession& session, const TString& path) {
        auto describe = session.DescribeTable(path).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SCHEME_ERROR, path << ": " << describe.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreateSeveralInOneQuery, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Every statement gets its own level; the one without METRICS_LEVEL must not
        // pick up a level from its neighbours.
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsPartition` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "PARTITION");

            CREATE TABLE `/Root/MetricsNotConfigured` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );

            CREATE TABLE `/Root/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = 2);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsPartition") == TMetricsSettings::EMetricsLevel::Partition);
        UNIT_ASSERT(!GetConfiguredMetricsLevel(session, "/Root/MetricsNotConfigured"));
        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsTable") == TMetricsSettings::EMetricsLevel::Table);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreateSeveralCompileError, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // A bad METRICS_LEVEL fails type annotation, which rejects the whole query before
        // any scheme operation runs: the valid table in front of it is not created either.
        const std::pair<TString, TString> cases[] = {
            {R"(METRICS_LEVEL = "NOPE")", "METRICS_LEVEL is invalid: NOPE"},
            {R"(STORE = COLUMN, METRICS_LEVEL = "TABLE")", "METRICS_LEVEL is not supported for column tables"},
        };
        for (const auto& [settings, error] : cases) {
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, TStringBuilder() << R"(
                CREATE TABLE `/Root/MetricsValid` (
                    Key Uint64 NOT NULL,
                    Value Utf8,
                    PRIMARY KEY (Key)
                )
                WITH (METRICS_LEVEL = "PARTITION");

                CREATE TABLE `/Root/MetricsInvalid` (
                    Key Uint64 NOT NULL,
                    Value Utf8,
                    PRIMARY KEY (Key)
                )
                WITH ()" << settings << R"();
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, settings << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), error);

            AssertTableMissing(session, "/Root/MetricsValid");
            AssertTableMissing(session, "/Root/MetricsInvalid");
        }
    }

    // Query service only: the table service accepts a CREATE of an existing table as a no-op,
    // so no CREATE fails there.
    Y_UNIT_TEST(TableMetricsLevelCreateSeveralRuntimeFailure) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto createExisting = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/MetricsExisting` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createExisting.GetStatus(), EStatus::SUCCESS, createExisting.GetIssues().ToString());

        // The scheme operations of one query run one by one. The second CREATE hits an
        // existing path: the query fails there, the table created before it stays with its
        // level, the existing table keeps its settings and the last CREATE is not run.
        auto result = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/MetricsBefore` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "PARTITION");

            CREATE TABLE `/Root/MetricsExisting` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "TABLE");

            CREATE TABLE `/Root/MetricsAfter` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "TABLE");
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Check failed: path: '/Root/MetricsExisting', error: path exist");

        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsBefore") == TMetricsSettings::EMetricsLevel::Partition);
        UNIT_ASSERT(!GetConfiguredMetricsLevel(session, "/Root/MetricsExisting"));
        AssertTableMissing(session, "/Root/MetricsAfter");
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelCreateAndAlterInOneQuery, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto createOld = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsOld` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(createOld.GetStatus(), EStatus::SUCCESS, createOld.GetIssues().ToString());

        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsNew` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "PARTITION");

            ALTER TABLE `/Root/MetricsOld` SET (METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsNew") == TMetricsSettings::EMetricsLevel::Partition);
        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsOld") == TMetricsSettings::EMetricsLevel::Table);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelColumnTableAlterRejected, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto create = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsColumnTable` (
                Key Timestamp NOT NULL,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (STORE = COLUMN);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto checkRejected = [&](const TString& query) {
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, query << "\n" << result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "METRICS_LEVEL is not supported for column tables");
        };
        auto hasTtl = [&]() {
            auto describe = session.DescribeTable("/Root/MetricsColumnTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            return describe.GetTableDescription().GetTtlSettings().has_value();
        };

        for (const auto* level : {"\"DATABASE\"", "\"TABLE\"", "\"PARTITION\"", "2"}) {
            checkRejected(TStringBuilder()
                << "ALTER TABLE `/Root/MetricsColumnTable` SET (METRICS_LEVEL = " << level << ");");
        }
        checkRejected("ALTER TABLE `/Root/MetricsColumnTable` RESET (METRICS_LEVEL);");

        // The whole ALTER is rejected: the TTL set next to METRICS_LEVEL is not applied.
        checkRejected(R"(
            ALTER TABLE `/Root/MetricsColumnTable` SET (TTL = Interval("P1D") ON Key, METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT(!hasTtl());

        auto setTtl = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            ALTER TABLE `/Root/MetricsColumnTable` SET (TTL = Interval("P1D") ON Key);
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(setTtl.GetStatus(), EStatus::SUCCESS, setTtl.GetIssues().ToString());
        UNIT_ASSERT(hasTtl());
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelIndexedCreate, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto create = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            CREATE TABLE `/Root/MetricsIndexed` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key),
                INDEX ValueIndex GLOBAL ON (Value)
            )
            WITH (
                METRICS_LEVEL = "PARTITION",
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        // The index table gets the level of its main table.
        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsIndexed") == TMetricsSettings::EMetricsLevel::Partition);
        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsIndexed/ValueIndex/indexImplTable") == TMetricsSettings::EMetricsLevel::Partition);

        auto describe = session.DescribeTable("/Root/MetricsIndexed").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetPartitioningSettings().GetMinPartitionsCount(), 2u);
    }

    Y_UNIT_TEST(TableMetricsLevelCreateTableAs) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        auto result = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/MetricsCtas` (
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "PARTITION",
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            )
            AS SELECT Key, Value FROM `/Root/KeyValue`;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(GetConfiguredMetricsLevel(session, "/Root/MetricsCtas") == TMetricsSettings::EMetricsLevel::Partition);
        {
            auto describe = session.DescribeTable("/Root/MetricsCtas").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetPartitioningSettings().GetMinPartitionsCount(), 2u);
        }

        auto select = queryClient.ExecuteQuery(R"(
            SELECT Key, Value FROM `/Root/MetricsCtas` ORDER BY Key;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(select.GetStatus(), EStatus::SUCCESS, select.GetIssues().ToString());
        CompareYson(R"([[[1u];["One"]];[[2u];["Two"]]])", FormatResultSetYson(select.GetResultSet(0)));

        auto columnResult = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/MetricsCtasColumn` (
                PRIMARY KEY (Key)
            )
            WITH (STORE = COLUMN, METRICS_LEVEL = "TABLE")
            AS SELECT 1u AS Key, "One"u AS Value;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(columnResult.GetStatus(), EStatus::GENERIC_ERROR, columnResult.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(columnResult.GetIssues().ToString(), "METRICS_LEVEL is not supported for column tables");
        AssertTableMissing(session, "/Root/MetricsCtasColumn");
    }


    Y_UNIT_TEST(ColumnTableMultiColumnStatisticsWithoutWithMeansAllTypes) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableColumnStatistics(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/ColumnOrders` (
                    order_id Uint64 NOT NULL,
                    customer_id Uint64,
                    order_date Date,
                    PRIMARY KEY (order_id),
                    STATISTICS orders_stats ON (customer_id, order_date)
                )
                WITH (STORE = COLUMN);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto statistics = describe.GetTableDescription().GetMultiColumnStatisticsDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetTypes().size(), 0);
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/ColumnOrders`
                    ADD STATISTICS cust_only ON (customer_id);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describe = session.DescribeTable("/Root/ColumnOrders").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetMultiColumnStatisticsDescriptions().size(), 2);
        }
    }

    Y_UNIT_TEST(UseNonexistentTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/NonExistent`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(UseDroppedTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            DROP TABLE `/Root/KeyValue`;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(schemeResult.GetStatus(), EStatus::SUCCESS);

        result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(CreateDroppedTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            DROP TABLE `/Root/KeyValue`;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(schemeResult.GetStatus(), EStatus::SUCCESS);

        schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/KeyValue` (
                Key Uint32,
                Value String,
                PRIMARY KEY(Key)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(schemeResult.GetStatus(), EStatus::SUCCESS);

        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateDropTableMultipleTime) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();

        const size_t inflight = 4;
        const size_t limit = 1000;

        const static TString createTableQuery = R"(
            CREATE TABLE `/Root/Test1234/KeyValue` (
                Key Uint32,
                Value String,
                PRIMARY KEY(Key)
            );
        )";

        const static TString dropTableQuery = R"(
            DROP TABLE `/Root/Test1234/KeyValue`;
        )";

        NPar::LocalExecutor().RunAdditionalThreads(inflight);
        NPar::LocalExecutor().ExecRange([=, &db](int /*id*/) mutable {
            size_t i = limit;
            while (--i) {
                auto session = db.GetSession().GetValueSync().GetSession();
                {
                    auto result = session.ExecuteSchemeQuery(dropTableQuery)
                        .ExtractValueSync();
                    if (!(result.GetStatus() == EStatus::SUCCESS ||
                          result.GetStatus() == EStatus::SCHEME_ERROR ||
                          result.GetStatus() == EStatus::OVERLOADED)) {
                        UNIT_ASSERT_C(false, "status: " << result.GetStatus()
                            << " issues: " << result.GetIssues().ToString());
                    }
                }
                {
                    auto result = session.ExecuteSchemeQuery(createTableQuery)
                        .ExtractValueSync();
                    if (!(result.GetStatus() == EStatus::SUCCESS ||
                          result.GetStatus() == EStatus::SCHEME_ERROR ||
                          result.GetStatus() == EStatus::OVERLOADED)) {
                        UNIT_ASSERT_C(false, "status: " << result.GetStatus()
                            << " issues: " << result.GetIssues().ToString());
                    }
                }

            }
        }, 0, inflight, NPar::TLocalExecutor::WAIT_COMPLETE | NPar::TLocalExecutor::MED_PRIORITY);
    }

    Y_UNIT_TEST(CreateDropTableViaApiMultipleTime) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();

        const size_t inflight = 4;
        const size_t limit = 1000;
        const static TString tableName = "/Root/Test1234/KeyValue";

        NPar::LocalExecutor().RunAdditionalThreads(inflight);
        NPar::LocalExecutor().ExecRange([=, &db](int /*id*/) mutable {
            size_t i = limit;
            while (--i) {
                auto session = db.GetSession().GetValueSync().GetSession();
                {
                    auto result = session.DropTable(tableName)
                        .ExtractValueSync();
                    if (!(result.GetStatus() == EStatus::SUCCESS ||
                          result.GetStatus() == EStatus::SCHEME_ERROR ||
                          result.GetStatus() == EStatus::OVERLOADED)) {
                        UNIT_ASSERT_C(false, "status: " << result.GetStatus()
                            << " issues: " << result.GetIssues().ToString());
                    }
                }
                {
                    auto desc = TTableBuilder()
                        .AddNullableColumn("Key", EPrimitiveType::Uint32)
                        .AddNullableColumn("Value", EPrimitiveType::String)
                        .SetPrimaryKeyColumn("Key")
                        .Build();
                    auto result = session.CreateTable(tableName, std::move(desc))
                        .ExtractValueSync();
                    if (!(result.GetStatus() == EStatus::SUCCESS ||
                          result.GetStatus() == EStatus::SCHEME_ERROR ||
                          result.GetStatus() == EStatus::OVERLOADED)) {
                        UNIT_ASSERT_C(false, "status: " << result.GetStatus()
                            << " issues: " << result.GetIssues().ToString());
                    }
                }

            }
        }, 0, inflight, NPar::TLocalExecutor::WAIT_COMPLETE | NPar::TLocalExecutor::MED_PRIORITY);
    }

    Y_UNIT_TEST(QueryWithAlter) {
        auto kikimr = std::make_shared<TKikimrRunner>();
        auto db = kikimr->GetTableClient();

        const ui32 Inflight = 10;
        const TDuration WaitDuration = TDuration::Seconds(1);

        TAtomic finishing = false;
        NPar::LocalExecutor().RunAdditionalThreads(Inflight + 1);
        NPar::LocalExecutor().ExecRange([=, &db, &finishing](int id) mutable {
            if (id == Inflight) {
                Sleep(WaitDuration);

                auto status = db.RetryOperationSync([](TSession session) {
                    return session.ExecuteSchemeQuery(R"(
                        ALTER TABLE `/Root/EightShard` DROP COLUMN Data;
                    )").ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());

                Sleep(WaitDuration);

                AtomicSet(finishing, true);
                return;
            }

            auto retrySettings = TRetryOperationSettings().MaxRetries(100);

            while (!AtomicGet(finishing)) {
                if (id % 2) {
                    // Immediate
                    auto status = db.RetryOperationSync([](TSession session) {
                        return session.ExecuteDataQuery(R"(
                            SELECT * FROM `/Root/EightShard` WHERE Key = 501u;
                        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                    }, retrySettings);
                    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
                } else {
                    // Planned
                    auto status = db.RetryOperationSync([](TSession session) {
                        return session.ExecuteDataQuery(R"(
                            SELECT * FROM `/Root/EightShard`;
                        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                    }, retrySettings);
                    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
                }
            }
        }, 0, Inflight + 1, NPar::TLocalExecutor::WAIT_COMPLETE | NPar::TLocalExecutor::MED_PRIORITY);
    }

    void SchemaVersionMismatchWithTest(bool write) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString query;
        if (write) {
            query = Q_(R"(
                UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (10u, "New");
            )");
        } else {
            query = Q_(R"(
                SELECT * FROM `/Root/KeyValue` WHERE Value = "New";
            )");
        }

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        {
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(),
                execSettings).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }

        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), true);
        }

        {
            auto type = TTypeBuilder()
                .BeginOptional()
                    .Primitive(EPrimitiveType::Utf8)
                .EndOptional()
                .Build();

            auto result = session.AlterTable("/Root/KeyValue", TAlterTableSettings()
                .AppendAddColumns(TColumn{"NewColumn", type})).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }
    }

    void SchemaVersionMismatchWithIndexTest(bool write, bool streamIndex) {
        //KIKIMR-14282
        //YDBREQUESTS-1324
        //some cases fail

        TKikimrSettings settings = TKikimrSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(streamIndex);

        TKikimrRunner kikimr(settings);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString query;
        if (write) {
            query = Q_(R"(
                UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (10u, "New");
            )");
        } else {
            query = Q1_(R"(
                SELECT * FROM `/Root/KeyValue` VIEW `value_index` WHERE Value = "New";
            )");
        }

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        {
            TString create_index_query = Q1_(R"(
                ALTER TABLE `/Root/KeyValue` ADD INDEX value_index GLOBAL SYNC ON (`Value`);
            )");
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx(),
                execSettings).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }

        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), true);
        }

        {
            kikimr.GetTestServer().GetRuntime()->GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
            TString alter_scheme = R"(
                    Name: "indexImplTable"
                    PartitionConfig {
                        PartitioningPolicy {
                            SizeToSplit: 1000
                            MinPartitionsCount: 1
                            MaxPartitionsCount: 100
                        }
                    }
            )";
            auto reply = kikimr.GetTestClient().AlterTable("/Root/KeyValue/value_index", alter_scheme, "root@builtin");
            const NKikimrClient::TResponse &response = reply->Record;
            UNIT_ASSERT_VALUES_EQUAL((NMsgBusProxy::EResponseStatus)response.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        }

        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto commit = result.GetTransaction()->Commit().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto commit = result.GetTransaction()->Commit().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(SchemaVersionMismatchWithRead) {
        SchemaVersionMismatchWithTest(false);
    }

    Y_UNIT_TEST(SchemaVersionMismatchWithWrite) {
        SchemaVersionMismatchWithTest(true);
    }

    Y_UNIT_TEST_TWIN(SchemaVersionMismatchWithIndexRead, StreamIndex) {
        SchemaVersionMismatchWithIndexTest(false, StreamIndex);
    }

    Y_UNIT_TEST_TWIN(SchemaVersionMismatchWithIndexWrite, StreamIndex) {
        SchemaVersionMismatchWithIndexTest(true, StreamIndex);
    }

    void TouchIndexAfterMoveIndex(bool write, bool replace) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString query1;
        TString query2;
        if (write) {
            query1 = Q_(R"(
                UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (10u, "New");
            )");
            query2 = query1;
        } else {
            query1 = Q1_(R"(
                SELECT * FROM `/Root/KeyValue` VIEW `value_index` WHERE Value = "New";
            )");
            query2 = Q1_(R"(
                SELECT * FROM `/Root/KeyValue` VIEW `moved_value_index` WHERE Value = "New";
            )");

        }

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        {
            TString create_index_query = Q1_(R"(
                ALTER TABLE `/Root/KeyValue` ADD INDEX value_index GLOBAL SYNC ON (`Value`);
            )");
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        }

        if (replace) {
            TString create_index_query = Q1_(R"(
                ALTER TABLE `/Root/KeyValue` ADD INDEX moved_value_index GLOBAL SYNC ON (`Value`);
            )");
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(),
                execSettings).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }

        {
            kikimr.GetTestServer().GetRuntime()->GetAppData().AdministrationAllowedSIDs.push_back("root@builtin");
            auto reply = kikimr.GetTestClient().MoveIndex("/Root/KeyValue", "value_index", "moved_value_index", true, "root@builtin");
            const NKikimrClient::TResponse &response = reply->Record;
            UNIT_ASSERT_VALUES_EQUAL((NMsgBusProxy::EResponseStatus)response.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        }

        {
            auto result = session.ExecuteDataQuery(query2,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            if (write) {
                auto commit = result.GetTransaction()->Commit().GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
            }
        }

        {
            auto result = session.ExecuteDataQuery(query2,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto commit = result.GetTransaction()->Commit().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TouchIndexAfterMoveIndexRead) {
        TouchIndexAfterMoveIndex(false, false);
    }

    Y_UNIT_TEST(TouchIndexAfterMoveIndexWrite) {
        TouchIndexAfterMoveIndex(true, false);
    }

    Y_UNIT_TEST(TouchIndexAfterMoveIndexReadReplace) {
        TouchIndexAfterMoveIndex(false, true);
    }

    Y_UNIT_TEST(TouchIndexAfterMoveIndexWriteReplace) {
        TouchIndexAfterMoveIndex(true, true);
    }

    void TouchIndexAfterMoveTable(bool write) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString query1;
        TString query2;
        if (write) {
            query1 = Q_(R"(
                UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (10u, "New");
            )");
            query2 = Q_(R"(
                UPSERT INTO `/Root/KeyValueMoved` (Key, Value) VALUES (10u, "New");
            )");
        } else {
            query1 = Q1_(R"(
                SELECT * FROM `/Root/KeyValue` VIEW `value_index` WHERE Value = "New";
            )");
            query2 = Q1_(R"(
                SELECT * FROM `/Root/KeyValueMoved` VIEW `value_index` WHERE Value = "New";
            )");

        }

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        {
            TString create_index_query = Q1_(R"(
                ALTER TABLE `/Root/KeyValue` ADD INDEX value_index GLOBAL SYNC ON (`Value`);
            )");
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(),
                execSettings).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/KeyValue` RENAME TO `/Root/KeyValueMoved`;
            )";

            const auto result = session.ExecuteSchemeQuery(query << ";").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(query2,
                TTxControl::BeginTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto commit = result.GetTransaction()->Commit().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TouchIndexAfterMoveTableRead) {
        TouchIndexAfterMoveTable(false);
    }

    Y_UNIT_TEST(TouchIndexAfterMoveTableWrite) {
        TouchIndexAfterMoveTable(true);
    }

    Y_UNIT_TEST(MoveTableWithSerialTypes) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithSerial";
        TString newTableName = "/Root/TableWithSerialMoved";
        {
            auto query = TStringBuilder() << R"(
                CREATE TABLE `)" << tableName << R"(` (
                    Key Serial,
                    Value Int32,
                    PRIMARY KEY (Key)
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto queryUpsert = TStringBuilder() << R"(
                INSERT INTO `)" << tableName << R"(` (Value) VALUES (1), (2), (3);
            )";
            auto result = session.ExecuteDataQuery(queryUpsert, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto querySelect = TStringBuilder() << R"(
                SELECT * FROM `)" << tableName << R"(`;
            )";
            auto result = session.ExecuteDataQuery(querySelect, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"([
                [1;[1]];[2;[2]];[3;[3]]
            ])", FormatResultSetYson(result.GetResultSet(0)));
        }
        {
            TDescribeTableResult describe = session.DescribeTable(tableName, TDescribeTableSettings().WithSetVal(true)).GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            const auto& tableDescription = describe.GetTableDescription();
            bool hasSerial = false;
            for (const auto& column : tableDescription.GetTableColumns()) {
                if (column.Name == "Key") {
                    UNIT_ASSERT(column.SequenceDescription.has_value());
                    hasSerial = true;
                    break;
                }
            }
            UNIT_ASSERT(hasSerial);
        }
        {
            auto query = TStringBuilder() << R"(
                ALTER TABLE `)" << tableName << R"(` RENAME TO `)" << newTableName << R"(`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT(!describeResult.IsSuccess());
        }
        {
            TDescribeTableResult describe = session.DescribeTable(newTableName, TDescribeTableSettings().WithSetVal(true)).GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            const auto& tableDescription = describe.GetTableDescription();
            bool hasSerial = false;
            for (const auto& column : tableDescription.GetTableColumns()) {
                if (column.Name == "Key") {
                    UNIT_ASSERT(column.SequenceDescription.has_value());
                    UNIT_ASSERT(column.SequenceDescription->SetVal.has_value());
                    UNIT_ASSERT_VALUES_EQUAL(column.SequenceDescription->SetVal->NextValue, 4);
                    UNIT_ASSERT_VALUES_EQUAL(column.SequenceDescription->SetVal->NextUsed, false);
                    hasSerial = true;
                    break;
                }
            }
            UNIT_ASSERT(hasSerial);
        }
        {
            auto queryUpsert = TStringBuilder() << R"(
                INSERT INTO `)" << newTableName << R"(` (Value) VALUES (4), (5), (6);
            )";
            auto result = session.ExecuteDataQuery(queryUpsert, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto querySelect = TStringBuilder() << R"(
                SELECT * FROM `)" << newTableName << R"(`;
            )";
            auto result = session.ExecuteDataQuery(querySelect, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"([
                [1;[1]];[2;[2]];[3;[3]];[4;[4]];[5;[5]];[6;[6]]
            ])", FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    void CheckInvalidationAfterDropCreateTable(bool withCompatSchema) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const TString sql = "UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES(1, \"One\")";

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        {
            auto result = session.ExecuteDataQuery(sql,
                TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto result = session.ExecuteDataQuery(sql,
                TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), true);
        }

        {
            auto result = session.DropTable("/Root/KeyValue").ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto desc = withCompatSchema
                ? TTableBuilder()
                    .AddNullableColumn("Key", EPrimitiveType::Uint64)
                    .AddNullableColumn("Value", EPrimitiveType::String)
                    .AddNullableColumn("Value2", EPrimitiveType::String)
                    .SetPrimaryKeyColumns({"Key"})
                    .Build()
                : TTableBuilder()
                    .AddNullableColumn("Key", EPrimitiveType::Uint64)
                    .AddNullableColumn("Value", EPrimitiveType::String)
                    .SetPrimaryKeyColumns({"Key", "Value"})
                    .Build();

            auto result =  session.CreateTable("/Root/KeyValue",
                std::move(desc)).GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto result = session.ExecuteDataQuery(sql,
                TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
        }

        {
            // New session
            auto session2 = db.CreateSession().GetValueSync().GetSession();
            auto result = session2.ExecuteDataQuery(sql,
                TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(InvalidationAfterDropCreate) {
        CheckInvalidationAfterDropCreateTable(false);
    }

    Y_UNIT_TEST(InvalidationAfterDropCreateCompatSchema) {
        CheckInvalidationAfterDropCreateTable(true);
    }

    void CheckInvalidationAfterDropCreateTable2(bool multistageTx, bool select) {
        TKikimrRunner kikimr(TString(), KikimrDefaultUtDomainRoot, 1);

        auto db = kikimr.GetTableClient();
        const TString sql = select
            ? "SELECT * FROM `/Root/KeyValue`;"
            : "UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES(1, \"One\")";

        auto action = [db, sql, multistageTx]() mutable {
            return db.RetryOperationSync(
                [&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                    auto prepareResult = session.PrepareDataQuery(sql).GetValueSync();

                    if (!prepareResult.IsSuccess()) {
                        return prepareResult;
                    }
                    auto dataQuery = prepareResult.GetQuery();

                    auto transaction = multistageTx
                        ? NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW())
                        : NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx();
                    auto result = dataQuery.Execute(transaction).GetValueSync();

                    if (multistageTx) {
                        if (!result.IsSuccess()) {
                            return result;
                        }
                        return result.GetTransaction()->Commit().GetValueSync();
                    } else {
                        return result;
                    }
                }
            );
        };

        {
            auto result = action();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto result = db.GetSession().GetValueSync().GetSession().DropTable("/Root/KeyValue").ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto desc = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .AddNullableColumn("Value2", EPrimitiveType::String)
                .SetPrimaryKeyColumns({"Key"})
                .Build();

            auto result = db.GetSession().GetValueSync().GetSession().CreateTable("/Root/KeyValue",
                std::move(desc)).GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto result = action();

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(InvalidationAfterDropCreateTable2) {
        CheckInvalidationAfterDropCreateTable2(false, false);
    }

    Y_UNIT_TEST(InvalidationAfterDropCreateTable2MultiStageTx) {
        CheckInvalidationAfterDropCreateTable2(true, false);
    }

    Y_UNIT_TEST(InvalidationAfterDropCreateTable2NoEffects) {
        CheckInvalidationAfterDropCreateTable2(false, true);
    }

    Y_UNIT_TEST(InvalidationAfterDropCreateTable2MultiStageTxNoEffects) {
        CheckInvalidationAfterDropCreateTable2(true, true);
    }

    Y_UNIT_TEST(CreateTableWithDefaultSettings) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitioningBySize";
        auto query = TStringBuilder() << R"(
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            const auto& partSettings = describe.GetTableDescription().GetPartitioningSettings();
            UNIT_ASSERT(partSettings.GetPartitioningBySize().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningBySize().value(), false);
            UNIT_ASSERT(partSettings.GetPartitioningByLoad().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningByLoad().value(), false);
        }
    }

    void AlterTableSetttings(
            NYdb::NTable::TSession& session, const TString& tableName,
            const THashMap<TString, TString>& settings, bool compat,
            EStatus expectedStatus = EStatus::SUCCESS, const TString& expectedMessage = {}) {

        auto query = TStringBuilder()
            << "--!syntax_v1" << Endl
            << "ALTER TABLE `" << tableName << "` ";

        if (compat) {
            query << "SET (";
        }

        bool needComma = false;
        for (const auto& [key, value] : settings) {
            if (needComma) {
                query << ",";
            }

            needComma = true;

            if (compat) {
                query << key << "=" << value;
            } else {
                query << " SET " << key << " " << value;
            }
        }

        if (compat) {
            query << ")";
        }

        const auto result = session.ExecuteSchemeQuery(query << ";").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToString());
        if (expectedMessage) {
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), expectedMessage, "Unexpected error message");
        }
    }

    void CreateTableWithCompactionPolicy(bool compat) {
        TKikimrRunner kikimr = TKikimrRunner();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithCompactionPolicy";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                COMPACTION_POLICY = "compaction2"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable()
                .GetPartitionConfig().GetCompactionPolicy().GetGeneration().size(), 2);
        }

        AlterTableSetttings(session, tableName, {{"COMPACTION_POLICY", "\"default\""}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable()
                .GetPartitionConfig().GetCompactionPolicy().GetGeneration().size(), 3);
        }
    }

    Y_UNIT_TEST(CreateTableWithCompactionPolicyUncompat) {
        CreateTableWithCompactionPolicy(false);
    }

    Y_UNIT_TEST(CreateTableWithCompactionPolicyCompat) {
        CreateTableWithCompactionPolicy(true);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitionBy) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionBy";
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 Uint64,
                Key3 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2, Key3),
                PARTITION BY (Key1, Key2, Key3, Value)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "\"Partition by\" contains more columns than primary key does",
                "Unexpected error message");
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 Uint64,
                Key3 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2, Key3),
                PARTITION BY (Key1, Key3, Key2)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "\"Partition by\" doesn't match primary key",
                "Unexpected error message");
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 Uint64,
                Key3 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2, Key3),
                PARTITION BY (Key1, Key2)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "\"Partition by\" is not supported yet",
                "Unexpected error message");
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 Uint64,
                Key3 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2, Key3),
                PARTITION BY (Key1, Key2, Key3)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    void CreateAndAlterTableWithPartitioningBySize(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitioningBySize";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            const auto& partSettings = describe.GetTableDescription().GetPartitioningSettings();
            UNIT_ASSERT(partSettings.GetPartitioningBySize().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningBySize().value(), true);
            UNIT_ASSERT(partSettings.GetPartitioningByLoad().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningByLoad().value(), false);
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetMinPartitionsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitionSizeMb(), 2048);
        }

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_BY_SIZE", "DISABLED"}}, compat);
        {
            TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            const auto& partSettings = describe.GetTableDescription().GetPartitioningSettings();
            UNIT_ASSERT(partSettings.GetPartitioningBySize().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningBySize().value(), false);
            UNIT_ASSERT(partSettings.GetPartitioningByLoad().has_value());
            UNIT_ASSERT_VALUES_EQUAL(partSettings.GetPartitioningByLoad().value(), false);
        }
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitioningBySizeUncompat) {
        CreateAndAlterTableWithPartitioningBySize(false);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitioningBySizeCompat) {
        CreateAndAlterTableWithPartitioningBySize(true);
    }

    void CreateAndAlterTableWithPartitionSize(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionSize";
        auto queryCreate1 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 0
            );)";
        auto resultCreate1 = session.ExecuteSchemeQuery(queryCreate1).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultCreate1.GetStatus(), EStatus::GENERIC_ERROR, resultCreate1.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultCreate1.GetIssues().ToString(), "Can't set preferred partition size to 0",
            "Unexpected error message");

        auto queryCreate2 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
            );)";
        auto resultCreate2 = session.ExecuteSchemeQuery(queryCreate2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultCreate2.GetStatus(), EStatus::SUCCESS, resultCreate2.GetIssues().ToString());

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            size_t sizeToSplit = describeResult->Record.GetPathDescription().GetTable()
                .GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit();
            UNIT_ASSERT_VALUES_EQUAL(sizeToSplit, 1000 * 1024 * 1024);
        }

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_PARTITION_SIZE_MB", "0"}}, compat,
            EStatus::GENERIC_ERROR, "Can't set preferred partition size to 0");

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_BY_SIZE", "DISABLED"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            size_t sizeToSplit = describeResult->Record.GetPathDescription().GetTable()
                .GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit();
            UNIT_ASSERT_VALUES_EQUAL(sizeToSplit, 0);
        }

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_PARTITION_SIZE_MB", "500"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            size_t sizeToSplit = describeResult->Record.GetPathDescription().GetTable()
                .GetPartitionConfig().GetPartitioningPolicy().GetSizeToSplit();
            UNIT_ASSERT_VALUES_EQUAL(sizeToSplit, 500 * 1024 * 1024);
        }
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitionSizeUncompat) {
        CreateAndAlterTableWithPartitionSize(false);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitionSizeCompat) {
        CreateAndAlterTableWithPartitionSize(true);
    }

    Y_UNIT_TEST_TWIN(RenameTable, ColumnTable) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            TString query = ToString(R"(
            --!syntax_v1
            CREATE TABLE `/Root/table` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            )")
            + (ColumnTable ? TString("WITH (STORE = COLUMN)") : "");
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/table` RENAME TO `/Root/moved`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/moved").GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `moved` RENAME TO `/Root/table`
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/table").GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/second` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            )" + (ColumnTable ? TString("WITH (STORE = COLUMN)") : "");
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `table` RENAME TO `/Root/moved`;
            ALTER TABLE `/Root/second` RENAME TO `movedsecond`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            {
                auto describeResult = session.DescribeTable("/Root/moved").GetValueSync();
                UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            }
            {
                auto describeResult = session.DescribeTable("/Root/movedsecond").GetValueSync();
                UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            }
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/moved` RENAME TO `/Root/table`;
            ALTER TABLE `/Root/movedsecond` RENAME TO `/Root/second`;
            )";

            const auto result = session.ExecuteSchemeQuery(query << ";").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/table` RENAME TO `/Root/second`;
            )";

            const auto result = session.ExecuteSchemeQuery(query << ";").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `/Root/second`;
            ALTER TABLE `/Root/table` RENAME TO `/Root/second`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            {
                auto describeResult = session.DescribeTable("/Root/second").GetValueSync();
                UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            }

            {
                auto describeResult = session.DescribeTable("/Root/table").GetValueSync();
                UNIT_ASSERT_C(!describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            }
        }

    }

    void CreateAndAlterTableWithPartitioningByLoad(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitioningByLoad";
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_BY_LOAD = ENABLED
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            bool enabled = describeResult->Record.GetPathDescription().GetTable()
                    .GetPartitionConfig().GetPartitioningPolicy().GetSplitByLoadSettings().GetEnabled();
            UNIT_ASSERT_VALUES_EQUAL(enabled, true);
        }

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_BY_LOAD", "DISABLED"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            bool enabled = describeResult->Record.GetPathDescription().GetTable()
                    .GetPartitionConfig().GetPartitioningPolicy().GetSplitByLoadSettings().GetEnabled();
            UNIT_ASSERT_VALUES_EQUAL(enabled, false);
        }

        AlterTableSetttings(session, tableName, {{"AUTO_PARTITIONING_BY_LOAD", "ENABLED"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            bool enabled = describeResult->Record.GetPathDescription().GetTable()
                    .GetPartitionConfig().GetPartitioningPolicy().GetSplitByLoadSettings().GetEnabled();
            UNIT_ASSERT_VALUES_EQUAL(enabled, true);
        }
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitioningByLoadUncompat) {
        CreateAndAlterTableWithPartitioningByLoad(false);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithPartitioningByLoadCompat) {
        CreateAndAlterTableWithPartitioningByLoad(true);
    }

    void CreateAndAlterTableWithMinMaxPartitions(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithMinMaxPartitions";
        auto queryCreate1 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 0,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 100
            );)";
        auto resultCreate1 = session.ExecuteSchemeQuery(queryCreate1).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultCreate1.GetStatus(), EStatus::GENERIC_ERROR, resultCreate1.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultCreate1.GetIssues().ToString(), "Can't set min partition count to 0",
            "Unexpected error message");

        auto queryCreate2 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 100
            );)";
        auto resultCreate2 = session.ExecuteSchemeQuery(queryCreate2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultCreate2.GetStatus(), EStatus::SUCCESS, resultCreate2.GetIssues().ToString());

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetPartitioningPolicy().GetMinPartitionsCount(), 10);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetPartitioningPolicy().GetMaxPartitionsCount(), 100);
        }

        AlterTableSetttings(session, tableName, {
            {"AUTO_PARTITIONING_MIN_PARTITIONS_COUNT", "20"},
            {"AUTO_PARTITIONING_MAX_PARTITIONS_COUNT", "0"}
        }, compat, EStatus::GENERIC_ERROR, "Can't set max partition count to 0");

        AlterTableSetttings(session, tableName, {
            {"AUTO_PARTITIONING_MIN_PARTITIONS_COUNT", "20"},
            {"AUTO_PARTITIONING_MAX_PARTITIONS_COUNT", "50"}
        }, compat);

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetPartitioningPolicy().GetMinPartitionsCount(), 20);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetPartitioningPolicy().GetMaxPartitionsCount(), 50);
        }
    }

    Y_UNIT_TEST(CreateAndAlterTableWithMinMaxPartitionsUncompat) {
        CreateAndAlterTableWithMinMaxPartitions(false);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithMinMaxPartitionsCompat) {
        CreateAndAlterTableWithMinMaxPartitions(true);
    }

    void CreateAndAlterTableWithBloomFilter(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithBloomFilter";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                KEY_BLOOM_FILTER = ENABLED
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetEnableFilterByKey(), true);
        }

        AlterTableSetttings(session, tableName, {{"KEY_BLOOM_FILTER", "DISABLED"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetEnableFilterByKey(), false);
        }

        AlterTableSetttings(session, tableName, {{"KEY_BLOOM_FILTER", "ENABLED"}}, compat);
        {
            auto describeResult = kikimr.GetTestClient().Ls(tableName);
            UNIT_ASSERT_VALUES_EQUAL(describeResult->Record.GetPathDescription().GetTable().GetPartitionConfig()
                .GetEnableFilterByKey(), true);
        }
    }

    Y_UNIT_TEST(CreateAndAlterTableWithBloomFilterUncompat) {
        CreateAndAlterTableWithBloomFilter(false);
    }

    Y_UNIT_TEST(CreateAndAlterTableWithBloomFilterCompat) {
        CreateAndAlterTableWithBloomFilter(true);
    }

    // --- Helpers shared by the row-table prefix bloom filter tests below ---

    // The table's persisted partition config (carries ByKeyFilterPrefixes and EnableFilterByKey).
    static NKikimrSchemeOp::TPartitionConfig BloomFilterPartitionConfig(TKikimrRunner& kikimr, const TString& path = "/Root/T") {
        return kikimr.GetTestClient().Ls(path)->Record.GetPathDescription().GetTable().GetPartitionConfig();
    }

    // Run a scheme query, asserting it succeeds.
    static void BloomSchemeOk(NYdb::NTable::TSession& session, const TString& query) {
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    // Run a scheme query, asserting it fails. When `status` is given, the exact code must match.
    static void BloomSchemeFails(NYdb::NTable::TSession& session, const TString& query, std::optional<EStatus> status = {}) {
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        if (status) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), *status, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DataShardBloomFilterIndex) {
        auto serverSettings = TKikimrSettings();
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // CREATE TABLE with two bloom filters at different prefix lengths
        BloomSchemeOk(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/T` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1),
                INDEX idx_bloom2 LOCAL USING bloom_filter ON (Key1, Key2)
            );
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        }

        // KEY_BLOOM_FILTER = DISABLED disables all bloom filters on the table
        AlterTableSetttings(session, "/Root/T", {{"KEY_BLOOM_FILTER", "DISABLED"}}, false);
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetEnableFilterByKey(), false);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 0);
        }

        // ALTER TABLE ADD INDEX accumulates bloom filter prefixes one by one
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1);
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        }

        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bloom2 LOCAL USING bloom_filter ON (Key1, Key2);
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        }

        // Each bloom filter is now a named TTableIndex scheme object, so adding a second index
        // over the same PK prefix as an existing one is rejected (duplicate column set).
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bloom3 LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0.05);
        )");

        // DROP INDEX by name removes both the scheme object and the engine ByKeyFilterPrefix.
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T` DROP INDEX idx_bloom1;
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            // only prefix 2 (idx_bloom2) remains
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 2);
        }

        // After dropping the prefix-1 index, the same prefix can be re-added with a new FPP.
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bloom3 LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0.05);
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
            UNIT_ASSERT_DOUBLES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.05, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        }

        // KEY_BLOOM_FILTER = DISABLED clears all bloom filters including ByKeyFilterPrefixes
        AlterTableSetttings(session, "/Root/T", {{"KEY_BLOOM_FILTER", "DISABLED"}}, false);
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetEnableFilterByKey(), false);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 0);
        }

        // Non-prefix columns must be rejected.
        // Key2 alone is not a prefix of (Key1, Key2)
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bad LOCAL USING bloom_filter ON (Key2);
        )", EStatus::GENERIC_ERROR);
        // (Key2, Key1) is not a prefix of (Key1, Key2)
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bad LOCAL USING bloom_filter ON (Key2, Key1);
        )", EStatus::GENERIC_ERROR);
        // data_columns are not supported for local bloom filter index
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bad LOCAL USING bloom_filter ON (Key1) COVER (Value);
        )", EStatus::GENERIC_ERROR);
        // false_positive_probability must be in (0, 1)
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bad LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0);
        )", EStatus::BAD_REQUEST);
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
            ADD INDEX idx_bad LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=1);
        )", EStatus::BAD_REQUEST);
        // Mixing a LocalBloomFilter index with a regular secondary index in a single ALTER TABLE
        // The bloom path and the BuildOperation path are dispatched mutually exclusively.
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T`
                ADD INDEX idx_bloom_mix LOCAL USING bloom_filter ON (Key1),
                ADD INDEX idx_global_mix GLOBAL ON (Value);
        )", EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST(DataShardBloomFilterIndexSchemeObject) {
        // A row-table prefix bloom filter is mirrored as a named TTableIndex scheme object while the
        // engine keeps its length-only ByKeyFilterPrefix. From a single CREATE, verify every
        // observable of that mirror: schemeshard children, DescribeTable (no double-listing) and
        // SHOW CREATE rendering; then that DROP INDEX by name removes both the object and the prefix.
        auto serverSettings = TKikimrSettings();
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // idx_bloom1 carries an explicit FPP; idx_bloom2 leaves it default (unspecified).
        BloomSchemeOk(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/T` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0.03),
                INDEX idx_bloom2 LOCAL USING bloom_filter ON (Key1, Key2)
            );
        )");

        // (1) Both bloom filters are TTableIndex scheme objects (children of the table), and the
        // engine artifact (ByKeyFilterPrefixes) is present.
        auto pathType = [&](const TString& path) {
            return kikimr.GetTestClient().Ls(path)->Record.GetPathDescription().GetSelf().GetPathType();
        };
        UNIT_ASSERT_VALUES_EQUAL(pathType("/Root/T/idx_bloom1"), NKikimrSchemeOp::EPathTypeTableIndex);
        UNIT_ASSERT_VALUES_EQUAL(pathType("/Root/T/idx_bloom2"), NKikimrSchemeOp::EPathTypeTableIndex);
        UNIT_ASSERT_VALUES_EQUAL(BloomFilterPartitionConfig(kikimr).ByKeyFilterPrefixesSize(), 2);

        // (2) DescribeTable lists each named bloom filter exactly once (the per-index engine prefix
        // must NOT also synthesize an "idx_bloom_<N>" entry for a prefix backed by a scheme object).
        // The explicit FPP is preserved; the unspecified one is left unset, NOT surfaced as a default.
        {
            auto describe = session.DescribeTable("/Root/T").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto indexes = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 2u);

            THashSet<TString> seen;
            for (const auto& index : indexes) {
                UNIT_ASSERT_C(seen.emplace(index.GetIndexName()).second,
                    "index listed more than once: " << index.GetIndexName());
                UNIT_ASSERT_VALUES_EQUAL(index.GetIndexType(), EIndexType::LocalBloomFilter);
                const auto& settings = std::get<TLocalBloomFilterSettings>(index.GetIndexSettings());
                if (index.GetIndexName() == "idx_bloom1") {
                    UNIT_ASSERT(settings.FalsePositiveProbability.has_value());
                    UNIT_ASSERT_DOUBLES_EQUAL(*settings.FalsePositiveProbability, 0.03, 1e-9);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(index.GetIndexName(), "idx_bloom2");
                    UNIT_ASSERT(!settings.FalsePositiveProbability.has_value());
                }
            }
        }

        // (3) SHOW CREATE TABLE renders each named bloom filter as a LOCAL index.
        {
            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = qSession.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/T`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(showResult.GetStatus(), EStatus::SUCCESS, showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());

            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("idx_bloom1") && createText.Contains("idx_bloom2"),
                "SHOW CREATE should list both bloom indexes, got: " << createText);
            UNIT_ASSERT_C(createText.Contains("LOCAL USING bloom_filter"),
                "SHOW CREATE should render the bloom filter index clause, got: " << createText);
        }

        // (4) DROP INDEX by name removes both the scheme object and the engine prefix.
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T` DROP INDEX idx_bloom1;
        )");
        {
            auto cfg = BloomFilterPartitionConfig(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(cfg.ByKeyFilterPrefixesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cfg.GetByKeyFilterPrefixes(0).GetPrefixLength(), 2);
        }
    }

    Y_UNIT_TEST(DataShardBloomFilterIndexDropLast) {
        // Dropping the *last* prefix bloom index makes ByKeyFilterPrefixes empty. The schemeshard
        // clears its config and the alter still reaches the datashard, which must drop its engine
        // filter (previously it kept a stale filter because an empty prefix list looked like
        // "no change"). The table must remain fully queryable, and a bloom index can be re-added.
        auto serverSettings = TKikimrSettings();
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        BloomSchemeOk(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/T` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1)
            );
        )");
        UNIT_ASSERT_VALUES_EQUAL(BloomFilterPartitionConfig(kikimr).ByKeyFilterPrefixesSize(), 1);

        // Write data so the drop alter must actually be applied by the datashard engine.
        {
            auto r = queryClient.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (Key1, Key2, Value) VALUES
                    (1u, 1u, "a"), (2u, 2u, "b"), (3u, 3u, "c");
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        }

        // Drop the only bloom index -> ByKeyFilterPrefixes becomes empty.
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T` DROP INDEX idx_bloom1;
        )");
        UNIT_ASSERT_VALUES_EQUAL(BloomFilterPartitionConfig(kikimr).ByKeyFilterPrefixesSize(), 0);

        // Table stays correct after the engine filter is cleared.
        {
            auto r = queryClient.ExecuteQuery(R"(
                SELECT Value FROM `/Root/T` WHERE Key1 = 2u AND Key2 = 2u;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
            CompareYson(R"([[["b"]]])", FormatResultSetYson(r.GetResultSet(0)));
        }

        // A bloom index can be re-added after the table had none (engine re-enables the filter).
        BloomSchemeOk(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T` ADD INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1);
        )");
        UNIT_ASSERT_VALUES_EQUAL(BloomFilterPartitionConfig(kikimr).ByKeyFilterPrefixesSize(), 1);
    }

    Y_UNIT_TEST(DataShardBloomFilterIndexCreateBadPrefix) {
        // CREATE-time validation: bloom filter columns must be a left prefix of the primary key,
        // because the named scheme object stores the columns while the engine prefix is length-only.
        auto serverSettings = TKikimrSettings();
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Key2 alone is not a left prefix of (Key1, Key2).
        BloomSchemeFails(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/Bad1` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bad LOCAL USING bloom_filter ON (Key2)
            );
        )");

        // (Key2, Key1) is not a left prefix of (Key1, Key2).
        BloomSchemeFails(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/Bad2` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bad LOCAL USING bloom_filter ON (Key2, Key1)
            );
        )");

        // Two bloom indexes over the same PK prefix collapse to one engine prefix -> rejected.
        BloomSchemeFails(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/Bad3` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_a LOCAL USING bloom_filter ON (Key1),
                INDEX idx_b LOCAL USING bloom_filter ON (Key1)
            );
        )");
    }

    Y_UNIT_TEST(DataShardBloomFilterIndexFlagOff) {
        // With EnableLocalIndexAsSchemeObject OFF, a row-table bloom filter index drives only the
        // engine ByKeyFilterPrefixes (unchanged legacy behavior) and is NOT registered as a named
        // TTableIndex scheme object, so DROP INDEX by name is rejected.
        auto serverSettings = TKikimrSettings();
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(false);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        BloomSchemeOk(session, R"(
            --!syntax_v1
            CREATE TABLE `/Root/T` (
                Key1 Uint64,
                Key2 Uint64,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1)
            );
        )");

        // Engine prefix present, but no TTableIndex scheme object child on the schemeshard.
        auto pathDescr = kikimr.GetTestClient().Ls("/Root/T")->Record.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(pathDescr.GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pathDescr.GetTable().TableIndexesSize(), 0);
        for (const auto& child : pathDescr.GetChildren()) {
            UNIT_ASSERT_VALUES_UNEQUAL(child.GetPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        }

        // No scheme object => DROP INDEX by name cannot resolve it.
        BloomSchemeFails(session, R"(
            --!syntax_v1
            ALTER TABLE `/Root/T` DROP INDEX idx_bloom1;
        )");
    }

    void CreateTableWithReadReplicas(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithReadReplicas";
        {
            auto queryCreate = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "SOME_AZ:2"
            );)";
            auto resultCreate = session.ExecuteSchemeQuery(queryCreate).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(resultCreate.GetStatus(), EStatus::GENERIC_ERROR, resultCreate.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(resultCreate.GetIssues().ToString(),
                "Specifying read replicas count for each AZ in cluster is not supported yet",
                "Unexpected error message");
        }
        {
            auto queryCreate = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "VLA: 2, MAN:1 "
            );)";
            auto resultCreate = session.ExecuteSchemeQuery(queryCreate).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(resultCreate.GetStatus(), EStatus::GENERIC_ERROR, resultCreate.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(resultCreate.GetIssues().ToString(),
                "Specifying read replicas count for each AZ in cluster is not supported yet",
                "Unexpected error message");
        }
        {
            auto queryCreate = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "any_az:1"
            );)";
            auto resultCreate = session.ExecuteSchemeQuery(queryCreate).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(resultCreate.GetStatus(), EStatus::SUCCESS, resultCreate.GetIssues().ToString());
        }

        {
            const auto tableDesc = session.DescribeTable(tableName).GetValueSync().GetTableDescription();
            const auto readReplicasSettings = tableDesc.GetReadReplicasSettings();
            UNIT_ASSERT(readReplicasSettings);
            UNIT_ASSERT(readReplicasSettings->GetMode() == NYdb::NTable::TReadReplicasSettings::EMode::AnyAz);
            UNIT_ASSERT_VALUES_EQUAL(readReplicasSettings->GetReadReplicasCount(), 1);
        }

        AlterTableSetttings(session, tableName, {{"READ_REPLICAS_SETTINGS", "\"PER_AZ:2\""}}, compat);
        {
            const auto tableDesc = session.DescribeTable(tableName).GetValueSync().GetTableDescription();
            const auto readReplicasSettings = tableDesc.GetReadReplicasSettings();
            UNIT_ASSERT(readReplicasSettings);
            UNIT_ASSERT(readReplicasSettings->GetMode() == NYdb::NTable::TReadReplicasSettings::EMode::PerAz);
            UNIT_ASSERT_VALUES_EQUAL(readReplicasSettings->GetReadReplicasCount(), 2);
        }
    }

    Y_UNIT_TEST(CreateTableWithReadReplicasUncompat) {
        CreateTableWithReadReplicas(false);
    }

    Y_UNIT_TEST(CreateTableWithReadReplicasCompat) {
        CreateTableWithReadReplicas(true);
    }

    void CreateTableWithTtlSettings(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithTtlSettings";

        auto createTable = [&](const TString& ttlSettings, EStatus expectedStatus = EStatus::SUCCESS, const TString& expectedMessage = {}) {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Uint64,
                    Ts Timestamp,
                    StringValue String,
                    Uint32Value Uint32,
                    Uint64Value Uint64,
                    DyNumberValue DyNumber,
                    PRIMARY KEY (Key)
                ) WITH (
                    TTL = )" << ttlSettings << R"(
                ))";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToString());
            if (expectedMessage) {
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), expectedMessage, "Unexpected error message");
            }
        };

        createTable(R"(DateTime::IntervalFromDays(1) ON Ts)", EStatus::GENERIC_ERROR, "Literal of Interval type is expected for TTL");

        createTable(R"("P1D" ON Ts)", EStatus::GENERIC_ERROR, "Literal of Interval type is expected for TTL");

        createTable(R"(Interval("-P1D") ON Ts)", EStatus::GENERIC_ERROR, "Interval value cannot be negative");

        createTable(R"(Interval("P1D") ON CreatedAt)", EStatus::SCHEME_ERROR, "Cannot enable TTL on unknown column");

        createTable(R"(Interval("P1D") ON StringValue)", EStatus::SCHEME_ERROR, "Unsupported column type");

        createTable(R"(Interval("P1D") ON Uint32Value)", EStatus::SCHEME_ERROR, "'ValueSinceUnixEpochModeSettings' should be specified");
        createTable(R"(Interval("P1D") ON Uint64Value)", EStatus::SCHEME_ERROR, "'ValueSinceUnixEpochModeSettings' should be specified");
        createTable(R"(Interval("P1D") ON DyNumberValue)", EStatus::SCHEME_ERROR, "'ValueSinceUnixEpochModeSettings' should be specified");

        createTable(R"(Interval("P1D") ON Ts)");
        {
            auto result = kikimr.GetTestClient().Ls(tableName);
            const auto& table = result->Record.GetPathDescription().GetTable();
            UNIT_ASSERT(table.HasTTLSettings());

            const auto& ttl = table.GetTTLSettings();
            UNIT_ASSERT(ttl.HasEnabled());
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), "Ts");
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 86'400);
        }

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER TABLE `)" << tableName << R"(` RESET (TTL);)";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = kikimr.GetTestClient().Ls(tableName);
            const auto& table = result->Record.GetPathDescription().GetTable();
            UNIT_ASSERT(table.HasTTLSettings());

            const auto& ttl = table.GetTTLSettings();
            UNIT_ASSERT(ttl.HasDisabled());
        }

        AlterTableSetttings(session, tableName, {{"TTL", R"(DateTime::IntervalFromDays(1) ON Ts)"}}, compat,
            EStatus::GENERIC_ERROR, "Literal of Interval type is expected for TTL");

        AlterTableSetttings(session, tableName, {{"TTL", R"("-P1D" ON Ts)"}}, compat,
            EStatus::GENERIC_ERROR, "Literal of Interval type is expected for TTL");

        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("-P1D") ON Ts)"}}, compat,
            EStatus::GENERIC_ERROR, "Interval value cannot be negative");

        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON CreatedAt)"}}, compat,
            EStatus::BAD_REQUEST, "Cannot enable TTL on unknown column");

        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON StringValue)"}}, compat,
            EStatus::BAD_REQUEST, "Unsupported column type");

        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON Uint32Value)"}}, compat,
            EStatus::BAD_REQUEST, "'ValueSinceUnixEpochModeSettings' should be specified");
        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON Uint64Value)"}}, compat,
            EStatus::BAD_REQUEST, "'ValueSinceUnixEpochModeSettings' should be specified");
        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON DyNumberValue)"}}, compat,
            EStatus::BAD_REQUEST, "'ValueSinceUnixEpochModeSettings' should be specified");

        AlterTableSetttings(session, tableName, {{"TTL", R"(Interval("P0D") ON Ts)"}}, compat);
        {
            auto result = kikimr.GetTestClient().Ls(tableName);
            const auto& table = result->Record.GetPathDescription().GetTable();
            UNIT_ASSERT(table.HasTTLSettings());

            const auto& ttl = table.GetTTLSettings();
            UNIT_ASSERT(ttl.HasEnabled());
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), "Ts");
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 0);
        }

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER TABLE `)" << tableName << R"(` DROP COLUMN Ts;)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Can't drop TTL column", result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER TABLE `)" << tableName << R"(` RESET (TTL);)";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER TABLE `)" << tableName << R"(` DROP COLUMN Ts;)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateTableWithTtlSettingsUncompat) {
        CreateTableWithTtlSettings(false);
    }

    Y_UNIT_TEST(CreateTableWithTtlSettingsCompat) {
        CreateTableWithTtlSettings(true);
    }

    void CreateTableWithTtlOnIntColumn(TValueSinceUnixEpochModeSettings::EUnit unit) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithTtlSettings";

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                IntColumn Uint64,
                PRIMARY KEY (Key)
            ) WITH (
                TTL = Interval("P1D") ON IntColumn AS )" << unit << R"(
            ))";
        {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetTtlSettings()->GetValueSinceUnixEpoch().GetColumnUnit(), unit);
        }
    }

    Y_UNIT_TEST(CreateTableWithTtlOnIntColumn) {
        const auto cases = TVector<TValueSinceUnixEpochModeSettings::EUnit>{
            TValueSinceUnixEpochModeSettings::EUnit::Seconds,
            TValueSinceUnixEpochModeSettings::EUnit::MilliSeconds,
            TValueSinceUnixEpochModeSettings::EUnit::MicroSeconds,
            TValueSinceUnixEpochModeSettings::EUnit::NanoSeconds,
        };

        for (auto unit : cases) {
            CreateTableWithTtlOnIntColumn(unit);
        }
    }

    Y_UNIT_TEST(CreateTableWithTtlOnDatetime64Column) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableTableDatetime64(true);

        auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);

        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithTtlSettings";

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Datetime64Column Datetime64,
                PRIMARY KEY (Key)
            ) WITH (
                TTL = Interval("P1D") ON Datetime64Column
            ))";
            Cerr << query << Endl;
        {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    void CreateTableWithUniformPartitions(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithUniformPartitions";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                UNIFORM_PARTITIONS = 4
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName,
            NYdb::NTable::TDescribeTableSettings().WithTableStatistics(true)).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetPartitionsCount(), 4);

        AlterTableSetttings(session, tableName, {{"UNIFORM_PARTITIONS", "8"}}, compat,
            EStatus::GENERIC_ERROR, "UNIFORM_PARTITIONS alter is not supported");
    }

    Y_UNIT_TEST(CreateTableWithUniformPartitionsUncompat) {
        CreateTableWithUniformPartitions(false);
    }

    Y_UNIT_TEST(CreateTableWithUniformPartitionsCompat) {
        CreateTableWithUniformPartitions(true);
    }

    // KIKIMR-25849: partition_count must be filled without requesting
    // table stats or shard boundaries
    Y_UNIT_TEST(DescribeTablePartitionCount) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/DescribeTablePartitionCount";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                UNIFORM_PARTITIONS = 4
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        // No extra options: partition_count must still be present
        {
            auto describeResult = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            const auto& proto = NYdb::TProtoAccessor::GetProto(describeResult.GetTableDescription());
            UNIT_ASSERT_VALUES_EQUAL(proto.partition_count(), 4);
        }

        // With table statistics: the legacy TableStats.partitions must match
        {
            auto describeResult = session.DescribeTable(tableName,
                NYdb::NTable::TDescribeTableSettings().WithTableStatistics(true)).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetPartitionsCount(), 4);
        }
    }

    void CreateTableWithPartitionAtKeysSimple(bool compat) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionAtKeysSimple";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 String,
                Value String,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = (10, 100, 1000, 10000)
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName,
            TDescribeTableSettings().WithTableStatistics(true).WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetPartitionsCount(), 5);

        auto extractValue = [](const TValue& val) {
            auto parser = TValueParser(val);
            parser.OpenTuple();
            UNIT_ASSERT(parser.TryNextElement());
            return parser.GetOptionalUint64().value();
        };

        const std::vector<TKeyRange>& keyRanges = describeResult.GetTableDescription().GetKeyRanges();

        size_t n = 0;
        const std::vector<ui64> expectedRanges = { 10ul, 100ul, 1000ul, 10000ul };

        for (const auto& range : keyRanges) {
            if (n == 0) {
                UNIT_ASSERT(!range.From());
            } else {
                UNIT_ASSERT(range.From()->IsInclusive());
                auto left = extractValue(range.From()->GetValue());
                UNIT_ASSERT_VALUES_EQUAL(left, expectedRanges[n - 1]);
            }
            if (n == expectedRanges.size()) {
                UNIT_ASSERT(!range.To());
            } else {
                UNIT_ASSERT(!range.To()->IsInclusive());
                auto right = extractValue(range.To()->GetValue());
                UNIT_ASSERT_VALUES_EQUAL(right, expectedRanges[n]);
            }
            ++n;
        }

        AlterTableSetttings(session, tableName, {{"PARTITION_AT_KEYS", "(100, 500, 1000, 10000)"}}, compat,
            EStatus::GENERIC_ERROR, "PARTITION_AT_KEYS alter is not supported");
    }

    Y_UNIT_TEST(CreateTableWithPartitionAtKeysSimpleUncompat) {
        CreateTableWithPartitionAtKeysSimple(false);
    }

    Y_UNIT_TEST(CreateTableWithPartitionAtKeysSimpleCompat) {
        CreateTableWithPartitionAtKeysSimple(true);
    }

    Y_UNIT_TEST(CreateTableWithPartitionAtKeysSigned) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionAtKeysSigned";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Int64,
                Key2 String,
                Value String,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = ( 0, 10, 10000 )
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName,
            TDescribeTableSettings().WithTableStatistics(true).WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetPartitionsCount(), 4);

        auto extractValue = [](const TValue& val) {
            auto parser = TValueParser(val);
            parser.OpenTuple();
            UNIT_ASSERT(parser.TryNextElement());
            return parser.GetOptionalInt64().value();
        };

        const std::vector<TKeyRange>& keyRanges = describeResult.GetTableDescription().GetKeyRanges();

        size_t n = 0;
        const std::vector<i64> expectedRanges = { 0l, 10l, 10000l };

        for (const auto& range : keyRanges) {
            if (n == 0) {
                UNIT_ASSERT(!range.From());
            } else {
                UNIT_ASSERT(range.From()->IsInclusive());
                auto left = extractValue(range.From()->GetValue());
                UNIT_ASSERT_VALUES_EQUAL(left, expectedRanges[n - 1]);
            }
            if (n == expectedRanges.size()) {
                UNIT_ASSERT(!range.To());
            } else {
                UNIT_ASSERT(!range.To()->IsInclusive());
                auto right = extractValue(range.To()->GetValue());
                UNIT_ASSERT_VALUES_EQUAL(right, expectedRanges[n]);
            }
            ++n;
        }
    }

    Y_UNIT_TEST(CreateTableWithPartitionAtKeysComplex) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionAtKeysComplex";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key1 Uint64,
                Key2 String,
                Value String,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = ((10), (100, "123"), (1000, "cde"))
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName,
            TDescribeTableSettings().WithTableStatistics(true).WithKeyShardBoundary(true)).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetPartitionsCount(), 4);

        auto extractValue = [](const TValue& val) {
            auto parser = TValueParser(val);
            parser.OpenTuple();
            UNIT_ASSERT(parser.TryNextElement());
            ui64 pk1 = parser.GetOptionalUint64().value();
            UNIT_ASSERT(parser.TryNextElement());
            auto pk2 = parser.GetOptionalString();
            return std::pair<ui64, std::optional<std::string>>(pk1, pk2);
        };

        const std::vector<TKeyRange>& keyRanges = describeResult.GetTableDescription().GetKeyRanges();

        size_t n = 0;
        const std::vector<std::pair<ui64, TString>> expectedRanges = {
            { 10ul, "" },
            { 100ul, "123" },
            { 1000ul, "cde" }
        };

        for (const auto& range : keyRanges) {
            if (n == 0) {
                UNIT_ASSERT(!range.From());
            } else {
                UNIT_ASSERT(range.From()->IsInclusive());
                const auto& [pk1, pk2] = extractValue(range.From()->GetValue());
                const auto& [expectedPk1, expectedPk2] = expectedRanges[n - 1];

                UNIT_ASSERT_VALUES_EQUAL(pk1, expectedPk1);
                if (pk2.has_value()) {
                    UNIT_ASSERT_VALUES_EQUAL(pk2.value(), expectedPk2);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL("", expectedPk2);
                }
            }
            if (n == expectedRanges.size()) {
                UNIT_ASSERT(!range.To());
            } else {
                UNIT_ASSERT(!range.To()->IsInclusive());
                const auto&[pk1, pk2] = extractValue(range.To()->GetValue());
                const auto&[expectedPk1, expectedPk2] = expectedRanges[n];

                UNIT_ASSERT_VALUES_EQUAL(pk1, expectedPk1);
                if (pk2.has_value()) {
                    UNIT_ASSERT_VALUES_EQUAL(pk2.value(), expectedPk2);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL("", expectedPk2);
                }
            }
            ++n;
        }
    }

    Y_UNIT_TEST(CreateTableWithWrongPartitionAtKeys) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/TableWithWrongPartitionAtKeysComplex` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                PARTITION_AT_KEYS = ((10), (100, "123"), (1000, "cde"))
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "Partition at keys has 2 key values while there are only 1 key columns", "Unexpected error message");
    }

    Y_UNIT_TEST(CreateTableWithNullPartitionAtKeys) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/TableWithNullPartitionAtKeys` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                PARTITION_AT_KEYS = (NULL)
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "Partition at keys boundary can't be NULL", "Unexpected error message");
    }

    Y_UNIT_TEST(CreateTableWithNullBoundaryComponentInCompositePartitionAtKeys) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/TableWithNullBoundaryComponentPartitionAtKeys` (
                Key Uint64,
                SubKey Uint64,
                Value String,
                PRIMARY KEY (Key, SubKey)
            )
            WITH (
                PARTITION_AT_KEYS = ((10, 20), (NULL, 30))
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "Partition at keys boundary can't be NULL", "Unexpected error message");
    }

    struct testData {
        TString condition;
        ui64 resultRows;
        ui64 touchedPartitions;
    };

    void uuidInsertAndCheck(TSession &session, TString tableName, TVector<testData> expectedPartitions) {
        TVector<TString> uuids {
                {"AAAAAA00-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA11-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA22-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA33-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA44-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA55-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA66-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA77-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA88-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAA99-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAAAA-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAABB-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAACC-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAADD-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAAEE-0000-458F-ABE9-4A0CD520903B"},
                {"AAAAAAFF-0000-458F-ABE9-4A0CD520903B"},
        };
        {
            TStringBuilder builder;
            builder << "REPLACE INTO `" << tableName << "` (Key, Value) VALUES ";
            for (ui32 i = 0; i < uuids.size() - 1; ++i) {
                builder << "(Uuid(\"" << uuids[i] << "\"), " << i << "),";
            }
            builder << "(Uuid(\"" << uuids[uuids.size() - 1] << "\"), " << uuids.size() - 1 << ");";
            TString query = builder;

            auto replaceResult = session.ExecuteDataQuery(query,
                                                          TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(replaceResult.GetStatus(), EStatus::SUCCESS,
                                       replaceResult.GetIssues().ToString());
        }

        for (auto &test: expectedPartitions) {
            TString query = Sprintf("SELECT Key as cnt from `%s` WHERE %s;", tableName.data(), test.condition.data());

            NYdb::NTable::TExecDataQuerySettings execSettings;
            execSettings.CollectQueryStats(ECollectQueryStatsMode::Profile);

            auto selectResult = session.ExecuteDataQuery(query,
                                                         TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(),
                                                         execSettings).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(selectResult.GetStatus(), EStatus::SUCCESS,
                                       selectResult.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL(selectResult.GetResultSets().size(), 1);

            auto& stats = NYdb::TProtoAccessor::GetProto(*selectResult.GetStats());
            UNIT_ASSERT_VALUES_EQUAL(selectResult.GetResultSet(0).RowsCount(), test.resultRows);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).table_access(0).partitions_count(), test.touchedPartitions);
        }
    }

    Y_UNIT_TEST(CreateTableWithPartitionAtKeysUuid) {
        TKikimrSettings kikimrSettings;
        TKikimrRunner kikimr(kikimrSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionAtKeysSimpleUuid";

        {
            auto builder = TTableBuilder()
                    .AddNonNullableColumn("Key", EPrimitiveType::Uuid)
                    .AddNullableColumn("Value", EPrimitiveType::Int32)
                    .SetPrimaryKeyColumn("Key");

            // Ordering is not lexicographic as UUID is stored in binary form with the following byte order
            // from original hex pairs: [3 2 1 0 5 4 7 6 8 9 a b c d e f]
            // String UUID (with spaces added) 00 11 22 33-44 55-66 77-88 99-AA BB CC DD EE FF
            // becomes                         33 22 11 00 55 44 77 66 88 99 AA BB CC DD EE FF
            const TVector <TUuidValue> expectedRanges = {
                    TUuidValue("FFFFFF11-C00F-458F-ABE9-4A0CD520903B"),
                    TUuidValue("FFFFFFDD-AF48-428B-9D13-893C220118C4")
            };
            auto explicitPartitions = TExplicitPartitions();
            for (ui32 i = 0; i < expectedRanges.size(); i++) {
                explicitPartitions.AppendSplitPoints(
                        TValueBuilder().BeginTuple().AddElement()
                                .OptionalUuid(expectedRanges[i]).EndTuple().Build()
                );
            }
            auto result = session.CreateTable(tableName,
                                              builder.Build(),
                                              TCreateTableSettings()
                                                      .PartitioningPolicy(TPartitioningPolicy().ExplicitPartitions(explicitPartitions))
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        // See comment above for comparison explanation.
        TVector<testData> inputs = {
                {"Key > Cast(\"00000000-FFFF-FFFF-ABE9-4A0CD520903B\" as Uuid)",16, 3},
                {"Key > Cast(\"FFFFFF11-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 14, 2},
                {"Key < Cast(\"FFFFFF11-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 2, 1}
        };
        uuidInsertAndCheck(session, tableName, inputs);
    }

    Y_UNIT_TEST(CreateTableWithUniformPartitionsUuid) {
        TKikimrSettings kikimrSettings;
        TKikimrRunner kikimr(kikimrSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPartitionAtKeysSimpleUuid";

        {
            auto builder = TTableBuilder()
                    .AddNonNullableColumn("Key", EPrimitiveType::Uuid)
                    .AddNullableColumn("Value", EPrimitiveType::Int32)
                    .SetPrimaryKeyColumn("Key");

            auto result = session.CreateTable(tableName,
                                              builder.Build(),
                                              TCreateTableSettings()
                                                  .PartitioningPolicy(TPartitioningPolicy().UniformPartitions(4))
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        // See comment above for comparison explanation.
        TVector<testData> inputs = {
                {"Key > Cast(\"00000000-FFFF-FFFF-ABE9-4A0CD520903B\" as Uuid)",16, 4},
                {"Key < Cast(\"0000003F-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 4, 1},
                {"Key < Cast(\"0000007F-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 8, 2},
                {"Key < Cast(\"000000BF-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 12, 3},
                {"Key < Cast(\"000000FF-C00F-458F-ABE9-4A0CD520903B\" as Uuid)", 15, 4}
        };
        uuidInsertAndCheck(session, tableName, inputs);
    }

    Y_UNIT_TEST_TWIN(CreateTableWithFamiliesRegular, UseQueryService) {
        TKikimrRunner kikimr; // EnableTableCacheModes should be enabled by default
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        TString tableName = "/Root/TableWithFamiliesRegular";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32 FAMILY Family2,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "off",
                     CACHE_MODE = "regular"
                ),
                FAMILY Family2 ()
            );)";
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName, NYdb::NTable::TDescribeTableSettings()).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        const auto& columnFamilies = describeResult.GetTableDescription().GetColumnFamilies();
        UNIT_ASSERT_VALUES_EQUAL(columnFamilies.size(), 3);
        for (const auto& family : columnFamilies) {
            if (family.GetName() == "Family1") {
                UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::None);
                UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::Regular);
            } else {
                UNIT_ASSERT(family.GetName() == "default" || family.GetName() == "Family2");
            }
        }
    }

    Y_UNIT_TEST(CreateFamilyWithCompressionLevel) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithCompressionLevel";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName
                                      << R"(` (
                Key Uint64,
                Value1 String,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "lz4",
                     COMPRESSION_LEVEL = 5
                ),
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Field `COMPRESSION_LEVEL` is not supported for OLTP tables", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(AlterCompressionLevelInColumnFamily) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithCompressionLevel";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName
                                      << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "lz4"
                ),
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto queryAlter = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(`
                ALTER FAMILY Family1 SET COMPRESSION_LEVEL 5;)";
        auto resultAlter = session.ExecuteSchemeQuery(queryAlter).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultAlter.GetStatus(), EStatus::BAD_REQUEST, resultAlter.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultAlter.GetIssues().ToString(), "Field `COMPRESSION_LEVEL` is not supported for OLTP tables", resultAlter.GetIssues().ToString());
    }

    Y_UNIT_TEST(AddColumnFamilyWithCompressionLevel) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithCompressionLevel";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName
                                      << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "lz4"
                ),
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto queryAlter = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(`
                ADD FAMILY Family2 (
                     DATA = "test",
                     COMPRESSION = "lz4",
                     COMPRESSION_LEVEL = 5
                );)";
        auto resultAlter = session.ExecuteSchemeQuery(queryAlter).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultAlter.GetStatus(), EStatus::BAD_REQUEST, resultAlter.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultAlter.GetIssues().ToString(), "Field `COMPRESSION_LEVEL` is not supported for OLTP tables", resultAlter.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CreateFamilyWithCacheModeFeatureDisabled, UseQueryService) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableTableCacheModes(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        TString tableName = "/Root/TableWithWithCacheMode";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     CACHE_MODE = "in_memory"
                ),
            );)";
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Setting cache_mode is not allowed", result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(AlterCacheModeInColumnFamilyFeatureDisabled, UseQueryService) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableTableCacheModes(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        TString tableName = "/Root/TableWithWithCacheMode";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test"
                ),
            );)";
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto queryAlter = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` ALTER FAMILY Family1 SET CACHE_MODE "in_memory";)";
        auto resultAlter = ExecuteGeneric<UseQueryService>(queryClient, session, queryAlter);
        UNIT_ASSERT_VALUES_EQUAL_C(resultAlter.GetStatus(), EStatus::GENERIC_ERROR, resultAlter.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultAlter.GetIssues().ToString(), "Setting cache_mode is not allowed", resultAlter.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(AddColumnFamilyWithCacheModeFeatureDisabled, UseQueryService) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableTableCacheModes(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        TString tableName = "/Root/TableWithWithCacheMode";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 Uint32,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test"
                ),
            );)";
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto queryAlter = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(`
                ADD FAMILY Family2 (
                     DATA = "test",
                     CACHE_MODE = "in_memory"
                );)";
        auto resultAlter = ExecuteGeneric<UseQueryService>(queryClient, session, queryAlter);
        UNIT_ASSERT_VALUES_EQUAL_C(resultAlter.GetStatus(), EStatus::GENERIC_ERROR, resultAlter.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(resultAlter.GetIssues().ToString(), "Setting cache_mode is not allowed", resultAlter.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CreateTableWithDefaultFamily, UseQueryService) {
        TKikimrRunner kikimr; // EnableTableCacheModes should be enabled by default
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        TString tableName = "/Root/TableWithDefaultFamily";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                Value2 String,
                PRIMARY KEY (Key),
                FAMILY default (
                     DATA = "test",
                     COMPRESSION = "lz4",
                     CACHE_MODE = "in_memory"
                ),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "off",
                     CACHE_MODE = "regular"
                )
            );)";
        auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto describeResult = session.DescribeTable(tableName, NYdb::NTable::TDescribeTableSettings()).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            const auto& columnFamilies = describeResult.GetTableDescription().GetColumnFamilies();
            UNIT_ASSERT_VALUES_EQUAL(columnFamilies.size(), 2);
            for (const auto& family : columnFamilies) {
                if (family.GetName() == "Family1") {
                    UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::None);
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::Regular);
                } else {
                    UNIT_ASSERT(family.GetName() == "default");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::LZ4);
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::InMemory);
                }
            }
        }

        auto queryAlter1 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(`
                ADD FAMILY  Family2 (
                     DATA = "test",
                     COMPRESSION = "off",
                     CACHE_MODE = "regular"
                ),
                ADD COLUMN Value3 Uint32 FAMILY Family1,
                ADD COLUMN Value4 Uint32 FAMILY Family2,
                DROP COLUMN Value2,
                ALTER COLUMN Value1 SET FAMILY Family2,
                ALTER FAMILY Family1 SET COMPRESSION "LZ4",
                ALTER FAMILY Family1 SET CACHE_MODE "in_memory";)";
        auto resultAlter1 = ExecuteGeneric<UseQueryService>(queryClient, session, queryAlter1);
        UNIT_ASSERT_VALUES_EQUAL_C(resultAlter1.GetStatus(), EStatus::SUCCESS, resultAlter1.GetIssues().ToString());

        {
            auto describeResult = session.DescribeTable(tableName, NYdb::NTable::TDescribeTableSettings()).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
            const auto& columnFamilies = describeResult.GetTableDescription().GetColumnFamilies();
            UNIT_ASSERT_VALUES_EQUAL(columnFamilies.size(), 3);
            for (const auto& family : columnFamilies) {
                if (family.GetName() == "Family1") {
                    UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::LZ4);
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::InMemory);
                } else if (family.GetName() == "Family2") {
                    UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::None);
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::Regular);
                } else {
                    UNIT_ASSERT(family.GetName() == "default");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetData(), "test");
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCompression().value(), EColumnFamilyCompression::LZ4);
                    UNIT_ASSERT_VALUES_EQUAL(family.GetCacheMode().value(), EColumnFamilyCacheMode::InMemory);
                }
            }
            const auto& columns = describeResult.GetTableDescription().GetColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            for (const auto& column : columns) {
                UNIT_ASSERT_C(column.Name == "Key" || column.Name == "Value1"
                    || column.Name == "Value3" || column.Name == "Value4", column.Name);
            }
        }
    }

    Y_UNIT_TEST(CreateTableWithStoreExternalBlobs) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnablePublicApiExternalBlobs(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithStoreExternalBlobs";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE_EXTERNAL_BLOBS = ENABLED,
                EXTERNAL_DATA_CHANNELS_COUNT = 7
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        UNIT_ASSERT(describeResult.GetTableDescription().GetStorageSettings().GetStoreExternalBlobs().value_or(false));
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetStorageSettings().GetExternalDataChannelsCount().value(), 7);
    }

    Y_UNIT_TEST(CreateAndAlterTableComplex) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/TableToAlter` (
                Key Uint64,
                Value1 String FAMILY Family1,
                PRIMARY KEY (Key),
                FAMILY Family1 (
                     DATA = "test",
                     COMPRESSION = "off"
                ),
                FAMILY Family2 (
                     DATA = "test",
                     COMPRESSION = "lz4"
                )
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto queryAddColumn = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/TableToAlter` ADD COLUMN Value2 Uint32 FAMILY Family2;)";
        auto resultAddColumn = session.ExecuteSchemeQuery(queryAddColumn).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultAddColumn.GetStatus(), EStatus::SUCCESS, resultAddColumn.GetIssues().ToString());

        auto queryDropColumn = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `/Root/TableToAlter` DROP COLUMN Value2;)";
        auto resultDropColumn = session.ExecuteSchemeQuery(queryDropColumn).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(resultDropColumn.GetStatus(), EStatus::SUCCESS, resultDropColumn.GetIssues().ToString());
    }

    Y_UNIT_TEST(AddDropColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            ALTER TABLE `/Root/KeyValue` ADD Value2 String;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable("/Root/KeyValue").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describeResult.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetColumns().size(), 3);

        result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            ALTER TABLE `/Root/KeyValue` DROP Value;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        describeResult = session.DescribeTable("/Root/KeyValue").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describeResult.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTableDescription().GetColumns().size(), 2);
    }

    Y_UNIT_TEST(DropKeyColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            ALTER TABLE `/Root/KeyValue` DROP Key;
        )").ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);

        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::CORE_TYPE_ANN));
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::DEFAULT_ERROR));
    }

    Y_UNIT_TEST(DropIndexDataColumn) {
        auto setting = NKikimrKqp::TKqpSetting();
        TKikimrRunner kikimr({setting});
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        const TString query1(R"(
            ALTER TABLE `/Root/SecondaryWithDataColumns` DROP COLUMN Value;
        )");

        auto result = session.ExecuteSchemeQuery(
            query1)
        .ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(PathWithNoRoot) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            CREATE TABLE `/TablePathWithNoRoot` (
                Id Uint32,
                Value String,
                PRIMARY KEY (Id)
            );
        )").ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);

        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::CORE_EXEC));
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::DEFAULT_ERROR));
    }

    Y_UNIT_TEST(CreateTableWithDecimalColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto createAndCheck = [&](ui32 precision, ui32 scale) {
            TString tableName = TStringBuilder() << "/Root/TableWithDecimalColumn" << precision << scale;
            auto createQuery = TStringBuilder() << Sprintf(R"(
            CREATE TABLE `%s` (
                Key Uint64,
                Value Decimal(%u,%u),
                PRIMARY KEY (Key)
            );)", tableName.c_str(), precision, scale);
            auto createResult = session.ExecuteSchemeQuery(createQuery).GetValueSync();

            if (precision == 0) {
                UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::GENERIC_ERROR, createResult.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(createResult.GetIssues().ToString(), "Invalid decimal precision", createResult.GetIssues().ToString());
                return;
            }
            if (precision == 33) {
                UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::GENERIC_ERROR, createResult.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(createResult.GetIssues().ToString(), "Invalid decimal parameters", createResult.GetIssues().ToString());
                return;
            }
            if (precision == 36) {
                UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::GENERIC_ERROR, createResult.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(createResult.GetIssues().ToString(), "Invalid decimal precision", createResult.GetIssues().ToString());
                return;
            }
            if (precision == 999) {
                UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::GENERIC_ERROR, createResult.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(createResult.GetIssues().ToString(), " Invalid decimal precision", createResult.GetIssues().ToString());
                return;
            }

            UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::SUCCESS, createResult.GetIssues().ToString());

            TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            auto tableDesc = describe.GetTableDescription();
            std::vector<TTableColumn> columns = tableDesc.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
            TType valueType = columns[1].Type;
            TTypeParser parser(valueType);
            auto optionalKind = parser.GetKind();
            UNIT_ASSERT_EQUAL(optionalKind, TTypeParser::ETypeKind::Optional);
            parser.OpenOptional();
            auto kind = parser.GetKind();
            UNIT_ASSERT_EQUAL(kind, TTypeParser::ETypeKind::Decimal);
            TDecimalType decimalType = parser.GetDecimal();
            UNIT_ASSERT_VALUES_EQUAL(decimalType.Precision, precision);
            UNIT_ASSERT_VALUES_EQUAL(decimalType.Scale, scale);
        };

        createAndCheck(0, 0);
        createAndCheck(1, 0);
        createAndCheck(2, 1);
        createAndCheck(22, 9);
        createAndCheck(35, 10);
        createAndCheck(22, 20);
        createAndCheck(33, 34);
        createAndCheck(36, 35);
        createAndCheck(999, 99);
    }

    Y_UNIT_TEST(CreateTableWithPgColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto createAndCheck = [&](const TString& typeName) {
            TString tableName = TStringBuilder() << "/Root/TableWithPgColumn_" << typeName;
            auto createQuery = TStringBuilder() << Sprintf(R"(
            CREATE TABLE `%s` (
                Key Uint64,
                Value %s,
                PRIMARY KEY (Key)
            );)", tableName.c_str(), typeName.c_str());
            auto createResult = session.ExecuteSchemeQuery(createQuery).GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::SUCCESS, createResult.GetIssues().ToString());

            TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            auto tableDesc = describe.GetTableDescription();
            std::vector<TTableColumn> columns = tableDesc.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
            TType valueType = columns[1].Type;
            TTypeParser parser(valueType);
            auto kind = parser.GetKind();
            UNIT_ASSERT_EQUAL(kind, TTypeParser::ETypeKind::Pg);
            const auto& pgType = parser.GetPg();
            UNIT_ASSERT_VALUES_EQUAL(pgType.TypeName, typeName);
        };

        createAndCheck("pgbool");
        createAndCheck("pgint2");
        createAndCheck("pgint4");
        createAndCheck("pgint8");
        createAndCheck("pgnumeric");
        createAndCheck("pgfloat4");
        createAndCheck("pgfloat8");
        createAndCheck("pgtext");
        createAndCheck("pgjson");
        createAndCheck("pgtimestamp");
        createAndCheck("pgvarchar");
    }

    void AlterTableAddIndex(EIndexTypeSql type) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_DEBUG);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        if (type == EIndexTypeSql::GlobalVectorKMeansTree) {
            // Delete old rows from CreateSampleTables() that don't have valid vector format
            {
                auto result = session.ExecuteDataQuery("DELETE FROM `Test`;", TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            // Insert properly formatted vector data (uint8, dim=3)
            // \x02 = EFormat::Uint8Vector as last byte of each string
            // Note: must use regular string literals (not raw R"(...)") so \x02 is interpreted as byte value
            {
                TString query = "REPLACE INTO `Test` (Group, Name, Amount, Comment) VALUES\n"
                    "    (1u, \"Jac\x02\", 100500ul, \"Jus\x02\"),\n"
                    "    (3u, \"Har\x02\", 5600ul,   \"Not\x02\"),\n"
                    "    (3u, \"Jos\x02\", 8202ul,   \"Ver\x02\"),\n"
                    "    (3u, \"Ann\x02\", 887773ul, \"Jus\x02\"),\n"
                    "    (4u, \"Hug\x02\", 77,       \"Bos\x02\");";
                auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
        } else {
            CreateSampleTablesWithIndex(session);
        }

        const auto typeStr = IndexTypeSqlString(type).data();
        const auto subtypeStr = (type == EIndexTypeSql::GlobalVectorKMeansTree
            ? "USING vector_kmeans_tree" : "");
        const auto withStr = (type == EIndexTypeSql::GlobalVectorKMeansTree
            ? "WITH (similarity=inner_product, vector_type=uint8, vector_dimension=3, levels=1, clusters=2)" : "");

        // Non-covered index, single column
        {
            auto status = session.ExecuteSchemeQuery(Sprintf(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` ADD INDEX NameIndex %s %s ON (Name) %s;
            )", typeStr, subtypeStr, withStr)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();

            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "NameIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), IndexTypeSqlToIndexType(type));
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);

            if (type == EIndexTypeSql::GlobalVectorKMeansTree) {
                const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.back().GetIndexSettings()).Settings;
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, TVectorIndexSettings::EMetric::InnerProduct);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, TVectorIndexSettings::EVectorType::Uint8);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 3); // test names are all 4 bytes

                describe = session.DescribeTable(TString{"/Root/Test/NameIndex/"} + NTableIndex::NKMeans::LevelTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/NameIndex/"} + NTableIndex::NKMeans::PostingTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            }
        }

        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` DROP INDEX NameIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 0);
        }

        // Non-covered index, multiple columns
        {
            auto status = session.ExecuteSchemeQuery(Sprintf(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` ADD INDEX CommentIndex %s %s ON (Group, Comment) %s;
            )", typeStr, subtypeStr, withStr)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();

            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "CommentIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), IndexTypeSqlToIndexType(type));
            std::vector<std::string> indexColumns{"Group", "Comment"};
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns(), indexColumns);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);

            if (type == EIndexTypeSql::GlobalVectorKMeansTree) {
                const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.back().GetIndexSettings()).Settings;
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, TVectorIndexSettings::EMetric::InnerProduct);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, TVectorIndexSettings::EVectorType::Uint8);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 3); // test names are all 4 bytes

                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::LevelTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::PostingTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::PrefixTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            }
        }

        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` DROP INDEX CommentIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 0);
        }

        // Covered index, single column
        {
            auto status = session.ExecuteSchemeQuery(Sprintf(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` ADD INDEX NameIndex %s %s ON (Name) COVER (Amount) %s;
            )", typeStr, subtypeStr, withStr)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "NameIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), IndexTypeSqlToIndexType(type));
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 1);

            if (type == EIndexTypeSql::GlobalVectorKMeansTree) {
                const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.back().GetIndexSettings()).Settings;
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, TVectorIndexSettings::EMetric::InnerProduct);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, TVectorIndexSettings::EVectorType::Uint8);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 3); // test names are all 4 bytes

                describe = session.DescribeTable(TString{"/Root/Test/NameIndex/"} + NTableIndex::NKMeans::LevelTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/NameIndex/"} + NTableIndex::NKMeans::PostingTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
           }
        }

        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` DROP INDEX NameIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 0);
        }

        // Covered index, multiple columns
        {
            auto status = session.ExecuteSchemeQuery(Sprintf(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` ADD INDEX CommentIndex %s %s ON (Group, Comment) COVER (Amount) %s;
            )", typeStr, subtypeStr, withStr)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "CommentIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), IndexTypeSqlToIndexType(type));
            std::vector<std::string> indexColumns{"Group", "Comment"};
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns(), indexColumns);
            std::vector<std::string> dataColumns{"Amount"};
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns(), dataColumns);

            if (type == EIndexTypeSql::GlobalVectorKMeansTree) {
                const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.back().GetIndexSettings()).Settings;
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, TVectorIndexSettings::EMetric::InnerProduct);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, TVectorIndexSettings::EVectorType::Uint8);
                UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 3); // test names are all 4 bytes

                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::LevelTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::PostingTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
                describe = session.DescribeTable(TString{"/Root/Test/CommentIndex/"} + NTableIndex::NKMeans::PrefixTable).GetValueSync();
                UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            }
        }

        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/Test` DROP INDEX CommentIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/Test").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 0);
        }
    }

    Y_UNIT_TEST(AlterTableAddImplicitSyncIndex) {
        AlterTableAddIndex(EIndexTypeSql::Global);
    }

    Y_UNIT_TEST(AlterTableAddExplicitSyncIndex) {
        AlterTableAddIndex(EIndexTypeSql::GlobalSync);
    }

    Y_UNIT_TEST(AlterTableAddExplicitAsyncIndex) {
        AlterTableAddIndex(EIndexTypeSql::GlobalAsync);
    }

    Y_UNIT_TEST(AlterTableAddExplicitSyncVectorKMeansTreeIndex) {
        AlterTableAddIndex(EIndexTypeSql::GlobalVectorKMeansTree);
    }

    Y_UNIT_TEST_TWIN(AlterTableAlterIndex, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        constexpr int minPartitionsCount = 10;
        {
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(R"(
                        ALTER TABLE `/Root/SecondaryKeys` ALTER INDEX Index SET AUTO_PARTITIONING_MIN_PARTITIONS_COUNT %d;
                    )", minPartitionsCount
                )
            );
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto describe = session.DescribeTable("/Root/SecondaryKeys/Index/indexImplTable").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto indexDesc = describe.GetTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPartitioningSettings().GetMinPartitionsCount(), minPartitionsCount);
        }

        constexpr int partitionSizeMb = 555;
        {
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(R"(
                        ALTER TABLE `/Root/SecondaryKeys` ALTER INDEX Index SET AUTO_PARTITIONING_PARTITION_SIZE_MB %d;
                    )", partitionSizeMb
                )
            );
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto describe = session.DescribeTable("/Root/SecondaryKeys/Index/indexImplTable").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto indexDesc = describe.GetTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPartitioningSettings().GetPartitionSizeMb(), partitionSizeMb);
        }

        constexpr TStringBuf readReplicasModeAsString = "PER_AZ";
        constexpr auto readReplicasMode = NYdb::NTable::TReadReplicasSettings::EMode::PerAz;
        constexpr ui64 readReplicasCount = 1;
        {
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(R"(
                        ALTER TABLE `/Root/SecondaryKeys` ALTER INDEX Index SET READ_REPLICAS_SETTINGS "%s:%)" PRIu64 R"(";
                    )", readReplicasModeAsString.data(), readReplicasCount
                )
            );
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto describe = session.DescribeTable("/Root/SecondaryKeys/Index/indexImplTable").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto indexDesc = describe.GetTableDescription();
            UNIT_ASSERT(indexDesc.GetReadReplicasSettings());
            UNIT_ASSERT(indexDesc.GetReadReplicasSettings()->GetMode() == readReplicasMode);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetReadReplicasSettings()->GetReadReplicasCount(), readReplicasCount);
        }
    }

    void CreateTestTableWithVectorIndex(TSession& session) {
        TString create_index_query = R"(
            --!syntax_v1
            CREATE TABLE `/Root/TestTable` (
                Key Uint64,
                Embedding String,
                PRIMARY KEY (Key),
                INDEX vector_idx
                    GLOBAL USING vector_kmeans_tree
                    ON (Embedding)
                    WITH (similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2)
            );
        )";
        auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(AlterTableAlterVectorIndex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        CreateTestTableWithVectorIndex(session);
        {
            auto describe = session.DescribeTable("/Root/TestTable/vector_idx/indexImplPostingTable").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto indexDesc = describe.GetTableDescription();
            constexpr int defaultPartitionSizeMb = 2048;
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPartitioningSettings().GetPartitionSizeMb(), defaultPartitionSizeMb);
        }
        {
            auto result = session.ExecuteSchemeQuery(R"(
                        ALTER TABLE `/Root/TestTable` ALTER INDEX vector_idx SET AUTO_PARTITIONING_MIN_PARTITIONS_COUNT 1;
                    )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Only index with one impl table is supported", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AlterTableAlterMissedIndex) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);
        {
            auto result = session.ExecuteSchemeQuery(R"(
                        ALTER TABLE `/Root/SecondaryKeys` ALTER INDEX WrongIndexName SET AUTO_PARTITIONING_MIN_PARTITIONS_COUNT 1;
                    )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Unknown index name: WrongIndexName", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(AlterIndexImplTable, VectorIndex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAccessToIndexImplTables(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        kikimr.GetTestClient().GrantConnect("user@builtin");
        kikimr.GetTestServer().GetRuntime()->GetAppData().AdministrationAllowedSIDs.emplace_back("root@builtin");

        auto adminSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .AuthToken("root@builtin")).CreateSession().GetValueSync().GetSession();

        const char *tablePath, *implTablePath;
        if (VectorIndex) {
            CreateTestTableWithVectorIndex(adminSession);
            tablePath = "/Root/TestTable";
            implTablePath = "/Root/TestTable/vector_idx/indexImplLevelTable";
        }
        else {
            CreateSampleTablesWithIndex(adminSession);
            tablePath = "/Root/SecondaryKeys";
            implTablePath = "/Root/SecondaryKeys/Index/indexImplTable";
        }

        // a user which does not have any implicit permissions
        auto userSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .AuthToken("user@builtin")).CreateSession().GetValueSync().GetSession();

        constexpr int minPartitionsCount = 10;
        auto setPartitioningQuery = [&]() {
            return userSession.ExecuteSchemeQuery(Sprintf(R"(
                    ALTER TABLE `%s` SET AUTO_PARTITIONING_MIN_PARTITIONS_COUNT %d;
                )", implTablePath, minPartitionsCount)).ExtractValueSync();
        };
        constexpr int replicasCount = 3;
        auto setReplicasQuery = [&]() {
            return userSession.ExecuteSchemeQuery(Sprintf(R"(
                    ALTER TABLE `%s` SET READ_REPLICAS_SETTINGS "PER_AZ:%d";
                )", implTablePath, replicasCount)).ExtractValueSync();
        };
        auto setForbiddenSettingsQuery = [&]() {
            return userSession.ExecuteSchemeQuery(Sprintf(R"(
                    ALTER TABLE `%s` SET KEY_BLOOM_FILTER ENABLED;
                )", implTablePath)).ExtractValueSync();
        };
        auto addColumnQuery = [&]() {
            return userSession.ExecuteSchemeQuery(Sprintf(R"(
                    ALTER TABLE `%s` ADD COLUMN column1 Uint64;
                )", implTablePath)).ExtractValueSync();
        };

        // try altering indexImplTable without ALTER SCHEMA permission
        {
            auto result = setPartitioningQuery();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "it does not exist or you do not have access permissions",
                result.GetIssues().ToString()
            );
        }
        {
            auto result = setReplicasQuery();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "it does not exist or you do not have access permissions",
                result.GetIssues().ToString()
            );
        }

        // grant necessary permission
        Grant(adminSession, "DESCRIBE SCHEMA", tablePath, "user@builtin");
        Grant(adminSession, "ALTER SCHEMA", tablePath, "user@builtin");

        // alter indexImplTable
        {
            auto result = setPartitioningQuery();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto result = setReplicasQuery();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        // check result
        {
            auto describe = userSession.DescribeTable(implTablePath).ExtractValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto tableDesc = describe.GetTableDescription();

            UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetPartitioningSettings().GetMinPartitionsCount(), minPartitionsCount);

            const auto readReplicasSettings = tableDesc.GetReadReplicasSettings();
            UNIT_ASSERT(readReplicasSettings);
            UNIT_ASSERT(readReplicasSettings->GetMode() == NYdb::NTable::TReadReplicasSettings::EMode::PerAz);
            UNIT_ASSERT_VALUES_EQUAL(readReplicasSettings->GetReadReplicasCount(), replicasCount);
        }


        // try altering non-partitioning setting of indexImplTable as non-superuser
        {
            auto result = setForbiddenSettingsQuery();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "path is not a common path",
                result.GetIssues().ToString()
            );
        }
        // try add column to indexImplTable as non-superuser
        {
            auto result = addColumnQuery();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "path is not a common path",
                result.GetIssues().ToString()
            );
        }

        // become superuser
        kikimr.GetTestServer().GetRuntime()->GetAppData().AdministrationAllowedSIDs.emplace_back("user@builtin");

        // alter non-partitioning setting of indexImplTable as superuser
        {
            auto result = setForbiddenSettingsQuery();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        // try add column to indexImplTable as superuser
        {
            auto result = addColumnQuery();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "Adding or dropping columns in index table is not supported",
                result.GetIssues().ToString()
            );
        }
    }

    Y_UNIT_TEST(AlterIndexImplTableUsingPublicAPI) {
        TKikimrRunner kikimr;
        kikimr.GetTestClient().GrantConnect("user@builtin");

        auto adminSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(adminSession);

        auto grantPermissions = [&adminSession](const char* permissions, const char* path, const char* user) {
            auto grantQuery = Sprintf(R"(
                    GRANT %s ON `%s` TO `%s`;
                )",
                permissions, path, user
            );
            auto result = adminSession.ExecuteSchemeQuery(grantQuery).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            // It was discovered that TModifyACL scheme operation returns successfully without waiting for
            // SchemeBoard replicas to acknowledge the path updates. This can cause the SchemeCache to reply
            // with outdated entries, even if the SyncVersion flag is enabled.
            // For more details, please refer to the PR description of this change.
            Sleep(TDuration::MilliSeconds(300));
        };

        // a user which does not have any implicit permissions
        auto userClient = NYdb::NTable::TTableClient(kikimr.GetDriver(), NYdb::NTable::TClientSettings()
            .AuthToken("user@builtin")
        );
        auto userSession = userClient.CreateSession().GetValueSync().GetSession();

        constexpr int minPartitionsCount = 10;
        auto tableSettings = NYdb::NTable::TAlterTableSettings()
            .BeginAlterPartitioningSettings()
                .SetMinPartitionsCount(minPartitionsCount)
            .EndAlterPartitioningSettings();

        // try altering indexImplTable without ALTER SCHEMA permission
        {
            auto result = userSession.AlterTable("/Root/SecondaryKeys/Index/indexImplTable", tableSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAUTHORIZED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "Error: Access denied for user@builtin on path /Root/SecondaryKeys/Index/indexImplTable",
                result.GetIssues().ToString()
            );
        }
        // grant necessary permission
        {
            grantPermissions("ALTER SCHEMA", "/Root/SecondaryKeys", "user@builtin");
            auto result = userSession.AlterTable("/Root/SecondaryKeys/Index/indexImplTable", tableSettings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        // check result
        {
            grantPermissions("DESCRIBE SCHEMA", "/Root/SecondaryKeys", "user@builtin");
            auto describe = userSession.DescribeTable("/Root/SecondaryKeys/Index/indexImplTable").ExtractValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            auto indexDesc = describe.GetTableDescription();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPartitioningSettings().GetMinPartitionsCount(), minPartitionsCount);
        }

        // try altering non-partitioning setting of indexImplTable as non-superuser
        auto forbiddenSettings = NYdb::NTable::TAlterTableSettings().SetCompactionPolicy("default");
        {
            auto result = userSession.AlterTable("/Root/SecondaryKeys/Index/indexImplTable", forbiddenSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "Error: Check failed: path: '/Root/SecondaryKeys/Index/indexImplTable', error: path is not a common path",
                result.GetIssues().ToString()
            );
        }
        // become superuser
        {
            kikimr.GetTestServer().GetRuntime()->GetAppData().AdministrationAllowedSIDs.emplace_back("user@builtin");
            auto result = userSession.AlterTable("/Root/SecondaryKeys/Index/indexImplTable", forbiddenSettings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CopyIndexImplTable, EnableAccessToIndexImplTables) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAccessToIndexImplTables(EnableAccessToIndexImplTables);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        CreateSampleTablesWithIndex(session);
        TString implTablePath = "/Root/SecondaryKeys/Index/indexImplTable";
        TString copyImplTablePath = "/Root/CopyImplTable";

        const auto result = session.CopyTable(implTablePath, copyImplTablePath).GetValueSync();

        if (EnableAccessToIndexImplTables) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = session.DescribeTable(copyImplTablePath).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "path is not a common path",
                result.GetIssues().ToString()
            );
        }
    }

    Y_UNIT_TEST(AlterTableRenameIndex) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/SecondaryKeys` RENAME INDEX Index TO RenamedIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/SecondaryKeys").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "RenamedIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);
        }
    }

    Y_UNIT_TEST(AlterTableReplaceIndex) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        {
            TString create_index_query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/SecondaryKeys` ADD INDEX ValueIndex GLOBAL SYNC ON (`Value`);
            )";
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/SecondaryKeys` RENAME INDEX Index TO ValueIndex;
            )").ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SCHEME_ERROR, status.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateTableWithUniqConstraint) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            TString create_index_query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key),
                    INDEX uniq_value_idx GLOBAL UNIQUE SYNC ON (`Value`)
                );
            )";
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            auto indexDesc = result.GetTableDescription().GetIndexDescriptions();

            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "uniq_value_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), EIndexType::GlobalUnique);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);
        }
    }

    Y_UNIT_TEST(CreateTableWithUniqConstraintPublicApi) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddUniqueSecondaryIndex("uniq_value_idx", {"Value"});

            auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            auto indexDesc = result.GetTableDescription().GetIndexDescriptions();

            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "uniq_value_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexType(), EIndexType::GlobalUnique);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);
        }
    }

    class TKikimrRunnerWithPauseIndexBuild : public TKikimrRunner {
    public:
        static TKikimrSettings MakeSettings(bool onlineUnique = false, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
            NKikimrConfig::TFeatureFlags featureFlags;
            featureFlags.SetEnableAddUniqueIndex(true);
            featureFlags.SetEnableOnlineAddUniqueIndex(onlineUnique);

            NKikimrConfig::TAppConfig app;
            if (enableIndexStreamWrite) {
                app.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
            }

            TKikimrSettings settings(app);
            settings
                .SetFeatureFlags(featureFlags)
                .SetUseRealThreads(false);

            return settings;
        }

        TKikimrRunnerWithPauseIndexBuild(bool yqlDetailedLogging = false, bool onlineUnique = false,
            std::optional<bool> enableIndexStreamWrite = std::nullopt, bool pauseValidationResponse = false)
            : TKikimrRunner(MakeSettings(onlineUnique, enableIndexStreamWrite))
            , BuildIndexRequestPromise(NThreading::NewPromise<void>())
            , BuildIndexRequest(BuildIndexRequestPromise.GetFuture())
            , ValidateIndexRequestPromise(NThreading::NewPromise<void>())
            , ValidateIndexRequest(ValidateIndexRequestPromise.GetFuture())
            , PauseValidationResponse(pauseValidationResponse)
        {
            GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
            if (yqlDetailedLogging) {
                GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
                GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_TRACE);
                NYql::NDq::SetYqlLogLevels(NActors::NLog::PRI_TRACE);
            }

            GetTestServer().GetRuntime()->SetObserverFunc([this](TAutoPtr<IEventHandle>& event) -> NActors::TTestActorRuntimeBase::EEventAction {
                if (!BuildIndexEventIsIntercepted && event->Type == static_cast<ui32>(NKikimr::TEvDataShard::EvBuildIndexCreateRequest)) {
                    Cerr << "NKikimr::TEvDataShard::TEvBuildIndexCreateRequest is intercepted\n";
                    BuildIndexEventIsIntercepted = true;
                    BuildIndexRequestEvent.Swap(event);
                    BuildIndexRequestPromise.SetValue();
                    return NActors::TTestActorRuntimeBase::EEventAction::DROP;
                } else if (!ValidateIndexEventIsIntercepted &&
                    ((!PauseValidationResponse && event->Type == static_cast<ui32>(NKikimr::TEvDataShard::EvValidateUniqueIndexRequest)) ||
                     (PauseValidationResponse && event->Type == static_cast<ui32>(NKikimr::TEvDataShard::EvValidateUniqueIndexResponse))))
                {
                    Cerr << "NKikimr::TEvDataShard validation "
                        << (PauseValidationResponse ? "response" : "request") << " is intercepted\n";
                    ValidateIndexEventIsIntercepted = true;
                    ValidateIndexRequestEvent.Swap(event);
                    ValidateIndexRequestPromise.SetValue();
                    return NActors::TTestActorRuntimeBase::EEventAction::DROP;
                }
                return NActors::TTestActorRuntimeBase::EEventAction::PROCESS;
            });
        }

        void WaitBuildIndex() {
            BuildIndexRequest.Wait();
        }

        void ContinueBuildIndex() {
            GetTestServer().GetRuntime()->SendAsync(BuildIndexRequestEvent.Release());
        }

        void WaitValidateIndex() {
            ValidateIndexRequest.Wait();
        }

        void ContinueValidateIndex() {
            GetTestServer().GetRuntime()->SendAsync(ValidateIndexRequestEvent.Release());
        }

        ui64 GetValidateIndexTabletId() const {
            return ValidateIndexRequestEvent
                ->Get<TEvDataShard::TEvValidateUniqueIndexResponse>()->Record.GetTabletId();
        }

        void DropValidateIndexEvent() {
            ValidateIndexRequestEvent.Reset();
        }

    private:
        NThreading::TPromise<void> BuildIndexRequestPromise;
        NThreading::TFuture<void> BuildIndexRequest;
        TAutoPtr<IEventHandle> BuildIndexRequestEvent;
        bool BuildIndexEventIsIntercepted = false;

        NThreading::TPromise<void> ValidateIndexRequestPromise;
        NThreading::TFuture<void> ValidateIndexRequest;
        TAutoPtr<IEventHandle> ValidateIndexRequestEvent;
        bool ValidateIndexEventIsIntercepted = false;
        const bool PauseValidationResponse = false;
    };

    void BuildingUniqIndexAllowsTableModifications(bool sqlInterface, bool onlineBuild, std::optional<bool> enableIndexStreamWrite) {
        TKikimrRunnerWithPauseIndexBuild kikimr(false /* yqlDetailedLogging */, onlineBuild, enableIndexStreamWrite);
        kikimr.RunCall([&]
        {
            auto db = kikimr.GetTableClient();
            auto queryClient = kikimr.GetQueryClient();
            auto session = db.CreateSession().GetValueSync().GetSession();

            NYdb::TOperation::TOperationId alterOpId; // grpc
            NYdb::NQuery::TAsyncExecuteQueryResult alterTableResultFuture; // sql

            if (sqlInterface) {
                TString createQuery = R"sql(
                    CREATE TABLE `/Root/TestTable` (
                        Key Uint64,
                        Value String,
                        PRIMARY KEY (Key)
                    );
                )sql";
                auto result = queryClient.ExecuteQuery(createQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                if (!result.IsSuccess()) {
                    ythrow yexception() << "Unexpected status create table: " << result.GetStatus() << ": " << result.GetIssues().ToString();
                }

                TString alterQuery = R"sql(
                    ALTER TABLE `/Root/TestTable`
                    ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (`Value`);
                )sql";
                alterTableResultFuture = queryClient.ExecuteQuery(alterQuery, NYdb::NQuery::TTxControl::NoTx());
            } else {
                auto builder = TTableBuilder()
                    .AddNullableColumn("Key", EPrimitiveType::Uint64)
                    .AddNullableColumn("Value", EPrimitiveType::String)
                    .SetPrimaryKeyColumn("Key");

                auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
                if (!result.IsSuccess()) {
                    ythrow yexception() << "Unexpected status create table: " << result.GetStatus() << ": " << result.GetIssues().ToString();
                }

                TAlterTableSettings settings;
                settings.AppendAddIndexes(TIndexDescription(
                    "uniq_value_idx",
                    EIndexType::GlobalUnique,
                    {"Value"}
                ));
                auto op = session.AlterTableLong("/Root/TestTable", settings).ExtractValueSync();
                alterOpId = op.Id();
            }

            kikimr.WaitBuildIndex();

            for (int i = 0; i < 3; i++) {

                TString upsertQuery = R"sql(
                    UPSERT INTO `/Root/TestTable` (Key, Value) VALUES (1, "1");
                )sql";

                TString insertQuery = Sprintf(R"sql(
                    INSERT INTO `/Root/TestTable` (Key, Value) VALUES (%d, "%d");
                )sql", 2+i, 2+i);

                TString updateQuery = R"sql(
                    UPDATE `/Root/TestTable` SET Value = "11" WHERE Key = 1;
                )sql";

                TString deleteQuery = R"sql(
                    DELETE FROM `/Root/TestTable` WHERE Key = 2;
                )sql";

                TString returningQuery = R"sql(
                    REPLACE INTO `/Root/TestTable` (Key, Value) VALUES (1, "1") RETURNING Key, Value;
                )sql";

                auto modificationQueries = {
                    upsertQuery,
                    insertQuery,
                    updateQuery,
                    deleteQuery,
                    returningQuery,
                };

                for (const TString& query : modificationQueries) {
                    Cerr << "Running query:\n" << query << Endl;
                    auto result = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                    bool ok = false;
                    if (onlineBuild || i == 2) {
                        ok = (result.GetStatus() == EStatus::SUCCESS);
                    } else {
                        ok = (result.GetStatus() == EStatus::BAD_REQUEST
                            && result.GetIssues().ToString().find("Table `/Root/TestTable` modification is disabled: Unique index uniq_value_idx is under construction") != TString::npos);
                    }
                    if (!ok) {
                        Cerr << "Execute query issues. Query: " << query << Endl;
                        Cerr << "Execute issues:\n" << result.GetIssues().ToString() << Endl;
                        ythrow yexception() << "Unexpected status of modification query: " << result.GetStatus() << ": " << result.GetIssues().ToString();
                    }
                }

                auto checkBulkUpsert = [&]{
                    NYdb::TValueBuilder rows;
                    rows.BeginList();
                    rows.AddListItem()
                        .BeginStruct()
                        .AddMember("Key").Uint64(42)
                        .AddMember("Value").String("42")
                        .EndStruct();
                    rows.EndList();

                    auto bulkUpsertResult = db.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
                    if (bulkUpsertResult.IsSuccess()
                        || (bulkUpsertResult.GetStatus() == EStatus::BAD_REQUEST && bulkUpsertResult.GetIssues().ToString().find("Only async-indexed tables are supported by BulkUpsert") == TString::npos))
                    {
                        ythrow yexception() << "Unexpected status of bulk upsert: " << bulkUpsertResult.GetStatus() << ": " << bulkUpsertResult.GetIssues().ToString();
                    }
                };

                checkBulkUpsert();

                if (i == 0) {
                    kikimr.ContinueBuildIndex();
                    kikimr.WaitValidateIndex();
                } else if (i == 1) {
                    kikimr.ContinueValidateIndex();

                    // Wait for index to be built
                    if (sqlInterface) {
                        auto result = alterTableResultFuture.GetValueSync();
                        if (!result.IsSuccess()) {
                            ythrow yexception() << "Unexpected status of index build: " << result.GetStatus() << ": " << result.GetIssues().ToString();
                        }
                    } else {
                        bool ready = false;
                        TMaybe<NYdb::NTable::TBuildIndexOperation> buildOp;
                        while (!ready) {
                            Sleep(TDuration::MilliSeconds(100));
                            NYdb::NOperation::TOperationClient opClient(kikimr.GetDriver());
                            buildOp = opClient.Get<NYdb::NTable::TBuildIndexOperation>(alterOpId).GetValueSync();
                            ready = buildOp->Ready();
                        }
                        if (!buildOp->Status().IsSuccess()) {
                            ythrow yexception() << "Unexpected status of index build: " << buildOp->Status().GetStatus() << ": " << buildOp->Status().GetIssues().ToString();
                        }
                    }
                }
            }
        });
    }

    Y_UNIT_TEST_TWIN(BuildingUniqIndexDeniesTableModificationsPublicApi, EnableIndexStreamWrite) {
        BuildingUniqIndexAllowsTableModifications(false, false, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_TWIN(BuildingUniqIndexDeniesTableModificationsSql, EnableIndexStreamWrite) {
        BuildingUniqIndexAllowsTableModifications(true, false, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_TWIN(BuildingUniqIndexAllowsTableModificationsPublicApi, EnableIndexStreamWrite) {
        BuildingUniqIndexAllowsTableModifications(false, true, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_TWIN(BuildingUniqIndexAllowsTableModificationsSql, EnableIndexStreamWrite) {
        BuildingUniqIndexAllowsTableModifications(true, true, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST(OnlineUniqueValidationFailureCleansUpAndAllowsRetry) {
        TKikimrRunnerWithPauseIndexBuild kikimr(
            false /* yqlDetailedLogging */, true /* onlineUnique */, true /* enableIndexStreamWrite */);

        kikimr.RunCall([&] {
            auto queryClient = kikimr.GetQueryClient();
            auto tableClient = kikimr.GetTableClient();

            auto execute = [&](const TString& query, EStatus expected) {
                auto result = queryClient.ExecuteQuery(
                    query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                if (result.GetStatus() != expected) {
                    ythrow yexception() << "Unexpected status " << result.GetStatus()
                        << ", expected " << expected << ": " << result.GetIssues().ToString()
                        << "\nQuery:\n" << query;
                }
                return result;
            };

            execute(R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )sql", EStatus::SUCCESS);
            execute(R"sql(
                UPSERT INTO `/Root/TestTable` (Key, Value) VALUES
                    (1, "duplicate"), (2, "initial");
            )sql", EStatus::SUCCESS);

            auto firstBuild = queryClient.ExecuteQuery(R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (Value);
            )sql", NYdb::NQuery::TTxControl::NoTx());

            // The request is paused before the snapshot is created. Online mode
            // allows this conflicting row to enter the source table.
            kikimr.WaitBuildIndex();
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (3, "duplicate");
            )sql", EStatus::SUCCESS);

            kikimr.ContinueBuildIndex();
            kikimr.WaitValidateIndex();

            // A non-conflicting write at the validation boundary must survive
            // cleanup even though validation subsequently rejects the build.
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (4, "during-validation");
            )sql", EStatus::SUCCESS);
            kikimr.ContinueValidateIndex();

            auto failedBuild = firstBuild.GetValueSync();
            if (failedBuild.GetStatus() != EStatus::PRECONDITION_FAILED ||
                failedBuild.GetIssues().ToString().find("Duplicate key found") == std::string::npos)
            {
                ythrow yexception() << "Unique build must fail validation: "
                    << failedBuild.GetStatus() << ": " << failedBuild.GetIssues().ToString();
            }

            // A failed online build must not expose a partial public index and
            // must release the table for ordinary modifications.
            auto describe = tableClient.CreateSession().GetValueSync().GetSession()
                .DescribeTable("/Root/TestTable").ExtractValueSync();
            if (!describe.IsSuccess() || !describe.GetTableDescription().GetIndexDescriptions().empty()) {
                ythrow yexception() << "Failed build left a public index: "
                    << describe.GetIssues().ToString();
            }
            execute(R"sql(
                UPDATE `/Root/TestTable` SET Value = "repaired" WHERE Key = 3;
            )sql", EStatus::SUCCESS);

            // Retry after repairing the duplicate. The interception points are
            // one-shot, so this build runs to READY without timing or sleeps.
            execute(R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (Value);
            )sql", EStatus::SUCCESS);

            describe = tableClient.CreateSession().GetValueSync().GetSession()
                .DescribeTable("/Root/TestTable").ExtractValueSync();
            if (!describe.IsSuccess() || describe.GetTableDescription().GetIndexDescriptions().size() != 1 ||
                describe.GetTableDescription().GetIndexDescriptions().front().GetIndexType() != EIndexType::GlobalUnique)
            {
                ythrow yexception() << "Retried unique index is not READY/public: "
                    << describe.GetIssues().ToString();
            }

            // The recovered index enforces uniqueness, while the table remains
            // writable for a non-conflicting value.
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (5, "duplicate");
            )sql", EStatus::PRECONDITION_FAILED);
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (5, "free");
            )sql", EStatus::SUCCESS);

            auto indexed = execute(R"sql(
                SELECT Key FROM `/Root/TestTable` VIEW uniq_value_idx ORDER BY Key;
            )sql", EStatus::SUCCESS);
            NKqp::CompareYson(R"([[[1u]];[[2u]];[[3u]];[[4u]];[[5u]]])",
                FormatResultSetYson(indexed.GetResultSet(0)));
            return true;
        });
    }

    Y_UNIT_TEST(OnlineUniqueValidationRecoversAfterDataShardReboot) {
        // Intercept the response, not the request: validation has completed on
        // DataShard, but SchemeShard has not persisted the result yet.
        TKikimrRunnerWithPauseIndexBuild kikimr(
            false /* yqlDetailedLogging */, true /* onlineUnique */,
            true /* enableIndexStreamWrite */, true /* pauseValidationResponse */);

        kikimr.RunCall([&] {
            auto queryClient = kikimr.GetQueryClient();
            auto tableClient = kikimr.GetTableClient();

            auto execute = [&](const TString& query, EStatus expected) {
                auto result = queryClient.ExecuteQuery(
                    query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                if (result.GetStatus() != expected) {
                    ythrow yexception() << "Unexpected status " << result.GetStatus()
                        << ", expected " << expected << ": " << result.GetIssues().ToString()
                        << "\nQuery:\n" << query;
                }
                return result;
            };

            execute(R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )sql", EStatus::SUCCESS);
            execute(R"sql(
                UPSERT INTO `/Root/TestTable` (Key, Value) VALUES
                    (1, "a"), (2, "b"), (3, "c");
            )sql", EStatus::SUCCESS);

            auto build = queryClient.ExecuteQuery(R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (Value);
            )sql", NYdb::NQuery::TTxControl::NoTx());
            kikimr.WaitBuildIndex();
            kikimr.ContinueBuildIndex();
            kikimr.WaitValidateIndex();

            // Validation has already scanned the shadow index. A concurrent
            // distinct write is accepted and must be reflected atomically;
            // a duplicate is rejected without a partial main-table effect.
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (4, "d");
            )sql", EStatus::SUCCESS);
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (100, "a");
            )sql", EStatus::PRECONDITION_FAILED);

            // Validation has finished, but its response is still held. Reboot
            // the affected index DataShard at this exact boundary, then let
            // SchemeShard consume the already produced response and finalize
            // from persisted validation/build state.
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            const ui64 validationShard = kikimr.GetValidateIndexTabletId();
            runtime.Send(MakePipePerNodeCacheID(false), NActors::TActorId(),
                new TEvPipeCache::TEvForward(
                    new TEvents::TEvPoisonPill(), validationShard, false));
            auto afterReboot = execute(R"sql(
                SELECT COUNT(*) AS Count
                FROM `/Root/TestTable/uniq_value_idx/indexImplTable`;
            )sql", EStatus::SUCCESS);
            NKqp::CompareYson(R"([[4u]])",
                FormatResultSetYson(afterReboot.GetResultSet(0)));
            // The old response is intentionally lost. Restart recovery has
            // already produced a new response while the readiness probe drove
            // the rebooted tablet, so no stale response is replayed.
            kikimr.DropValidateIndexEvent();

            auto buildResult = build.GetValueSync();
            if (!buildResult.IsSuccess()) {
                ythrow yexception() << "Unique build did not recover after DataShard reboot: "
                    << buildResult.GetStatus() << ": " << buildResult.GetIssues().ToString();
            }

            auto describe = tableClient.CreateSession().GetValueSync().GetSession()
                .DescribeTable("/Root/TestTable").ExtractValueSync();
            if (!describe.IsSuccess() || describe.GetTableDescription().GetIndexDescriptions().size() != 1 ||
                describe.GetTableDescription().GetIndexDescriptions().front().GetIndexType() != EIndexType::GlobalUnique)
            {
                ythrow yexception() << "Recovered unique index is not public/Ready: "
                    << describe.GetIssues().ToString();
            }

            // The table is unlocked after recovery and the constraint remains
            // atomic for subsequent writes.
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (5, "e");
            )sql", EStatus::SUCCESS);
            execute(R"sql(
                INSERT INTO `/Root/TestTable` (Key, Value) VALUES (101, "b");
            )sql", EStatus::PRECONDITION_FAILED);

            const TString expectedMain =
                R"([[[1u];["a"]];[[2u];["b"]];[[3u];["c"]];[[4u];["d"]];[[5u];["e"]]])";
            auto main = execute(R"sql(
                SELECT Key, Value FROM `/Root/TestTable` ORDER BY Key;
            )sql", EStatus::SUCCESS);
            NKqp::CompareYson(expectedMain, FormatResultSetYson(main.GetResultSet(0)));

            auto viaIndex = execute(R"sql(
                SELECT Key, Value FROM `/Root/TestTable`
                VIEW uniq_value_idx ORDER BY Key;
            )sql", EStatus::SUCCESS);
            NKqp::CompareYson(expectedMain, FormatResultSetYson(viaIndex.GetResultSet(0)));

            auto impl = execute(R"sql(
                SELECT Value, Key
                FROM `/Root/TestTable/uniq_value_idx/indexImplTable`
                ORDER BY Value, Key;
            )sql", EStatus::SUCCESS);
            NKqp::CompareYson(
                R"([[["a"];[1u]];[["b"];[2u]];[["c"];[3u]];[["d"];[4u]];[["e"];[5u]]])",
                FormatResultSetYson(impl.GetResultSet(0)));
            return true;
        });
    }

    void ValidatingUniqIndex(bool sqlInterface, bool isUnique) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAddUniqueIndex(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetQueryClient();
        {
            TString createQuery = R"sql(
                CREATE TABLE `/Root/TestTable` (
                    TableKey1 Uint64,
                    TableKey2 String,
                    IndexKey1 String,
                    IndexKey2 Int64,
                    TableDataColumn String,
                    IndexDataColumn String,
                    PRIMARY KEY (TableKey1, TableKey2)
                );
            )sql";
            auto result = db.ExecuteQuery(createQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            TString upsertQuery = R"sql(
                UPSERT INTO `/Root/TestTable` (TableKey1, TableKey2, IndexKey1, IndexKey2, TableDataColumn, IndexDataColumn)
                    VALUES
                        (1, "1", "index_1", 1, "table_data1", "index_data1"),
                        (2, "2", "index_2", 2, "table_data2", "index_data2"),
                        (3, "3", "index_3", 3, "table_data3", "index_data3");
            )sql";
            auto result = db.ExecuteQuery(upsertQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        if (!isUnique) { // insert one more key
            TString upsertQuery = R"sql(
                UPSERT INTO `/Root/TestTable` (TableKey1, TableKey2, IndexKey1, IndexKey2, TableDataColumn, IndexDataColumn)
                    VALUES
                        (4, "4", "index_2", 2, "table_data2", "index_data2");
            )sql";
            auto result = db.ExecuteQuery(upsertQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        if (sqlInterface) {
            TString alterQuery = R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (IndexKey1, IndexKey2) COVER (IndexDataColumn);
            )sql";
            auto result = db.ExecuteQuery(alterQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            if (isUnique) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Duplicate key found: (IndexKey1=index_2, IndexKey2=2)");
            }
        } else {
            TAlterTableSettings settings;
            settings.AppendAddIndexes(TIndexDescription(
                "uniq_value_idx",
                EIndexType::GlobalUnique,
                {"IndexKey1", "IndexKey2"},
                {"IndexDataColumn"}
            ));
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto op = session.AlterTableLong("/Root/TestTable", settings).ExtractValueSync();
            NYdb::TOperation::TOperationId alterOpId = op.Id();
            TMaybe<NYdb::NTable::TBuildIndexOperation> buildOp;
            do {
                Sleep(TDuration::MilliSeconds(100));
                NYdb::NOperation::TOperationClient opClient(kikimr.GetDriver());
                buildOp = opClient.Get<NYdb::NTable::TBuildIndexOperation>(alterOpId).GetValueSync();
            } while (!buildOp->Ready());

            if (isUnique) {
                UNIT_ASSERT_C(buildOp->Status().IsSuccess(), buildOp->Status().GetIssues().ToString());
            } else {
                UNIT_ASSERT(!buildOp->Status().IsSuccess());
                UNIT_ASSERT_STRING_CONTAINS(buildOp->Status().GetIssues().ToString(), "Duplicate key found: (IndexKey1=index_2, IndexKey2=2)");
            }
        }
    }

    Y_UNIT_TEST(ValidatingUniqIndexSqlSuccess) {
        ValidatingUniqIndex(true, true);
    }

    Y_UNIT_TEST(ValidatingUniqIndexSdkSuccess) {
        ValidatingUniqIndex(false, true);
    }

    Y_UNIT_TEST(ValidatingUniqIndexSqlFail) {
        ValidatingUniqIndex(true, false);
    }

    Y_UNIT_TEST(ValidatingUniqIndexSdkFail) {
        ValidatingUniqIndex(false, false);
    }

    Y_UNIT_TEST(UniqueIndexMultipleNulls) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAddUniqueIndex(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetQueryClient();
        {
            TString createQuery = R"sql(
                CREATE TABLE `/Root/TestTable` (
                    TableKey Uint64,
                    IndexKey String,
                    PRIMARY KEY (TableKey),
                    INDEX uniq_value_idx GLOBAL UNIQUE ON (IndexKey)
                );
            )sql";
            auto result = db.ExecuteQuery(createQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            TString upsertQuery = R"sql(
                UPSERT INTO `/Root/TestTable` (TableKey, IndexKey)
                    VALUES
                        (1, "index_1"),
                        (2, NULL),
                        (3, NULL);
            )sql";
            auto result = db.ExecuteQuery(upsertQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto getRowsCount = [&]() {
            TString selectQuery = R"sql(
                SELECT COUNT(*) FROM `/Root/TestTable`;
            )sql";
            auto result = db.ExecuteQuery(selectQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto parser = result.GetResultSetParser(0);
            UNIT_ASSERT(parser.TryNextRow());
            return parser.ColumnParser(0).GetUint64();
        };

        UNIT_ASSERT_VALUES_EQUAL(getRowsCount(), 3);

        {
            TString dropIndexQuery = R"sql(
                ALTER TABLE `/Root/TestTable`
                DROP INDEX uniq_value_idx;
            )sql";
            auto result = db.ExecuteQuery(dropIndexQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Build the same index and check that the process succeeds
        {
            TString addIndexQuery = R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (IndexKey);
            )sql";
            auto result = db.ExecuteQuery(addIndexQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        UNIT_ASSERT_VALUES_EQUAL(getRowsCount(), 3);

        {
            TString upsertQuery = R"sql(
                INSERT INTO `/Root/TestTable` (TableKey, IndexKey)
                    VALUES
                        (4, NULL),
                        (5, NULL);
            )sql";
            auto result = db.ExecuteQuery(upsertQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        UNIT_ASSERT_VALUES_EQUAL(getRowsCount(), 5);
    }

    Y_UNIT_TEST(AlterTableAddUniqIndexSqlFeatureOff) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAddUniqueIndex(false);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_TRACE);
        NYql::NDq::SetYqlLogLevels(NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetQueryClient();

        {
            TString createQuery = R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )sql";
            auto result = db.ExecuteQuery(createQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            TString alterQuery = R"sql(
                ALTER TABLE `/Root/TestTable`
                ADD INDEX uniq_value_idx GLOBAL UNIQUE ON (`Value`);
            )sql";
            auto result = db.ExecuteQuery(alterQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Adding a unique index to an existing table is disabled");
        }
    }

    Y_UNIT_TEST(AlterTableAddUniqIndexPublicApiFeatureOff) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAddUniqueIndex(false);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key");

            auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            TAlterTableSettings settings;
            settings.AppendAddIndexes(TIndexDescription(
                "uniq_value_idx",
                EIndexType::GlobalUnique,
                {"Value"}
            ));
            auto op = session.AlterTableLong("/Root/TestTable", settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(op.Status().GetStatus(), EStatus::BAD_REQUEST, op.Status().GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(op.Status().GetIssues().ToString(), "Adding a unique index to an existing table is disabled");
        }
    }

    Y_UNIT_TEST(CreateTableWithVectorIndex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateTestTableWithVectorIndex(session);
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetIndexDescriptions().size(), 1);
            auto indexDesc = result.GetTableDescription().GetIndexDescriptions()[0];
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexName(), "vector_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexType(), EIndexType::GlobalVectorKMeansTree);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns()[0], "Embedding");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns().size(), 0);
            const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, NYdb::NTable::TVectorIndexSettings::EMetric::InnerProduct);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Float);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 1024);
        }
        {
            auto describeLevelTable = session.DescribeTable("/Root/TestTable/vector_idx/indexImplLevelTable").GetValueSync();
            UNIT_ASSERT_C(describeLevelTable.IsSuccess(), describeLevelTable.GetIssues().ToString());
            auto describePostingTable = session.DescribeTable("/Root/TestTable/vector_idx/indexImplPostingTable").GetValueSync();
            UNIT_ASSERT_C(describePostingTable.IsSuccess(), describePostingTable.GetIssues().ToString());
        }
    }


    Y_UNIT_TEST(CreateTableWithVectorIndexCovered) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            TString create_index_query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        COVER (Covered)
                        WITH (similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2)
                );
            )";
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetIndexDescriptions().size(), 1);
            auto indexDesc = result.GetTableDescription().GetIndexDescriptions()[0];
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexName(), "vector_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexType(), EIndexType::GlobalVectorKMeansTree);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns()[0], "Embedding");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns()[0], "Covered");
            const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, NYdb::NTable::TVectorIndexSettings::EMetric::InnerProduct);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Float);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 1024);
        }
    }


    Y_UNIT_TEST(CreateTableWithVectorIndexCaseIncentive) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            TString create_index_query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_KMEANS_tree
                        ON (Embedding)
                        WITH (similarity=COSINE, VECTOR_TYPE=float, vector_DIMENSION=1024, levels=1, clusters=2)
                );
            )";
            auto result = session.ExecuteSchemeQuery(create_index_query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateTableVectorIndexInvalidSettingsPublicApi) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // valid settings:
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Embedding", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddVectorKMeansTreeIndex("vector_idx", {"Embedding"}, {TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    1024,
                }, 10, 3});

            auto result = session.CreateTable("/Root/TestTable1", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // invalid settings:
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Embedding", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddVectorKMeansTreeIndex("vector_idx", {"Embedding"}, {TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    100500,
                }, 10, 3});

            auto result = session.CreateTable("/Root/TestTable2", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid vector_dimension: 100500 should be between 1 and 65536");
        }

        // see all validation cases in CreateTableAlterTableVectorIndexInvalidSettings test, here we check only that validation is triggered
    }

    Y_UNIT_TEST(AlterTableVectorIndexInvalidSettingsPublicApi) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // create table:
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Embedding", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key");

            auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // valid settings:
            TIndexDescription index("vector_idx1", EIndexType::GlobalVectorKMeansTree, {"Embedding"}, {}, {}, TKMeansTreeSettings{
                TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    1024
                }, 10, 3
            });

            TAlterTableSettings alterSettings;
            alterSettings.AppendAddIndexes({ index });

            auto result = session.AlterTable("/Root/TestTable", alterSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // invalid settings:
            TIndexDescription index("vector_idx2", EIndexType::GlobalVectorKMeansTree, {"Embedding"}, {}, {}, TKMeansTreeSettings{
                TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    100500
                }, 10, 3
            });

            TAlterTableSettings alterSettings;
            alterSettings.AppendAddIndexes({ index });

            auto result = session.AlterTable("/Root/TestTable", alterSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid vector_dimension: 100500 should be between 1 and 65536");
        }

        // see all validation cases in CreateTableAlterTableVectorIndexInvalidSettings test, here we check only that validation is triggered
    }

    Y_UNIT_TEST_TWIN(CreateTableAlterTableVectorIndexInvalidSettings, CreateTable) {
        TKikimrRunner kikimr;
        // kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_TRACE);
        // kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        ui32 tableId = 0;

        {
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    PRIMARY KEY (Key)
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        auto check = [&](const TString& indexSettings, const TString& expectedError) {
            TStringBuilder explain;
            explain << (CreateTable ? "CREATE" : "ALTER") <<  " WITH (" << indexSettings << ")" << Endl;
            Cerr << explain;

            TString query;

            if (CreateTable) {
                query = Sprintf(R"(
                    --!syntax_v1
                    CREATE TABLE `/Root/TestTable%d` (
                        Key Uint64,
                        Embedding String,
                        Covered String,
                        PRIMARY KEY (Key),
                        INDEX vector_idx
                            GLOBAL USING vector_kmeans_tree
                            ON (Embedding)
                            WITH (%s)
                    );
                )", ++tableId, indexSettings.c_str());
            } else {
                query = Sprintf(R"(
                    --!syntax_v1
                    ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx%d
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (%s);
                )", ++tableId, indexSettings.c_str());
            }

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            explain << result.GetStatus() << Endl;
            explain << result.GetIssues().ToString() << Endl;
            Cerr << explain;

            if (expectedError) {
                UNIT_ASSERT_C(result.GetStatus() == EStatus::GENERIC_ERROR || result.GetStatus() == EStatus::BAD_REQUEST || result.GetStatus() == EStatus::PRECONDITION_FAILED, explain);
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), expectedError, explain);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, explain);
            }
        };

        // valid settings:
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=3, clusters=10, overlap_clusters=1", "");

        // unknown index setting:
        check("XxX=YyY, similarity=inner_product, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Unknown index setting: xxx");
        check("XxX=42, similarity=inner_product, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Unknown index setting: xxx");

        // distance:
        check("distance=XxX, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Invalid distance: xxx");
        check("distance=42, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Invalid distance: 42");

        // similarity
        check("similarity=XxX, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Invalid similarity: xxx");
        check("similarity=42, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Invalid similarity: 42");
        check("similarity=True, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "Invalid similarity: true");

        // distance + similarity (none or both)
        check("distance=manhattan, similarity=inner_product, vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "only one of distance or similarity should be set, not both");
        check("vector_type=float, vector_dimension=1024, levels=3, clusters=10",
            "either distance or similarity should be set");

        // vector_type
        check("similarity=inner_product, vector_type=XxX, vector_dimension=1024, levels=3, clusters=10",
            "Invalid vector_type: xxx");
        check("similarity=inner_product, vector_type=42, vector_dimension=1024, levels=3, clusters=10",
            "Invalid vector_type: 42");
        check("similarity=inner_product, vector_dimension=1024, levels=3, clusters=10",
            "table is empty and vector_type/vector_dimension were not specified");


        // vector_dimension
        check("similarity=inner_product, vector_type=float, vector_dimension=XxX, levels=3, clusters=10",
            "Invalid vector_dimension: xxx");
        check("similarity=inner_product, vector_type=float, vector_dimension=0, levels=3, clusters=10",
            "Invalid vector_dimension: 0 should be between 1 and 65536");
        check("similarity=inner_product, vector_type=float, vector_dimension=1, levels=3, clusters=10", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=10, levels=3, clusters=10", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=16384, levels=3, clusters=10", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=65536, levels=3, clusters=10", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=65537, levels=3, clusters=10",
            "Invalid vector_dimension: 65537 should be between 1 and 65536");
        check("similarity=inner_product, vector_type=float, vector_dimension=999999999999, levels=3, clusters=10",
            "Invalid vector_dimension: 999999999999");
        check("similarity=inner_product, vector_type=float, vector_dimension=99999999999999999999, levels=3, clusters=10",
            "Invalid vector_dimension: 99999999999999999999");
        check("similarity=inner_product, vector_type=float, levels=3, clusters=10",
            "table is empty and vector_type/vector_dimension were not specified");

        // levels
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=XxX, clusters=2",
            "Invalid levels: xxx");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=0, clusters=2",
            "Invalid levels: 0 should be between 1 and 16");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=3, clusters=2", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=16, clusters=2", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=17, clusters=2",
            "Invalid levels: 17 should be between 1 and 16");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=999999999999, clusters=2",
            "Invalid levels: 999999999999");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=99999999999999999999, clusters=2",
            "Invalid levels: 99999999999999999999");
        // levels is now optional (auto-selected from row count)
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, clusters=2", "");

        // clusters
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=XxX",
            "Invalid clusters: xxx");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=0",
            "Invalid clusters: 0 should be between 2 and 2048");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=1",
            "Invalid clusters: 1");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2048", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=2049",
            "Invalid clusters: 2049 should be between 2 and 2048");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=999999999999",
            "Invalid clusters: 999999999999");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=99999999999999999999",
            "Invalid clusters: 99999999999999999999");
        // clusters is now optional (auto-selected from row count)
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1", "");
        // clusters and levels are now optional (auto-selected from row count)
        check("similarity=inner_product, vector_type=float, vector_dimension=1024", "");

        // overlap_clusters
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=11",
            "overlap_clusters should be less than or equal to clusters");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=XxX",
            "Invalid overlap_clusters: xxx");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=-1",
            "Error: extraneous input '-'");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=0",
            "Invalid overlap_clusters: 0");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=1", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=1, clusters=10, overlap_clusters=3", "");

        // clusters^levels
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=10, clusters=10",
            "Invalid clusters^levels: 10^10 should be less than 1073741824");
        check("similarity=inner_product, vector_type=float, vector_dimension=1024, levels=16, clusters=1024",
            "Invalid clusters^levels: 1024^16 should be less than 1073741824");

        // vector_dimension*clusters
        check("similarity=inner_product, vector_type=float, vector_dimension=2048, levels=1, clusters=2048", "");
        check("similarity=inner_product, vector_type=float, vector_dimension=2049, levels=1, clusters=2048",
            "Invalid vector_dimension*clusters: 2049*2048 should be less than 4194304");
    }

    Y_UNIT_TEST(CreateTableVectorIndexInvalidSettingsPositions) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // vector_dimension=asdf --- invalid type
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (
                            similarity=inner_product,
                            vector_type=float,
                            vector_dimension=asdf,
                            levels=3,
                            clusters=10)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:14:46: Error: Invalid vector_dimension: asdf\n");
        }

        { // vector_dimension=65537 --- out of range
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (
                            similarity=inner_product,
                            vector_type=float,
                            vector_dimension=65537,
                            levels=3,
                            clusters=10)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:14:46: Error: Invalid vector_dimension: 65537 should be between 1 and 65536\n");
        }

        { // vector_dimension=16384 clusters=2048 --- post validation error
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (
                            similarity=inner_product,
                            vector_type=float,
                            vector_dimension=16384,
                            levels=3,
                            clusters=2048)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:10:29: Error: Invalid clusters^levels: 2048^3 should be less than 1073741824\n");
        }

        { // no WITH section
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:10:29: Error: vector index settings should be set\n");
        }
    }

    Y_UNIT_TEST(AlterTableVectorIndexInvalidSettingsPositions) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            TString query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    Covered String,
                    PRIMARY KEY (Key)
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // vector_dimension=asdf --- invalid type
            TString query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx
                    GLOBAL USING vector_kmeans_tree
                    ON (Embedding)
                    WITH (
                        similarity=inner_product,
                        vector_type=float,
                        vector_dimension=asdf,
                        levels=3,
                        clusters=10)
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:9:42: Error: Invalid vector_dimension: asdf\n");
        }

        { // vector_dimension=65537 --- out of range
            TString query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx
                    GLOBAL USING vector_kmeans_tree
                    ON (Embedding)
                    WITH (
                        similarity=inner_product,
                        vector_type=float,
                        vector_dimension=65537,
                        levels=3,
                        clusters=10)
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:9:42: Error: Invalid vector_dimension: 65537 should be between 1 and 65536\n");
        }

        { // vector_dimension=16384 clusters=2048 --- post validation error
            TString query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx
                    GLOBAL USING vector_kmeans_tree
                    ON (Embedding)
                    WITH (
                        similarity=inner_product,
                        vector_type=float,
                        vector_dimension=16384,
                        levels=3,
                        clusters=2048)
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:5:25: Error: Invalid clusters^levels: 2048^3 should be less than 1073741824\n");
        }

        { // no WITH section
            TString query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx
                    GLOBAL USING vector_kmeans_tree
                    ON (Embedding)
            )";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cout << query << Endl;
            Cout << result.GetIssues().ToString() << Endl;

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "<main>:5:25: Error: vector index settings should be set");
        }
    }

    Y_UNIT_TEST(CreateTableWithVectorIndexPublicApi) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Embedding", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddVectorKMeansTreeIndex("vector_idx", {"Embedding"}, {TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    1024,
                }, 10, 3});

            auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetIndexDescriptions().size(), 1);
            auto indexDesc = result.GetTableDescription().GetIndexDescriptions()[0];
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexName(), "vector_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexType(), EIndexType::GlobalVectorKMeansTree);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns()[0], "Embedding");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns().size(), 0);
            const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Float);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 1024);
        }
    }

    Y_UNIT_TEST(CreateTableWithVectorIndexCoveredPublicApi) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Embedding", EPrimitiveType::String)
                .AddNullableColumn("Covered", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddVectorKMeansTreeIndex("vector_idx", {"Embedding"}, {"Covered"}, {TVectorIndexSettings{
                    NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
                    NYdb::NTable::TVectorIndexSettings::EVectorType::Float,
                    1024,
                }, 10, 3});

            auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetIndexDescriptions().size(), 1);
            auto indexDesc = result.GetTableDescription().GetIndexDescriptions()[0];
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexName(), "vector_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexType(), EIndexType::GlobalVectorKMeansTree);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetIndexColumns()[0], "Embedding");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetDataColumns()[0], "Covered");
            const auto& vectorIndexSettings = std::get<TKMeansTreeSettings>(indexDesc.GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.Metric, NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Float);
            UNIT_ASSERT_VALUES_EQUAL(vectorIndexSettings.VectorDimension, 1024);
        }
    }

    Y_UNIT_TEST(AlterTableRenameVectorIndex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateTestTableWithVectorIndex(session);
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` RENAME INDEX vector_idx TO RenamedIndex;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/TestTable").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "RenamedIndex");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);
        }
        {
            auto describeLevelTable = session.DescribeTable("/Root/TestTable/RenamedIndex/indexImplLevelTable").GetValueSync();
            UNIT_ASSERT_C(describeLevelTable.IsSuccess(), describeLevelTable.GetIssues().ToString());
            auto describePostingTable = session.DescribeTable("/Root/TestTable/RenamedIndex/indexImplPostingTable").GetValueSync();
            UNIT_ASSERT_C(describePostingTable.IsSuccess(), describePostingTable.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(RebuildVectorIndexSameColumnsSql) {
        // Rebuild without changing the column set (columns omitted entirely) must still work.
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableRebuildIndex(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Data String,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=2, clusters=2)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX vector_idx
                    WITH (levels = 2, clusters = 3);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        {
            TDescribeTableResult describe = session.DescribeTable("/Root/TestTable").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns()[0], "Embedding");
        }
    }

    Y_UNIT_TEST(RebuildVectorIndexInvalidClustersAndLevelsSql) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableRebuildIndex(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=2, clusters=2)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX vector_idx
                    WITH (levels = 10, clusters = 10);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(),
                "Invalid clusters^levels: 10^10 should be less than 1073741824");
        }
    }

    Y_UNIT_TEST(RebuildVectorIndexOverrideForbiddenSettingsSql) {
        // metric/vector_type/vector_dimension must not be overridable on REBUILD INDEX.
        // These are rejected already at the KQP exec layer before reaching schemeshard.
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Data String,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=2, clusters=2)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        // Each of distance / vector_type / vector_dimension must be rejected.
        for (const TString& forbidden : {
                TString("distance=manhattan"),
                TString("vector_type=uint8"),
                TString("vector_dimension=4")})
        {
            auto status = session.ExecuteSchemeQuery(TStringBuilder() << R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX vector_idx
                    WITH ()" << forbidden << R"(, levels = 2, clusters = 3);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(status.GetStatus(), EStatus::SUCCESS,
                "override of '" << forbidden << "' must be rejected");
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(),
                "Can't override parameters distance, similarity, vector_type or vector_dimension");
        }
    }

    Y_UNIT_TEST(RebuildNonExistentIndexSql) {
        // Rebuilding an index that does not exist must fail with a clear message.
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Data String,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX vector_idx
                        GLOBAL USING vector_kmeans_tree
                        ON (Embedding)
                        WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=2, clusters=2)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX missing_idx
                    WITH (levels = 2, clusters = 3);
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "not found");
        }
    }

    Y_UNIT_TEST(RebuildNonVectorIndexSql) {
        // REBUILD INDEX is only supported for vector_kmeans_tree indexes; rebuilding a
        // plain secondary index must be rejected at the KQP exec layer.
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Data String,
                    Embedding String,
                    PRIMARY KEY (Key),
                    INDEX secondary_idx GLOBAL ON (Data)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX secondary_idx;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(),
                "only supported for vector_kmeans_tree");
        }
    }

    Y_UNIT_TEST(RenameTableWithVectorIndex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateTestTableWithVectorIndex(session);
        {
            auto status = session.ExecuteSchemeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/TestTable` RENAME TO TestTableRenamed;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::SUCCESS, status.GetIssues().ToString());
        }

        {
            TDescribeTableResult describe = session.DescribeTable("/Root/TestTableRenamed").GetValueSync();
            UNIT_ASSERT_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto indexDesc = describe.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexName(), "vector_idx");
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetIndexColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.back().GetDataColumns().size(), 0);
        }
        {
            auto describeLevelTable = session.DescribeTable("/Root/TestTableRenamed/vector_idx/indexImplLevelTable").GetValueSync();
            UNIT_ASSERT_C(describeLevelTable.IsSuccess(), describeLevelTable.GetIssues().ToString());
            auto describePostingTable = session.DescribeTable("/Root/TestTableRenamed/vector_idx/indexImplPostingTable").GetValueSync();
            UNIT_ASSERT_C(describePostingTable.IsSuccess(), describePostingTable.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AlterTableWithDecimalColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithDecimalColumn";
        {
            auto query = TStringBuilder() << R"(
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto addColumn = [&] (ui32 precision, ui32 scale) {
            TString columnName = TStringBuilder() << "Column" << precision << scale;
            auto query = TStringBuilder() << Sprintf(R"(
            ALTER TABLE `%s`
                 ADD COLUMN %s Decimal(%u,%u)
            )", tableName.c_str(), columnName.c_str(), precision, scale);
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();

            if (precision == 0) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid decimal precision", result.GetIssues().ToString());
                return;
            }
            if (precision == 33) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid decimal parameters", result.GetIssues().ToString());
                return;
            }
            if (precision == 36) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid decimal precision", result.GetIssues().ToString());
                return;
            }
            if (precision == 999) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), " Invalid decimal precision", result.GetIssues().ToString());
                return;
            }

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        };

        addColumn(0, 0);
        addColumn(1, 0);
        addColumn(2, 1);
        addColumn(22, 9);
        addColumn(35, 10);
        addColumn(22, 20);
        addColumn(33, 34);
        addColumn(36, 35);
        addColumn(999, 99);

        TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
        UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        auto tableDesc = describe.GetTableDescription();
        std::vector<TTableColumn> columns = tableDesc.GetTableColumns();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 7);

        auto checkColumn = [&] (ui64 columnIdx, ui32 precision, ui32 scale) {
            TType valueType = columns[columnIdx].Type;
            TTypeParser parser(valueType);
            auto optionalKind = parser.GetKind();
            UNIT_ASSERT_EQUAL(optionalKind, TTypeParser::ETypeKind::Optional);
            parser.OpenOptional();
            auto kind = parser.GetKind();
            UNIT_ASSERT_VALUES_EQUAL(kind, TTypeParser::ETypeKind::Decimal);
            TDecimalType decimalType = parser.GetDecimal();
            UNIT_ASSERT_VALUES_EQUAL(decimalType.Precision, precision);
            UNIT_ASSERT_VALUES_EQUAL(decimalType.Scale, scale);
        };

        checkColumn(2, 1, 0);
        checkColumn(3, 2, 1);
        checkColumn(4, 22, 9);
        checkColumn(5, 35, 10);
        checkColumn(6, 22, 20);
    }

    Y_UNIT_TEST(AlterTableWithPgColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableWithPgColumn";
        {
            auto query = TStringBuilder() << R"(
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto addColumn = [&] (const TString& typeName) {
            TString columnName = TStringBuilder() << "Column_" << typeName;
            auto query = TStringBuilder() << Sprintf(R"(
            ALTER TABLE `%s`
                 ADD COLUMN %s %s
            )", tableName.c_str(), columnName.c_str(), typeName.c_str());
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        };

        addColumn("pgbool");
        addColumn("pgint2");
        addColumn("pgint4");
        addColumn("pgint8");
        addColumn("pgnumeric");
        addColumn("pgfloat4");
        addColumn("pgfloat8");
        addColumn("pgtext");
        addColumn("pgjson");
        addColumn("pgtimestamp");
        addColumn("pgvarchar");

        TDescribeTableResult describe = session.DescribeTable(tableName).GetValueSync();
        UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
        auto tableDesc = describe.GetTableDescription();
        std::vector<TTableColumn> columns = tableDesc.GetTableColumns();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 13);

        auto checkColumn = [&] (ui64 columnIdx, const TString& typeName) {
            TType valueType = columns[columnIdx].Type;
            TTypeParser parser(valueType);
            auto kind = parser.GetKind();
            UNIT_ASSERT_VALUES_EQUAL(kind, TTypeParser::ETypeKind::Pg);
            const auto& pgType = parser.GetPg();
            UNIT_ASSERT_VALUES_EQUAL(pgType.TypeName, typeName);
        };

        checkColumn(2, "pgbool");
        checkColumn(3, "pgint2");
        checkColumn(4, "pgint4");
        checkColumn(5, "pgint8");
        checkColumn(6, "pgnumeric");
        checkColumn(7, "pgfloat4");
        checkColumn(8, "pgfloat8");
        checkColumn(9, "pgtext");
        checkColumn(10, "pgjson");
        checkColumn(11, "pgtimestamp");
        checkColumn(12, "pgvarchar");
    }

    struct ExpectedPermissions {
        TString Path;
        THashMap<TString, TVector<TString>> Permissions;
    };

    void CheckPermissions(TSession& session, TVector<ExpectedPermissions>&& expectedPermissionsValues) {
        for (auto& value : expectedPermissionsValues) {
            TDescribeTableResult describe = session.DescribeTable(value.Path).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), EStatus::SUCCESS);
            auto tableDesc = describe.GetTableDescription();
            const auto& permissions = tableDesc.GetPermissions();

            THashMap<TString, TVector<TString>> describePermissions;
            for (const auto& permission : permissions) {
                auto& permissionNames = describePermissions[permission.Subject];
                permissionNames.insert(permissionNames.end(), permission.PermissionNames.begin(), permission.PermissionNames.end());
            }

            auto& expectedPermissions = value.Permissions;
            UNIT_ASSERT_VALUES_EQUAL_C(expectedPermissions.size(), describePermissions.size(), "Number of user names does not equal on path: " + value.Path);
            for (auto& item : expectedPermissions) {
                auto& expectedPermissionNames = item.second;
                auto& describedPermissionNames = describePermissions[item.first];
                UNIT_ASSERT_VALUES_EQUAL_C(expectedPermissionNames.size(), describedPermissionNames.size(), "Number of permissions for " + item.first + " does not equal on path: " + value.Path);
                sort(expectedPermissionNames.begin(), expectedPermissionNames.end());
                sort(describedPermissionNames.begin(), describedPermissionNames.end());
                UNIT_ASSERT_VALUES_EQUAL_C(expectedPermissionNames, describedPermissionNames, "Permissions are not equal on path: " + value.Path);
            }
        }
    }

    Y_UNIT_TEST_TWIN(AlterDatabaseChangeOwner, EnableAlterDatabase) {
        /* Default Kikimr runner can not create extsubdomain. */
        TTestExtEnv::TEnvSettings settings;
        settings.FeatureFlags.SetEnableAlterDatabase(EnableAlterDatabase);

        TTestExtEnv env(settings);
        env.CreateDatabase("Test");

        TTableClient domainClient(env.GetDriver());
        auto domainSession = domainClient.CreateSession().GetValueSync().GetSession();

        {
            auto createUserSql = TStringBuilder() << R"(
                --!syntax_v1
                CREATE USER superuser;
            )";

            auto result = domainSession.ExecuteSchemeQuery(createUserSql).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto tenantClientSettings = TClientSettings().Database("/Root/Test").DiscoveryMode(EDiscoveryMode::Off);
        TTableClient tenantClient(env.GetDriver(), tenantClientSettings);
        auto tenantSession = tenantClient.CreateSession().GetValueSync().GetSession();

        {
            auto createTableSql = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `/Root/Test/table` (
                    k Uint64,
                    v Uint64,
                    PRIMARY KEY(k)
                );
            )";

            auto result = tenantSession.ExecuteSchemeQuery(createTableSql).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto alterDatabaseSql = TStringBuilder() << R"(
                --!syntax_v1
                ALTER DATABASE `/Root/Test/table` OWNER TO superuser;
            )";

            auto result = tenantSession.ExecuteSchemeQuery(alterDatabaseSql).GetValueSync();

            if (EnableAlterDatabase) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Error: fail in ApplyIf section: wrong Path type.");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "ALTER DATABASE statement is not supported");
            }
        }
        {
            auto alterDatabaseSql = TStringBuilder() << R"(
                --!syntax_v1
                ALTER DATABASE `/Root/Test` OWNER TO superuser;
            )";

            auto result = domainSession.ExecuteSchemeQuery(alterDatabaseSql).GetValueSync();

            if (EnableAlterDatabase) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CheckOwner(domainSession, "/Root/Test", "superuser");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "ALTER DATABASE statement is not supported");
            }
        }
    }

    NKikimrSubDomains::TSchemeLimits GetSchemeLimits(Tests::TServer& server, TString&& database) {
        auto& runtime = *server.GetRuntime();
        TActorId sender = runtime.AllocateEdgeActor();
        auto result = DescribeTable(&server, sender, database);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT(result.HasPathDescription());
        UNIT_ASSERT(result.GetPathDescription().HasDomainDescription());
        const auto& description = result.GetPathDescription().GetDomainDescription();
        UNIT_ASSERT(description.HasSchemeLimits());
        return description.GetSchemeLimits();
    }

    ui32 GetTablesMetricsLevel(Tests::TServer& server, TString&& database) {
        auto& runtime = *server.GetRuntime();
        TActorId sender = runtime.AllocateEdgeActor();
        auto result = DescribeTable(&server, sender, database);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT(result.HasPathDescription());
        UNIT_ASSERT(result.GetPathDescription().HasDomainDescription());
        return result.GetPathDescription().GetDomainDescription().GetTablesMetricsLevel();
    }

    Y_UNIT_TEST_TWIN(AlterDatabaseChangeSchemeLimits, EnableAlterDatabase) {
        /* Default Kikimr runner can not create extsubdomain. */
        TTestExtEnv::TEnvSettings settings;
        settings.FeatureFlags.SetEnableAlterDatabase(EnableAlterDatabase);

        TTestExtEnv env(settings);
        env.CreateDatabase("Test");

        NQuery::TQueryClient client(env.GetDriver());
        auto session = client.GetSession().GetValueSync().GetSession();

        const auto originalLimits = GetSchemeLimits(env.GetServer(), "/Root/Test");
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (MAX_PATHS = 10, MAX_SHARDS = 20);
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();

            if (EnableAlterDatabase) {
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "ALTER DATABASE statement is not supported");
            }
        }
        {
            const auto limits = GetSchemeLimits(env.GetServer(), "/Root/Test");
            auto expectedLimits = originalLimits;
            if (EnableAlterDatabase) {
                expectedLimits.SetMaxPaths(10);
                expectedLimits.SetMaxShards(20);
            }
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(limits, expectedLimits),
                "Scheme limits mismatch, expected: " << expectedLimits.ShortDebugString().Quote() << ", actual: " << limits.ShortDebugString().Quote()
            );
        }
    }

    Y_UNIT_TEST_TWIN(AlterDatabaseTablesMetricsLevel, EnableDataShardDetailedMetrics) {
        TTestExtEnv::TEnvSettings settings;
        settings.FeatureFlags.SetEnableAlterDatabase(true);
        settings.FeatureFlags.SetEnableDataShardDetailedMetrics(EnableDataShardDetailedMetrics);

        TTestExtEnv env(settings);
        env.CreateDatabase("Test");

        NQuery::TQueryClient client(env.GetDriver());
        auto session = client.GetSession().GetValueSync().GetSession();

        if (!EnableDataShardDetailedMetrics) {
            for (const auto* level : {"TABLE", "DATABASE"}) {
                auto result = session.ExecuteQuery(TStringBuilder()
                        << "ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = \"" << level << "\");",
                    NQuery::TTxControl::NoTx()
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TABLES_METRICS_LEVEL is not supported: EnableDataShardDetailedMetrics is off");
            }
            return;
        }

        // A fresh database carries no default.
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
            ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified));

        for (const auto* level : {"\"TABLE\"", "2"}) {
            auto result = session.ExecuteQuery(TStringBuilder()
                    << "ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = " << level << ");",
                NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
                ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable));
        }

        // Test: symbolic "PARTITION"
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "PARTITION");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto level = GetTablesMetricsLevel(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(level, ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));
        }

        // Test: lowercase accepted
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "partition");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto level = GetTablesMetricsLevel(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(level, ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));
        }

        // DATABASE and numeric 1 both disable detailed metrics by default.
        for (const auto* level : {"\"DATABASE\"", "\"database\"", "1"}) {
            auto result = session.ExecuteQuery(TStringBuilder()
                    << "ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = " << level << ");",
                NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
                ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled));
        }

        // Test: numeric 3 -> MetricsLevelPartition
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = 3);
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto level = GetTablesMetricsLevel(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(level, ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));
        }

        // DATABASE restores database-level metrics after enabling partition-level metrics.
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "DATABASE");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto level = GetTablesMetricsLevel(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(level, ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled));
        }

        // Invalid values must keep the current default.
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "PARTITION");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        for (const auto* level : {"\"DISABLED\"", "0"}) {
            auto result = session.ExecuteQuery(TStringBuilder()
                    << "ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = " << level << ");",
                NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TABLES_METRICS_LEVEL is invalid:");
            UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
                ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));
        }

        // Test: combined with MAX_PATHS
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (MAX_PATHS = 15, TABLES_METRICS_LEVEL = "TABLE");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto limits = GetSchemeLimits(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxPaths(), 15);
            const auto level = GetTablesMetricsLevel(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_VALUES_EQUAL(level, ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable));
        }

        // Test: invalid symbolic value "NOPE"
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "NOPE");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TABLES_METRICS_LEVEL is invalid");
        }

        // Test: invalid numeric value 9
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = 9);
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TABLES_METRICS_LEVEL is invalid");
        }

        // Test: the root database is rejected on working-dir check. /Root has no parent
        // directory, so ALTER DATABASE sends an empty WorkingDir; AlterExtSubDomain rejects
        // it there before any path-type or metrics-level check runs. CheckTablesMetricsLevel's
        // own root-database guard is unreachable through SQL (only via raw ESchemeOpAlterSubDomain).
        {
            auto result = session.ExecuteQuery(R"(
                    ALTER DATABASE `/Root` SET (TABLES_METRICS_LEVEL = "TABLE");
                )", NQuery::TTxControl::NoTx()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "no working dir");
        }
    }

    Y_UNIT_TEST(AlterDatabaseTablesMetricsLevelKeepsSchemeLimits) {
        TTestExtEnv::TEnvSettings settings;
        settings.FeatureFlags.SetEnableAlterDatabase(true);
        settings.FeatureFlags.SetEnableDataShardDetailedMetrics(true);
        TTestExtEnv env(settings);
        env.CreateDatabase("Test");

        NQuery::TQueryClient client(env.GetDriver());
        auto session = client.GetSession().GetValueSync().GetSession();

        auto execute = [&](const TString& query) {
            auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
        };
        auto checkLimits = [&](const NKikimrSubDomains::TSchemeLimits& expected) {
            const auto limits = GetSchemeLimits(env.GetServer(), "/Root/Test");
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(limits, expected),
                "Scheme limits mismatch, expected: " << expected.ShortDebugString().Quote() << ", actual: " << limits.ShortDebugString().Quote());
        };

        execute(R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "PARTITION");
        )");
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
            ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));

        // Changing only the limits keeps the default metrics level.
        auto expectedLimits = GetSchemeLimits(env.GetServer(), "/Root/Test");
        expectedLimits.SetMaxPaths(15);
        expectedLimits.SetMaxShards(25);
        execute(R"(
            ALTER DATABASE `/Root/Test` SET (MAX_PATHS = 15, MAX_SHARDS = 25);
        )");
        checkLimits(expectedLimits);
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
            ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition));

        // Changing only the metrics level keeps the limits, DATABASE included.
        execute(R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
            ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable));
        checkLimits(expectedLimits);

        execute(R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "DATABASE");
        )");
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
            ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled));
        checkLimits(expectedLimits);
    }

    Y_UNIT_TEST_TWIN(TableMetricsLevelDatabaseOverrideAndReset, UseQueryService) {
        TTestExtEnv::TEnvSettings settings;
        settings.FeatureFlags.SetEnableAlterDatabase(true);
        settings.FeatureFlags.SetEnableDataShardDetailedMetrics(true);
        TTestExtEnv env(settings);
        env.CreateDatabase("Test");

        NQuery::TQueryClient domainClient(env.GetDriver());
        auto setDefault = domainClient.ExecuteQuery(R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "TABLE");
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(setDefault.IsSuccess(), setDefault.GetIssues().ToString());

        TTableClient tenantClient(env.GetDriver(),
            TClientSettings().Database("/Root/Test").DiscoveryMode(EDiscoveryMode::Off));
        auto session = tenantClient.CreateSession().GetValueSync().GetSession();
        NQuery::TQueryClient tenantQueryClient(env.GetDriver(),
            NQuery::TClientSettings().Database("/Root/Test").DiscoveryMode(EDiscoveryMode::Off));

        auto verifyOverride = [&](bool configured) {
            UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(env.GetServer(), "/Root/Test"),
                ui32(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable));

            auto describe = session.DescribeTable("/Root/Test/MetricsTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, describe.GetIssues().ToString());
            const auto metrics = describe.GetTableDescription().GetMetricsSettings();
            UNIT_ASSERT_VALUES_EQUAL(metrics.has_value(), configured);
            if (configured) {
                UNIT_ASSERT(metrics->GetMetricsLevel() == TMetricsSettings::EMetricsLevel::Database);
            }
        };

        auto create = ExecuteGeneric<UseQueryService>(tenantQueryClient, session, R"(
            CREATE TABLE `/Root/Test/MetricsTable` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "DATABASE");
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
        verifyOverride(true);

        auto addColumn = ExecuteGeneric<UseQueryService>(tenantQueryClient, session, R"(
            ALTER TABLE `/Root/Test/MetricsTable` ADD COLUMN Extra Utf8;
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(addColumn.GetStatus(), EStatus::SUCCESS, addColumn.GetIssues().ToString());
        verifyOverride(true);

        for (const auto* level : {"\"DATABASE\"", "1"}) {
            auto reset = ExecuteGeneric<UseQueryService>(tenantQueryClient, session, R"(
                ALTER TABLE `/Root/Test/MetricsTable` RESET (METRICS_LEVEL);
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(reset.GetStatus(), EStatus::SUCCESS, reset.GetIssues().ToString());
            verifyOverride(false);

            auto setDatabase = ExecuteGeneric<UseQueryService>(tenantQueryClient, session, TStringBuilder()
                << "ALTER TABLE `/Root/Test/MetricsTable` SET (METRICS_LEVEL = " << level << ");"
            );
            UNIT_ASSERT_VALUES_EQUAL_C(setDatabase.GetStatus(), EStatus::SUCCESS, setDatabase.GetIssues().ToString());
            verifyOverride(true);
        }
    }

    // Tests::TTenants::CreateTenant blocks the test thread on futures that only the
    // dispatching test thread itself can complete when the runtime is simulated, so the
    // same steps are driven through the runtime here.
    void CreateTenantInSimulatedRuntime(TTestActorRuntime& runtime, Tests::TTenants& tenants,
        const TString& path, const TString& poolKind)
    {
        using TEvCreateDatabaseRequest = NGRpcService::TGrpcRequestOperationCall<
            Ydb::Cms::CreateDatabaseRequest, Ydb::Cms::CreateDatabaseResponse>;

        Ydb::Cms::CreateDatabaseRequest request;
        request.set_path(path);
        auto* storage = request.mutable_resources()->add_storage_units();
        storage->set_unit_kind(poolKind);
        storage->set_count(1);

        auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TEvCreateDatabaseRequest>(
            std::move(request), "", "", runtime.GetActorSystem(0)));
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());

        tenants.Run(path, 1);

        const auto sender = runtime.AllocateEdgeActor();
        Ydb::Cms::GetDatabaseStatusResult status;
        for (ui32 attempt = 0; attempt < 300; ++attempt) {
            auto statusRequest = std::make_unique<NConsole::TEvConsole::TEvGetTenantStatusRequest>();
            statusRequest->Record.MutableRequest()->set_path(path);
            runtime.SendToPipe(MakeConsoleID(), sender, statusRequest.release(), 0, GetPipeConfigWithRetries());

            auto reply = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvGetTenantStatusResponse>(sender, TDuration::Seconds(30));
            UNIT_ASSERT_C(reply, "No status of the database " << path);
            reply->Get()->Record.GetResponse().operation().result().UnpackTo(&status);
            if (status.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING) {
                return;
            }

            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }

        UNIT_FAIL("The database " << path << " is not running: " << status.DebugString());
    }

    using TDetailedCountersRegistrations = THashMap<std::pair<ui32, TString>, TIntrusivePtr<NSysView::IDbDetailedCounters>>;

    // The aggregator actor registers on creation and every 60 seconds afterwards, so the observer
    // must be in place before the database is created.
    auto ObserveDetailedCountersRegistrations(TTestActorRuntime& runtime, TDetailedCountersRegistrations& registrations) {
        return runtime.AddObserver<NSysView::TEvSysView::TEvRegisterDbDetailedCounters>(
            [&registrations](NSysView::TEvSysView::TEvRegisterDbDetailedCounters::TPtr& ev) {
                const auto* msg = ev->Get();
                if (msg->Service == NKikimrSysView::TABLETS) {
                    registrations[std::make_pair(ev->Recipient.NodeId(), msg->Database)] = msg->Counters;
                }
            });
    }

    bool HasPublishedPartitionLeaf(NSysView::IDbDetailedCounters& counters, const TString& tablePath, ui64 tabletId) {
        // Pack twice, as TPackedReceiver::Settle() does
        NProtoBuf::RepeatedPtrField<NKikimrSysView::TDetailedTableCounters> report;
        counters.Pack(report);
        report.Clear();
        counters.Pack(report);

        for (const auto& entry : report) {
            if (entry.GetTablePath() != tablePath
                || entry.GetLevel() != NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition)
            {
                continue;
            }
            for (const auto& leaf : entry.GetLeaves()) {
                if (leaf.GetTabletId() == tabletId && leaf.GetFollowerId() == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    // The detailed metrics a node publishes for a table: "none" (DATABASE level), "table"
    // (one bucket for the whole table) or "partition" (a leaf per partition).
    TString GetPublishedDetailedMetrics(TTestActorRuntime& runtime, const TDetailedCountersRegistrations& registrations,
        const TString& database, const TString& table, ui64 tabletId)
    {
        auto findExecutorGroup = [](::NMonitoring::TDynamicCounterPtr group) -> ::NMonitoring::TDynamicCounterPtr {
            auto typeGroup = group ? group->FindSubgroup("type", "DataShard") : nullptr;
            return typeGroup ? typeGroup->FindSubgroup("category", "executor") : nullptr;
        };

        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            auto rawGroup = runtime.GetAppData(nodeIndex).Counters->FindSubgroup("counters", "ydb_detailed_raw");
            auto databaseGroup = rawGroup ? rawGroup->FindSubgroup("database", database) : nullptr;
            auto tableGroup = databaseGroup ? databaseGroup->FindSubgroup("table", table) : nullptr;
            const bool hasTableBucket = bool(findExecutorGroup(tableGroup));

            auto it = registrations.find(std::make_pair(runtime.GetNodeId(nodeIndex), database));
            const bool hasPartitionLeaf = it != registrations.end()
                && HasPublishedPartitionLeaf(*it->second, database + "/" + table, tabletId);

            if (hasTableBucket && !hasPartitionLeaf) {
                return "table";
            }
            if (hasPartitionLeaf && !hasTableBucket) {
                return "partition";
            }
            if (hasTableBucket && hasPartitionLeaf) {
                return "table and partition";
            }
        }

        return "none";
    }

    // SQL-to-runtime: the levels set by SQL reach the DataShards (their table info events)
    // and shape the detailed counters the nodes publish.
    Y_UNIT_TEST(TableMetricsLevelSqlToRuntime) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAlterDatabase(true);
        featureFlags.SetEnableDataShardDetailedMetrics(true);
        // The table info events are observed, which needs the simulated runtime.
        TKikimrRunner kikimr(TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetUseRealThreads(false)
            .SetWithSampleTables(false)
            .SetDynamicNodeCount(1)
            .SetStoragePoolTypes({"hdd1"}));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        TDetailedCountersRegistrations detailedCounters;
        auto detailedCountersObserver = ObserveDetailedCountersRegistrations(runtime, detailedCounters);

        const TString database = "/Root/Test";
        Tests::TTenants tenants(&kikimr.GetTestServer());
        CreateTenantInSimulatedRuntime(runtime, tenants, database, "hdd1");

        auto rootClient = kikimr.GetQueryClient();
        auto tenantClient = kikimr.GetQueryClient(NYdb::NQuery::TClientSettings()
            .Database(database).DiscoveryMode(EDiscoveryMode::Off));
        auto tenantTableClient = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .Database(database).DiscoveryMode(EDiscoveryMode::Off));

        auto execute = [&](NYdb::NQuery::TQueryClient& client, const TString& query) {
            auto result = kikimr.RunCall([&] {
                return client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
        };

        auto getConfiguredLevel = [&](const TString& path) {
            return kikimr.RunCall([&] {
                auto session = tenantTableClient.CreateSession().GetValueSync().GetSession();
                return GetConfiguredMetricsLevel(session, path);
            });
        };

        // The last level each table leader reported, with its tablet.
        struct TReported {
            ui64 TabletId = 0;
            ui32 MetricsLevel = 0;
        };
        THashMap<TString, TReported> reported;
        auto observer = runtime.AddObserver<TEvTabletCounters::TEvTabletSetTableInfo>(
            [&](TEvTabletCounters::TEvTabletSetTableInfo::TPtr& ev) {
                const auto* msg = ev->Get();
                if (msg->FollowerId == 0) {
                    reported[msg->TablePath] = {msg->TabletID, msg->MetricsLevel};
                }
            });

        using TSchemeMetricsSettings = NKikimrSchemeOp::TTableDetailedMetricsSettings;
        struct TExpected {
            TString Table;
            TSchemeMetricsSettings::EMetricsLevel MetricsLevel;
            TString Published;
        };

        // Waits for fresh table info events and published counters of every table to match.
        auto waitFor = [&](const TString& step, const TVector<TExpected>& expected) {
            reported.clear();
            TStringBuilder state;
            for (ui32 attempt = 0; attempt < 90; ++attempt) {
                runtime.SimulateSleep(TDuration::Seconds(1));

                state.clear();
                bool matches = true;
                for (const auto& table : expected) {
                    const auto it = reported.find(database + "/" + table.Table);
                    const ui32 level = it != reported.end() ? it->second.MetricsLevel : 0;
                    const ui64 tabletId = it != reported.end() ? it->second.TabletId : 0;
                    const auto published = GetPublishedDetailedMetrics(runtime, detailedCounters, database, table.Table, tabletId);
                    state << " " << table.Table << ": level " << level << ", published " << published << ";";
                    matches = matches && level == ui32(table.MetricsLevel) && published == table.Published;
                }

                if (matches) {
                    return;
                }
            }

            UNIT_FAIL(step << ":" << state);
        };

        // The database default is TABLE: a table without its own level inherits it.
        execute(rootClient, R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(kikimr.GetTestServer(), "/Root/Test"),
            ui32(TSchemeMetricsSettings::MetricsLevelTable));

        execute(tenantClient, R"(
            CREATE TABLE `/Root/Test/Inherits` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            );

            CREATE TABLE `/Root/Test/Pinned` (
                Key Uint64,
                Value Utf8,
                PRIMARY KEY (Key)
            )
            WITH (METRICS_LEVEL = "TABLE");
        )");
        UNIT_ASSERT(!getConfiguredLevel("/Root/Test/Inherits"));
        UNIT_ASSERT(getConfiguredLevel("/Root/Test/Pinned") == TMetricsSettings::EMetricsLevel::Table);
        waitFor("database default TABLE", {
            {"Inherits", TSchemeMetricsSettings::MetricsLevelTable, "table"},
            {"Pinned", TSchemeMetricsSettings::MetricsLevelTable, "table"},
        });

        // An explicit DATABASE on the table disables its detailed metrics.
        execute(tenantClient, R"(
            ALTER TABLE `/Root/Test/Inherits` SET (METRICS_LEVEL = "DATABASE");
        )");
        UNIT_ASSERT(getConfiguredLevel("/Root/Test/Inherits") == TMetricsSettings::EMetricsLevel::Database);
        waitFor("table override DATABASE", {
            {"Inherits", TSchemeMetricsSettings::MetricsLevelDisabled, "none"},
            {"Pinned", TSchemeMetricsSettings::MetricsLevelTable, "table"},
        });

        // RESET drops the override, the table inherits the database default again.
        execute(tenantClient, R"(
            ALTER TABLE `/Root/Test/Inherits` RESET (METRICS_LEVEL);
        )");
        UNIT_ASSERT(!getConfiguredLevel("/Root/Test/Inherits"));
        waitFor("table override reset", {
            {"Inherits", TSchemeMetricsSettings::MetricsLevelTable, "table"},
            {"Pinned", TSchemeMetricsSettings::MetricsLevelTable, "table"},
        });

        // A new database default reaches the existing inheriting table; the table with its
        // own level keeps it.
        execute(rootClient, R"(
            ALTER DATABASE `/Root/Test` SET (TABLES_METRICS_LEVEL = "PARTITION");
        )");
        UNIT_ASSERT_VALUES_EQUAL(GetTablesMetricsLevel(kikimr.GetTestServer(), "/Root/Test"),
            ui32(TSchemeMetricsSettings::MetricsLevelPartition));
        UNIT_ASSERT(!getConfiguredLevel("/Root/Test/Inherits"));
        UNIT_ASSERT(getConfiguredLevel("/Root/Test/Pinned") == TMetricsSettings::EMetricsLevel::Table);
        waitFor("database default PARTITION", {
            {"Inherits", TSchemeMetricsSettings::MetricsLevelPartition, "partition"},
            {"Pinned", TSchemeMetricsSettings::MetricsLevelTable, "table"},
        });
    }

    Y_UNIT_TEST(ModifyPermissions) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER user1 PASSWORD 'password1';
            CREATE USER user2 PASSWORD 'password2';
            CREATE USER user3 PASSWORD 'password3';
            CREATE USER user4 PASSWORD 'password4';
            CREATE USER user5 PASSWORD 'password5';
            CREATE USER user6 PASSWORD 'password6';
            CREATE USER user7 PASSWORD 'password7';
            CREATE USER user8 PASSWORD 'password8';
            CREATE USER user9 PASSWORD 'password9';
            )";
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << "/Root/table1" << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            query.clear();
            query << R"(
            --!syntax_v1
            CREATE TABLE `)" << "/Root/table2" << R"(` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );)";
            result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT CONNECT ON `/Root` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {.Path = "/Root",
                                                .Permissions = {
                                                            {"user1", {"ydb.database.connect"}}
                                                            }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE "ydb.database.connect" ON `/Root` FROM user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT MODIFY TABLES, 'ydb.tables.read' ON `/Root/table1`, `/Root/table2` TO user2;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE SELECT TABLES, "ydb.tables.modify", ON `/Root/table2` FROM user2;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT "ydb.generic.read", LIST, "ydb.generic.write", USE LEGACY ON `/Root` TO user3, user4, user5;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user3", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}},
                                                    {"user4", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}},
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE "ydb.generic.use_legacy", SELECT, "ydb.generic.list", INSERT ON `/Root` FROM user4, user3;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT ALL ON `/Root` TO user6;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}},
                                                    {"user6", {"ydb.generic.full"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE ALL PRIVILEGES ON `/Root` FROM user6;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT "ydb.generic.use", "ydb.generic.manage" ON `/Root` TO user7 WITH GRANT OPTION;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}},
                                                    {"user7", {"ydb.generic.use", "ydb.generic.manage", "ydb.access.grant"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE GRANT OPTION FOR USE, MANAGE ON `/Root` FROM user7;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT USE LEGACY, FULL LEGACY, FULL, CREATE, DROP, GRANT,
                  SELECT ROW, UPDATE ROW, ERASE ROW, SELECT ATTRIBUTES,
                  MODIFY ATTRIBUTES, CREATE DIRECTORY, CREATE TABLE, CREATE QUEUE,
                  REMOVE SCHEMA, DESCRIBE SCHEMA, ALTER SCHEMA ON `/Root` TO user8;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}},
                                                    {"user8", {"ydb.generic.use_legacy", "ydb.generic.full_legacy", "ydb.generic.full",
                                                                   "ydb.database.create", "ydb.database.drop", "ydb.access.grant", "ydb.granular.select_row",
                                                                   "ydb.granular.update_row", "ydb.granular.erase_row", "ydb.granular.read_attributes",
                                                                  "ydb.granular.write_attributes", "ydb.granular.create_directory", "ydb.granular.create_table",
                                                                  "ydb.granular.create_queue", "ydb.granular.remove_schema", "ydb.granular.describe_schema", "ydb.granular.alter_schema"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE "ydb.granular.write_attributes", "ydb.granular.create_directory", "ydb.granular.create_table", "ydb.granular.create_queue",
                   "ydb.granular.select_row", "ydb.granular.update_row", "ydb.granular.erase_row", "ydb.granular.read_attributes",
                   "ydb.generic.use_legacy", "ydb.generic.full_legacy", "ydb.generic.full", "ydb.database.create", "ydb.database.drop", "ydb.access.grant",
                   "ydb.granular.remove_schema", "ydb.granular.describe_schema", "ydb.granular.alter_schema" ON `/Root` FROM user8;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {
                                                    {"user5", {"ydb.generic.read", "ydb.generic.list", "ydb.generic.write", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                            });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE LIST, INSERT ON `/Root` FROM user9, user4, user5;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {{"user5", {"ydb.generic.read", "ydb.generic.use_legacy"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {
                                                    {"user2", {"ydb.tables.read", "ydb.tables.modify"}}
                                                }
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            REVOKE ALL ON `/Root`, `/Root/table1` FROM user9, user4, user5, user2;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(session, {
                                            {
                                                .Path = "/Root",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table1",
                                                .Permissions = {}
                                            },
                                            {
                                                .Path = "/Root/table2",
                                                .Permissions = {}
                                            }
                                        });
        }
    }

    Y_UNIT_TEST(ModifySysViewDirPermissions) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");  // root@builtin becomes cluster admin
        TKikimrRunner kikimr(settings);

        auto adminSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.database.connect' ON `/Root` TO `user@builtin`;
                )";
            auto result = adminSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto driverConfig = kikimr.GetDriverConfig();
        driverConfig.SetAuthToken("user@builtin");
        const auto driver = TDriver(driverConfig);
        auto userSchemeClient = NYdb::NScheme::TSchemeClient(driver);

        auto userSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .AuthToken("user@builtin")).CreateSession().GetValueSync().GetSession();

        {
            auto result = userSchemeClient.ListDirectory("/Root/.sys").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNAUTHORIZED);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Access denied",
                result.GetIssues().ToString()
            );
        }
        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.granular.describe_schema' ON `/Root/.sys` TO `user@builtin`;
                )";
            auto result = adminSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(adminSession, {
                                            {.Path = "/Root/.sys",
                                                .Permissions = {
                                                    {"user@builtin", {"ydb.granular.describe_schema"}}
                                                }
                                            },
                                        });
        }
        {
            auto result = userSchemeClient.ListDirectory("/Root/.sys").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            auto children = result.GetChildren();
            THashSet<TString> names;
            for (const auto& child : children) {
                names.insert(TString{child.Name});
                UNIT_ASSERT_VALUES_EQUAL(child.Type, NYdb::NScheme::ESchemeEntryType::SysView);
            }
            UNIT_ASSERT(names.contains("partition_stats"));
        }
        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.granular.alter_schema' ON `/Root/.sys` TO `root@builtin`;
                )";
            auto result = userSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNAUTHORIZED);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Access denied",
                result.GetIssues().ToString()
            );
        }
        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.access.grant', 'ydb.granular.alter_schema' ON `/Root/.sys` TO `user@builtin`;
                )";
            auto result = adminSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(adminSession, {{.Path = "/Root/.sys",
                                        .Permissions = {
                                            {"user@builtin", {"ydb.granular.describe_schema",
                                                              "ydb.granular.alter_schema",
                                                              "ydb.access.grant"}}
                                            }
                                        }});
        }
        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.granular.alter_schema' ON `/Root/.sys` TO `other-user@builtin`;
                )";
            auto result = userSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(ModifySysViewPermissions) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");  // root@builtin becomes cluster admin
        TKikimrRunner kikimr(settings);

        auto adminSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.database.connect', 'ydb.granular.describe_schema' ON `/Root` TO `user@builtin`;
                )";
            auto result = adminSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto userSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("user@builtin"))
            .CreateSession().GetValueSync().GetSession();
        auto querySelect = TStringBuilder() << R"(
            --!syntax_v1
            SELECT * FROM `/Root/.sys/nodes`;
            )";

        {
            auto result = userSession.ExecuteDataQuery(querySelect, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "Failed to resolve table `/Root/.sys/nodes` status: AccessDenied., code: 2028",
                result.GetIssues().ToString()
            );
        }
        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                GRANT 'ydb.generic.read' ON `/Root/.sys/nodes` TO `user@builtin`;
                )";
            auto result = adminSession.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CheckPermissions(userSession, {
                                            {.Path = "/Root/.sys/nodes",
                                                .Permissions = {
                                                    {"user@builtin", {"ydb.generic.read"}}
                                                }
                                            },
                                        });
        }
        {
            auto result = userSession.ExecuteDataQuery(querySelect, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);

            auto rs = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(rs.RowsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rs.ColumnsCount(), 9);
        }
    }

    Y_UNIT_TEST(ModifyUnknownPermissions) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER user1 PASSWORD 'password1';
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT ROW SELECT ON `/Root` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "extraneous input 'ROW'", result.GetIssues().ToString());
            CheckPermissions(session, {{.Path = "/Root", .Permissions = {}}});
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT `ydb.database.connect` ON `/Root` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "mismatched input '`ydb.database.connect`'", result.GetIssues().ToString());
            CheckPermissions(session, {{.Path = "/Root", .Permissions = {}}});
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT CONNECT, READ ON `/Root` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "extraneous input 'READ'", result.GetIssues().ToString());
            CheckPermissions(session, {{.Path = "/Root", .Permissions = {}}});
        }

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT "" ON `/Root` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Unknown permission name: ", result.GetIssues().ToString());
            CheckPermissions(session, {{.Path = "/Root", .Permissions = {}}});
        }
    }

    Y_UNIT_TEST(ModifyPermissionsByRelativePath) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER ydbuser PASSWORD 'password1';
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            {
                const TString query = R"(
                    CREATE TABLE `MyApp/Orders` (
                        id Int32 NOT NULL,
                        value Int32,
                        PRIMARY KEY (id)
                    );
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            {
                const TString query = R"(
                    GRANT SELECT ON `MyApp/Orders` TO ydbuser;
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            {
                const TString query = R"(
                    REVOKE SELECT ON `MyApp/Orders` FROM ydbuser;
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST(ModifyPermissionsByRelativePathQueryClient) {
        TKikimrSettings runnerSettings;
        TTestHelper testHelper(runnerSettings);
        auto client = testHelper.GetKikimr().GetQueryClient();
        auto db = testHelper.GetKikimr().GetTableClient();

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("value").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/MyApp/Orders").SetPrimaryKey({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER ydbuser PASSWORD 'password1';
            )";
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            {
                const TString query = R"(
                    GRANT SELECT ON `MyApp/Orders` TO ydbuser;
                )";

                auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            {
                const TString query = R"(
                    REVOKE SELECT ON `MyApp/Orders` FROM ydbuser;
                )";

                auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST(ModifyPermissionsByRelativePathWithoutSlashes) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER ydbuser PASSWORD 'password1';
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            {
                const TString query = R"(
                    CREATE TABLE Orders (
                        id Int32 NOT NULL,
                        value Int32,
                        PRIMARY KEY (id)
                    );
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            {
                const TString query = R"(
                    GRANT SELECT ON Orders TO ydbuser;
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CheckPermissions(session, {{.Path = "/Root/Orders", .Permissions = {{"ydbuser", {"ydb.generic.read"}}}}});
            }

            {
                const TString query = R"(
                    REVOKE SELECT ON Orders FROM ydbuser;
                )";

                auto result = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CheckPermissions(session, {{.Path = "/Root/Orders", .Permissions = {}}});
            }
        }
    }

    Y_UNIT_TEST(ModifyPermissionsByIncorrectPaths) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE USER user1 PASSWORD 'password1';
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            GRANT CONNECT, LIST ON `/Root`, `/UnknownPath` TO user1;
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Path `/UnknownPath` does not exist", result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Error for the path: /UnknownPath", result.GetIssues().ToString());
            CheckPermissions(session, {{.Path = "/Root", .Permissions = {{"user1", {"ydb.database.connect", "ydb.generic.list"}}}}});
        }
    }


    Y_UNIT_TEST(FamilyColumnTest) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableFamiliesTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value String,
                FAMILY Uint32,
                PRIMARY KEY (Key)
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto describeResult = session.DescribeTable(tableName, NYdb::NTable::TDescribeTableSettings()).GetValueSync();
        UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());
        const auto tableDesc = session.DescribeTable(tableName).GetValueSync().GetTableDescription();
        std::vector<TTableColumn> columns = tableDesc.GetTableColumns();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 3);
        TTableColumn& familyColumn = columns[2];
        UNIT_ASSERT_EQUAL(familyColumn.Name, "FAMILY");
        TTypeParser parser(familyColumn.Type);
        auto optionalKind = parser.GetKind();
        UNIT_ASSERT_EQUAL(optionalKind, TTypeParser::ETypeKind::Optional);
        parser.OpenOptional();
        auto kind = parser.GetKind();
        UNIT_ASSERT_EQUAL(kind, TTypeParser::ETypeKind::Primitive);
        auto primitive = parser.GetPrimitive();
        UNIT_ASSERT_EQUAL(primitive, EPrimitiveType::Uint32);

        const auto& columnFamilies = tableDesc.GetColumnFamilies();
        UNIT_ASSERT_VALUES_EQUAL(columnFamilies.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(columnFamilies[0].GetName(), "default");
    }

    Y_UNIT_TEST(UnknownFamilyTest) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableFamiliesTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                PRIMARY KEY (Key)
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(TwoSimilarFamiliesTest) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableFamiliesTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64,
                Value1 String FAMILY Family1,
                PRIMARY KEY (Key),
                FAMILY Family1 (),
                FAMILY Family1 ()
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
    }

    static NKikimrPQ::TPQConfig DefaultPQConfig() {
        NKikimrPQ::TPQConfig pqConfig;
        pqConfig.SetEnabled(true);
        pqConfig.SetEnableProtoSourceIdInfo(true);
        pqConfig.SetTopicsAreFirstClassCitizen(true);
        pqConfig.SetRequireCredentialsInNewProtocol(false);
        pqConfig.AddClientServiceType()->SetName("data-streams");
        return pqConfig;
    }

    void AddChangefeed(EChangefeedMode mode, EChangefeedFormat format) {
        TKikimrRunner kikimr(TKikimrSettings()
            .SetPQConfig(DefaultPQConfig())
            .SetEnableChangefeedDynamoDBStreamsFormat(true)
            .SetEnableChangefeedDebeziumJsonFormat(true));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto builder = TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key");

            if (format == EChangefeedFormat::DynamoDBStreamsJson) {
                builder.AddAttribute("__document_api_version", "1");
            }

            auto result = session.CreateTable("/Root/table", builder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto execOpts = TExecSchemeQuerySettings();
        if (format == EChangefeedFormat::DynamoDBStreamsJson) {
            execOpts.RequestType("_document_api_request");
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = '%s', FORMAT = '%s'
                );
            )", ToString(mode).c_str(), ToString(format).c_str());

            const auto result = session.ExecuteSchemeQuery(query, execOpts).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/table").GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& changefeeds = describeResult.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(0), TChangefeedDescription("feed", mode, format));
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(0).GetState(), EChangefeedState::Enabled);
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` DROP CHANGEFEED `feed`;
            )";

            const auto result = session.ExecuteSchemeQuery(query, execOpts).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AddChangefeed) {
        for (auto mode : GetEnumAllValues<EChangefeedMode>()) {
            if (mode == EChangefeedMode::Unknown) {
                continue;
            }

            for (auto format : GetEnumAllValues<EChangefeedFormat>()) {
                switch (format) {
                case EChangefeedFormat::Unknown:
                    continue;
                case EChangefeedFormat::DynamoDBStreamsJson:
                case EChangefeedFormat::DebeziumJson:
                    if (mode == EChangefeedMode::Updates) {
                        continue;
                    }
                    break;
                default:
                    break;
                }

                AddChangefeed(mode, format);
            }
        }
    }

    Y_UNIT_TEST(AddChangefeedWhenDisabled) {
        TKikimrRunner kikimr(TKikimrSettings()
            .SetPQConfig(DefaultPQConfig())
            .SetEnableChangefeeds(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AddChangefeedNegative) {
        TKikimrRunner kikimr(TKikimrSettings()
            .SetPQConfig(DefaultPQConfig())
            .SetEnableChangefeedDynamoDBStreamsFormat(true)
            .SetEnableChangefeedDebeziumJsonFormat(true));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'FOO', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'BAR'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', BAZ = 'BAR'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        {
            auto result = session.CreateTable("/Root/document-table", TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddAttribute("__document_api_version", "1")
                .Build()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/document-table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'UPDATES', FORMAT = 'DYNAMODB_STREAMS_JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query, TExecSchemeQuerySettings().RequestType("_document_api_request")).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'UPDATES', FORMAT = 'DEBEZIUM_JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(ChangefeedBarriersIntervalBelowOneSecondSql) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            CREATE TABLE `/Root/table` (
                Key Uint64,
                PRIMARY KEY (Key)
            );
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        result = session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                MODE = 'KEYS_ONLY', FORMAT = 'JSON', BARRIERS_INTERVAL = Interval('PT0.5S')
            );
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "barriers_interval must be at least 1 second");
    }

    Y_UNIT_TEST(ChangefeedBarriersIntervalBelowOneSecondApi) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.CreateTable("/Root/table", TTableBuilder()
            .AddNullableColumn("Key", EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("Key")
            .Build()
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        const auto changefeed = TChangefeedDescription("feed", EChangefeedMode::KeysOnly, EChangefeedFormat::Json)
            .WithResolvedTimestamps(TDuration::MilliSeconds(500));
        result = session.AlterTable("/Root/table", TAlterTableSettings()
            .AppendAddChangefeeds(changefeed)
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Resolved timestamps interval must be at least 1 second");
    }

    Y_UNIT_TEST(ChangefeedAwsRegion) {
        TKikimrRunner kikimr(TKikimrSettings()
            .SetPQConfig(DefaultPQConfig())
            .SetEnableChangefeedDynamoDBStreamsFormat(true));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.CreateTable("/Root/table", TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .AddAttribute("__document_api_version", "1")
                .Build()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'DYNAMODB_STREAMS_JSON', AWS_REGION = 'aws:region'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query, TExecSchemeQuerySettings().RequestType("_document_api_request")).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/table").GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& changefeeds = describeResult.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(0).GetAwsRegion(), "aws:region");
        }
    }

    Y_UNIT_TEST(DropChangefeedNegative) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` DROP CHANGEFEED `feed`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` DROP CHANGEFEED `feed`;
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(ChangefeedSchemaChanges, UseQueryService) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default (disabled)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_1` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/table").ExtractValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& changefeeds = describeResult.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(0).GetSchemaChanges(), false);
        }

        { // enabled
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_2` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', SCHEMA_CHANGES = TRUE
                );
            )";

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describeResult = session.DescribeTable("/Root/table").ExtractValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& changefeeds = describeResult.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(1).GetSchemaChanges(), true);
        }
    }

    Y_UNIT_TEST(ChangefeedRetentionPeriod) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default (1d)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_1` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed_1").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetRetentionPeriod(), TDuration::Days(1));
        }

        { // custom (1h)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_2` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT1H")
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed_2").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetRetentionPeriod(), TDuration::Hours(1));
        }

        { // alter
            auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed_2` SET (
                    RETENTION_PERIOD = Interval("PT2H")
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed_2").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetRetentionPeriod(), TDuration::Hours(2));
        }

        { // non-positive (invalid)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_3` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT0H")
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        { // too much (32d)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed_3` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("P32D")
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(ChangefeedRetentionStorage, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            if constexpr (UseQueryService) {
                Y_UNUSED(session);
                return queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            } else {
                Y_UNUSED(queryClient);
                return session.ExecuteSchemeQuery(query).ExtractValueSync();
            }
        };

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default (not defined)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT(!desc.GetTopicDescription().GetRetentionStorageMb().has_value());
        }

        { // alter (100 MB)
            auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` SET (
                    RETENTION_STORAGE_MB = 100
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetRetentionStorageMb().value(), 100);
        }
    }

    Y_UNIT_TEST_TWIN(ChangefeedWriteSpeed, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            if constexpr (UseQueryService) {
                Y_UNUSED(session);
                return queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            } else {
                Y_UNUSED(queryClient);
                return session.ExecuteSchemeQuery(query).ExtractValueSync();
            }
        };

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default (1 MB/s)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitionWriteSpeedBytesPerSecond(), 1_MB);
        }

        { // alter (2 MB/s)
            auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` SET (
                    PARTITION_WRITE_SPEED_BYTES_PER_SECOND = 2097152
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitionWriteSpeedBytesPerSecond(), 2_MB);
        }
    }

    Y_UNIT_TEST_TWIN(ChangefeedWriteBurst, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            if constexpr (UseQueryService) {
                Y_UNUSED(session);
                return queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            } else {
                Y_UNUSED(queryClient);
                return session.ExecuteSchemeQuery(query).ExtractValueSync();
            }
        };

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default (1 MB)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitionWriteBurstBytes(), 1_MB);
        }

        { // alter (2 MB)
            auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` SET (
                    PARTITION_WRITE_BURST_BYTES = 2097152
                );
            )";

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table/feed").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitionWriteBurstBytes(), 2_MB);
        }
    }

    Y_UNIT_TEST(ChangefeedTopicPartitions) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // Uint64 key
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table_1` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_1` ADD CHANGEFEED `feed_1` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table_1/feed_1").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitions().size(), 1);
        }

        { // custom
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_1` ADD CHANGEFEED `feed_2` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 10
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table_1/feed_2").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitions().size(), 10);
        }

        { // non-positive (invalid)
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_1` ADD CHANGEFEED `feed_3` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 0
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        { // Utf8 key
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table_2` (
                    Key Utf8,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_2` ADD CHANGEFEED `feed_1` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table_2/feed_1").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitions().size(), 1);
        }

        { // custom
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_2` ADD CHANGEFEED `feed_2` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 10
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(ChangefeedTopicAutoPartitioning) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // Uint64 key
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table_tap` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // default
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_tap` ADD CHANGEFEED `feed_1` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 7,  TOPIC_MAX_ACTIVE_PARTITIONS = 777, TOPIC_AUTO_PARTITIONING = 'ENABLED'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table_tap/feed_1").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitions().size(), 7);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitioningSettings().GetMinActivePartitions(), 7);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitioningSettings().GetMaxActivePartitions(), 777);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy(), NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp);
        }

        { // disabled
            auto query = R"(
                --!syntax_v1
                ALTER TABLE `/Root/table_tap` ADD CHANGEFEED `feed_2` WITH (
                    MODE = 'KEYS_ONLY', FORMAT = 'JSON', TOPIC_AUTO_PARTITIONING='DISABLED'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = pq.DescribeTopic("/Root/table_tap/feed_2").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy(), NYdb::NTopic::EAutoPartitioningStrategy::Disabled);
        }
    }

    Y_UNIT_TEST(ChangefeedAttributes) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().ExtractValueSync().GetSession();

        {
            auto result = session.CreateTable("/Root/table", TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Value", EPrimitiveType::String)
                .SetPrimaryKeyColumn("Key")
                .Build()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const auto changefeed = TChangefeedDescription("feed", EChangefeedMode::KeysOnly, EChangefeedFormat::Json)
            .AddAttribute("key", "value");

        {
            auto result = session.AlterTable("/Root/table", TAlterTableSettings()
                .AppendAddChangefeeds(changefeed)
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.DescribeTable("/Root/table").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            const auto& changefeeds = result.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.at(0), changefeed);
            UNIT_ASSERT(changefeeds.at(0).GetAttributes() == changefeed.GetAttributes());
        }
    }

    Y_UNIT_TEST(ChangefeedOnIndexTable) {
        TKikimrRunner kikimr(TKikimrSettings()
            .SetPQConfig(DefaultPQConfig())
            .SetEnableChangefeedsOnIndexTables(true));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key),
                    INDEX SyncIndex GLOBAL SYNC ON (`Value`),
                    INDEX AsyncIndex GLOBAL ASYNC ON (`Value`)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const auto changefeed = TChangefeedDescription("feed", EChangefeedMode::KeysOnly, EChangefeedFormat::Json);
        {
            auto result = session.AlterTable("/Root/table/AsyncIndex", TAlterTableSettings()
                .AppendAddChangefeeds(changefeed)
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        }
        {
            auto result = session.AlterTable("/Root/table/SyncIndex", TAlterTableSettings()
                .AppendAddChangefeeds(changefeed)
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DescribeIndexTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto scheme = NYdb::NScheme::TSchemeClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key),
                    INDEX SyncIndex GLOBAL SYNC ON (`Value`)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto desc = scheme.DescribePath("/Root/table/SyncIndex").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetEntry().Name, "SyncIndex");
        }
        {
            auto desc = session.DescribeTable("/Root/table/SyncIndex").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetEntry().Name, "SyncIndex");
        }
    }

    Y_UNIT_TEST(CreatedAt) {
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto scheme = NYdb::NScheme::TSchemeClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/dir/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        NYdb::NScheme::TVirtualTimestamp createdAt;

        { // describe table
            auto desc = session.DescribeTable("/Root/dir/table").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            createdAt = desc.GetEntry().CreatedAt;
            UNIT_ASSERT(createdAt.PlanStep > 0);
            UNIT_ASSERT(createdAt.TxId != 0);
        }

        { // describe dir
            auto desc = scheme.DescribePath("/Root/dir").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetEntry().CreatedAt, createdAt);
        }

        { // list dir
            auto desc = scheme.ListDirectory("/Root/dir").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetEntry().CreatedAt, createdAt);

            UNIT_ASSERT_VALUES_EQUAL(desc.GetChildren().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetChildren()[0].CreatedAt, createdAt);
        }

        { // copy table
            const auto result = session.CopyTable("/Root/dir/table", "/Root/dir/copy").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto desc = session.DescribeTable("/Root/dir/copy").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT(desc.GetEntry().CreatedAt > createdAt);
        }
    }

    Y_UNIT_TEST(NEG_CreateTableWithUnsupportedStoreType) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableStoreName = "/Root/TableStoreTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE SomeTable (
                Key Timestamp NOT NULL,
                Value1 String,
                Value2 Int64 NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = UNSUPPORTED
            );
        )";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
    }


    Y_UNIT_TEST(CreateAlterDropTableStore) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableStoreName = "/Root/TableStoreTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

#if 0 // TODO
        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLESTORE `)" << tableStoreName << R"(`
                SET (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10)
            ;)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
#endif
        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLESTORE `)" << tableStoreName << R"(`;)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

#if 0 // TODO
    Y_UNIT_TEST(CreateDropInheritedColumnTable) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/TableTest";
        TString tableStoreName = "/Root/TableStoreTest";
        TString columnTableName = "/Root/TableStoreTest/ColumnTableTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key)
            WITH (
                STORE = ROW,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << columnTableName << R"(` ()
            INHERITS `)" << tableName << R"(`
            PARTITION BY HASH(Key)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 5
            )
            TABLESTORE `)" << tableStoreName << R"(`;)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query4 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query4).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query5 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << columnTableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query5).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
#endif

    Y_UNIT_TEST(CreateTableStoreNegative) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableStoreName = "/Root/TableStoreTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = ROW,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());

        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());

        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = COLUMN
            );)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateAlterDropColumnTableInStore) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableStoreName = "/Root/TableStoreTest";
        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLESTORE `)" << tableStoreName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                PRIMARY KEY (Key)
            )
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TString tableName = "/Root/TableStoreTest/ColumnTableTest";
        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH (Key)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
#if 0 // TODO
        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
#endif
        auto query4 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query4).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query5 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLESTORE `)" << tableStoreName << R"(`;)";
        result = session.ExecuteSchemeQuery(query5).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateDropColumnTable) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/ColumnTableTest";

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                Value2 Int64 NOT NULL,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto settings = TDescribeTableSettings()
                .WithTableStatistics(true);
            auto describeResult = session.DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            // TODO: table type
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(description.GetPartitionsCount(), 10);
            UNIT_ASSERT_VALUES_EQUAL(description.GetPrimaryKeyColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetPrimaryKeyColumns()[0], "Key");

            for (auto& column : columns) {
                auto type = column.Type.ToString();
                UNIT_ASSERT(column.Name != "Key" || type == "Uint64"); // NOT NULL
                UNIT_ASSERT(column.Name != "Value1" || type == "String?");
                UNIT_ASSERT(column.Name != "Value2" || type == "Int64"); // NOT NULL
            }

            auto partSettings = description.GetPartitioningSettings().GetProto();
            auto& partition_by = partSettings.partition_by();

            UNIT_ASSERT_VALUES_EQUAL(partition_by.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(partition_by[0], "Key");
            // TODO: TTL
        }

        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(OlapSharding_KeyOnly) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/ColumnTableTest";

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Uint64 NOT NULL,
                Value1 String,
                Value2 Int64 NOT NULL,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key, Value1)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateDropColumnTableNegative) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/ColumnTableTest";

        { // zero partitions count
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Uint64 NOT NULL,
                    Value1 String,
                    PRIMARY KEY (Key)
                )
                PARTITION BY HASH (Key)
                WITH (
                    STORE = COLUMN,
                    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 0
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        { // nullable pk columns are disabled by default
            kikimr.GetTestServer().GetRuntime()->GetAppData().ColumnShardConfig.SetAllowNullableColumnsInPK(false);
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Uint64,
                    Value1 String,
                    PRIMARY KEY (Key)
                )
                WITH (
                    STORE = COLUMN,
                    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        { // disallow nullable key
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Uint64,
                    Value1 String,
                    PRIMARY KEY (Key)
                )
                PARTITION BY HASH (Key)
                WITH (
                    STORE = COLUMN,
                    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AlterColumnTableTtl, ELocalIndexAsSchemeObject) {
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto runnerSettings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        runnerSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TKikimrRunner kikimr(runnerSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/ColumnTableTest";

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Timestamp NOT NULL,
                Value1 Date,
                Value2 Datetime NOT NULL,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << tableName << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_value1, TYPE=MAX, FEATURES=`{\"column_name\": \"Value1\"}`))";
            result = session.ExecuteSchemeQuery(query2).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << tableName << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_value2, TYPE=MAX, FEATURES=`{\"column_name\": \"Value2\"}`))";
            result = session.ExecuteSchemeQuery(query2).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` SET(TTL = Interval("P1D") ON Key);)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` RESET (TTL);)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query4 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` SET(TTL = Interval("P1D") ON Value1);)";
        result = session.ExecuteSchemeQuery(query4).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query5 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` SET(TTL = Interval("P1D") ON Value2);)";
        result = session.ExecuteSchemeQuery(query5).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto query6 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query6).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(ColumnTableTieringObjectKeyPrefix, ETieringObjectKeyTree, ETieringTableLocation) {
        const bool enableTree = Arg<0>() == ETieringObjectKeyTree::Enabled;
        const bool inStore = Arg<1>() == ETieringTableLocation::InStore;
        TKikimrSettings settings;
        settings.WithSampleTables = false;
        settings.SetEnableTieringInColumnShard(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableTieringObjectKeyTree(enableTree);
        TTestHelper helper(settings);
        helper.CreateTier("tier1");
        auto db = helper.GetKikimr().GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        if (inStore) {
            const auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLESTORE `/Root/tiering_store` (ts Timestamp NOT NULL, value String, PRIMARY KEY(ts))
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
            )").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const TString tableName = inStore ? "/Root/tiering_store/tiering_tree" : "/Root/tiering_tree";
        const auto checkTier = [&](const std::optional<TString>& prefix) {
            const auto desc = session.DescribeTable(tableName).GetValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            const auto ttl = desc.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT(ttl);
            UNIT_ASSERT_VALUES_EQUAL(ttl->GetTiers().size(), 1);
            const auto& action = std::get<TTtlEvictToExternalStorageAction>(ttl->GetTiers()[0].GetAction());
            UNIT_ASSERT_VALUES_EQUAL(action.GetStorage(), "/Root/tier1");
            UNIT_ASSERT(action.GetObjectKeyPrefix() == prefix);
        };
        const TString createBase = TStringBuilder() << "CREATE TABLE `" << tableName
            << "` (ts Timestamp NOT NULL, value String, PRIMARY KEY(ts))"
            << " WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1, TTL = ";
        const auto create = session.ExecuteSchemeQuery(createBase
            + R"(Interval("P1D") TO EXTERNAL DATA SOURCE `/Root/tier1`.`archive/data` ON ts);)").GetValueSync();
        std::optional<TString> currentPrefix;
        if (!enableTree) {
            UNIT_ASSERT_C(!create.IsSuccess(), create.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(create.GetIssues().ToString(), "Tree object keys are disabled");
            const auto legacy = session.ExecuteSchemeQuery(createBase
                + R"(Interval("P1D") TO EXTERNAL DATA SOURCE `/Root/tier1` ON ts);)").GetValueSync();
            UNIT_ASSERT_C(legacy.IsSuccess(), legacy.GetIssues().ToString());
        } else {
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
            currentPrefix = "archive/data";
        }
        checkTier(currentPrefix);

        const auto alterPrefix = [&](const std::optional<TString>& prefix) {
            const auto result = session.ExecuteSchemeQuery(TStringBuilder() << "ALTER TABLE `" << tableName
                << "` SET TTL Interval(\"P2D\") TO EXTERNAL DATA SOURCE `/Root/tier1`"
                << (prefix ? ".`" + *prefix + "`" : "") << " ON ts;").GetValueSync();
            if (prefix && !enableTree) {
                UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Tree object keys are disabled");
            } else if (prefix && prefix->size() > 800) {
                UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "must not exceed 800 bytes");
            } else {
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                currentPrefix = prefix;
            }
            checkTier(currentPrefix);
        };
        alterPrefix(TString("another/path"));
        alterPrefix(TString());
        alterPrefix(std::nullopt);
        alterPrefix(TString("archive/data"));
        alterPrefix(TString(801, 'x'));

        for (const TString& suffix : {TString(R"(SET TTL Interval("P1D") DELETE ON ts;)"), TString("RESET (TTL);")}) {
            const auto result = session.ExecuteSchemeQuery(TStringBuilder() << "ALTER TABLE `" << tableName << "` " << suffix)
                .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        const auto desc = session.DescribeTable(tableName).GetValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        UNIT_ASSERT(!desc.GetTableDescription().GetTtlSettings());
        alterPrefix(enableTree ? std::make_optional(TString("after/reset")) : std::nullopt);
    }

    Y_UNIT_TEST(AlterColumnTableTiering) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        runnerSettings.SetEnableTieringInColumnShard(true);
        TTestHelper testHelper(runnerSettings);
        auto db = testHelper.GetKikimr().GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString tableName = "/Root/ColumnTableTest";

        testHelper.CreateTier("tier1");
        testHelper.CreateTier("tier2");

        auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `)" << tableName << R"(` (
                Key Timestamp NOT NULL,
                Value1 String,
                Value2 Int64 NOT NULL,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10,
                TTL = Interval("PT10S") TO EXTERNAL DATA SOURCE `/Root/tier1` ON Key
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        { // describe table
            auto desc = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            UNIT_ASSERT(desc.GetTableDescription().GetTtlSettings());
            auto ttl = desc.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(ttl->GetTiers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TTtlEvictToExternalStorageAction>(ttl->GetTiers()[0].GetAction()).GetStorage(), "/Root/tier1");
            UNIT_ASSERT_VALUES_EQUAL(std::get<TDateTypeColumnModeSettings>(ttl->GetTiers()[0].GetExpression()).GetExpireAfter(), TDuration::Seconds(10));
        }
        auto query2 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` SET (TTL = Interval("PT10S") TO EXTERNAL DATA SOURCE `/Root/tier2` ON Key);)";
        result = session.ExecuteSchemeQuery(query2).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        { // describe table
            auto desc = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            UNIT_ASSERT(desc.GetTableDescription().GetTtlSettings());
            auto ttl = desc.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(ttl->GetTiers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TTtlEvictToExternalStorageAction>(ttl->GetTiers()[0].GetAction()).GetStorage(), "/Root/tier2");
            UNIT_ASSERT_VALUES_EQUAL(std::get<TDateTypeColumnModeSettings>(ttl->GetTiers()[0].GetExpression()).GetExpireAfter(), TDuration::Seconds(10));
        }

        auto query3 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` RESET (TTL);)";
        result = session.ExecuteSchemeQuery(query3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        { // describe table
            auto desc = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            auto ttl = desc.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT(!ttl);
        }

        auto query4 = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE `)" << tableName << R"(` SET (TTL = Interval("PT10S") TO EXTERNAL DATA SOURCE `/Root/tier1` ON Key);)";
        result = session.ExecuteSchemeQuery(query4).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        { // describe table
            auto desc = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            UNIT_ASSERT(desc.GetTableDescription().GetTtlSettings());
            auto ttl = desc.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(ttl->GetTiers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(std::get<TTtlEvictToExternalStorageAction>(ttl->GetTiers()[0].GetAction()).GetStorage(), "/Root/tier1");
            UNIT_ASSERT_VALUES_EQUAL(std::get<TDateTypeColumnModeSettings>(ttl->GetTiers()[0].GetExpression()).GetExpireAfter(), TDuration::Seconds(10));
        }

        auto query5 = TStringBuilder() << R"(
            --!syntax_v1
            DROP TABLE `)" << tableName << R"(`;)";
        result = session.ExecuteSchemeQuery(query5).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(AlterSequence) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto client = kikimr.GetQueryClient();

        TString tableName = "/Root/TableTest";

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto id = session.GetId();

            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Serial,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        TString sequencePath = "/Root/TableTest/_serial_column_Key";

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto id = session.GetId();

            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `)" << sequencePath << R"(`
                    START WITH 50
                    INCREMENT BY 11;
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto runtime = kikimr.GetTestServer().GetRuntime();
            TActorId sender = runtime->AllocateEdgeActor();
            auto describeResult = DescribeTable(&kikimr.GetTestServer(), sender, sequencePath);
            UNIT_ASSERT_VALUES_EQUAL(describeResult.GetStatus(), NKikimrScheme::StatusSuccess);
            auto& sequenceDescription = describeResult.GetPathDescription().GetSequenceDescription();
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetName(), "_serial_column_Key");
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetMinValue(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetMaxValue(), 9223372036854775807);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetStartValue(), 50);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetCache(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetIncrement(), 11);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetCycle(), false);
            UNIT_ASSERT_VALUES_EQUAL(sequenceDescription.GetDataType(), "Int64");
        }

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto id = session.GetId();

            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `)" << sequencePath << R"(`
                    RESTART WITH 1000;
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto id = session.GetId();

            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `/Root/seq`
                    RESTART WITH 1000;
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto id = session.GetId();

            auto query = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE `/Root/seq`
                    START WITH 2000;
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(!result.IsSuccess());
        }
    }

    Y_UNIT_TEST(AlterSequenceRestartWith) {
       TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TKikimrRunner kikimr(runnerSettings);
        auto client = kikimr.GetQueryClient();

        TString tableName = "/Root/TableTest";

        auto session = client.GetSession().GetValueSync().GetSession();

        auto tableClient = kikimr.GetTableClient();
        auto tableClientSession = tableClient.CreateSession().GetValueSync().GetSession();

        {
            auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TABLE `)" << tableName << R"(` (
                    Key Int64,
                    Value Serial,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                INSERT INTO `)" << tableName << R"(` (Key, Value) VALUES (1, 1);
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                SELECT * FROM `)" << tableName << R"(`;
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"(
                [[[1];1]]
            )", FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                INSERT INTO `)" << tableName << R"(` (Key) VALUES (2), (3);
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                SELECT * FROM `)" << tableName << R"(`;
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"(
                [[[1];1];[[2];1];[[3];2]]
            )", FormatResultSetYson(result.GetResultSet(0)));
        }

        TString sequencePath = "/Root/TableTest/_serial_column_Value";

        {
            const auto queryAlter = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `)" << sequencePath << R"(`
                    RESTART 105
                    INCREMENT 2;
            )";

            auto resultAlter = session.ExecuteQuery(queryAlter, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(resultAlter.IsSuccess(), resultAlter.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                INSERT INTO `)" << tableName << R"(` (Key) VALUES (105), (107);
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                SELECT * FROM `)" << tableName << R"(`;
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"(
                [[[1];1];[[2];1];[[3];2];[[105];105];[[107];107]]
            )", FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            const auto queryAlter = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `)" << sequencePath << R"(`
                    START 206;
            )";

            auto resultAlter = session.ExecuteQuery(queryAlter, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(resultAlter.IsSuccess(), resultAlter.GetIssues().ToString());
        }

        {
            const auto queryAlter = TStringBuilder() << R"(
                --!syntax_v1
                ALTER SEQUENCE IF EXISTS `)" << sequencePath << R"(`
                    RESTART;
            )";

            auto resultAlter = session.ExecuteQuery(queryAlter, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(resultAlter.IsSuccess(), resultAlter.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                INSERT INTO `)" << tableName << R"(` (Key) VALUES (206), (208);
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                SELECT * FROM `)" << tableName << R"(`;
            )";

            auto result = tableClientSession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            UNIT_ASSERT_C(!result.GetResultSets().empty(), "results are empty");
            CompareYson(R"(
                [[[1];1];[[2];1];[[3];2];[[105];105];[[107];107];[[206];206];[[208];208]]
            )", FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST(Int8Int16) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString tableName("/Root/Types");
        auto createTable = Sprintf(R"(
            CREATE TABLE `%s` (
                CUint8 Uint8,
                CInt8 Int8,
                CUint16 Uint16,
                CInt16 Int16,
                PRIMARY KEY (CUint8, CInt8, CUint16, CInt16))
        )", tableName.c_str());

        auto result = session.ExecuteSchemeQuery(createTable).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (size_t i = 0; i < 10; ++i) {
            rows.AddListItem()
                .BeginStruct()
                .AddMember("CUint8").Uint8(i)
                .AddMember("CInt8").Int8(i)
                .AddMember("CUint16").Uint16(i)
                .AddMember("CInt16").Int16(i)
                .EndStruct();
        }
        rows.EndList();

        result = db.BulkUpsert(tableName, rows.Build()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto readSettings = TReadTableSettings()
            .AppendColumns("CUint8")
            .AppendColumns("CInt8")
            .AppendColumns("CUint16")
            .AppendColumns("CInt16");

        auto it = session.ReadTable(tableName, readSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), result.GetIssues().ToString());

        bool eos = false;
        while (!eos) {
            auto part = it.ReadNext().ExtractValueSync();
            if (!part.IsSuccess()) {
                eos = true;
                UNIT_ASSERT_C(part.EOS(), result.GetIssues().ToString());
                continue;
            }
            auto resultSet = part.ExtractPart();
            TResultSetParser parser(resultSet);
            for (size_t i = 0; parser.TryNextRow(); ++i) {
                {
                    auto& c = parser.ColumnParser("CUint8");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetOptionalUint8().value());
                }
                {
                    auto& c = parser.ColumnParser("CInt8");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetOptionalInt8().value());
                }
                {
                    auto& c = parser.ColumnParser("CUint16");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetOptionalUint16().value());
                }
                {
                    auto& c = parser.ColumnParser("CInt16");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetOptionalInt16().value());
                }
            }
        }

        session.Close().GetValueSync();
    }

    Y_UNIT_TEST(Int8Int16Olap) {
        TKikimrRunner kikimr;

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString tableName("/Root/Types");
        auto createTable = Sprintf(R"(
            CREATE TABLE `%s` (
                CUint8 Uint8 NOT NULL,
                CInt8 Int8 NOT NULL,
                CUint16 Uint16 NOT NULL,
                CInt16 Int16 NOT NULL,
                PRIMARY KEY (CUint8, CInt8, CUint16, CInt16))
            PARTITION BY HASH(CUint8, CInt8, CUint16, CInt16)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            )
        )", tableName.c_str());

        auto result = session.ExecuteSchemeQuery(createTable).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto schema = std::make_shared<arrow::Schema>(
            std::vector<std::shared_ptr<arrow::Field>>{
                arrow::field("CUint8", arrow::uint8(), false),
                arrow::field("CInt8", arrow::int8(), false),
                arrow::field("CUint16", arrow::uint16(), false),
                arrow::field("CInt16", arrow::int16(), false)
            });

        size_t rowsCount = 10;
        auto builders = NArrow::MakeBuilders(schema, rowsCount);
        for (size_t i = 0; i < rowsCount; ++i) {
            Y_ABORT_UNLESS(NArrow::Append<arrow::UInt8Type>(*builders[0], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::Int8Type>(*builders[1], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::UInt16Type>(*builders[2], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::Int16Type>(*builders[3], i));
        }
        auto batch = arrow::RecordBatch::Make(schema, rowsCount, NArrow::Finish(std::move(builders)));

        TString strSchema = NArrow::SerializeSchema(*schema);
        TString strBatch = NArrow::SerializeBatchNoCompression(batch);

        result = db.BulkUpsert(tableName, NYdb::NTable::EDataFormat::ApacheArrow,
            strBatch, strSchema).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto scan = Sprintf("SELECT * FROM `%s` ORDER BY CUint8", tableName.c_str());
        auto it = db.StreamExecuteScanQuery(scan).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), result.GetIssues().ToString());

        bool eos = false;
        while (!eos) {
            auto part = it.ReadNext().ExtractValueSync();
            if (!part.IsSuccess()) {
                eos = true;
                UNIT_ASSERT_C(part.EOS(), result.GetIssues().ToString());
                continue;
            }
            auto resultSet = part.ExtractResultSet();
            TResultSetParser parser(resultSet);
            for (size_t i = 0; parser.TryNextRow(); ++i) {
                {
                    auto& c = parser.ColumnParser("CUint8");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetUint8());
                }
                {
                    auto& c = parser.ColumnParser("CInt8");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetInt8());
                }
                {
                    auto& c = parser.ColumnParser("CUint16");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetUint16());
                }
                {
                    auto& c = parser.ColumnParser("CInt16");
                    UNIT_ASSERT_VALUES_EQUAL(i, c.GetInt16());
                }
            }
        }

        session.Close().GetValueSync();
    }

    Y_UNIT_TEST(DisableExternalDataSourcesOnServerless) {
        auto ydb = NWorkloadManager::TYdbSetupSettings()
            .CreateSampleTenants(true)
            .EnableExternalDataSourcesOnServerless(false)
            .Create();

        auto checkDisabled = [](const auto& result) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External data sources are disabled for serverless domains. Please contact your system administrator to enable it", result.GetIssues().ToString());
        };

        auto checkNotFound = [](const auto& result, const TString& path, const TString& error) {
            const auto& issuesString = result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, issuesString);
            UNIT_ASSERT_STRING_CONTAINS_C(issuesString, TStringBuilder() << "Path `" << path << "` does not exist", issuesString);
            UNIT_ASSERT_STRING_CONTAINS_C(issuesString, error, issuesString);
        };

        const auto& createSourceSql = R"(
            CREATE EXTERNAL DATA SOURCE MyExternalDataSource WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );)";

        const auto& createTableSql = R"(
            CREATE EXTERNAL TABLE MyExternalTable (
                Key Uint64,
                Value String
            ) WITH (
                DATA_SOURCE="MyExternalDataSource",
                LOCATION="/"
            );)";

        const auto& dropSourceSql = "DROP EXTERNAL DATA SOURCE MyExternalDataSource;";

        const auto& dropTableSql = "DROP EXTERNAL TABLE MyExternalTable;";

        auto settings = NWorkloadManager::TQueryRunnerSettings().PoolId("");

        // Dedicated, enabled
        settings.Database(ydb->GetSettings().GetDedicatedTenantName()).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSourceSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createTableSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropTableSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSourceSql, settings));

        // Shared, enabled
        settings.Database(ydb->GetSettings().GetSharedTenantName()).NodeIndex(ydb->GetSharedTenantInfo().NodeIdx);
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSourceSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createTableSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropTableSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSourceSql, settings));

        // Serverless, disabled
        settings.Database(ydb->GetSettings().GetServerlessTenantName()).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);
        checkDisabled(ydb->ExecuteQuery(createSourceSql, settings));
        checkDisabled(ydb->ExecuteQuery(createTableSql, settings));
        checkNotFound(ydb->ExecuteQuery(dropTableSql, settings), ydb->GetSettings().GetServerlessTenantName() + "/MyExternalTable", "Executing ESchemeOpDropExternalTable");
        checkNotFound(ydb->ExecuteQuery(dropSourceSql, settings), ydb->GetSettings().GetServerlessTenantName() + "/MyExternalDataSource", "Executing operation with object \"EXTERNAL_DATA_SOURCE\"");
    }

    Y_UNIT_TEST(CreateExternalDataSource) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableQueryServiceConfig()->AddHostnamePatterns("my-bucket|other-bucket");
        appCfg.MutableFeatureFlags()->SetEnableReplaceIfExistsForExternalEntities(true);

        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        {
            auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource);
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo);
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetSourceType(), "ObjectStorage");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetInstallation(), "");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetLocation(), "my-bucket");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetName(), SplitPath(externalDataSourceName).back());
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo->Description.GetAuth().HasNone());
        }

        auto queryClient = kikimr.GetQueryClient();
        {
            auto query = TStringBuilder() << R"(
                CREATE OR REPLACE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="other-bucket",
                    AUTH_METHOD="NONE"
                );)";
            auto result = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetLocation(), "other-bucket");
        }

        {
            const auto result = queryClient.ExecuteQuery(fmt::format(R"(
                CREATE OR REPLACE EXTERNAL DATA SOURCE `{external_source}` WITH (
                    SOURCE_TYPE="YT",
                    LOCATION="other-bucket",
                    AUTH_METHOD="NONE"
                );)",
                "external_source"_a = externalDataSourceName
            ), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Changing external data source type is not allowed");
        }
    }

    Y_UNIT_TEST_TWIN(CreateExternalDataSourceWithSa, UseSchemaSecrets) {
        NKqp::TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        settings.AppConfig.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr{ settings };
        if (UseSchemaSecrets) {
            kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        }

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        const TString secretId = "mysasignature";
        const TString secretValue = "mysasignaturevalue";
        CreateSecret<UseSchemaSecrets>(secretId, secretValue, session);
        auto query = TStringBuilder() << Sprintf(
            R"(
                CREATE EXTERNAL DATA SOURCE `%s` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="SERVICE_ACCOUNT",
                    SERVICE_ACCOUNT_ID="mysa",
                    %s="%s"
                );
            )",
            externalDataSourceName.c_str(),
            UseSchemaSecrets ? "SERVICE_ACCOUNT_SECRET_PATH" : "SERVICE_ACCOUNT_SECRET_NAME",
            secretId.c_str()
        );
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
        UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource);
        UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo);
        UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetSourceType(), "ObjectStorage");
        UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetInstallation(), "");
        UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetLocation(), "my-bucket");
        UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetName(), SplitPath(externalDataSourceName).back());
        UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo->Description.GetAuth().HasServiceAccount());
        UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetAuth().GetServiceAccount().GetId(), "mysa");
        UNIT_ASSERT_VALUES_EQUAL(
            externalDataSource.ExternalDataSourceInfo->Description.GetAuth().GetServiceAccount().GetSecretName(),
            UseSchemaSecrets ? "/Root/" + secretId : secretId
        );
    }

    Y_UNIT_TEST(DisableCreateExternalDataSource) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External data sources are disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DisableCreateExternalDataSourceByAvailableFlag) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(true);
        appCfg.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External source with type ObjectStorage is disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(DisableS3ExternalDataSource, UseSchemaSecrets) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(false);
        appCfg.MutableQueryServiceConfig()->AddAvailableExternalDataSources("PostgreSQL");
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        if (UseSchemaSecrets) {
            kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        }

        const TString secretId = "secretName" + ToString(UseSchemaSecrets);
        const TString secretValue = "MySecretData";
        const auto okQueryTemplate = R"sql(
            CREATE EXTERNAL DATA SOURCE `%s` WITH (
                SOURCE_TYPE="PostgreSQL",
                LOCATION="my-bucket",
                AUTH_METHOD="BASIC",
                LOGIN="admin",
                %s = "%s",
                DATABASE_NAME="cheburashka"
            );
        )sql";
        const auto failQueryTemplate = R"sql(
            CREATE EXTERNAL DATA SOURCE `{}` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );
        )sql";

        { // with table client
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();
            TString externalDataSourceName = "/Root/ExternalDataSource2";
            const auto failQuery = Sprintf(failQueryTemplate, externalDataSourceName.c_str());
            auto result = session.ExecuteSchemeQuery(failQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External source with type ObjectStorage is disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());

            CreateSecret<UseSchemaSecrets>(secretId, secretValue, session);

            const auto okQuery = Sprintf(okQueryTemplate, externalDataSourceName.c_str(), UseSchemaSecrets ? "PASSWORD_SECRET_PATH" : "PASSWORD_SECRET_NAME", secretId.c_str());
            result = session.ExecuteSchemeQuery(okQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // with query client
            auto client = kikimr.GetQueryClient();
            auto session = client.GetSession().GetValueSync().GetSession();
            TString externalDataSourceName = "/Root/ExternalDataSource";
            const auto failQuery = Sprintf(failQueryTemplate, externalDataSourceName.c_str());
            auto result = session.ExecuteQuery(failQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External source with type ObjectStorage is disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());

            const auto okQuery = Sprintf(okQueryTemplate, externalDataSourceName.c_str(), UseSchemaSecrets ? "PASSWORD_SECRET_PATH" : "PASSWORD_SECRET_NAME", secretId.c_str());
            result = session.ExecuteQuery(okQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateExternalDataSourceValidationAuthMethod) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="UNKNOWN"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Unknown AUTH_METHOD = UNKNOWN", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateExternalDataSourceValidationSourceType) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="UnknownSourceType",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Unknown source type: UnknownSourceType", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateExternalDataSourceValidationLocation) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableQueryServiceConfig()->AddHostnamePatterns("common-bucket");
        appCfg.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SCHEME_ERROR);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "It is not allowed to access hostname 'my-bucket'", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DropExternalDataSource) {
        NKqp::TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        settings.AppConfig.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr(settings);

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"( DROP EXTERNAL DATA SOURCE `)" << externalDataSourceName << "`";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
        UNIT_ASSERT_EQUAL(externalDataSourceDesc->ErrorCount, 1);
        UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);
    }

    Y_UNIT_TEST(DisableDropExternalDataSource) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        auto query = TStringBuilder() << R"( DROP EXTERNAL DATA SOURCE `)" << externalDataSourceName << "`";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External data sources are disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DoubleCreateExternalDataSource) {
        NKqp::TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        settings.AppConfig.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr(settings);

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalDataSource);
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo);
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetSourceType(), "ObjectStorage");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetInstallation(), "");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetLocation(), "my-bucket");
            UNIT_ASSERT_VALUES_EQUAL(externalDataSource.ExternalDataSourceInfo->Description.GetName(), SplitPath(externalDataSourceName).back());
            UNIT_ASSERT(externalDataSource.ExternalDataSourceInfo->Description.GetAuth().HasNone());
        }

        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Check failed: path: '/Root/ExternalDataSource', error: path exist", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(ExternalTableDataSourceUsesLogicalDatabase, enableRelativePaths) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableRelativePaths(enableRelativePaths);
        config.MutableFeatureFlags()->SetEnableExternalDataSources(true);
        auto* rule = config.MutableResourcePathPrefixMapping()->AddRules();
        rule->SetSrc("/Root/logical");
        rule->SetDst("/Root/physical");

        TKikimrRunner kikimr(TKikimrSettings(config)
                                 .SetFeatureFlags(config.GetFeatureFlags())
                                 .SetDynamicNodeCount(1)
                                 .SetStoragePoolTypes({ "hdd" })
                                 .SetWithSampleTables(false));
        kikimr.CreateDatabase("physical", "hdd", {});

        const TString endpoint = kikimr.GetEndpoint();
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(endpoint).SetDatabase("/Root/physical").SetAuthToken("root@builtin"));
        NYdb::NQuery::TQueryClient queryClient(driver);
        const auto sessionResult = queryClient.GetSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto created = session
                                 .ExecuteQuery(R"(
            CREATE EXTERNAL DATA SOURCE `/Root/physical/DataSource` WITH (
                SOURCE_TYPE = "ObjectStorage",
                LOCATION = "https://storage.example/Root/physical/bucket/",
                AUTH_METHOD = "NONE"
            );
            CREATE EXTERNAL TABLE `/Root/physical/ExternalTable` (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE = "/Root/physical/DataSource",
                LOCATION = "/Root/physical/objects/",
                FORMAT = "csv_with_names",
                COMPRESSION = "gzip"
            );
        )", NYdb::NQuery::TTxControl::NoTx())
                                 .GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        auto channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        auto stub = Ydb::Table::V1::TableService::NewStub(channel);
        const auto physical = Describe<Ydb::Table::DescribeExternalTableResult>(
            *stub, &TTable::DescribeExternalTable, "/Root/physical", "/Root/physical/ExternalTable");
        UNIT_ASSERT_VALUES_EQUAL(physical.data_source_path(), "/Root/physical/DataSource");
        UNIT_ASSERT_VALUES_EQUAL(physical.source_type(), "ObjectStorage");
        UNIT_ASSERT_VALUES_EQUAL(physical.location(), "/Root/physical/objects/");
        UNIT_ASSERT_VALUES_EQUAL(physical.content().at("FORMAT"), "[\"csv_with_names\"]");
        UNIT_ASSERT_VALUES_EQUAL(physical.content().at("COMPRESSION"), "[\"gzip\"]");

        auto expected = physical;
        expected.set_data_source_path("/Root/logical/DataSource");
        const auto absolute = Describe<Ydb::Table::DescribeExternalTableResult>(
            *stub, &TTable::DescribeExternalTable, "/Root/logical", "/Root/logical/ExternalTable");
        UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(expected, absolute), absolute.DebugString());

        const auto physicalSource = Describe<Ydb::Table::DescribeExternalDataSourceResult>(
            *stub, &TTable::DescribeExternalDataSource, "/Root/physical", "/Root/physical/DataSource");
        UNIT_ASSERT_VALUES_EQUAL(physicalSource.location(), "https://storage.example/Root/physical/bucket/");
        const auto absoluteSource = Describe<Ydb::Table::DescribeExternalDataSourceResult>(
            *stub, &TTable::DescribeExternalDataSource, "/Root/logical", "/Root/logical/DataSource");
        UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(physicalSource, absoluteSource), absoluteSource.DebugString());

        if (enableRelativePaths) {
            // Only the database header is relative; schema object paths remain absolute.
            // Without resolving the original header before response rewriting, this
            // succeeds but returns /Root/physical/DataSource instead of the alias.
            const auto relative = Describe<Ydb::Table::DescribeExternalTableResult>(
                *stub, &TTable::DescribeExternalTable, "logical", "/Root/logical/ExternalTable");
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(absolute, relative), relative.DebugString());
            const auto relativeSource = Describe<Ydb::Table::DescribeExternalDataSourceResult>(
                *stub, &TTable::DescribeExternalDataSource, "logical", "/Root/logical/DataSource");
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(physicalSource, relativeSource), relativeSource.DebugString());
        }
    }

    Y_UNIT_TEST(CreateExternalTable) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        config.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        config.MutableFeatureFlags()->SetEnableReplaceIfExistsForExternalEntities(true);
        TKikimrRunner kikimr{ NKqp::TKikimrSettings(config) };

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );
                CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                    Key Uint64,
                    Value String
                ) WITH (
                    DATA_SOURCE=")" << externalDataSourceName << R"(",
                    LOCATION="/"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.GetStatus() == EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        {
            auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalTable = externalTableDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalTable.Kind, NKikimr::NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalTable);
            UNIT_ASSERT(externalTable.ExternalTableInfo);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.ColumnsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetDataSourcePath(), externalDataSourceName);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/");
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetSourceType(), "ObjectStorage");
        }

        auto queryClient = kikimr.GetQueryClient();
        {
            auto query = TStringBuilder() << R"(
                CREATE OR REPLACE EXTERNAL TABLE `)" << externalTableName << R"(` (
                    Key Uint64,
                    Value String
                ) WITH (
                    DATA_SOURCE=")" << externalDataSourceName << R"(",
                    LOCATION="/other/location/"
                );)";
            auto result = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalTable = externalTableDesc->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/other/location/");
        }

        {
            const auto result = queryClient.ExecuteQuery(fmt::format(R"(
                CREATE OR REPLACE EXTERNAL DATA SOURCE `{external_source}` WITH (
                    SOURCE_TYPE="YT",
                    LOCATION="other-bucket",
                    AUTH_METHOD="NONE"
                );)",
                "external_source"_a = externalDataSourceName
            ), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Changing external data source type is not allowed");
        }
    }

    Y_UNIT_TEST(DisableCreateExternalTable) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL TABLE `/Root/ExternalTable` (
                Key Uint64,
                Value String
            ) WITH (
                DATA_SOURCE="/Root/ExternalDataSource",
                LOCATION="/"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External tables are disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DisableCreateExternalTableByAvailableFlag) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(true);
        appCfg.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL TABLE `/Root/ExternalTable` (
                Key Uint64,
                Value String
            ) WITH (
                DATA_SOURCE="/Root/ExternalDataSource",
                LOCATION="/"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Check failed: path: '/Root/ExternalDataSource', error: path hasn't been resolved, nearest resolved path: '/Root'", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateExternalTableCheckPrimaryKey) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL TABLE `/Root/ExternalTable` (
                Key Uint64,
                Value String,
                PRIMARY KEY(Key)
            ) WITH (
                DATA_SOURCE="/Root/MyDataSource",
                LOCATION="/"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "PRIMARY KEY is not supported for external table", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateExternalTableValidation) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL TABLE `/Root/ExternalTable` (
                Key Uint64,
                Value String,
                PRIMARY KEY(Key)
            ) WITH (
                LOCATION="/"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "DATA_SOURCE requires key", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DropExternalTable) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        config.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr{ NKqp::TKikimrSettings(config) };

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );
                CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                    Key Uint64,
                    Value String
                ) WITH (
                    DATA_SOURCE=")" << externalDataSourceName << R"(",
                    LOCATION="/"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = TStringBuilder() << R"( DROP EXTERNAL TABLE `)" << externalTableName << "`";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalTable = externalTableDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalTableDesc->ErrorCount, 1);
            UNIT_ASSERT_EQUAL(externalTable.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);
        }

        {
            auto query = TStringBuilder() << R"( DROP EXTERNAL DATA SOURCE `)" << externalDataSourceName << "`";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            auto externalDataSourceDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalDataSourceName, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalDataSource = externalDataSourceDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalDataSourceDesc->ErrorCount, 1);
            UNIT_ASSERT_EQUAL(externalDataSource.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);
        }
    }

    Y_UNIT_TEST(DisableDropExternalTable) {
        NKikimrConfig::TAppConfig appCfg;
        appCfg.MutableFeatureFlags()->SetEnableExternalDataSources(false);
        TKikimrRunner kikimr(appCfg);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(false);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto query = TStringBuilder() << R"( DROP EXTERNAL TABLE `/Root/ExternalDataSource`)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "External table are disabled. Please contact your system administrator to enable it", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateExternalTableWithSettings) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        config.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr{ NKqp::TKikimrSettings(config) };

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                Key Uint64,
                Value String,
                year Int64 NOT NULL,
                month Int64 NOT NULL
            ) WITH (
                DATA_SOURCE=")" << externalDataSourceName << R"(",
                LOCATION="/folder1/",
                FORMAT="json_as_string",
                `projection.enabled`="true",
                `projection.year.type`="integer",
                `projection.year.min`="2010",
                `projection.year.max`="2022",
                `projection.year.interval`="1",
                `projection.month.type`="integer",
                `projection.month.min`="1",
                `projection.month.max`="12",
                `projection.month.interval`="1",
                `projection.month.digits`="2",
                `storage.location.template`="${year}/${month}",
                PARTITIONED_BY = "[year, month]"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& externalTable = externalTableDesc->ResultSet.at(0);
        UNIT_ASSERT_EQUAL(externalTable.Kind, NKikimr::NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalTable);
        UNIT_ASSERT(externalTable.ExternalTableInfo);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.ColumnsSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetDataSourcePath(), externalDataSourceName);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/folder1/");
    }

    Y_UNIT_TEST(CreateExternalTableWithUpperCaseSettings) {
        NKqp::TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        settings.AppConfig.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr(settings);

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                Key Uint64,
                Value String,
                Year Int64 NOT NULL,
                Month Int64 NOT NULL
            ) WITH (
                DATA_SOURCE=")" << externalDataSourceName << R"(",
                LOCATION="/folder1/",
                FORMAT="json_as_string",
                `projection.enabled`="true",
                `projection.Year.type`="integer",
                `projection.Year.min`="2010",
                `projection.Year.max`="2022",
                `projection.Year.interval`="1",
                `projection.Month.type`="integer",
                `projection.Month.min`="1",
                `projection.Month.max`="12",
                `projection.Month.interval`="1",
                `projection.Month.digits`="2",
                `storage.location.template`="${Year}/${Month}",
                PARTITIONED_BY = "[Year, Month]"
            );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& externalTable = externalTableDesc->ResultSet.at(0);
        UNIT_ASSERT_EQUAL(externalTable.Kind, NKikimr::NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalTable);
        UNIT_ASSERT(externalTable.ExternalTableInfo);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.ColumnsSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetDataSourcePath(), externalDataSourceName);
        UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/folder1/");
    }

    Y_UNIT_TEST(DoubleCreateExternalTable) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        config.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        TKikimrRunner kikimr{ NKqp::TKikimrSettings(config) };

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="my-bucket",
                    AUTH_METHOD="NONE"
                );
                CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                    Key Uint64,
                    Value String
                ) WITH (
                    DATA_SOURCE=")" << externalDataSourceName << R"(",
                    LOCATION="/"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalTable = externalTableDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalTable.Kind, NKikimr::NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalTable);
            UNIT_ASSERT(externalTable.ExternalTableInfo);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.ColumnsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetDataSourcePath(), externalDataSourceName);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/");
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetSourceType(), "ObjectStorage");
        }

        {
            auto query = TStringBuilder() << R"(
                CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                    Key Uint64,
                    Value String
                ) WITH (
                    DATA_SOURCE=")" << externalDataSourceName << R"(",
                    LOCATION="/"
                );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Check failed: path: '/Root/ExternalTable', error: path exist", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DropDependentExternalDataSource) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        config.MutableQueryServiceConfig()->MutableS3()->SetGeneratorPathsLimit(50000);
        config.MutableFeatureFlags()->SetEnableReplaceIfExistsForExternalEntities(true);
        TKikimrRunner kikimr{ NKqp::TKikimrSettings(config) };

        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TString externalDataSourceName = "/Root/ExternalDataSource";
        TString externalTableName = "/Root/ExternalTable";
        auto query = TStringBuilder() << R"(
            CREATE EXTERNAL DATA SOURCE `)" << externalDataSourceName << R"(` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE `)" << externalTableName << R"(` (
                Key Uint64,
                Value String
            ) WITH (
                DATA_SOURCE=")" << externalDataSourceName << R"(",
                LOCATION="/"
            );)";
        {
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.GetStatus() == EStatus::SUCCESS, result.GetIssues().ToString());

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            auto externalTableDesc = Navigate(runtime, runtime.AllocateEdgeActor(), externalTableName, NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& externalTable = externalTableDesc->ResultSet.at(0);
            UNIT_ASSERT_EQUAL(externalTable.Kind, NKikimr::NSchemeCache::TSchemeCacheNavigate::EKind::KindExternalTable);
            UNIT_ASSERT(externalTable.ExternalTableInfo);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.ColumnsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetDataSourcePath(), externalDataSourceName);
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetLocation(), "/");
            UNIT_ASSERT_VALUES_EQUAL(externalTable.ExternalTableInfo->Description.GetSourceType(), "ObjectStorage");
        }

        {
            auto query = TStringBuilder() << R"( DROP EXTERNAL DATA SOURCE `)" << externalDataSourceName << "`";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Other entities depend on this data source, please remove them at the beginning: /Root/ExternalTable", result.GetIssues().ToString());
        }

        auto queryClient = kikimr.GetQueryClient();
        {
            const auto result = queryClient.ExecuteQuery(fmt::format(R"(
                CREATE OR REPLACE EXTERNAL DATA SOURCE `{external_source}` WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="other-bucket",
                    AUTH_METHOD="NONE"
                );)",
                "external_source"_a = externalDataSourceName
            ), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }

        {
            const auto result = session.ExecuteSchemeQuery(fmt::format(
                "DROP EXTERNAL DATA SOURCE `{external_source}`",
                "external_source"_a = externalDataSourceName
            )).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Other entities depend on this data source, please remove them at the beginning: /Root/ExternalTable");
        }
    }

    Y_UNIT_TEST(DropNonExistingExternalDataSource) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableExternalDataSources(true);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto resultSuccess = session.ExecuteSchemeQuery("DROP EXTERNAL DATA SOURCE test").GetValueSync();
        UNIT_ASSERT_C(resultSuccess.GetStatus() == EStatus::SCHEME_ERROR, TStringBuilder{} << resultSuccess.GetStatus() << " " << resultSuccess.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateAsyncReplication) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // negative
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "localhost:2135"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    TOKEN_SECRET_NAME = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD = "bar",
                    PASSWORD_SECRET_NAME = "baz"
                );
            )";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "USER is not provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Neither PASSWORD nor PASSWORD_SECRET_NAME are provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    SERVICE_ACCOUNT_ID = "foo",
                    INITIAL_TOKEN = "bar",
                    INITIAL_TOKEN_SECRET_NAME = "baz"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "INITIAL_TOKEN and INITIAL_TOKEN_SECRET_NAME are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    SERVICE_ACCOUNT_ID = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Neither INITIAL_TOKEN nor INITIAL_TOKEN_SECRET_NAME are provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    INITIAL_TOKEN = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "SERVICE_ACCOUNT_ID is not provided", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    STATE = "DONE"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "STATE is not supported in CREATE", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    CONSISTENCY_LEVEL = "FOO"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Unknown consistency level", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    CONSISTENCY_LEVEL = "ROW",
                    COMMIT_INTERVAL = Interval("PT10S")
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Ambiguous consistency level", result.GetIssues().ToOneLineString());
        }

        for (const auto* consumer : {"TRUE", "123"}) {
            const auto query = Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    CONSUMER = %s
                );
            )", consumer);

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Non-empty literal of String type is expected for CONSUMER");
        }

        // positive
        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateAsyncReplicationReportsTrailingSlashInSourcePath) {
        TKikimrRunner kikimr;
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        TReplicationClient replication(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));

        const auto tableQuery = "CREATE TABLE `/Root/table` (Key Uint64, PRIMARY KEY (Key));";
        const auto table = session.ExecuteSchemeQuery(tableQuery).GetValueSync();
        UNIT_ASSERT_C(table.IsSuccess(), table.GetIssues().ToString());

        const auto query = Sprintf(R"(
            --!syntax_v1
            CREATE ASYNC REPLICATION `/Root/replication` FOR
                `/Root/table/` AS `/Root/replica`
            WITH (ENDPOINT = "%s", DATABASE = "/Root");
        )", kikimr.GetEndpoint().c_str());
        const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto deadline = TInstant::Now() + TDuration::Minutes(1);
        while (TInstant::Now() < deadline) {
            const auto described = replication.DescribeReplication("/Root/replication").ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto& desc = described.GetReplicationDescription();
            if (desc.GetState() == TReplicationDescription::EState::Error) {
                UNIT_ASSERT_STRING_CONTAINS(desc.GetErrorState().GetIssues().ToOneLineString(),
                                            "Error: wrong path format '/Root/table/'");
                return;
            }
            Sleep(TDuration::Seconds(1));
        }

        UNIT_FAIL("Replication did not report the source path error");
    }

    Y_UNIT_TEST_QUAD(AsyncReplicationYson, Global, BinaryInitial) {
        TKikimrRunner kikimr(TKikimrSettings().SetEnableCdcKeyRangePartitioning(Global));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto service = runtime.Register(NReplication::CreateReplicationService());
        runtime.RegisterService(NReplication::MakeReplicationServiceId(runtime.GetNodeId(0)), service);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        TReplicationClient replication(kikimr.GetDriver());
        const auto scheme = [&](const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const auto execute = [&](const TString& query) {
            std::optional<TDataQueryResult> result;
            const auto status = db.RetryOperationSync([&](TSession retrySession) -> TStatus {
                result.emplace(retrySession.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync());
                if (!result->IsSuccess()) {
                    const auto code = result->GetStatus();
                    const bool retryable = code == EStatus::SCHEME_ERROR
                        || code == EStatus::ABORTED || code == EStatus::OVERLOADED;
                    UNIT_ASSERT_C(retryable, result->GetIssues().ToString());
                }
                return *result;
            }, TRetryOperationSettings().Idempotent(true).RetryUndefined(true).MaxTimeout(TDuration::Seconds(60)));
            // Stream creation changes the source schema and can invalidate a
            // cached query. RetryUndefined lets the SDK retry SCHEME_ERROR too.
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            return std::move(*result);
        };
        scheme("CREATE TABLE `/Root/source` (key Uint32, rev Uint32, value Yson, PRIMARY KEY (key));");
        TVector<TString> values = {
            R"(<a="first";>42)", "1u", "1.0", R"({plain=1u;meta=<x="nested";>2.0;})",
            "%nan", "%inf", "%-inf", "#", R"("1u")", R"("nan")", "%true", "[1u;1.0;#;]",
            R"({yson={update={value="MQ==";};};})",
            R"("\xff")", R"("\xc0\xaf")", R"("\xe2\x82")", R"("\xed\xa0\x80")",
            R"({nested=[{value="\xff";};];})", R"({nested=[{"\xff"=1;};];})",
            R"({"\xed\xa0\x80"=1;})", R"("\xf4\x90\x80\x80")",
            R"({"ключ"=["строка";"😀";"\x00";];})",
        };
        TStringBuilder allBytes;
        allBytes << '"';
        for (ui32 byte = 0; byte < 256; ++byte) {
            allBytes << Sprintf("\\x%02x", byte);
        }
        allBytes << '"';
        values.push_back(allBytes);
        const auto write = [&](ui32 revision) {
            TStringBuilder query;
            query << "UPSERT INTO `/Root/source` (key, rev, value) VALUES ";
            for (ui32 key = 0; key < values.size(); ++key) {
                // Change every YSON cell on CDC, keeping each special value in
                // the data set. The revision is committed with the same row.
                query << "(" << key << "u," << revision << "u,Yson(@@"
                    << (revision == 0 && !BinaryInitial ? R"("initial")" : values[(key + revision) % values.size()])
                    << "@@)),";
            }
            query << "(" << values.size() << "u," << revision << "u,NULL),"
                << "(" << values.size() + 1 << "u," << revision << "u,Yson(@@\"control\"@@));";
            execute(query);
        };
        write(0);
        const TString consistency = Global
            ? R"(, CONSISTENCY_LEVEL = "GLOBAL", COMMIT_INTERVAL = Interval("PT1S"))" : "";
        scheme(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/source` AS `/Root/replica`
            WITH (ENDPOINT = '%s', DATABASE = '/Root', INITIAL_SCAN = TRUE%s);
        )", kikimr.GetEndpoint().c_str(), consistency.c_str()));

        const auto waitAndCheck = [&](ui32 revision) {
            const auto source = execute("SELECT key, rev, value FROM `/Root/source` ORDER BY key;");
            TString lastIssues;
            const auto deadline = TInstant::Now() + TDuration::Seconds(60);
            while (TInstant::Now() < deadline) {
                const auto description = replication.DescribeReplication("/Root/replication").ExtractValueSync();
                UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
                const auto& desc = description.GetReplicationDescription();
                UNIT_ASSERT_C(desc.GetState() != TReplicationDescription::EState::Error,
                    desc.GetErrorState().GetIssues().ToString());
                const auto target = session.ExecuteDataQuery("SELECT key, rev, value FROM `/Root/replica` ORDER BY key;",
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
                if (target.IsSuccess() && target.GetResultSet(0).RowsCount() == values.size() + 2) {
                    TResultSetParser actual(target.GetResultSet(0));
                    TResultSetParser expected(source.GetResultSet(0));
                    bool complete = true;
                    while (actual.TryNextRow()) {
                        UNIT_ASSERT(expected.TryNextRow());
                        UNIT_ASSERT_VALUES_EQUAL(actual.ColumnParser("key").GetOptionalUint32(),
                            expected.ColumnParser("key").GetOptionalUint32());
                        if (actual.ColumnParser("rev").GetOptionalUint32() != revision) {
                            complete = false;
                            break;
                        }
                        UNIT_ASSERT_VALUES_EQUAL_C(actual.ColumnParser("value").GetOptionalYson(),
                            expected.ColumnParser("value").GetOptionalYson(),
                            TStringBuilder() << "YSON changed at revision " << revision);
                    }
                    if (complete) {
                        UNIT_ASSERT(desc.GetState() == TReplicationDescription::EState::Running);
                        return;
                    }
                }
                lastIssues = target.GetIssues().ToString();
                Sleep(TDuration::MilliSeconds(10));
            }
            UNIT_FAIL(TStringBuilder() << "Replica did not reach revision " << revision << ": " << lastIssues);
        };
        waitAndCheck(0);
        write(1);
        waitAndCheck(1);
    }

    Y_UNIT_TEST_TWIN(CreateAsyncReplicationAvailabilityPeriod, UseQueryService) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableTopicDiskSubDomainQuota(true);
        TKikimrRunner kikimr(flags);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        TReplicationClient replication(kikimr.GetDriver());
        TTopicClient topics(kikimr.GetDriver());
        using EKind = TReplicationDescription::EAvailabilityPeriodKind;
        const TVector<TString> options = {"", "'UNLIMITED'", "Interval('PT0.000001S')", "Interval('PT10.001S')"};
        for (ui32 i = 0; i < options.size(); ++i) {
            const TString source = TStringBuilder() << "/Root/table" << i;
            const TString target = TStringBuilder() << "/Root/replica" << i;
            const TString path = TStringBuilder() << "/Root/replication" << i;
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(
                "CREATE TABLE `%s` (Key Uint64, PRIMARY KEY (Key));", source.c_str()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TString availabilityOption;
            if (!options[i].empty()) {
                availabilityOption = TStringBuilder() << ", AVAILABILITY_PERIOD = " << options[i];
            }
            result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(R"(
                CREATE ASYNC REPLICATION `%s` FOR `%s` AS `%s`
                WITH (ENDPOINT = '%s', DATABASE = '/Root'%s);
            )", path.c_str(), source.c_str(), target.c_str(), kikimr.GetEndpoint().c_str(), availabilityOption.c_str()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const bool unlimited = i < 2;
            const auto duration = i == 2 ? TDuration::MilliSeconds(1) : TDuration::MilliSeconds(10001);
            bool ready = false;
            const auto deadline = TInstant::Now() + TDuration::Seconds(60);
            while (!ready && TInstant::Now() < deadline) {
                const auto description = replication.DescribeReplication(path).ExtractValueSync();
                UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
                const auto& desc = description.GetReplicationDescription();
                UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == (unlimited ? EKind::Unlimited : EKind::Finite));
                if (!unlimited) {
                    UNIT_ASSERT_VALUES_EQUAL(*desc.GetAvailabilityPeriod(), duration);
                }
                if (desc.GetState() == TReplicationDescription::EState::Error) {
                    UNIT_FAIL(desc.GetErrorState().GetIssues().ToString());
                }
                const auto& items = desc.GetItems();
                if (items.empty() || !items.front().SrcChangefeedName) {
                    continue;
                }
                const TString stream = TStringBuilder() << source << "/" << *items.front().SrcChangefeedName;
                const auto topic = topics.DescribeTopic(stream).ExtractValueSync();
                if (!topic.IsSuccess()) {
                    continue;
                }
                const auto& config = topic.GetTopicDescription();
                if (config.GetConsumers().empty() || config.GetRetentionPeriod() != TDuration::Seconds(1)) {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers().size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers().front().GetImportant(), unlimited);
                UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers().front().GetAvailabilityPeriod(),
                    unlimited ? TDuration::Zero() : duration);
                ready = true;
            }
            UNIT_ASSERT_C(ready, TStringBuilder() << "Source consumer did not install availability policy for " << path);
            result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(
                "ALTER ASYNC REPLICATION `%s` SET (AVAILABILITY_PERIOD = 'UNLIMITED');", path.c_str()));
            UNIT_ASSERT(!result.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "AVAILABILITY_PERIOD is not supported in ALTER");
        }
    }

    Y_UNIT_TEST(RestoreLegacyReplicationAvailabilityPeriod) {
        NKikimrConfig::TAppConfig config;
        config.MutableReplicationConfig()->SetConsumerAvailabilityPeriodSeconds(7201);
        config.MutableFeatureFlags()->SetEnableTopicDiskSubDomainQuota(true);
        TKikimrRunner kikimr(TKikimrSettings(config)
            .SetFeatureFlags(config.GetFeatureFlags())
            .SetUseRealThreads(false));
        auto session = kikimr.RunCall([&] {
            return kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        });
        auto queryClient = kikimr.GetQueryClient();
        TReplicationClient replication(kikimr.GetDriver());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        ui32 legacyConfigs = 0;
        auto observer = runtime.AddObserver<NKikimr::NReplication::TEvController::TEvCreateReplication>([&](const auto& ev) {
            ev->Get()->Record.MutableConfig()->ClearAvailabilityPeriod();
            ++legacyConfigs;
        });
        auto status = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery("CREATE TABLE `/Root/source` (Key Uint64, PRIMARY KEY (Key));").GetValueSync();
        });
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        status = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery(Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/legacy` FOR `/Root/source` AS `/Root/replica`
                WITH (ENDPOINT = '%s', DATABASE = '/Root');
            )", kikimr.GetEndpoint().c_str())).GetValueSync();
        });
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        observer.Remove();
        UNIT_ASSERT_C(legacyConfigs > 0, "Legacy controller config was not injected");

        std::optional<Ydb::Replication::DescribeReplicationResult> proto;
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        while (TInstant::Now() < deadline) {
            const auto result = kikimr.RunCall([&] {
                return replication.DescribeReplication("/Root/legacy").ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& desc = result.GetReplicationDescription();
            UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == TReplicationDescription::EAvailabilityPeriodKind::Finite);
            UNIT_ASSERT_VALUES_EQUAL(*desc.GetAvailabilityPeriod(), TDuration::Seconds(7201));
            if (desc.GetState() == TReplicationDescription::EState::Error) {
                UNIT_FAIL(desc.GetErrorState().GetIssues().ToString());
            }
            if (desc.GetItems().empty()) {
                continue;
            }

            proto = NDraft::TProtoAccessor::GetProto(result);
            break;
        }
        UNIT_ASSERT(proto);
        enum class EPolicy {
            Legacy,
            Missing,
            Invalid,
            LastValid,
            OutsideSqlRange,
            RoundedOutsideSqlRange,
        };
        const TVector<EPolicy> policies = {EPolicy::Legacy, EPolicy::Missing, EPolicy::Invalid,
            EPolicy::LastValid, EPolicy::OutsideSqlRange, EPolicy::RoundedOutsideSqlRange};
        const auto lastValid = TDuration::MilliSeconds((NYql::NUdf::MAX_TIMESTAMP - 1) / 1000);
        using EKind = TReplicationDescription::EAvailabilityPeriodKind;
        for (ui32 i = 0; i < policies.size(); ++i) {
            const auto policy = policies[i];
            auto dumped = *proto;
            const TString path = TStringBuilder() << "/Root/restored" << i;
            dumped.mutable_items(0)->set_destination_path(path + "_replica");
            if (policy == EPolicy::Missing) {
                dumped.clear_availability_period();
            } else if (policy == EPolicy::Invalid) {
                dumped.mutable_availability_period()->Clear();
            } else if (policy != EPolicy::Legacy) {
                const auto value = policy == EPolicy::LastValid ? lastValid
                    : policy == EPolicy::OutsideSqlRange ? TDuration::MicroSeconds(NYql::NUdf::MAX_TIMESTAMP)
                    : lastValid + TDuration::MicroSeconds(1);
                auto& duration = *dumped.mutable_availability_period()->mutable_duration();
                duration.set_seconds(value.Seconds());
                duration.set_nanos(value.NanoSecondsOfSecond());
            }

            const TReplicationDescription source(dumped);
            const auto sourceKind = policy == EPolicy::Missing ? EKind::Unknown
                : policy == EPolicy::Invalid ? EKind::Invalid : EKind::Finite;
            UNIT_ASSERT(source.GetAvailabilityPeriodKind() == sourceKind);
            const bool preserveFinite = policy == EPolicy::Legacy || policy == EPolicy::LastValid;
            const auto expectedPeriod = policy == EPolicy::Legacy ? TDuration::Seconds(7201) : lastValid;
            const auto query = NYdb::NDump::BuildCreateReplicationQuery("/Root", "/Root", path, source);
            if (preserveFinite) {
                UNIT_ASSERT_STRING_CONTAINS(query, TStringBuilder() << "AVAILABILITY_PERIOD = Interval('PT"
                    << expectedPeriod.Seconds() << (policy == EPolicy::LastValid ? ".999" : "") << "S')");
            } else {
                UNIT_ASSERT(!query.Contains("AVAILABILITY_PERIOD"));
            }
            const auto restored = kikimr.RunCall([&] {
                return queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());
            const auto description = kikimr.RunCall([&] {
                return replication.DescribeReplication(path).ExtractValueSync();
            });
            UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
            const auto& desc = description.GetReplicationDescription();
            const auto expected = preserveFinite ? EKind::Finite : EKind::Unlimited;
            UNIT_ASSERT(desc.GetAvailabilityPeriodKind() == expected);
            if (preserveFinite) {
                UNIT_ASSERT_VALUES_EQUAL(*desc.GetAvailabilityPeriod(), expectedPeriod);
            }
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsyncReplicationInvalidAvailabilityPeriod, UseQueryService) {
        TKikimrRunner kikimr;
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        const auto created = ExecuteGeneric<UseQueryService>(queryClient, session,
            "CREATE TABLE `/Root/table` (Key Uint64, PRIMARY KEY (Key));");
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto lastValid = TDuration::MilliSeconds((NYql::NUdf::MAX_TIMESTAMP - 1) / 1000);
        const TVector<std::pair<TString, TString>> cases = {
            {"Interval('PT0S')", "Availability period must be positive"},
            {"Interval('-PT1S')", "Availability period must be positive"},
            {TStringBuilder() << "Interval('PT" << lastValid.Seconds() << ".999999S')",
                "Availability period cannot be represented as SQL Interval after rounding to milliseconds"},
            {"'FOREVER'", "Unknown availability period"},
            {"1", "UNLIMITED or a literal of Interval type is expected"},
            {"TRUE", "UNLIMITED or a literal of Interval type is expected"},
        };
        for (const auto& [value, issue] : cases) {
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/table` AS `/Root/replica`
                WITH (ENDPOINT = '%s', DATABASE = '/Root', AVAILABILITY_PERIOD = %s);
            )", kikimr.GetEndpoint().c_str(), value.c_str()));
            UNIT_ASSERT_C(!result.IsSuccess(), value);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), issue);
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsyncReplicationWithTokenSecret, UseSchemaSecrets) {
        using namespace NReplication;

        TKikimrRunner kikimr("root@builtin");
        if (UseSchemaSecrets) {
            kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableSchemaSecrets(true);
        }
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // ok
        {
            const TString secretId = "mysecretname";
            const TString secretValue = "root@builtin";
            CreateSecret<UseSchemaSecrets>(secretId, secretValue, session);

            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    %s = "%s"
                );
            )", kikimr.GetEndpoint().c_str(), UseSchemaSecrets ? "TOKEN_SECRET_PATH" : "TOKEN_SECRET_NAME", secretId.c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        while (true) {
            auto describe = session.DescribeTable("/Root/replica").GetValueSync();
            if (describe.GetStatus() == EStatus::SUCCESS) {
                break;
            }

            Sleep(TDuration::Seconds(1));
        }

        while (true) {
            auto settings = TDescribeReplicationSettings().IncludeStats(true);
            const auto result = repl.DescribeReplication("/Root/replication", settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto& desc = result.GetReplicationDescription();
            UNIT_ASSERT_VALUES_EQUAL(desc.GetState(), TReplicationDescription::EState::Running);

            const auto& total = desc.GetRunningState().GetStats();
            if (!total.GetInitialScanProgress() || *total.GetInitialScanProgress() < 100) {
                Sleep(TDuration::Seconds(1));
                continue;
            }

            UNIT_ASSERT(total.GetInitialScanProgress());
            UNIT_ASSERT_DOUBLES_EQUAL(*total.GetInitialScanProgress(), 100.0, 0.01);

            const auto& items = desc.GetItems();
            UNIT_ASSERT_VALUES_EQUAL(items.size(), 1);
            const auto& item = items.at(0).Stats;

            UNIT_ASSERT(item.GetInitialScanProgress());
            UNIT_ASSERT_DOUBLES_EQUAL(*item.GetInitialScanProgress(), *total.GetInitialScanProgress(), 0.01);

            // TODO: check lag too
            break;
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsyncReplicationWithPasswordSecret, UseSchemaSecrets) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // ok
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    USER = "user",
                    %s = "password_secret"
                );
            )", kikimr.GetEndpoint().c_str(), UseSchemaSecrets ? "PASSWORD_SECRET_PATH" : "PASSWORD_SECRET_NAME");

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_QUAD(CreateAsyncReplicationWithIamAuth, UseQueryService, UseSchemaSecrets) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            if constexpr (UseQueryService) {
                Y_UNUSED(session);
                return queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            } else {
                Y_UNUSED(queryClient);
                return session.ExecuteSchemeQuery(query).ExtractValueSync();
            }
        };

        // ok
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpcs://localhost:2135/?database=/Root",
                    SERVICE_ACCOUNT_ID = "foo",
                    %s = "bar"
                );
            )", UseSchemaSecrets ? "INITIAL_TOKEN_SECRET_PATH" : "INITIAL_TOKEN_SECRET_NAME");

            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsyncReplicationWithCaCert, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // invalid, non-secure mode
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD = "password",
                    CA_CERT = "-----BEGIN CERTIFICATE-----"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "CA_CERT has no effect in non-secure mode", result.GetIssues().ToOneLineString());
        }

        // ok
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpcs://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD = "password",
                    CA_CERT = "-----BEGIN CERTIFICATE-----"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(AsyncReplicationCommitInterval, UseQueryService) {
        TKikimrRunner kikimr(TKikimrSettings().SetEnableCdcKeyRangePartitioning(true));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));

        // default
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication1` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://%s/?database=/Root",
                    CONSISTENCY_LEVEL = "GLOBAL"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            const auto desc = repl.DescribeReplication("/Root/replication1").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(desc.GetReplicationDescription().GetConsistencyLevel(), TReplicationDescription::EConsistencyLevel::Global);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetReplicationDescription().GetGlobalConsistency().GetCommitInterval(), TDuration::Seconds(10));
        }

        // explicit
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication2` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://%s/?database=/Root",
                    CONSISTENCY_LEVEL = "GLOBAL",
                    COMMIT_INTERVAL = Interval("PT15S")
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            const auto desc = repl.DescribeReplication("/Root/replication2").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(desc.GetReplicationDescription().GetConsistencyLevel(), TReplicationDescription::EConsistencyLevel::Global);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetReplicationDescription().GetGlobalConsistency().GetCommitInterval(), TDuration::Seconds(15));
        }
    }

    Y_UNIT_TEST_TWIN(AsyncReplicationCommitIntervalBoundary, UseQueryService) {
        TKikimrRunner kikimr(TKikimrSettings().SetEnableCdcKeyRangePartitioning(true));
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));

        for (const auto* interval : {"-PT1S", "PT0S", "PT0.000001S", "PT0.001S", "PT0.999999S"}) {
            const auto query = Sprintf(R"(
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    CONNECTION_STRING = "grpc://%s/?database=/Root",
                    CONSISTENCY_LEVEL = "GLOBAL",
                    COMMIT_INTERVAL = Interval("%s")
                );
            )", kikimr.GetEndpoint().c_str(), interval);

            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
                "commit_interval must be at least 1 second", interval);
        }

        const auto query = Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR
                `/Root/table` AS `/Root/replica`
            WITH (
                CONNECTION_STRING = "grpc://%s/?database=/Root",
                CONSISTENCY_LEVEL = "GLOBAL",
                COMMIT_INTERVAL = Interval("PT1S")
            );
        )", kikimr.GetEndpoint().c_str());

        const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        const auto desc = repl.DescribeReplication("/Root/replication").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(desc.GetStatus(), EStatus::SUCCESS, desc.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetReplicationDescription().GetGlobalConsistency().GetCommitInterval(), TDuration::Seconds(1));
    }

    Y_UNIT_TEST(AlterAsyncReplication) {
        using namespace NReplication;

        TKikimrRunner kikimr;
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_SERVICE, NActors::NLog::PRI_TRACE);

        // path does not exist
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "DONE"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Check failed: path: '/Root/replication', error: path hasn't been resolved, nearest resolved path: '/Root'", result.GetIssues().ToOneLineString());
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    TOKEN = "root@builtin"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // invalid state
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Unknown replication state: foo", result.GetIssues().ToOneLineString());
        }

        // invalid failover mode
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    FAILOVER_MODE = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Unknown failover mode: foo", result.GetIssues().ToOneLineString());
        }

        // alter config in StandBy state
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Please ensure the replication is not in StandBy state before attempting to modify its settings. Modifications are not allowed in StandBy state", result.GetIssues().ToOneLineString());
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "Paused"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "StandBy"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }


        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "DONE",
                    FAILOVER_MODE = "FORCE",
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "It is not allowed to change both settings and the state of the replication in the same query. Please submit separate queries for each action", result.GetIssues().ToOneLineString());
        }

        // check alter state
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    STATE = "DONE",
                    FAILOVER_MODE = "FORCE"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            for (size_t i = 10; i--;) {
                const auto result = repl.DescribeReplication("/Root/replication").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

                const auto& desc = result.GetReplicationDescription();
                if (desc.GetState() == TReplicationDescription::EState::Done) {
                    break;
                }

                //UNIT_ASSERT_C(i, "Alter timeout");
                Sleep(TDuration::Seconds(1));
            }
        }

        // Connection string and Endpoint/Database are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/local",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // alter connection params
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    ENDPOINT = "localhost:2136"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Token and User/Password are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // TOKEN and TOKEN_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    TOKEN = "token",
                    TOKEN_SECRET_NAME = "token_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    USER = "user",
                    PASSWORD = "password",
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // check alter credentials
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    TOKEN = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    TOKEN_SECRET_NAME = "mysecret"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // set password witout user
        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "User is not set", result.GetIssues().ToOneLineString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "User is not set", result.GetIssues().ToOneLineString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    PASSWORD_SECRET_PATH = "password_secret_path"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER ASYNC REPLICATION `/Root/replication`
                SET (
                    USER = "new_user",
                    PASSWORD = "new_password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

    }

    Y_UNIT_TEST(DropAsyncReplication) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // path does not exist
        {
            auto query = R"(
                --!syntax_v1
                DROP ASYNC REPLICATION `/Root/replication`
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        while (true) {
            auto describe = session.DescribeTable("/Root/replica").GetValueSync();
            if (describe.GetStatus() == EStatus::SUCCESS) {
                break;
            }

            Sleep(TDuration::Seconds(1));
        }

        // ok
        {
            auto query = R"(
                --!syntax_v1
                DROP ASYNC REPLICATION `/Root/replication`
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describe = session.DescribeTable("/Root/replica").GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DropAsyncReplicationCascade) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        while (true) {
            auto describe = session.DescribeTable("/Root/replica").GetValueSync();
            if (describe.GetStatus() == EStatus::SUCCESS) {
                break;
            }

            Sleep(TDuration::Seconds(1));
        }

        // ok
        {
            auto query = R"(
                --!syntax_v1
                DROP ASYNC REPLICATION `/Root/replication` CASCADE
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describe = session.DescribeTable("/Root/replica").GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    void AsyncReplicationConnectionParams(TKikimrRunner& kikimr, const TString& connectionParam, bool ssl = false) {
        using namespace NReplication;

        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (Key Uint64, Value String, PRIMARY KEY (Key));
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE ASYNC REPLICATION `/Root/replication` FOR
                    `/Root/table` AS `/Root/replica`
                WITH (
                    %s
                );
            )", connectionParam.c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto result = repl.DescribeReplication("/Root/replication").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto& params = result.GetReplicationDescription().GetConnectionParams();
            UNIT_ASSERT_VALUES_EQUAL(params.GetDiscoveryEndpoint(), kikimr.GetEndpoint());
            UNIT_ASSERT_VALUES_EQUAL(params.GetDatabase(), "/Root");
            UNIT_ASSERT_VALUES_EQUAL(params.GetEnableSsl(), ssl);
        }
    }

    Y_UNIT_TEST(AsyncReplicationConnectionString) {
        TKikimrRunner kikimr;
        AsyncReplicationConnectionParams(kikimr, Sprintf(R"(CONNECTION_STRING = "grpc://%s/?database=/Root")", kikimr.GetEndpoint().c_str()));
    }

    Y_UNIT_TEST(AsyncReplicationConnectionStringWithSsl) {
        TKikimrRunner kikimr;
        AsyncReplicationConnectionParams(kikimr, Sprintf(R"(CONNECTION_STRING = "grpcs://%s/?database=/Root")", kikimr.GetEndpoint().c_str()), true);
    }

    Y_UNIT_TEST(AsyncReplicationEndpointAndDatabase) {
        TKikimrRunner kikimr;
        AsyncReplicationConnectionParams(kikimr, Sprintf(R"(ENDPOINT = "%s", DATABASE = "/Root")", kikimr.GetEndpoint().c_str()));
    }

    Y_UNIT_TEST(CreateTransfer) {
        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // negative
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "localhost:2135"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    TOKEN_SECRET_NAME = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD = "bar",
                    PASSWORD_SECRET_NAME = "baz"
                );
            )";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "USER is not provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither PASSWORD nor PASSWORD_SECRET_NAME are provided");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    BATCH_SIZE_BYTES = 0
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "batch_size_bytes must be greater than 0");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    FLUSH_INTERVAL = 'PT1S'
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "flush_interval must be Interval");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    CONSUMER = ''
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "consumer must be not empty");
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table_not_exists` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Path `/Root/table_not_exists` does not exist");
        }

        // positive
        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                $a = "a"; -- CA РусоТекс1
                ; -- Озер нон ассии
                $b = () -> { -- CB
                    return $a;
                };
                CREATE TRANSFER `/Root/transfer1`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> {
                    -- CL
                    RETURN $b($x);
                  }
                  WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer_fi`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "%s/?database=/Root",
                    FLUSH_INTERVAL = Interval('PT1S')
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer_di`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    DIRECTORY = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateTransfer_QueryService) {
        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        // negative
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "localhost:2135"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    TOKEN = "foo",
                    TOKEN_SECRET_NAME = "bar"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD = "bar",
                    PASSWORD_SECRET_NAME = "baz"
                );
            )";
            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user",
                    PASSWORD_SECRET_PATH = "bar",
                    PASSWORD_SECRET_NAME = "baz"
                );
            )";
            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "PASSWORD_SECRET_NAME and PASSWORD_SECRET_PATH are mutually exclusive");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    PASSWORD = "bar"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "USER is not provided");
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Neither PASSWORD nor PASSWORD_SECRET_NAME are provided");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    BATCH_SIZE_BYTES = 0
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "batch_size_bytes must be greater than 0");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    FLUSH_INTERVAL = 'PT1S'
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "flush_interval must be Interval");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135?database=/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Database is not specified");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root",
                    CONSUMER = ''
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "consumer must be not empty");
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table_not_exists` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Path `/Root/table_not_exists` does not exist");
        }

        // positive
        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                $a = "a"; -- CA РусоТекс1
                ; -- Озер нон ассии
                $b = () -> { -- CB
                    return $a;
                };
                CREATE TRANSFER `/Root/transfer1`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> {
                    -- CL
                    RETURN $b($x);
                  }
                  WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer_fi`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    CONNECTION_STRING = "%s/?database=/Root",
                    FLUSH_INTERVAL = Interval('PT1S')
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer_di`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    DIRECTORY = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TransferMetricsLevel) {
        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                    FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    TOKEN = "root@builtin",
                    METRICS_LEVEL = 1
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "PAUSED"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    METRICS_LEVEL = 3
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AlterTransfer) {
        using namespace NReplication;

        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_SERVICE, NActors::NLog::PRI_TRACE);

        // path does not exist
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "path hasn't been resolved");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                    FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    TOKEN = "root@builtin"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // invalid state
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Unknown transfer state: foo");
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE",
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "It is not allowed to change both settings and the state of the replication in the same query. Please submit separate queries for each action");
        }

        // Connection string and Endpoint/Database are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/local",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive");
        }

        // check alter state
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE",
                    FAILOVER_MODE = "FORCE"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            for (size_t i = 10; i--;) {
                const auto result = repl.DescribeReplication("/Root/transfer").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

                const auto& desc = result.GetReplicationDescription();
                if (desc.GetState() == TReplicationDescription::EState::Done) {
                    break;
                }

                //UNIT_ASSERT_C(i, "Alter timeout");
                Sleep(TDuration::Seconds(1));
            }
        }

        // alter connection params
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    ENDPOINT = "localhost:2136",
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Token and User/Password are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // TOKEN and TOKEN_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "token",
                    TOKEN_SECRET_NAME = "token_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive");
        }

        // PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "user",
                    PASSWORD = "password",
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive");
        }

        // check alter credentials
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "foo"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN_SECRET_NAME = "mysecret"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // set password witout user
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "User is not set");
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "User is not set");
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD_SECRET_PATH = "password_secret_path"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "new_user",
                    PASSWORD = "new_password"
                );
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET USING ($x) -> {
                    RETURN CAST($x as String);
                };
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

    }

    Y_UNIT_TEST(AlterTransfer_QueryService) {
        using namespace NReplication;

        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto repl = TReplicationClient(kikimr.GetDriver(), TCommonClientSettings().Database("/Root"));
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::REPLICATION_SERVICE, NActors::NLog::PRI_TRACE);

        // path does not exist
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "path hasn't been resolved");
        }

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                    FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root",
                    TOKEN = "root@builtin"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // invalid state
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "foo"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Unknown transfer state: foo");
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "Paused"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "StandBy"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // alter state and config
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE",
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "It is not allowed to change both settings and the state of the replication in the same query. Please submit separate queries for each action");
        }

        // Connection string and Endpoint/Database are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/local",
                    ENDPOINT = "localhost:2135",
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive");
        }

        // check alter state
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    STATE = "DONE",
                    FAILOVER_MODE = "FORCE"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            for (size_t i = 10; i--;) {
                const auto result = repl.DescribeReplication("/Root/transfer").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

                const auto& desc = result.GetReplicationDescription();
                if (desc.GetState() == TReplicationDescription::EState::Done) {
                    break;
                }

                //UNIT_ASSERT_C(i, "Alter timeout");
                Sleep(TDuration::Seconds(1));
            }
        }

        // alter connection params
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    DATABASE = "/local"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    ENDPOINT = "localhost:2136",
                    DATABASE = "/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    CONNECTION_STRING = "grpc://localhost:2135/?database=/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Token and User/Password are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "foo",
                    USER = "user",
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive", result.GetIssues().ToOneLineString());
        }

        // TOKEN and TOKEN_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "token",
                    TOKEN_SECRET_NAME = "token_secret_name"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "TOKEN and TOKEN_SECRET_NAME are mutually exclusive");
        }

        // PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "user",
                    PASSWORD = "password",
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive");
        }

        // check alter credentials
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN = "foo"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    TOKEN_SECRET_NAME = "mysecret"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // set password witout user
        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "User is not set");
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "User is not set");
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "user"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD = "password"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    PASSWORD_SECRET_NAME = "password_secret_name"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    USER = "new_user",
                    PASSWORD = "new_password"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET USING ($x) -> {
                    RETURN CAST($x as String);
                };
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = R"(
                --!syntax_v1
                ALTER TRANSFER `/Root/transfer`
                SET (
                    DIRECTORY = "/Root"
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

    }

    Y_UNIT_TEST(DropTransfer) {
        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        while (true) {
            auto describe = session.DescribeTable("/Root/transfer").GetValueSync();
            if (describe.GetStatus() == EStatus::SUCCESS) {
                break;
            }

            Sleep(TDuration::Seconds(1));
        }

        // ok
        {
            auto query = R"(
                --!syntax_v1
                DROP TRANSFER `/Root/transfer` CASCADE
            )";

            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describe = session.DescribeTable("/Root/transfer").GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DropTransfer_QueryService) {
        TKikimrSettings serverSettings;
        serverSettings.PQConfig.SetRequireCredentialsInNewProtocol(false);
        TKikimrRunner kikimr(serverSettings);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        auto db = kikimr.GetTableClient();
        auto tableSession = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic`;
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Sprintf(R"(
                --!syntax_v1
                CREATE TRANSFER `/Root/transfer`
                  FROM `/Root/topic` TO `/Root/table` USING ($x) -> { RETURN <| id:$x._offset |> }
                WITH (
                    ENDPOINT = "%s",
                    DATABASE = "/Root"
                );
            )", kikimr.GetEndpoint().c_str());

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        while (true) {
            auto describe = tableSession.DescribeTable("/Root/transfer").GetValueSync();
            if (describe.GetStatus() == EStatus::SUCCESS) {
                break;
            }

            Sleep(TDuration::Seconds(1));
        }

        // ok
        {
            auto query = R"(
                --!syntax_v1
                DROP TRANSFER `/Root/transfer` CASCADE
            )";

            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto describe = tableSession.DescribeTable("/Root/transfer").GetValueSync();
            UNIT_ASSERT_EQUAL_C(describe.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateAndAlterTopicAvailabilityPeriod, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        // ok
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic` (
                    CONSUMER cons1 WITH (availability_period = Interval('PT1H'))
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cons1 SET (availability_period = Interval('PT9H'))
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    DROP CONSUMER cons1,
                    ADD CONSUMER cons2 WITH (availability_period = Interval('PT8H'))
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cons2 RESET (availability_period)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        // bad
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cons2 SET (availability_period = 0)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Interval type is expected", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                     ADD CONSUMER cons_neg WITH (availability_period = Interval('-PT8H'))
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateAndAlterSharedConsumer, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic` (
                    CONSUMER cs WITH (type='shared')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cs SET (type='shared')
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "type alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cs SET (keep_messages_order=true)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "keep_messages_order alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cs SET (default_processing_timeout = Interval('PT31S'), max_processing_attempts = 67, dead_letter_policy = 'delete')
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cs SET (default_processing_timeout = Interval('PT31S'), max_processing_attempts = 67, dead_letter_policy = 'delete', dead_letter_queue = 'dead_letter_queue_97')
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "The dead_letter_queue option can only be used with dead_letter_policy 'move'", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/dead_letter_queue_97`
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic`
                    ALTER CONSUMER cs SET (default_processing_timeout = Interval('PT31S'), max_processing_attempts = 67, dead_letter_policy = 'move', dead_letter_queue = 'dead_letter_queue_97')
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', keep_messages_order=true)
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "keep_messages_order is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', default_processing_timeout=Interval('PT31S'))
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "default_processing_timeout is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', max_processing_attempts=7)
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "max_processing_attempts is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', dead_letter_policy='move')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "dead_letter_policy is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', dead_letter_queue='other_topic')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "dead_letter_queue is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', receive_message_wait_time=Interval('PT5S'))
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "receive_message_wait_time is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='streaming', receive_message_delay=Interval('PT7S'))
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "receive_message_delay is not supported for streaming consumers", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_with_receive_settings` (
                    CONSUMER cs WITH (
                        type='shared',
                        receive_message_wait_time=Interval('PT5S'),
                        receive_message_delay=Interval('PT7S')
                    )
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_with_receive_settings`
                    ALTER CONSUMER cs SET (
                        receive_message_wait_time=Interval('PT2S'),
                        receive_message_delay=Interval('PT3S')
                    )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='shared', dead_letter_policy='delete', dead_letter_queue='other_topic')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "dead_letter_queue is not supported for shared consumers with dead letter policy 'delete'", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='shared', dead_letter_policy='move')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "dead_letter_queue is required for shared consumers with dead letter policy 'move'", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic1` (
                    CONSUMER cs WITH (type='shared', dead_letter_policy='move', dead_letter_queue='')
                )
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Dead letter queue cannot be empty", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateTopicSharedConsumerDlqAccessDenied, UseQueryService) {
        TKikimrRunner kikimr;
        auto adminQueryClient = kikimr.GetQueryClient();
        auto adminSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        {
            const auto result = ExecuteGeneric<UseQueryService>(adminQueryClient, adminSession, R"(
                --!syntax_v1
                CREATE TOPIC `/Root/dlq`
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        kikimr.GetTestClient().GrantConnect("user@builtin");
        {
            const auto result = ExecuteGeneric<UseQueryService>(adminQueryClient, adminSession, R"(
                --!syntax_v1
                GRANT CREATE QUEUE, DESCRIBE SCHEMA ON `/Root` TO `user@builtin`;
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            Sleep(TDuration::MilliSeconds(300));
        }

        auto userQueryClient = kikimr.GetQueryClient(NQuery::TClientSettings().AuthToken("user@builtin"));
        auto userSession = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("user@builtin"))
            .CreateSession().GetValueSync().GetSession();

        const auto result = ExecuteGeneric<UseQueryService>(userQueryClient, userSession, R"(
            --!syntax_v1
            CREATE TOPIC `/Root/topic` (
                CONSUMER cs WITH (
                    type='shared',
                    dead_letter_policy='move',
                    dead_letter_queue='/Root/dlq'
                )
            )
        )");
        // Query service wraps scheme UNAUTHORIZED as GENERIC_ERROR (execution).
        const auto expected = UseQueryService ? EStatus::GENERIC_ERROR : EStatus::UNAUTHORIZED;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "Access denied for user@builtin on path /Root/dlq",
            result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "AlterSchema or UpdateRow",
            result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CreateTopicSharedConsumerDlqDoesNotExist, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"(
            --!syntax_v1
            CREATE TOPIC `/Root/topic` (
                CONSUMER cs WITH (
                    type='shared',
                    dead_letter_policy='move',
                    dead_letter_queue='/Root/missing_dlq'
                )
            )
        )");
        const auto expected = UseQueryService ? EStatus::GENERIC_ERROR : EStatus::SCHEME_ERROR;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(),
            "does not exist",
            result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(CreateAndAlterTopicMetricsLevel, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        // ok
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic` WITH (metrics_level = 3)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic` SET (metrics_level = 2)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic` RESET (metrics_level)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // bad
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic` WITH (metrics_level = "")
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "METRICS_LEVEL value should be an integer", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateTopicRejectsHugePartitionCount, UseQueryService) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        {
            const auto query = TStringBuilder() << R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_over_ui32` WITH (min_active_partitions = )"
                << (ui64(Max<ui32>()) + 1) << ")";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Uint32", result.GetIssues().ToString());
        }
        {
            const auto query = R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_over_ui64` WITH (min_active_partitions = 18446744073709551616)
            )";
            const auto result = executeQuery(query);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "overflow", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateAndAlterTopicYqlSettings, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_settings` WITH (
                    min_active_partitions = 2,
                    retention_period = Interval('PT2H'),
                    retention_storage_mb = 100,
                    partition_write_speed_bytes_per_second = 2097152,
                    partition_write_burst_bytes = 2097152,
                    supported_codecs = 'RAW,GZIP',
                    metrics_level = 2,
                    content_based_deduplication = true
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_settings");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitioningSettings().GetMinActivePartitions(), 2);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitions().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionPeriod(), TDuration::Hours(2));
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionStorageMb().value(), 100);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteSpeedBytesPerSecond(), 2_MB);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteBurstBytes(), 2_MB);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetSupportedCodecs().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetSupportedCodecs()[0], ECodec::RAW);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetSupportedCodecs()[1], ECodec::GZIP);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetMetricsLevel().value(), 2);
            UNIT_ASSERT(desc.GetContentBasedDeduplication());
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_settings` SET (
                    retention_period = Interval('PT3H'),
                    retention_storage_mb = 200,
                    partition_write_speed_bytes_per_second = 1048576,
                    partition_write_burst_bytes = 1048576,
                    supported_codecs = 'RAW',
                    metrics_level = 3
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_settings");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionPeriod(), TDuration::Hours(3));
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionStorageMb().value(), 200);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteSpeedBytesPerSecond(), 1_MB);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteBurstBytes(), 1_MB);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetSupportedCodecs().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetSupportedCodecs()[0], ECodec::RAW);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetMetricsLevel().value(), 3);
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_settings` RESET (
                    retention_period,
                    retention_storage_mb,
                    partition_write_speed_bytes_per_second,
                    partition_write_burst_bytes,
                    supported_codecs,
                    metrics_level,
                    content_based_deduplication
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_settings");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionPeriod(), TDuration::Days(1));
            UNIT_ASSERT(!desc.GetRetentionStorageMb().has_value());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteSpeedBytesPerSecond(), 1_MB);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitionWriteBurstBytes(), 1_MB);
            UNIT_ASSERT(desc.GetSupportedCodecs().empty());
            UNIT_ASSERT(!desc.GetMetricsLevel().has_value());
            UNIT_ASSERT(!desc.GetContentBasedDeduplication());
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_autoscale` WITH (
                    min_active_partitions = 2,
                    max_active_partitions = 10,
                    auto_partitioning_strategy = 'SCALE_UP',
                    auto_partitioning_stabilization_window = Interval('PT10M'),
                    auto_partitioning_up_utilization_percent = 80,
                    auto_partitioning_down_utilization_percent = 20
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_autoscale");
            const auto& partitioning = desc.GetPartitioningSettings();
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetMinActivePartitions(), 2);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetMaxActivePartitions(), 10);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetStrategy(), EAutoPartitioningStrategy::ScaleUp);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetStabilizationWindow(), TDuration::Minutes(10));
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetUpUtilizationPercent(), 80);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetDownUtilizationPercent(), 20);
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_autoscale` SET (
                    max_active_partitions = 20,
                    auto_partitioning_strategy = 'SCALE_UP_AND_DOWN',
                    auto_partitioning_stabilization_window = Interval('PT15M'),
                    auto_partitioning_up_utilization_percent = 70,
                    auto_partitioning_down_utilization_percent = 25
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_autoscale");
            const auto& partitioning = desc.GetPartitioningSettings();
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetMaxActivePartitions(), 20);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetStrategy(), EAutoPartitioningStrategy::ScaleUpAndDown);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetStabilizationWindow(), TDuration::Minutes(15));
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetUpUtilizationPercent(), 70);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetDownUtilizationPercent(), 25);
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_autoscale` RESET (
                    auto_partitioning_stabilization_window,
                    auto_partitioning_up_utilization_percent,
                    auto_partitioning_down_utilization_percent
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/topic_autoscale");
            const auto& partitioning = desc.GetPartitioningSettings();
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetStabilizationWindow(), TDuration::Seconds(300));
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetUpUtilizationPercent(), 90);
            UNIT_ASSERT_VALUES_EQUAL(partitioning.GetAutoPartitioningSettings().GetDownUtilizationPercent(), 30);
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_autoscale` RESET (auto_partitioning_strategy)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "RESET is currently not supported for topic options", result.GetIssues().ToString());
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_settings` RESET (min_active_partitions)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "RESET is currently not supported for topic options", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_autoscale` RESET (max_active_partitions)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "RESET is currently not supported for topic options", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_settings` RESET (metering_mode)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "RESET is currently not supported for topic options", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(AddAndAlterChangefeedYqlTopicSettings, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                CREATE TABLE `/Root/table` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ADD CHANGEFEED `feed` WITH (
                    MODE = 'KEYS_ONLY',
                    FORMAT = 'JSON',
                    RETENTION_PERIOD = Interval('PT2H'),
                    TOPIC_MIN_ACTIVE_PARTITIONS = 3,
                    TOPIC_MAX_ACTIVE_PARTITIONS = 30,
                    TOPIC_AUTO_PARTITIONING = 'ENABLED'
                )
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto desc = DescribeTopic(pq, "/Root/table/feed");
            UNIT_ASSERT_VALUES_EQUAL(desc.GetRetentionPeriod(), TDuration::Hours(2));
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitions().size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitioningSettings().GetMinActivePartitions(), 3);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitioningSettings().GetMaxActivePartitions(), 30);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy(), EAutoPartitioningStrategy::ScaleUp);
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ALTER CHANGEFEED feed SET (retention_period = Interval('PT4H'))
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ALTER CHANGEFEED feed SET (topic_min_active_partitions = 4)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ALTER CHANGEFEED feed SET (topic_max_active_partitions = 40)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ALTER CHANGEFEED feed SET (topic_auto_partitioning = 'DISABLED')
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "alter is not supported", result.GetIssues().ToString());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TABLE `/Root/table` ALTER CHANGEFEED feed RESET (retention_period)
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` SET (retention_period = Interval('PT4H'))
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(DescribeTopic(pq, "/Root/table/feed").GetRetentionPeriod(), TDuration::Hours(4));
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` SET (max_active_partitions = 0)
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(DescribeTopic(pq, "/Root/table/feed").GetPartitioningSettings().GetMaxActivePartitions(), 3);
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/table/feed` RESET (retention_period)
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(DescribeTopic(pq, "/Root/table/feed").GetRetentionPeriod(), TDuration::Days(1));
        }
    }

    Y_UNIT_TEST(ShowCreateChangefeedSettingsAsIndependentQueries) {
        using namespace NTopic;

        struct TTopicSnapshot {
            TDuration RetentionPeriod;
            ui64 MinActivePartitions;
            ui64 MaxActivePartitions;
            EAutoPartitioningStrategy AutoPartitioningStrategy;
            TDuration AutoPartitioningStabilizationWindow;
            ui32 AutoPartitioningUpUtilizationPercent;
            ui32 AutoPartitioningDownUtilizationPercent;
            size_t PartitionCount;
        };

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto topicClient = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();

        auto executeQuery = [&querySession](const TString& query) {
            auto result = querySession.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
                result.GetIssues().ToString() << "\nQuery:\n" << query);
        };

        auto describeTable = [&tableSession]() {
            auto result = tableSession.DescribeTable("/Root/show_create_changefeed").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            auto description = NYdb::TProtoAccessor::GetProto(result.GetTableDescription());
            description.mutable_self()->clear_created_at();
            return description;
        };

        auto describeTopic = [&topicClient]() {
            const auto description = DescribeTopic(topicClient, "/Root/show_create_changefeed/feed");
            const auto& partitioningSettings = description.GetPartitioningSettings();
            const auto& autoPartitioningSettings = partitioningSettings.GetAutoPartitioningSettings();

            return TTopicSnapshot{
                .RetentionPeriod = description.GetRetentionPeriod(),
                .MinActivePartitions = partitioningSettings.GetMinActivePartitions(),
                .MaxActivePartitions = partitioningSettings.GetMaxActivePartitions(),
                .AutoPartitioningStrategy = autoPartitioningSettings.GetStrategy(),
                .AutoPartitioningStabilizationWindow = autoPartitioningSettings.GetStabilizationWindow(),
                .AutoPartitioningUpUtilizationPercent = autoPartitioningSettings.GetUpUtilizationPercent(),
                .AutoPartitioningDownUtilizationPercent = autoPartitioningSettings.GetDownUtilizationPercent(),
                .PartitionCount = description.GetPartitions().size(),
            };
        };

        executeQuery(R"(
            CREATE TABLE `/Root/show_create_changefeed` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )");
        executeQuery(R"(
            ALTER TABLE `/Root/show_create_changefeed` ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                BARRIERS_INTERVAL = INTERVAL('PT1S'),
                RETENTION_PERIOD = INTERVAL('PT12H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
        )");
        executeQuery(R"(
            ALTER TOPIC `/Root/show_create_changefeed/feed` SET (
                retention_period = INTERVAL('PT6H'),
                min_active_partitions = 3,
                max_active_partitions = 8,
                auto_partitioning_strategy = 'paused',
                auto_partitioning_stabilization_window = INTERVAL('PT15M'),
                auto_partitioning_up_utilization_percent = 70,
                auto_partitioning_down_utilization_percent = 25
            );
        )");

        const auto originalTableDescription = describeTable();
        const auto originalTopicDescription = describeTopic();

        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.RetentionPeriod, TDuration::Hours(6));
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.MinActivePartitions, 3);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.MaxActivePartitions, 8);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningStrategy, EAutoPartitioningStrategy::Paused);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningStabilizationWindow, TDuration::Minutes(15));
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningUpUtilizationPercent, 70);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningDownUtilizationPercent, 25);

        auto showCreateResult = querySession.ExecuteQuery(
            "SHOW CREATE TABLE `/Root/show_create_changefeed`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(showCreateResult.GetStatus(), EStatus::SUCCESS, showCreateResult.GetIssues().ToString());
        UNIT_ASSERT(!showCreateResult.GetResultSets().empty());

        TResultSetParser parser(showCreateResult.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        const auto showCreateQuery = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
        UNIT_ASSERT_C(showCreateQuery.has_value(), "SHOW CREATE TABLE returned an empty CreateQuery");

        NSQLTranslationV1::TLexers lexers;
        lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
        TVector<TString> statements;
        NYql::TIssues issues;
        UNIT_ASSERT_C(NSQLTranslationV1::SplitQueryToStatements(
            TString(*showCreateQuery), NSQLTranslationV1::MakeLexer(lexers, false), statements, issues),
            issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(statements.size(), 3, *showCreateQuery);

        executeQuery("DROP TABLE `/Root/show_create_changefeed`;");
        for (const auto& statement : statements) {
            executeQuery(statement);
        }

        const auto recreatedTableDescription = describeTable();
        const auto recreatedTopicDescription = describeTopic();
        google::protobuf::util::MessageDifferencer differencer;
        TString descriptionDiff;
        differencer.ReportDifferencesToString(&descriptionDiff);
        UNIT_ASSERT_C(differencer.Compare(originalTableDescription, recreatedTableDescription),
            "Table descriptions differ after SHOW CREATE TABLE replay:\n" << descriptionDiff
            << "\nDDL:\n" << *showCreateQuery);

        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.RetentionPeriod, recreatedTopicDescription.RetentionPeriod);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.MinActivePartitions, recreatedTopicDescription.MinActivePartitions);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.MaxActivePartitions, recreatedTopicDescription.MaxActivePartitions);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningStrategy, recreatedTopicDescription.AutoPartitioningStrategy);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningStabilizationWindow, recreatedTopicDescription.AutoPartitioningStabilizationWindow);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningUpUtilizationPercent, recreatedTopicDescription.AutoPartitioningUpUtilizationPercent);
        UNIT_ASSERT_VALUES_EQUAL(originalTopicDescription.AutoPartitioningDownUtilizationPercent, recreatedTopicDescription.AutoPartitioningDownUtilizationPercent);

        // Altering the minimum partition count may repartition asynchronously, so compare only the stable settings.
        UNIT_ASSERT_VALUES_EQUAL(recreatedTopicDescription.PartitionCount, 3);
    }

    Y_UNIT_TEST_TWIN(CreateTopicMeteringModeRequestUnits, UseQueryService) {
        using namespace NTopic;

        auto pqConfig = DefaultPQConfig();
        pqConfig.MutableBillingMeteringConfig()->SetEnabled(true);
        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(pqConfig));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        const auto result = executeQuery(R"(
            --!syntax_v1
            CREATE TOPIC `/Root/topic_ru` WITH (metering_mode = 'request_units')
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(DescribeTopic(pq, "/Root/topic_ru").GetMeteringMode(), EMeteringMode::RequestUnits);
    }

    Y_UNIT_TEST_TWIN(AlterTopicContentBasedDeduplication, UseQueryService) {
        using namespace NTopic;

        TKikimrRunner kikimr(TKikimrSettings().SetPQConfig(DefaultPQConfig()));
        auto pq = TTopicClient(kikimr.GetDriver(), TTopicClientSettings().Database("/Root"));
        auto queryClient = kikimr.GetQueryClient();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto executeQuery = [&queryClient, &session](const TString& query) {
            return ExecuteGeneric<UseQueryService>(queryClient, session, query);
        };

        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                CREATE TOPIC `/Root/topic_cbd`
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!DescribeTopic(pq, "/Root/topic_cbd").GetContentBasedDeduplication());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_cbd` SET (content_based_deduplication = true)
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(DescribeTopic(pq, "/Root/topic_cbd").GetContentBasedDeduplication());
        }
        {
            const auto result = executeQuery(R"(
                --!syntax_v1
                ALTER TOPIC `/Root/topic_cbd` RESET (content_based_deduplication)
            )");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!DescribeTopic(pq, "/Root/topic_cbd").GetContentBasedDeduplication());
        }
    }

    Y_UNIT_TEST(DisableMetadataObjectsOnServerless) {
        auto ydb = NWorkloadManager::TYdbSetupSettings()
            .CreateSampleTenants(true)
            .EnableMetadataObjectsOnServerless(false)
            .Create();

        auto checkDisabled = [](const auto& result) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Objects SECRET are disabled for serverless domains. Please contact your system administrator to enable it", result.GetIssues().ToString());
        };

        const auto& createSql = "CREATE OBJECT MySecretObject (TYPE SECRET) WITH (value=\"qwerty\");";
        const auto& alterSql = "ALTER OBJECT MySecretObject (TYPE SECRET) SET value = \"abcde\";";
        const auto& upsertSql = "UPSERT OBJECT MySecretObject (TYPE SECRET) WITH value = \"edcba\";";
        const auto& dropSql = "DROP OBJECT MySecretObject (TYPE SECRET);";

        auto settings = NWorkloadManager::TQueryRunnerSettings().PoolId("");

        // Dedicated, enabled
        settings.Database(ydb->GetSettings().GetDedicatedTenantName()).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(upsertSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Shared, enabled
        settings.Database(ydb->GetSettings().GetSharedTenantName()).NodeIndex(ydb->GetSharedTenantInfo().NodeIdx);
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(upsertSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Serverless, disabled
        settings.Database(ydb->GetSettings().GetServerlessTenantName()).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);
        checkDisabled(ydb->ExecuteQuery(createSql, settings));
        checkDisabled(ydb->ExecuteQuery(alterSql, settings));
        checkDisabled(ydb->ExecuteQuery(upsertSql, settings));
        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));
    }

    Y_UNIT_TEST(CreateBackupCollectionDisabled) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(false);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(false));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_collection`
                    (TABLE `table`)
                WITH(
                    STORAGE = 'cluster'
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Backup collections are disabled. Please contact your system administrator to enable it", result.GetIssues().ToOneLineString());
        }
    }

    Y_UNIT_TEST(CreateBackupCollection) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // negative
        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `/Root/my_collection`
                    (TABLE `/Root/table`)
                WITH(
                    STORAGE = 'cluster',
                    INCREMENTAL_BACKUP_ENABLED = 'true'
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "Backup collections must be placed in", result.GetIssues().ToOneLineString());
        }

        // positive
        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_collection`
                    (TABLE `/Root/table`)
                WITH(
                    STORAGE = 'cluster',
                    INCREMENTAL_BACKUP_ENABLED = 'true'
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `/Root/.backups/collections/my_collection2`
                    (TABLE `/Root/table`)
                WITH(
                    STORAGE = 'cluster',
                    INCREMENTAL_BACKUP_ENABLED = 'true'
                );
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    class TTestTempTablesAgentActor : public TActorBootstrapped<TTestTempTablesAgentActor> {
    public:
        explicit TTestTempTablesAgentActor(NThreading::TPromise<void> finishPromise)
            : FinishPromise(std::move(finishPromise))
        {}

        void Bootstrap() {
            Become(&TTestTempTablesAgentActor::StateWork);
        }

        STRICT_STFUNC(StateWork,
            IgnoreFunc(NSchemeShard::TEvSchemeShard::TEvOwnerActorAck);
            sFunc(TEvents::TEvPoison, Finish);
        )

    private:
        void Finish() {
            FinishPromise.SetValue();
            PassAway();
        }

    private:
        NThreading::TPromise<void> FinishPromise;
    };

    Y_UNIT_TEST(CleanupTemporaryTables) {
        TKikimrRunner kikimr;

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        const auto createTempDir = [&](const TString& name, TActorId tempDirOwnerActorId) {
            auto ev = std::make_unique<TEvTxUserProxy::TEvProposeTransaction>();
            auto& record = ev->Record;

            record.SetDatabaseName("/Root");
            record.SetUserToken(NACLib::TSystemUsers::Tmp().SerializeAsString());

            auto* modifyScheme = record.MutableTransaction()->MutableModifyScheme();
            modifyScheme->SetWorkingDir("/Root");
            modifyScheme->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMkDir);
            modifyScheme->SetAllowCreateInTempDir(false);

            auto* makeDir = modifyScheme->MutableMkDir();
            makeDir->SetName(name);
            ActorIdToProto(tempDirOwnerActorId, modifyScheme->MutableTempDirOwnerActorId());

            auto promise = NThreading::NewPromise<IKqpGateway::TGenericResult>();
            runtime.Register(new TSchemeOpRequestHandler(ev.release(), promise, false));

            const auto result = promise.GetFuture().ExtractValueSync();
            UNIT_ASSERT_C(result.Success(), TStringBuilder() << "Temp dir '" << name << "' creation failed: " << result.Issues().ToString());
        };

        const auto finishPromise = NThreading::NewPromise<void>();
        const auto firstOwner = runtime.Register(new TTestTempTablesAgentActor(finishPromise), 0, 1);
        const auto firstDir = "first_dir";
        createTempDir(firstDir, firstOwner);

        const auto secondDir = "second_dir";
        createTempDir(secondDir, runtime.Register(new TTestTempTablesAgentActor(NThreading::NewPromise<void>()), 0, 1));

        // Directories succesfully created

        Sleep(TDuration::Seconds(5));

        const auto checkDirectory = [&](const TString& name, bool expectedExists) -> TString {
            const auto result = Navigate(runtime, runtime.AllocateEdgeActor(), JoinPath({"/Root", name}), NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            UNIT_ASSERT_C(result, TStringBuilder() << "Empty Navigate " << name << " result");
            UNIT_ASSERT_C(!result->ResultSet.empty(), TStringBuilder() << "Empty result sets for Navigate " << name);

            const auto& tempDir = result->ResultSet.at(0);
            if (expectedExists) {
                if (tempDir.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                    return TStringBuilder() << "Navigate temp dir '" << name << "' failed: " << tempDir.Status;
                }
                if (tempDir.Kind != NSchemeCache::TSchemeCacheNavigate::EKind::KindPath) {
                    return TStringBuilder() << "Temp dir '" << name << "' has unexpected kind: " << tempDir.Kind << ", expected KindPath";
                }
            } else {
                if (tempDir.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown) {
                    return TStringBuilder() << "Navigate temp dir '" << name << "' finished with unexpected status: " << tempDir.Status << ", expected PathErrorUnknown";
                }
                if (tempDir.Kind != NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown) {
                    return TStringBuilder() << "Temp dir '" << name << "' has unexpected kind: " << tempDir.Kind << ", expected KindUnknown";
                }
            }

            return "";
        };

        {
            const auto& result = checkDirectory(firstDir, true);
            UNIT_ASSERT_C(result.empty(), result);
        }

        {
            const auto& result = checkDirectory(secondDir, true);
            UNIT_ASSERT_C(result.empty(), result);
        }

        // Delete first directory

        const auto edgeActor = runtime.AllocateEdgeActor();
        runtime.Send(firstOwner, edgeActor, new TEvents::TEvPoison());
        finishPromise.GetFuture().GetValueSync();

        runtime.Send(MakeTabletResolverID(), edgeActor, new TEvTabletResolver::TEvForward(
            Tests::SchemeRoot,
            new IEventHandle(TActorId(), edgeActor, new TEvents::TEvPoisonPill()),
            {},
            TEvTabletResolver::TEvForward::EActor::Tablet
        ));
        runtime.Send(MakeTabletResolverID(), TActorId(), new TEvTabletResolver::TEvTabletProblem(Tests::SchemeRoot, TActorId()));

        // Check delete first directory

        const auto timeout = TInstant::Now() + TDuration::Seconds(5);
        TString deleteResult;
        while (TInstant::Now() < timeout) {
            deleteResult = checkDirectory(firstDir, false);
            if (!deleteResult) {
                Sleep(TDuration::Seconds(5));
                const auto& result = checkDirectory(secondDir, true);
                UNIT_ASSERT_C(result.empty(), result);
                return;
            }

            Sleep(TDuration::MilliSeconds(100));
        }

        UNIT_FAIL("Temp dir '" << firstDir << "' still exists, last result: " << deleteResult);
    }

    std::unique_ptr<TKikimrRunner> SetupStreamingSource(bool enableStreamingQueries = true, bool enableStateRecompute = false) {
        NKikimrConfig::TAppConfig config;
        auto& featureFlags = *config.MutableFeatureFlags();
        featureFlags.SetEnableStreamingQueries(enableStreamingQueries);
        featureFlags.SetEnableExternalDataSources(true);
        featureFlags.SetEnableResourcePools(true);
        featureFlags.SetEnableStreamingQueryDisposition(true);
        featureFlags.SetEnableStreamingQueryReadFrom(true);
        featureFlags.SetEnableStreamingQueryStateRecompute(enableStateRecompute);
        config.MutableTableServiceConfig()->SetDqChannelVersion(1u);

        auto kikimr = std::make_unique<TKikimrRunner>(NKqp::TKikimrSettings(config)
            .SetEnableStreamingQueries(enableStreamingQueries)
            .SetEnableExternalDataSources(true)
            .SetEnableResourcePools(true)
            .SetInitFederatedQuerySetupFactory(true));

        const auto result = kikimr->GetQueryClient().ExecuteQuery(fmt::format(R"(
            CREATE TOPIC MyTopic;
            CREATE EXTERNAL DATA SOURCE MySource WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "localhost:{port}",
                DATABASE_NAME = "/Root",
                AUTH_METHOD = "NONE"
            );)",
            "port"_a = kikimr->GetTestServer().GetGRpcServer().GetPort()),
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

        return kikimr;
    }

    Y_UNIT_TEST(DisableStreamingQueries) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ false);
        auto db = kikimr->GetQueryClient();

        auto checkQuery = [&db](const TString& query, EStatus status, const TString& error) {
            Cerr << "Check query:\n" << query << "\n";
            const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), status, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), error);
        };

        auto checkDisabled = [checkQuery](const TString& query) {
            checkQuery(query, EStatus::UNSUPPORTED, "Streaming queries are disabled. Please contact your system administrator to enable it");
        };

        // CREATE STREAMING QUERY
        checkDisabled(R"(
            CREATE STREAMING QUERY MyQuery WITH (
                RUN = FALSE
            ) AS DO BEGIN
                INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
            END DO)");

        // ALTER STREAMING QUERY
        checkDisabled(R"(
            ALTER STREAMING QUERY MyQuery
            SET (RUN = FALSE);)");

        // DROP STREAMING QUERY
        checkQuery("DROP STREAMING QUERY MyQuery;",
            EStatus::NOT_FOUND,
            "Streaming query /Root/MyQuery not found or you don't have access permissions");
    }

    Y_UNIT_TEST(StreamingQueriesValidation) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();

        // Test create

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyQuery` WITH (
                    UNKNOWN_PROPERTY = TRUE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown property: unknown_property");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyQuery` WITH (
                    RUN = "yes"
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "RUN property must be 'true' or 'false'");
        }

        for (const TString& ifNotExists : {"", "IF NOT EXISTS"}) {
            for (const TString& force : {"TRUE", "FALSE"}) {
                const auto query = fmt::format(R"(
                    CREATE STREAMING QUERY {if_not_exists} `MyFolder/MyQuery` WITH (
                        RUN = FALSE,
                        FORCE = {force}
                    ) AS DO BEGIN
                        INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                    END DO)",
                    "if_not_exists"_a = ifNotExists, "force"_a = force);
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, query << "\n" << result.GetIssues().ToOneLineString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid properties for creation new streaming query");
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Got unexpected properties: FORCE");
            }
        }

        // Test alter

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyQuery` SET (
                    UNKNOWN_PROPERTY = TRUE
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown property: unknown_property");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyQuery` SET (
                    FORCE = "yes"
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FORCE property must be 'true' or 'false'");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyQuery` AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Changing the query text will result in the loss of the checkpoint.");
        }
    }

    void CheckObjectProperties(TTestActorRuntime& runtime, const TString& path, const std::unordered_map<TString, TString>& expectedProperties) {
        auto streamingQueryDesc = Navigate(runtime, runtime.AllocateEdgeActor(), path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& streamingQuery = streamingQueryDesc->ResultSet.at(0);
        UNIT_ASSERT_VALUES_EQUAL(streamingQuery.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindStreamingQuery);
        UNIT_ASSERT(streamingQuery.StreamingQueryInfo);
        UNIT_ASSERT_VALUES_EQUAL(streamingQuery.StreamingQueryInfo->Description.GetName(), SplitPath(path).back());
        const auto& properties = streamingQuery.StreamingQueryInfo->Description.GetProperties().GetProperties();
        UNIT_ASSERT_GE(properties.size(), expectedProperties.size());
        for (const auto& [key, value] : expectedProperties) {
            UNIT_ASSERT_C(properties.contains(key), key);
            UNIT_ASSERT_VALUES_EQUAL(properties.at(key), value);
        }
    }

    void CheckObjectNotFound(TTestActorRuntime& runtime, const TString& path) {
        auto streamingQueryDesc = Navigate(runtime, runtime.AllocateEdgeActor(), path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& streamingQuery = streamingQueryDesc->ResultSet.at(0);
        UNIT_ASSERT_VALUES_EQUAL(streamingQueryDesc->ErrorCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(streamingQuery.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);
    }

    Y_UNIT_TEST(StreamingQueryReadFrom) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        const auto timestamp = TInstant::ParseIso8601("2025-05-04T11:30:34.336938Z");
        NYql::NPq::NProto::StreamingDisposition earliest;
        earliest.mutable_oldest();
        NYql::NPq::NProto::StreamingDisposition latest;
        latest.mutable_fresh();
        NYql::NPq::NProto::StreamingDisposition fromTime;
        *fromTime.mutable_from_time()->mutable_timestamp() = NProtoInterop::CastToProto(timestamp);
        NYql::NPq::NProto::StreamingDisposition fromExpression;
        *fromExpression.mutable_from_time()->mutable_timestamp() = NProtoInterop::CastToProto(timestamp + TDuration::Seconds(1));

        const std::vector<std::pair<TString, NYql::NPq::NProto::StreamingDisposition>> cases = {
            {"EARLIEST", earliest},
            {"latest", latest},
            {"\"EaRlIeSt\"u", earliest},
            {"Just(\"EARLIEST\")", earliest},
            {"Just(\"LATEST\"u)", latest},
            {"(EARLIEST)", earliest},
            {"Timestamp(\"2025-05-04T11:30:34.336938Z\")", fromTime},
            {"$timestamp", fromTime},
            {"Just($timestamp)", fromTime},
            {"$timestamp + Interval(\"PT1S\")", fromExpression},
        };
        for (const bool alter : {false, true}) {
            for (const auto& [value, disposition] : cases) {
                const TString query = TStringBuilder()
                    << "$timestamp = Timestamp(\"2025-05-04T11:30:34.336938Z\"); "
                    << (alter ? "ALTER STREAMING QUERY MyQuery SET (" : "CREATE OR REPLACE STREAMING QUERY MyQuery WITH (")
                    << (alter ? "RUN = NOT FALSE" : "RUN = NOT TRUE")
                    << ", RESOURCE_POOL = \"def\" || \"ault\", READ_FROM = " << value << ")"
                    << (alter ? ";" : " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;");
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
                CheckObjectProperties(runtime, "/Root/MyQuery", {
                    {"streaming_disposition", disposition.SerializeAsString()},
                    {"run", alter ? "true" : "false"},
                    {"resource_pool", "default"},
                });
            }
        }

        const auto before = TInstant::Now() - TDuration::Seconds(1);
        const auto result = db.ExecuteQuery("ALTER STREAMING QUERY MyQuery SET (READ_FROM = CurrentUtcTimestamp() - Interval(\"PT1S\"), FORCE = FALSE);",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        const auto after = TInstant::Now() - TDuration::Seconds(1);
        const auto entry = Navigate(runtime, runtime.AllocateEdgeActor(), "/Root/MyQuery", NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& properties = entry->ResultSet.at(0).StreamingQueryInfo->Description.GetProperties().GetProperties();
        NYql::NPq::NProto::StreamingDisposition disposition;
        UNIT_ASSERT(disposition.ParseFromString(properties.at("streaming_disposition")));
        UNIT_ASSERT(disposition.has_from_time());
        const auto actual = NProtoInterop::CastFromProto(disposition.from_time().timestamp());
        UNIT_ASSERT_GE(actual, before);
        UNIT_ASSERT_LE(actual, after);
    }

    Y_UNIT_TEST_TWIN(StreamingQueryRecoveryForce, Replace) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, /* enableStateRecompute */ true);
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        const TString body = " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;";
        const auto create = db.ExecuteQuery("CREATE STREAMING QUERY MyQuery WITH (RUN = FALSE)" + body,
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        for (const TString& force : {"", ", FORCE = FALSE", ", FORCE = TRUE"}) {
            for (const TString& disposition : {"", ", STREAMING_DISPOSITION = from_checkpoint", ", STREAMING_DISPOSITION = from_checkpoint_force"}) {
                const TString query = TString(Replace
                    ? "CREATE OR REPLACE STREAMING QUERY MyQuery WITH (RUN = FALSE"
                    : "ALTER STREAMING QUERY MyQuery SET (RUN = TRUE") + force + disposition + ")" + body;
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();

                if (!Replace && force == ", FORCE = FALSE" && disposition == ", STREAMING_DISPOSITION = from_checkpoint_force") {
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, query << "\n" << result.GetIssues().ToString());
                    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FORCE = FALSE is incompatible");
                    continue;
                }

                UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
                NYql::NPq::NProto::StreamingDisposition expected;
                expected.mutable_from_last_checkpoint()->set_force(disposition.empty()
                    ? force == ", FORCE = TRUE"
                    : disposition == ", STREAMING_DISPOSITION = from_checkpoint_force");
                CheckObjectProperties(runtime, "/Root/MyQuery", {{"streaming_disposition", expected.SerializeAsString()}});
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQueryResumeForce, EnableStateRecompute) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, EnableStateRecompute);
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        const auto execute = [&](const TString& sql, EStatus status = EStatus::SUCCESS) {
            const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), status, sql << "\n" << result.GetIssues().ToString());
        };
        const auto check = [&](bool run, bool force) {
            NYql::NPq::NProto::StreamingDisposition expected;
            expected.mutable_from_last_checkpoint()->set_force(force);
            CheckObjectProperties(
                runtime, "/Root/MyQuery", { { "run", run ? "true" : "false" }, { "streaming_disposition", expected.SerializeAsString() } });
        };
        execute("CREATE STREAMING QUERY MyQuery AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO");

        for (const TString& stop : { "RUN = FALSE, WATERMARK_LATE_EVENTS_POLICY = ADJUST, FORCE = TRUE", "RUN = FALSE" }) {
            execute("ALTER STREAMING QUERY MyQuery SET (" + stop + ")");
            execute("ALTER STREAMING QUERY MyQuery SET (CHECKPOINT_INTERVAL = 'PT3S')");
            check(/* run */ false, /* force */ true);

            const TString resume = "ALTER STREAMING QUERY MyQuery SET (RUN = TRUE, FORCE = FALSE)";
            if constexpr (EnableStateRecompute) {
                execute(resume);
                check(/* run */ true, /* force */ false);
            } else {
                execute(resume, EStatus::PRECONDITION_FAILED);
                check(/* run */ false, /* force */ true);
                execute("ALTER STREAMING QUERY MyQuery SET (RUN = TRUE)");
                check(/* run */ true, /* force */ true);
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQueryWatermarkPolicyRecovery, EnableStateRecompute) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, EnableStateRecompute);
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        const auto execute = [&](const TString& sql, EStatus status = EStatus::SUCCESS) {
            const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), status, sql << "\n" << result.GetIssues().ToString());

            if (status == EStatus::PRECONDITION_FAILED) {
                const TString issues = result.GetIssues().ToString();
                UNIT_ASSERT_STRING_CONTAINS(issues, "Changing WATERMARK_LATE_EVENTS_POLICY");
                UNIT_ASSERT(!issues.Contains("FORCE"));
            }
        };
        const auto check = [&](const TString& policy, const TString& revision, bool force) {
            NYql::NPq::NProto::StreamingDisposition expected;
            expected.mutable_from_last_checkpoint()->set_force(force);
            CheckObjectProperties(runtime, "/Root/MyQuery", { { "watermark_late_events_policy", policy }, { "__query_text_revision", revision },
                                                                { "streaming_disposition", expected.SerializeAsString() } });
        };
        const TString body = " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO";
        execute("CREATE STREAMING QUERY MyQuery WITH (RUN = FALSE)" + body);
        execute("ALTER STREAMING QUERY MyQuery SET (WATERMARK_LATE_EVENTS_POLICY = 'DROP')");
        check("drop", "1", /* force */ true);

        const TString change = "ALTER STREAMING QUERY MyQuery SET (WATERMARK_LATE_EVENTS_POLICY = ADJUST)";

        if constexpr (EnableStateRecompute) {
            execute(change);
            check("adjust", "2", /* force */ false);
            execute(change);
        } else {
            execute(change, EStatus::PRECONDITION_FAILED);
            check("drop", "1", /* force */ true);
            execute("ALTER STREAMING QUERY MyQuery SET (WATERMARK_LATE_EVENTS_POLICY = ADJUST, FORCE = TRUE)");
        }

        check("adjust", "2", !EnableStateRecompute);
        execute("ALTER STREAMING QUERY MyQuery SET (WATERMARK_LATE_EVENTS_POLICY = 'DROP', FORCE = TRUE)" + body);
        check("drop", "3", /* force */ true);

        if constexpr (EnableStateRecompute) {
            execute(
                "ALTER STREAMING QUERY MyQuery SET (RUN = TRUE, WATERMARK_LATE_EVENTS_POLICY = ADJUST, STREAMING_DISPOSITION = "
                "from_checkpoint)");
            check("adjust", "4", /* force */ false);
        }
    }

    Y_UNIT_TEST(StreamingQueryStartupSettingsRequireStart) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, /* enableStateRecompute */ true);
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        const auto execute = [&](const TString& sql, EStatus status = EStatus::SUCCESS) {
            const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), status, sql << "\n" << result.GetIssues().ToString());

            if (status == EStatus::PRECONDITION_FAILED) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "RUN = TRUE");
            }
        };
        const TString body = " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO";
        execute("CREATE STREAMING QUERY MyQuery WITH (RUN = FALSE)" + body);

        for (const TString& setting : { "READ_FROM = EARLIEST", "OUTPUT_FROM = Timestamp('2025-05-04T11:30:34Z')",
                 "STREAMING_DISPOSITION = from_checkpoint", "FORCE = TRUE", "FORCE = FALSE" }) {
            execute("ALTER STREAMING QUERY MyQuery SET (CHECKPOINT_INTERVAL = 'PT3S', " + setting + ")", EStatus::PRECONDITION_FAILED);
        }

        execute("ALTER STREAMING QUERY MyQuery SET (READ_FROM = LATEST, FORCE = TRUE)" + body, EStatus::PRECONDITION_FAILED);
        CheckObjectProperties(runtime, "/Root/MyQuery", { { "run", "false" }, { "checkpoint_interval", "" }, { "__query_text_revision", "1" } });
        execute("ALTER STREAMING QUERY MyQuery SET (CHECKPOINT_INTERVAL = 'PT3S', WATERMARK_LATE_EVENTS_POLICY = ADJUST)");
        execute("ALTER STREAMING QUERY MyQuery SET (RUN = TRUE, READ_FROM = EARLIEST, OUTPUT_FROM = Timestamp('2025-05-04T11:30:34Z'))" + body);
        NYql::NPq::NProto::StreamingDisposition expected;
        expected.mutable_oldest();
        *expected.mutable_output_start_time() = NProtoInterop::CastToProto(TInstant::ParseIso8601("2025-05-04T11:30:34Z"));
        CheckObjectProperties(runtime, "/Root/MyQuery", { { "run", "true" }, { "checkpoint_interval", "PT3S" }, { "__query_text_revision", "3" },
                                                            { "streaming_disposition", expected.SerializeAsString() } });

        execute("ALTER STREAMING QUERY MyQuery SET (RUN = FALSE, READ_FROM = LATEST)", EStatus::PRECONDITION_FAILED);
        CheckObjectProperties(runtime, "/Root/MyQuery",
            { { "run", "true" }, { "__query_text_revision", "3" }, { "streaming_disposition", expected.SerializeAsString() } });
    }

    Y_UNIT_TEST_TWIN(StreamingQueryOutputFromFeatureFlag, Enabled) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, /* enableStateRecompute */ Enabled);
        auto db = kikimr->GetQueryClient();
        const TString body = " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;";
        const auto create = db.ExecuteQuery("CREATE STREAMING QUERY MyQuery WITH (RUN = FALSE)" + body,
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        for (const TString& prefix : {
            "CREATE STREAMING QUERY NewQuery WITH (RUN = FALSE",
            "CREATE OR REPLACE STREAMING QUERY MyQuery WITH (RUN = FALSE",
            "ALTER STREAMING QUERY MyQuery SET (RUN = TRUE",
        }) {
            const TString query = prefix + ", OUTPUT_FROM = Timestamp(\"2025-05-04T11:30:34Z\"))" + body;
            const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Enabled ? EStatus::SUCCESS : EStatus::GENERIC_ERROR,
                query << "\n" << result.GetIssues().ToString());
            if constexpr (!Enabled) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "OUTPUT_FROM is disabled");
            }
        }
    }

    Y_UNIT_TEST(StreamingQueryOutputFromWithReadFrom) {
        auto kikimr = SetupStreamingSource(/* enableStreamingQueries */ true, /* enableStateRecompute */ true);
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();
        const auto timestamp = TInstant::ParseIso8601("2025-05-04T11:30:34.336938Z");
        const std::vector<std::pair<TString, TInstant>> outputTimes = {
            {"Timestamp(\"1970-01-01T00:00:00Z\")", TInstant::Zero()},
            {"$timestamp", timestamp},
            {"Just($timestamp)", timestamp},
            {"$timestamp + Interval(\"PT1S\")", timestamp + TDuration::Seconds(1)},
        };
        for (const bool alter : {false, true}) {
            for (const TString& readFrom : {"", "EARLIEST", "LATEST", "$timestamp - Interval(\"PT2S\")"}) {
                NYql::NPq::NProto::StreamingDisposition expected;
                if (readFrom == "EARLIEST") {
                    expected.mutable_oldest();
                } else if (readFrom == "LATEST") {
                    expected.mutable_fresh();
                } else if (readFrom) {
                    *expected.mutable_from_time()->mutable_timestamp() = NProtoInterop::CastToProto(timestamp - TDuration::Seconds(2));
                }
                for (const auto& [output, outputTime] : outputTimes) {
                    *expected.mutable_output_start_time() = NProtoInterop::CastToProto(outputTime);
                    const TString query = TStringBuilder()
                        << "$timestamp = Timestamp(\"2025-05-04T11:30:34.336938Z\"); "
                        << (alter ? "ALTER STREAMING QUERY MyQuery SET (" : "CREATE OR REPLACE STREAMING QUERY MyQuery WITH (")
                        << (alter ? "RUN = TRUE" : "RUN = FALSE") << ", OUTPUT_FROM = " << output
                        << (readFrom ? TString(", READ_FROM = ") + readFrom : TString()) << ")"
                        << (alter ? ";" : " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;");
                    const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
                    CheckObjectProperties(runtime, "/Root/MyQuery", {
                        {"streaming_disposition", expected.SerializeAsString()},
                        {"run", alter ? "true" : "false"},
                    });
                }
            }
        }

        const auto before = TInstant::Now() - TDuration::Seconds(1);
        const auto result = db.ExecuteQuery("ALTER STREAMING QUERY MyQuery SET (OUTPUT_FROM = CurrentUtcTimestamp() - Interval(\"PT1S\"));",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        const auto after = TInstant::Now() - TDuration::Seconds(1);
        const auto entry = Navigate(runtime, runtime.AllocateEdgeActor(), "/Root/MyQuery", NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& properties = entry->ResultSet.at(0).StreamingQueryInfo->Description.GetProperties().GetProperties();
        NYql::NPq::NProto::StreamingDisposition disposition;
        UNIT_ASSERT(disposition.ParseFromString(properties.at("streaming_disposition")));
        UNIT_ASSERT(disposition.has_output_start_time());
        const auto actual = NProtoInterop::CastFromProto(disposition.output_start_time());
        UNIT_ASSERT_GE(actual, before);
        UNIT_ASSERT_LE(actual, after);
    }

    void CheckStreamingQuerySettingError(const TStatus& result, const TString& query, const TString& expectedError,
        EStatus expectedStatus = EStatus::GENERIC_ERROR)
    {
        const TString issues = result.GetIssues().ToString();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, query << "\n" << issues);
        UNIT_ASSERT_C(!HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR), query << "\n" << issues);
        UNIT_ASSERT_C(!HasIssue(result.GetIssues(), NYql::TIssuesIds::UNEXPECTED), query << "\n" << issues);
        UNIT_ASSERT_C(!to_lower(issues).Contains("internal error"), query << "\n" << issues);
        UNIT_ASSERT_C(!issues.Contains("TYqlPanic"), query << "\n" << issues);
        UNIT_ASSERT_C(issues.Contains(expectedError), query << "\nExpected: " << expectedError << "\n" << issues);
    }

    Y_UNIT_TEST(StreamingQueryReadFromValidation) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        for (const bool alter : {false, true}) {
            for (const TString& value : {
                "OLDEST", "FRESH", "\"2025-05-04T11:30:34.336938Z\"", "1234567", "TRUE", "NULL",
                "\"\"", "\"1746358234000000\"", "\"OLDEST\"u",
                "Date(\"2025-05-04\")", "Datetime(\"2025-05-04T11:30:34Z\")", "Interval(\"PT1S\")",
                "Nothing(Timestamp?)", "Just(Just(Timestamp(\"2025-05-04T11:30:34Z\")))",
                "CAST(\"not a timestamp\" AS Timestamp)", "Timestamp(\"1970-01-01T00:00:00Z\") - Interval(\"PT1S\")",
                "Just(1234567)", "Just(\"OLDEST\")", "[Timestamp(\"2025-05-04T11:30:34Z\")]",
                "(FROM_TIME = \"2025-05-04T11:30:34Z\")"
            }) {
                const TString query = TStringBuilder()
                    << (alter ? "ALTER STREAMING QUERY MyQuery SET (" : "CREATE STREAMING QUERY MyQuery WITH (")
                    << "READ_FROM = " << value << ")"
                    << (alter ? ";" : " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;");
                for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                    const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                        NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                    CheckStreamingQuerySettingError(result, query, "Timestamp");
                }
            }

            const TString query = TStringBuilder()
                << (alter ? "ALTER STREAMING QUERY MyQuery SET (" : "CREATE STREAMING QUERY MyQuery WITH (")
                << "READ_FROM = EARLIEST, STREAMING_DISPOSITION = OLDEST)"
                << (alter ? ";" : " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;");
            const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            CheckStreamingQuerySettingError(result, query, "READ_FROM and STREAMING_DISPOSITION are mutually exclusive");
        }
    }

    TString StreamingQueryWithSetting(bool alter, const TString& setting) {
        return TStringBuilder()
            << (alter ? "ALTER STREAMING QUERY MyQuery SET (" : "CREATE STREAMING QUERY MyQuery WITH (")
            << setting << ")"
            << (alter ? ";" : " AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;");
    }

    Y_UNIT_TEST_TWIN(StreamingQueryOutputFromValidation, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        for (const TString& value : {
            "EARLIEST", "LATEST", "\"2025-05-04T11:30:34.336938Z\"", "\"1746358234000000\"",
            "1234567", "TRUE", "NULL", "Date(\"2025-05-04\")", "Datetime(\"2025-05-04T11:30:34Z\")",
            "Interval(\"PT1S\")", "Nothing(Timestamp?)", "Just(Just(Timestamp(\"2025-05-04T11:30:34Z\")))",
            "CAST(\"not a timestamp\" AS Timestamp)", "Timestamp(\"1970-01-01T00:00:00Z\") - Interval(\"PT1S\")",
            "Just(1234567)", "[Timestamp(\"2025-05-04T11:30:34Z\")]",
        }) {
            const auto query = StreamingQueryWithSetting(Alter, "OUTPUT_FROM = " + value);
            for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                CheckStreamingQuerySettingError(result, query, "Timestamp");
            }
        }
    }

    Y_UNIT_TEST(StreamingQuerySettingFilledOptionalLiterals) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        NYql::NPq::NProto::StreamingDisposition disposition;
        disposition.mutable_time_ago()->mutable_duration()->set_seconds(1);

        for (const bool alter : {false, true}) {
            const TString settings = TStringBuilder()
                << "RUN = CAST(\"" << (alter ? "true" : "false")
                << "\" AS Bool), RESOURCE_POOL = Just(\"default\"" << (alter ? "u" : "") << "), "
                << "STREAMING_DISPOSITION = (TIME_AGO = Just(\"PT1S\"))";
            const auto query = StreamingQueryWithSetting(alter, settings);
            const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
            CheckObjectProperties(*kikimr->GetTestServer().GetRuntime(), "/Root/MyQuery", {
                {"run", alter ? "true" : "false"},
                {"resource_pool", "default"},
                {"streaming_disposition", disposition.SerializeAsString()},
            });
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingNestedDispositionValidation, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        const std::vector<std::pair<TString, TString>> cases = {
            {"STREAMING_DISPOSITION = (READ_FROM = Timestamp(\"2025-05-04T11:30:34Z\"))",
                "Streaming query setting must have type String, Utf8 or Bool"},
            {"STREAMING_DISPOSITION = (STREAMING_DISPOSITION = (TIME_AGO = \"PT1S\"))",
                "Expected data type, but got: Unit"},
            {"RESOURCE_POOL = (VALUE = \"my_pool\")", "Expected data type, but got: Unit"},
        };
        for (const auto& [setting, expectedError] : cases) {
            const auto query = StreamingQueryWithSetting(Alter, setting);
            for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                CheckStreamingQuerySettingError(result, query, expectedError);
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingInvalidDataTypes, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        const std::vector<std::pair<TString, TString>> cases = {
            {"NULL", "Expected data type, but got: Null"},
            {"Nothing(String?)", "Expected data type, but got: Optional<String>"},
            {"Just(Just(\"my_pool\"))", "Expected data type, but got: Optional<String?>"},
            {"Just([\"my_pool\"])", "Expected data type, but got: Optional<List<String>>"},
            {"[\"my_pool\"]", "Expected data type, but got: List<String>"},
            {"AsTuple()", "Expected data type, but got: Tuple"},
            {"AsTuple(\"my_pool\", FALSE)", "Expected data type, but got: Tuple"},
            {"AsStruct(\"my_pool\" AS pool)", "Expected data type, but got: Struct"},
            {"AsDict(AsTuple(\"pool\", \"my_pool\"))", "Expected data type, but got: Dict"},
            {"42", "Streaming query setting must have type String, Utf8 or Bool"},
            {"Just(42)", "Streaming query setting must have type String, Utf8 or Bool"},
            {"1.5", "Streaming query setting must have type String, Utf8 or Bool"},
            {"Timestamp(\"2025-05-04T11:30:34Z\")", "Streaming query setting must have type String, Utf8 or Bool"},
            {"Just(Timestamp(\"2025-05-04T11:30:34Z\"))", "Streaming query setting must have type String, Utf8 or Bool"},
            {"Interval(\"PT1S\")", "Streaming query setting must have type String, Utf8 or Bool"},
        };
        for (const auto& [value, expectedError] : cases) {
            for (const TString& setting : {"RUN", "RESOURCE_POOL", "STREAMING_DISPOSITION", "FROM_TIME", "TIME_AGO"}) {
                const auto assignment = setting + " = " + value;
                const bool nested = setting == "FROM_TIME" || setting == "TIME_AGO";
                const auto query = StreamingQueryWithSetting(Alter,
                    nested ? "STREAMING_DISPOSITION = (" + assignment + ")" : assignment);
                for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                    const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                        NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                    CheckStreamingQuerySettingError(result, query, expectedError);
                    UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains("At streaming query setting " + setting),
                        query << "\n" << result.GetIssues().ToString());
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingQueryParameterDependency, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        const auto params = TParamsBuilder()
            .AddParam("$timestamp").Timestamp(TInstant::ParseIso8601("2025-05-04T11:30:34Z")).Build()
            .AddParam("$pool").String("my_pool").Build()
            .Build();

        for (const TString& setting : {
            "READ_FROM = $timestamp",
            "READ_FROM = $timestamp + Interval(\"PT1S\")",
            "OUTPUT_FROM = $timestamp",
            "OUTPUT_FROM = $timestamp + Interval(\"PT1S\")",
            "RESOURCE_POOL = \"prefix_\" || $pool",
        }) {
            const TString query = TStringBuilder()
                << "DECLARE $timestamp AS Timestamp; DECLARE $pool AS String; "
                << StreamingQueryWithSetting(Alter, setting);
            for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(), params,
                    NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                CheckStreamingQuerySettingError(result, query, TStringBuilder()
                    << "Cannot evaluate expression that depends on query parameter: "
                    << (setting.StartsWith("RESOURCE_POOL") ? "$pool" : "$timestamp"));
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingWorldDependency, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        const auto createTable = db.ExecuteQuery(R"(
            CREATE TABLE SettingsSource (Key Uint64 NOT NULL, Value Timestamp NOT NULL, PRIMARY KEY (Key));
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(createTable.IsSuccess(), createTable.GetIssues().ToString());
        const auto write = db.ExecuteQuery(R"(
            UPSERT INTO SettingsSource (Key, Value) VALUES (1, Timestamp("2025-05-04T11:30:34Z"));
        )", NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        const TString prefix = R"(
            $rows = SELECT Value FROM SettingsSource WHERE Key = 1;
        )";
        const auto read = db.ExecuteQuery(prefix + "SELECT * FROM $rows;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        TResultSetParser parser(read.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetTimestamp(), TInstant::ParseIso8601("2025-05-04T11:30:34Z"));

        for (const TString& setting : {
            "READ_FROM = Unwrap($rows)",
            "READ_FROM = Unwrap($rows + Interval(\"PT1S\"))",
            "OUTPUT_FROM = Unwrap($rows)",
            "OUTPUT_FROM = Unwrap($rows + Interval(\"PT1S\"))",
            "RESOURCE_POOL = Unwrap(CAST($rows AS String))",
        }) {
            const TString query = prefix + StreamingQueryWithSetting(Alter, setting);
            for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                CheckStreamingQuerySettingError(result, query, "Only pure expressions are supported");
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingInvalidExpressionTypes, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        const std::vector<std::pair<TString, TString>> cases = {
            {"ListType(Timestamp)", "Expected persistable data, but got: Type<List<Timestamp>>"},
            {"($x) -> { RETURN $x; }", "Lambda is not allowed as argument"},
            {"TypeHandle(Timestamp)", "Expected persistable data, but got: Resource"},
            {"Yql::Iterator([Timestamp(\"2025-05-04T11:30:34Z\")])", "Expected persistable data, but got: Stream<Timestamp>"},
            {"Just(TypeHandle(Timestamp))", "Expected persistable data, but got: Optional<Resource"},
        };
        for (const auto& [value, expectedError] : cases) {
            for (const TString& setting : {"READ_FROM", "OUTPUT_FROM", "RESOURCE_POOL"}) {
                const auto query = StreamingQueryWithSetting(Alter, setting + " = " + value);
                for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                    const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                        NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                    CheckStreamingQuerySettingError(result, query, expectedError);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(StreamingQuerySettingEvaluationFailure, Alter) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();
        for (const TString& setting : {"READ_FROM", "OUTPUT_FROM", "RESOURCE_POOL"}) {
            const auto query = StreamingQueryWithSetting(Alter, setting + R"( =
                Unwrap(CAST("not a timestamp" AS Timestamp), "invalid read-from timestamp"))");
            for (const auto mode : {NQuery::EExecMode::Explain, NQuery::EExecMode::Execute}) {
                const auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(mode)).ExtractValueSync();
                CheckStreamingQuerySettingError(result, query, "invalid read-from timestamp", EStatus::PRECONDITION_FAILED);
            }
        }
    }

    Y_UNIT_TEST(CreateStreamingQueryBasic) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << R"(
                CREATE TABLE test_table (Key Int32 NOT NULL, PRIMARY KEY (Key));
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE,
                    RESOURCE_POOL = "my_pool",
                    STREAMING_DISPOSITION = (
                        TIME_AGO = "PT10S"
                    ),
                ) AS DO /*комментарий*/)" << "\r" << R"(BEGIN
PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic
END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            NYql::NPq::NProto::StreamingDisposition disposition;
            disposition.mutable_time_ago()->mutable_duration()->set_seconds(10);
            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", "my_pool"},
                {"streaming_disposition", disposition.SerializeAsString()},
                {"__query_text", "\nPRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;\nINSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic\n"}
            });
        }

        {
            auto schemeClient = kikimr->GetSchemeClient(TCommonClientSettings().AuthToken(BUILTIN_ACL_ROOT));
            const auto result = schemeClient.DescribePath("/Root/MyFolder/MyStreamingQuery").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            const auto& entry = result.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.Name, "MyStreamingQuery");
            UNIT_ASSERT_VALUES_EQUAL(entry.Owner, BUILTIN_ACL_ROOT);
            UNIT_ASSERT_VALUES_EQUAL(entry.Type, NYdb::NScheme::ESchemeEntryType::StreamingQuery);
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE OR REPLACE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            NYql::NPq::NProto::StreamingDisposition disposition;
            disposition.mutable_from_last_checkpoint()->set_force(true);
            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", ""},
                {"streaming_disposition", disposition.SerializeAsString()},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY IF NOT EXISTS `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE,
                    RESOURCE_POOL = "other_pool"
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT /* other hint */ * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", ""},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE OR REPLACE STREAMING QUERY IF NOT EXISTS `MyFolder/MyQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT /* third hint */ * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            NYql::NPq::NProto::StreamingDisposition disposition;
            disposition.mutable_from_last_checkpoint()->set_force(true);
            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", ""},
                {"streaming_disposition", disposition.SerializeAsString()},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }
    }

    void CheckStreamingQueryBodyValidation(TKikimrRunner& kikimr, const TString& prefix) {
        auto db = kikimr.GetQueryClient();

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"()
                AS DO BEGIN
                    $x = 1;
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Streaming query must have at least one streaming read from topic");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"()
                AS DO BEGIN
                    SELECT 42;
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Results is not allowed for streaming queries, please use INSERT to record the query result");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"()
                AS DO BEGIN
                    INSERT INTO `MyFolder/MyTable` (Key) VALUES ("1");
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Only UPSERT writing mode is supported for YDB writes inside streaming queries, got mode: INSERT_ABORT");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"()
                AS DO BEGIN
                    CREATE TABLE `MyFolder/OtherTable` (
                        Key Int32 NOT NULL,
                        PRIMARY KEY (Key)
                    );
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Operations with YDB objects is not allowed inside streaming queries");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"()
                AS DO BEGIN
                    INSERT INTO MyTable (Key) VALUES ("1")
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Cannot find table 'db.[/Root/MyTable]' because it does not exist or you do not have access permissions.");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << "$x = \"str\";" << prefix << R"()
                AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT Data || $x FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown name: $x");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    RUN = TRUE,
                    RUN = FALSE,
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Found duplicated parameter: RUN");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    PROPERTY_A = C
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown property: property_a");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    PROPERTY_A = (
                        PROPERTY_B = C
                    )
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "At streaming query setting PROPERTY_A");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Expected data type, but got: Unit");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    STREAMING_DISPOSITION = SOME_VALUE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid value for streaming_disposition: 'some_value'");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    STREAMING_DISPOSITION = (
                        FROM_TIME = "2025-05-04T11:30:34.336938Z",
                        TIME_AGO = "PT1H",
                    )
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid value for streaming_disposition: properties 'from_time' and 'time_ago' are mutually exclusive");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    STREAMING_DISPOSITION = (
                        FROM_TIME = "some_value"
                    )
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid value for streaming_disposition: property 'from_time' is not a valid ISO 8601 timestamp: 'some_value'");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    STREAMING_DISPOSITION = (
                        TIME_AGO = "some_value"
                    )
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid value for streaming_disposition: property 'time_ago' is not a valid ISO 8601 duration: 'some_value'");
        }

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << prefix << R"(,
                    STREAMING_DISPOSITION = (
                        TIME_AGO = "PT1H",
                        OTHER_PROPERTY = "some_value",
                    )
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown streaming_disposition property: other_property");
        }
    }

    Y_UNIT_TEST(CreateStreamingQueryErrors) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
                END DO;

                CREATE TABLE `MyFolder/MyTable` (
                    Key String NOT NULL,
                    PRIMARY KEY (Key)
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {});
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Streaming query /Root/MyFolder/MyStreamingQuery already exists");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE OR REPLACE STREAMING QUERY `MyFolder/MyTable` WITH (
                    RUN = FALSE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY IF NOT EXISTS `MyFolder/MyTable` WITH (
                    RUN = FALSE
                ) AS DO BEGIN
                    INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic
                END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }

        CheckStreamingQueryBodyValidation(*kikimr, "CREATE STREAMING QUERY `MyFolder/OtherQuery` WITH (RUN = FALSE ");
        CheckStreamingQueryBodyValidation(*kikimr, "CREATE STREAMING QUERY `MyFolder/OtherQuery` WITH (RUN = TRUE ");
    }

    bool IsStreamingQueryOperationConflict(TStringBuf issues) {
        return (issues.Contains(" failed StatusPreconditionFailed ")
                && (issues.Contains("(reason: Streaming query already under operation)")
                    || issues.Contains("(reason: fail user constraint in ApplyIf section: path version mistmach,")))
            || (issues.Contains(" failed StatusMultipleModifications ")
                && (issues.Contains(", error: path exists but creating right now (")
                    || issues.Contains(", error: path is under operation (")
                    || issues.Contains(", error: path is being deleted right now (")))
            || issues.Contains("Streaming query info was changed due to multiple modifications inflight")
            || issues.Contains("Streaming query has multiple modifications inflight")
            || (issues.Contains("Lock streaming query failed") && issues.Contains("Transaction locks invalidated"));
    }

    Y_UNIT_TEST(ParallelCreateStreamingQuery) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();

        constexpr ui64 PARALLEL_QUERIES = 100;
        std::vector<NQuery::TAsyncExecuteQueryResult> results;
        results.reserve(PARALLEL_QUERIES);
        for (ui64 i = 0; i < PARALLEL_QUERIES; ++i) {
            results.emplace_back(db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE,
                    RESOURCE_POOL = "my_pool"
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()));
        }

        ui64 successCount = 0;
        for (auto& resultFeature : results) {
            const auto result = resultFeature.ExtractValueSync();
            if (result.GetStatus() == EStatus::SUCCESS) {
                ++successCount;
            } else if (result.GetStatus() == EStatus::SCHEME_ERROR) {
                const auto& issues = result.GetIssues().ToString();
                if (!issues.contains("query /Root/MyFolder/MyStreamingQuery already exists")) {
                    UNIT_FAIL(TStringBuilder() << "Unexpected SCHEME_ERROR error: " << issues);
                }
            } else if (result.GetStatus() == EStatus::PRECONDITION_FAILED) {
                const auto& issues = result.GetIssues().ToString();
                if (!IsStreamingQueryOperationConflict(issues)) {
                    UNIT_FAIL(TStringBuilder() << "Unexpected PRECONDITION_FAILED error: " << issues);
                }
            } else {
                UNIT_FAIL(TStringBuilder() << "Unexpected result status: " << result.GetStatus() << ", issues: " << result.GetIssues().ToOneLineString());
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(successCount, 1);
        CheckObjectProperties(*kikimr->GetTestServer().GetRuntime(), "/Root/MyFolder/MyStreamingQuery", {
            {"run", "false"},
            {"resource_pool", "my_pool"},
            {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
        });
    }

    Y_UNIT_TEST(AlterStreamingQueryBasic) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(TStringBuilder() << R"(
                CREATE TABLE test_table (Key Int32 NOT NULL, PRIMARY KEY (Key));
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE,
                    RESOURCE_POOL = "my_pool"
                ) AS DO /*комментарий*/)" << "\r" << R"(BEGIN
PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic
END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", "my_pool"},
                {"__query_text", "\nPRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;\nINSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic\n"}
            });
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyStreamingQuery` SET (
                    FORCE = TRUE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", "my_pool"},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }

        {
            const auto now = TInstant::Now();
            const auto result = db.ExecuteQuery(TStringBuilder() << R"(
                ALTER STREAMING QUERY `MyFolder/MyStreamingQuery` SET (
                    RUN = TRUE,
                    RESOURCE_POOL = "default",
                    STREAMING_DISPOSITION = (
                        FROM_TIME = ")" << now.ToString() << R"("
                    ),
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            NYql::NPq::NProto::StreamingDisposition disposition;
            *disposition.mutable_from_time()->mutable_timestamp() = NProtoInterop::CastToProto(now);
            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "true"},
                {"resource_pool", "default"},
                {"streaming_disposition", disposition.SerializeAsString()},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }

        {
            CheckObjectNotFound(runtime, "/Root/OtherFolder/MyStreamingQuery");

            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY IF EXISTS `OtherFolder/MyStreamingQuery` SET (
                    RESOURCE_POOL = "other_pool"
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "true"},
                {"resource_pool", "default"},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }
    }

    Y_UNIT_TEST(AlterStreamingQueryErrors) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/OtherQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO;

                CREATE TABLE `MyFolder/MyTable` (
                    Key String NOT NULL,
                    PRIMARY KEY (Key)
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/OtherQuery", {});
            CheckObjectNotFound(runtime, "/Root/MyFolder/MyStreamingQuery");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyStreamingQuery` SET (
                    RUN = FALSE
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Streaming query /Root/MyFolder/MyStreamingQuery not found or you don't have access permissions");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyTable` SET (
                    RUN = FALSE
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                ALTER STREAMING QUERY IF EXISTS `MyFolder/MyTable` SET (
                    RUN = FALSE
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }

        CheckStreamingQueryBodyValidation(*kikimr, "ALTER STREAMING QUERY `MyFolder/OtherQuery` SET (FORCE = TRUE, RUN = FALSE ");
        CheckStreamingQueryBodyValidation(*kikimr, "ALTER STREAMING QUERY `MyFolder/OtherQuery` SET (FORCE = TRUE, RUN = TRUE ");
    }

    Y_UNIT_TEST(ParallelAlterStreamingQuery) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE,
                    RESOURCE_POOL = "my_pool"
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
                {"run", "false"},
                {"resource_pool", "my_pool"},
                {"__query_text", " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic "}
            });
        }

        constexpr ui64 PARALLEL_QUERIES = 100;
        std::vector<NQuery::TAsyncExecuteQueryResult> results;
        results.reserve(PARALLEL_QUERIES);
        for (ui64 i = 0; i < PARALLEL_QUERIES; ++i) {
            results.emplace_back(db.ExecuteQuery(R"(
                ALTER STREAMING QUERY `MyFolder/MyStreamingQuery` SET (
                    FORCE = TRUE,
                    RESOURCE_POOL = "other_pool"
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()));
        }

        ui64 successCount = 0;
        for (auto& resultFeature : results) {
            const auto result = resultFeature.ExtractValueSync();
            if (result.GetStatus() == EStatus::SUCCESS) {
                ++successCount;
            } else if (result.GetStatus() == EStatus::PRECONDITION_FAILED) {
                const auto& issues = result.GetIssues().ToString();
                if (!IsStreamingQueryOperationConflict(issues)) {
                    UNIT_FAIL(TStringBuilder() << "Unexpected PRECONDITION_FAILED error: " << issues);
                }
            } else {
                UNIT_FAIL(TStringBuilder() << "Unexpected result status: " << result.GetStatus() << ", issues: " << result.GetIssues().ToOneLineString());
            }
        }

        UNIT_ASSERT_GE(successCount, 1);
        CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {
            {"run", "false"},
            {"resource_pool", "other_pool"},
            {"__query_text", " INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic "}
        });
    }

    Y_UNIT_TEST(DropStreamingQueryBasic) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {});
        }

        {
            const auto result = db.ExecuteQuery(R"(
                DROP STREAMING QUERY `MyFolder/MyStreamingQuery`;)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectNotFound(runtime, "/Root/MyFolder/MyStreamingQuery");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                DROP STREAMING QUERY IF EXISTS `MyFolder/MyStreamingQuery`;)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectNotFound(runtime, "/Root/MyFolder/MyStreamingQuery");
        }
    }

    Y_UNIT_TEST(DropStreamingQueryErrors) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE TABLE `MyFolder/MyTable` (
                    Key Int32 NOT NULL,
                    PRIMARY KEY (Key)
                );)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectNotFound(runtime, "/Root/MyFolder/MyStreamingQuery");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                DROP STREAMING QUERY `MyFolder/MyStreamingQuery`;)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Streaming query /Root/MyFolder/MyStreamingQuery not found or you don't have access permissions");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                DROP STREAMING QUERY `MyFolder/MyTable`;)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }

        {
            const auto result = db.ExecuteQuery(R"(
                DROP STREAMING QUERY IF EXISTS `MyFolder/MyTable`;)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path /Root/MyFolder/MyTable exists, but it is not a streaming query");
        }
    }

    Y_UNIT_TEST(ParallelDropStreamingQuery) {
        auto kikimr = SetupStreamingSource();
        auto& runtime = *kikimr->GetTestServer().GetRuntime();
        auto db = kikimr->GetQueryClient();

        {
            const auto result = db.ExecuteQuery(R"(
                CREATE STREAMING QUERY `MyFolder/MyStreamingQuery` WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)",
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

            CheckObjectProperties(runtime, "/Root/MyFolder/MyStreamingQuery", {});
        }

        constexpr ui64 PARALLEL_QUERIES = 100;
        std::vector<NQuery::TAsyncExecuteQueryResult> results;
        results.reserve(PARALLEL_QUERIES);
        for (ui64 i = 0; i < PARALLEL_QUERIES; ++i) {
            results.emplace_back(db.ExecuteQuery(R"(
                DROP STREAMING QUERY `MyFolder/MyStreamingQuery`;)",
                NQuery::TTxControl::NoTx(), NoRetryExecuteQuerySettings()));
        }

        ui64 successCount = 0;
        for (auto& resultFeature : results) {
            const auto result = resultFeature.ExtractValueSync();
            if (result.GetStatus() == EStatus::SUCCESS) {
                ++successCount;
            } else if (result.GetStatus() == EStatus::NOT_FOUND) {
                const auto& issues = result.GetIssues().ToString();
                if (!issues.contains("Streaming query /Root/MyFolder/MyStreamingQuery not found or you don't have access permissions") &&
                    !issues.contains("Path `/Root/MyFolder/MyStreamingQuery` does not exist")) {
                    UNIT_FAIL(TStringBuilder() << "Unexpected NOT_FOUND error: " << issues);
                }
            } else if (result.GetStatus() == EStatus::PRECONDITION_FAILED) {
                const auto& issues = result.GetIssues().ToString();
                if (!IsStreamingQueryOperationConflict(issues)) {
                    UNIT_FAIL(TStringBuilder() << "Unexpected PRECONDITION_FAILED error: " << issues);
                }
            } else {
                UNIT_FAIL(TStringBuilder() << "Unexpected result status: " << result.GetStatus() << ", issues: " << result.GetIssues().ToOneLineString());
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(successCount, 1);
        CheckObjectNotFound(runtime, "/Root/MyFolder/MyStreamingQuery");
    }

    Y_UNIT_TEST(StreamingQueriesAclValidation) {
        auto kikimr = SetupStreamingSource();
        auto db = kikimr->GetQueryClient();

        constexpr char createUser[] = "create@builtin";
        constexpr char removeUser[] = "remove@builtin";
        constexpr char describeUser[] = "describe@builtin";
        constexpr char alterUser[] = "alter@builtin";
        constexpr char emptyUser[] = "empty@builtin";

        {
            const auto result = db.ExecuteQuery(fmt::format(R"(
                GRANT ALL ON `/Root/MySource` TO `{create_user}`, `{remove_user}`, `{describe_user}`, `{alter_user}`, `{empty_user}`;
                GRANT CREATE TABLE ON `/Root` TO `{create_user}`;
                GRANT REMOVE SCHEMA, DESCRIBE SCHEMA ON `/Root` TO `{remove_user}`;
                GRANT DESCRIBE SCHEMA ON `/Root` TO `{describe_user}`;
                GRANT ALTER SCHEMA, DESCRIBE SCHEMA ON `/Root` TO `{alter_user}`;)",
                "create_user"_a = createUser,
                "remove_user"_a = removeUser,
                "describe_user"_a = describeUser,
                "alter_user"_a = alterUser,
                "empty_user"_a = emptyUser),
                NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }

        const auto checkNotFound = [&](const char* sql, const char* user) {
            const auto result = kikimr->GetQueryClient(NQuery::TClientSettings().AuthToken(user))
                .ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "not found or you don't have access permissions");
        };

        const auto checkAccessDenied = [&](const char* sql, const char* user, const TString& error) {
            const auto result = kikimr->GetQueryClient(NQuery::TClientSettings().AuthToken(user))
                .ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAUTHORIZED, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), error);
        };

        const auto checkSuccess = [&](const char* sql, const char* user) {
            const auto result = kikimr->GetQueryClient(NQuery::TClientSettings().AuthToken(user))
                .ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        };

        {   // Test create permissions
            constexpr char sql[] = R"(
                CREATE STREAMING QUERY MyStreamingQuery WITH (
                    RUN = FALSE
                ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO)";

            checkAccessDenied(sql, emptyUser, "Access denied");
            checkAccessDenied(sql, removeUser, "Access denied");
            checkAccessDenied(sql, describeUser, "Access denied");
            checkAccessDenied(sql, alterUser, "Access denied");
            checkSuccess(sql, createUser);
        }

        {   // Test describe permissions
            const auto checkDescribeAccessDenied = [&](const char* user) {
                const auto result = NYdb::NScheme::TSchemeClient(kikimr->GetDriver(), TCommonClientSettings().AuthToken(user))
                    .DescribePath("/Root/MyStreamingQuery").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAUTHORIZED, result.GetIssues().ToOneLineString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Access denied");
            };

            const auto checkDescribeSuccess = [&](const char* user) {
                const auto result = NYdb::NScheme::TSchemeClient(kikimr->GetDriver(), TCommonClientSettings().AuthToken(user))
                    .DescribePath("/Root/MyStreamingQuery").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            };

            checkDescribeAccessDenied(emptyUser);
            checkDescribeSuccess(createUser);
            checkDescribeSuccess(describeUser);
            checkDescribeSuccess(removeUser);
            checkDescribeSuccess(alterUser);
        }

        {   // Test alter permissions
            constexpr char sql[] = R"(
                ALTER STREAMING QUERY MyStreamingQuery SET (
                    RUN = TRUE
                ))";

            checkNotFound(sql, emptyUser);
            checkAccessDenied(sql, removeUser, "You don't have access permissions for streaming query /Root/MyStreamingQuery");
            checkAccessDenied(sql, describeUser, "You don't have access permissions for streaming query /Root/MyStreamingQuery");
            checkSuccess(sql, alterUser);
            checkSuccess(sql, createUser);
        }

        {   // Test remove permissions
            constexpr char sql[] = "DROP STREAMING QUERY MyStreamingQuery";

            checkNotFound(sql, emptyUser);
            checkAccessDenied(sql, alterUser, "You don't have access permissions for streaming query /Root/MyStreamingQuery");
            checkAccessDenied(sql, describeUser, "You don't have access permissions for streaming query /Root/MyStreamingQuery");
            checkSuccess(sql, removeUser);
        }
    }

    Y_UNIT_TEST(StreamingQueriesOnServerless) {
        auto ydb = NWorkloadManager::TYdbSetupSettings()
            .CreateSampleTenants(true)
            .Create();

        const auto& tenantName = ydb->GetSettings().GetServerlessTenantName();
        const auto settings = NWorkloadManager::TQueryRunnerSettings()
            .PoolId("")
            .Database(tenantName)
            .NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(fmt::format(R"(
                CREATE TOPIC MyTopic;
                CREATE EXTERNAL DATA SOURCE MySource WITH (
                    SOURCE_TYPE = "Ydb",
                    LOCATION = "localhost:{port}",
                    DATABASE_NAME = "{database}",
                    AUTH_METHOD = "NONE"
                );
            )",
            "port"_a = ydb->GetGrpcPort(),
            "database"_a = tenantName
        ), settings));

        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(R"(
            CREATE STREAMING QUERY MyStreamingQuery WITH (
                RUN = TRUE
            ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic END DO
        )", settings));

        const auto queryName = TStringBuilder() << tenantName << "/MyStreamingQuery";
        TString queryText = " INSERT INTO MySource.MyTopic SELECT * FROM MySource.MyTopic ";
        CheckObjectProperties(*ydb->GetRuntime(), queryName, {
            {"run", "true"},
            {"resource_pool", ""},
            {"__query_text", queryText}
        });

        const auto checkSysView = [&](const TString& text, bool expectExistance = true, const TString& filter = "") {
            const auto& result = ydb->ExecuteQuery(
                TStringBuilder() << "SELECT * FROM `.sys/streaming_queries` " << filter
            , settings);
            NWorkloadManager::TSampleQueries::CheckSuccess(result);

            UNIT_ASSERT_VALUES_EQUAL(result.ResultSets.size(), 1);
            NYdb::TResultSetParser resultParser(result.ResultSets[0]);

            UNIT_ASSERT_VALUES_EQUAL(resultParser.RowsCount(), expectExistance);
            UNIT_ASSERT_VALUES_EQUAL(resultParser.ColumnsCount(), 22);

            if (expectExistance) {
                UNIT_ASSERT(resultParser.TryNextRow());
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("Path").GetOptionalUtf8(), queryName);
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("Status").GetOptionalUtf8(), "RUNNING");
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("Issues").GetOptionalUtf8(), "{}");
                UNIT_ASSERT_STRING_CONTAINS(*resultParser.ColumnParser("Plan").GetOptionalUtf8(), "Write MySource");
                UNIT_ASSERT_STRING_CONTAINS(*resultParser.ColumnParser("Ast").GetOptionalUtf8(), "/Root/test-serverless/MySource");
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("Text").GetOptionalUtf8(), text);
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("Run").GetOptionalBool(), true);
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("ResourcePool").GetOptionalUtf8(), "");
                UNIT_ASSERT_VALUES_EQUAL(*resultParser.ColumnParser("RetryCount").GetOptionalUint64(), 0);
                UNIT_ASSERT(!resultParser.ColumnParser("LastFailAt").GetOptionalTimestamp());
                UNIT_ASSERT(!resultParser.ColumnParser("SuspendedUntil").GetOptionalTimestamp());
                UNIT_ASSERT(!resultParser.ColumnParser("LastExecutionId").GetOptionalUtf8()->empty());
                UNIT_ASSERT_STRING_CONTAINS(*resultParser.ColumnParser("PreviousExecutionIds").GetOptionalUtf8(), "[");
            }
        };

        Sleep(TDuration::Seconds(2));
        checkSysView(queryText);
        checkSysView(queryText, true, TStringBuilder() << "WHERE Path = '" << queryName << "'");
        checkSysView(queryText, true, TStringBuilder() << "WHERE Path >= '" << queryName << "'");
        checkSysView(queryText, true, TStringBuilder() << "WHERE Path <= '" << queryName << "'");
        checkSysView(queryText, false, TStringBuilder() << "WHERE Path > '" << queryName << "'");
        checkSysView(queryText, false, TStringBuilder() << "WHERE Path < '" << queryName << "'");

        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(R"(
            ALTER STREAMING QUERY MyStreamingQuery SET (
                FORCE = TRUE
            ) AS DO BEGIN INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic END DO
        )", settings));

        queryText = " INSERT INTO MySource.MyTopic SELECT /* hint */ * FROM MySource.MyTopic ";
        CheckObjectProperties(*ydb->GetRuntime(), queryName, {
            {"run", "true"},
            {"resource_pool", ""},
            {"__query_text", queryText}
        });

        Sleep(TDuration::Seconds(2));
        checkSysView(queryText);

        NWorkloadManager::TSampleQueries::CheckSuccess(ydb->ExecuteQuery(R"(
            DROP STREAMING QUERY MyStreamingQuery
        )", settings));

        CheckObjectNotFound(*ydb->GetRuntime(), queryName);
        checkSysView(queryText, false);
    }

    Y_UNIT_TEST_TWIN(CreateSecret, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // fail
        { // no value
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (secret_value = "secret-value-1");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }
        { // unknown parameter
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "value", secret_value = "secret-value-1");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }

        // ok
        { // least create query
            const static auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // create dirs, empty value with inherit_permissions
            const static auto query = R"sql(
                CREATE SECRET `/Root/secret-dir/secret-name` WITH (value = "", inherit_permissions = True);
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(SetSecretValueWithParamOk) {
        TKikimrRunner kikimr;
        auto queryClient = kikimr.GetQueryClient();

        { // Utf8 parameter type
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").Utf8(TString("value") + operationType).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Utf8;
                            %s SECRET `sec-utf8` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
        { // String parameter type
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").String(TString("value") + operationType).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS String;
                            %s SECRET `sec-string` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
        { // empty value in parameter
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").Utf8("").Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Utf8;
                            %s SECRET `sec-empty` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
        { // non-null optional<Utf8> parameter type
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").OptionalUtf8(TString("opt-value-") + operationType).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Optional<Utf8>;
                            %s SECRET `sec-optional` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
        { // non-null optional<String> parameter type
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").OptionalString(TString("opt-value-") + operationType).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Optional<String>;
                            %s SECRET `sec-optional-str` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
        { // Without DECLARE — parameter type inferred from the passed value
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto params = TParamsBuilder()
                    .AddParam("$secValue").Utf8(TString("no-declare-") + operationType).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            %s SECRET `sec-no-declare` WITH (VALUE = $secValue);
                        )sql",
                        operationType),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST(SetSecretValueWithParamFail) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        { // Create secret so we can try to alter it later
            static const auto query = R"sql(
                CREATE SECRET `old-sec` WITH (value = "val");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        { // No parameter passed
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Utf8;
                            %s SECRET `%s` WITH (VALUE = $secValue);
                        )sql",
                        operationType,
                        TString(operationType) == "CREATE" ? "new-sec" : "old-sec"),
                    NYdb::NQuery::TTxControl::NoTx()
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Parameter $secValue is required for " + TString(operationType) + " SECRET", result.GetIssues().ToString());
            }
        }

        { // Wrong parameter type – integer is passed instead of string
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                auto params = TParamsBuilder()
                    .AddParam("$secValue").Uint64(42).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS String;
                            %s SECRET `%s` WITH (VALUE = $secValue);
                        )sql",
                        operationType,
                        TString(operationType) == "CREATE" ? "new-sec" : "old-sec"),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Parameter $secValue must be String or Utf8", result.GetIssues().ToString());
            }
        }

        { // Wrong parameter type – integer is declared instead of string
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                auto params = TParamsBuilder()
                    .AddParam("$secValue").Uint64(42).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Uint64;
                            %s SECRET `%s` WITH (VALUE = $secValue);
                        )sql",
                        operationType,
                        TString(operationType) == "CREATE" ? "new-sec" : "old-sec"),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Parameter $secValue must be String or Utf8", result.GetIssues().ToString());
            }
        }

        { // Too complex expression
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                auto params = TParamsBuilder()
                    .AddParam("$secValue1").Utf8("").Build()
                    .AddParam("$secValue2").Utf8("").Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue1 AS String;
                            DECLARE $secValue2 AS String;
                            %s SECRET `%s` WITH (VALUE = $secValue1 || $secValue2);
                        )sql",
                        operationType,
                        TString(operationType) == "CREATE" ? "new-sec" : "old-sec"),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Only string or single string parameter is supported as secret value", result.GetIssues().ToString());
            }
        }

        { // NULL Optional<Utf8> parameter
            for (const auto* operationType : { "CREATE", "ALTER" }) {
                auto params = TParamsBuilder()
                    .AddParam("$secValue").EmptyOptional(EPrimitiveType::Utf8).Build()
                    .Build();
                const auto result = queryClient.ExecuteQuery(
                    Sprintf(R"sql(
                            DECLARE $secValue AS Optional<Utf8>;
                            %s SECRET `%s` WITH (VALUE = $secValue);
                        )sql",
                        operationType,
                        TString(operationType) == "CREATE" ? "new-sec" : "old-sec"),
                    NYdb::NQuery::TTxControl::NoTx(),
                    params
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Parameter $secValue must not be NULL", result.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST_TWIN(AlterSecret, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        static const auto query = R"sql(
            CREATE SECRET `/Root/secret-name` WITH (value = "secret-value-1");
        )sql";
        const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        // fail
        { // no value
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name` WITH (secret_value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }
        { // unknown parameter
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name` WITH (value = "secret-value-2", inherit_permissions = True);
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }
        { // unexisting secret
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name-another` WITH (value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");

        // ok
        {
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name` WITH (value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(DropSecret, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        static const auto query = R"sql(
            CREATE SECRET `/Root/secret-name` WITH (value = "secret-value");
        )sql";
        const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        // fail
        { // with params
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name` WITH (value = "secret-value");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        }
        { // unexisting secret
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name-another`;
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        // checking setup for the next step
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret has been dropped somehow");
        }

        // ok
        {
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name`;
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(!describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret somehow exists");
        }
    }

    Y_UNIT_TEST_TWIN(CreateSecretIfNotExists, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Create a secret first
        {
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value-1");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // CREATE SECRET IF NOT EXISTS on existing secret should succeed
        {
            static const auto query = R"sql(
                CREATE SECRET IF NOT EXISTS `/Root/secret-name` WITH (value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The version should not have changed (IF NOT EXISTS is a no-op when the secret exists)
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret has been dropped somehow");
            UNIT_ASSERT_VALUES_EQUAL_C(
                describeResult->Record.GetPathDescription().GetSecretDescription().GetVersion(),
                0,
                "the secret version should not have changed with IF NOT EXISTS");
        }

        // CREATE SECRET IF NOT EXISTS on non-existing secret should succeed
        {
            static const auto query = R"sql(
                CREATE SECRET IF NOT EXISTS `/Root/secret-name-new` WITH (value = "secret-value-new");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name-new");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret was not created");
        }
    }

    Y_UNIT_TEST_TWIN(CreateOrReplaceSecret, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Create a secret first
        {
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value-1");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // CREATE OR REPLACE SECRET on existing secret should succeed and replace the value
        {
            static const auto query = R"sql(
                CREATE OR REPLACE SECRET `/Root/secret-name` WITH (value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The version should have changed (CREATE OR REPLACE converts to ALTER when the secret exists)
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret has been dropped somehow");
            UNIT_ASSERT_VALUES_EQUAL_C(
                describeResult->Record.GetPathDescription().GetSecretDescription().GetVersion(),
                1,
                "the secret version should have changed with CREATE OR REPLACE");
        }

        // CREATE OR REPLACE SECRET on non-existing secret should succeed and create it
        {
            static const auto query = R"sql(
                CREATE OR REPLACE SECRET `/Root/secret-name-new` WITH (value = "secret-value-new");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name-new");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret was not created");
        }
    }

    Y_UNIT_TEST_TWIN(CreateOrReplaceSecretInheritPermissions, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Create a secret with inherit_permissions = false (ACL is interrupted)
        {
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value-1", inherit_permissions = false);
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The ACL should be non-empty (inheritance interrupted)
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            const auto& self = describeResult->Record.GetPathDescription().GetSelf();
            UNIT_ASSERT_C(!self.GetACL().empty(), "ACL should be non-empty when inherit_permissions = false");
        }

        // CREATE OR REPLACE SECRET with inherit_permissions = true should restore inheritance (clear ACL)
        {
            static const auto query = R"sql(
                CREATE OR REPLACE SECRET `/Root/secret-name` WITH (value = "secret-value-2", inherit_permissions = true);
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The ACL should now be empty (inheritance restored)
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            const auto& self = describeResult->Record.GetPathDescription().GetSelf();
            UNIT_ASSERT_C(self.GetACL().empty(), "ACL should be empty when inherit_permissions = true after CREATE OR REPLACE");
        }

        // CREATE OR REPLACE SECRET with inherit_permissions = false should interrupt inheritance again
        {
            static const auto query = R"sql(
                CREATE OR REPLACE SECRET `/Root/secret-name` WITH (value = "secret-value-3", inherit_permissions = false);
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The ACL should be non-empty again
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            const auto& self = describeResult->Record.GetPathDescription().GetSelf();
            UNIT_ASSERT_C(!self.GetACL().empty(), "ACL should be non-empty when inherit_permissions = false after CREATE OR REPLACE");
        }
    }

    Y_UNIT_TEST_TWIN(AlterSecretIfExists, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Create a secret first
        {
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value-1");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // ALTER SECRET IF EXISTS on existing secret should succeed
        {
            static const auto query = R"sql(
                ALTER SECRET IF EXISTS `/Root/secret-name` WITH (value = "secret-value-2");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The version should have changed (ALTER was applied)
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret has been dropped somehow");
            UNIT_ASSERT_VALUES_EQUAL_C(
                describeResult->Record.GetPathDescription().GetSecretDescription().GetVersion(),
                1,
                "the secret version should have changed with ALTER");
        }

        // ALTER SECRET IF EXISTS on non-existing secret should succeed (no-op)
        {
            static const auto query = R"sql(
                ALTER SECRET IF EXISTS `/Root/secret-name-another` WITH (value = "secret-value-3");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(DropSecretIfExists, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        const auto settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        // Create a secret first
        {
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value");
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // DROP SECRET IF EXISTS on non-existing secret should succeed (no-op)
        {
            static const auto query = R"sql(
                DROP SECRET IF EXISTS `/Root/secret-name-another`;
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // The original secret should still exist
        {
            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret has been dropped somehow");
        }

        // DROP SECRET IF EXISTS on existing secret should succeed
        {
            static const auto query = R"sql(
                DROP SECRET IF EXISTS `/Root/secret-name`;
            )sql";
            const auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            const auto describeResult = kikimr.GetTestClient().Ls("/Root/secret-name");
            UNIT_ASSERT_C(!describeResult->Record.GetPathDescription().HasSecretDescription(), "the secret somehow exists");
        }
    }

    Y_UNIT_TEST(SecretsDisabled) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(false);
        const auto settings = TKikimrSettings()
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // create
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::INTERNAL_ERROR, result.GetIssues().ToString());
        }
        { // alter
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::INTERNAL_ERROR, result.GetIssues().ToString());
        }
        { // drop
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name`;
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::INTERNAL_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(SecretsEnabledByDefault) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        { // create
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name-1` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // alter
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name-1` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // drop
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name-1`;
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(OldSecretsCreationDisabled) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableSchemaSecrets(true);
        featureFlags.SetDisableOldSecretCreation(true);
        const auto settings = TKikimrSettings()
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // new schema secrets
        { // create
            static const auto query = R"sql(
                CREATE SECRET `/Root/secret-name-1` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // alter
            static const auto query = R"sql(
                ALTER SECRET `/Root/secret-name-1` WITH (value = "secret-value");
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        { // drop
            static const auto query = R"sql(
                DROP SECRET `/Root/secret-name-1`;
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // old secrets
        { // create
            static const auto query = R"sql(
                CREATE OBJECT SecretName (TYPE SECRET) WITH value="secret-value";
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());

            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(),
                "Old secrets creation syntax is disabled now. Please use the new one",
                result.GetIssues().ToString());
        }
        { // upsert
            static const auto query = R"sql(
                UPSERT OBJECT SecretName (TYPE SECRET) WITH value="secret-value";
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());

            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(),
                "Old secrets creation syntax is disabled now. Please use the new one",
                result.GetIssues().ToString());
        }
        { // alter
            static const auto query = R"sql(
                ALTER OBJECT SecretName (TYPE SECRET) SET value="secret-value";
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());

            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(),
                "preparation problem: secret SecretName not found for alter",
                result.GetIssues().ToString());
        }
        { // drop
            static const auto query = R"sql(
                DROP OBJECT SecretName (TYPE SECRET);
            )sql";
            const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            // old secrets pretend that removing non existent secret is fine and succeeded
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateExternalDataSourceWithOldSecretDisabled) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableExternalDataSources(true);
        featureFlags.SetDisableOldSecretCreation(true);
        featureFlags.SetDisableOldSecrets(true);

        NKqp::TKikimrSettings settings;
        settings.SetFeatureFlags(featureFlags);
        settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        TKikimrRunner kikimr(settings);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        static const auto query = R"sql(
            CREATE EXTERNAL DATA SOURCE `/Root/ExternalDataSource` WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="my-bucket",
                AUTH_METHOD="SERVICE_ACCOUNT",
                SERVICE_ACCOUNT_ID="mysa",
                SERVICE_ACCOUNT_SECRET_NAME="OldSecret"
            );
        )sql";
        const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(
            result.GetIssues().ToString(),
            "Old secrets are disabled for creating new objects. Please use new secrets",
            result.GetIssues().ToString());
    }

    Y_UNIT_TEST(SimpleTruncateTableFullPathTableClient) {
        TestTruncateTable("`/Root/TestTable`", false);
    }

    Y_UNIT_TEST(SimpleTruncateTableNameOnlyTableClient) {
        TestTruncateTable("TestTable", false);
    }

    Y_UNIT_TEST(SimpleTruncateTableFullPathQueryClient) {
        TestTruncateTable("`/Root/TestTable`", true);
    }

    Y_UNIT_TEST(SimpleTruncateTableNameOnlyQueryClient) {
        TestTruncateTable("TestTable", true);
    }

    Y_UNIT_TEST(TruncateTableWithSecondaryIndex) {
        TString tableName = "TestTable";
        bool useQueryClient = true;
        bool createSecondaryIndex = true;

        TestTruncateTable(tableName, useQueryClient, createSecondaryIndex);
    }

    Y_UNIT_TEST(TruncateTableEraseRowPermission) {
        NKikimrConfig::TFeatureFlags featureFlags;
        TKikimrRunner kikimr(featureFlags);

        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        {
            auto result = rootSession.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/TestTable` (
                    k Uint32,
                    v String,
                    PRIMARY KEY(k)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = rootSession.ExecuteDataQuery(R"(
                UPSERT INTO `/Root/TestTable` (k, v) VALUES (1, "a"), (2, "b");
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        kikimr.GetTestClient().GrantConnect("user@builtin");

        {
            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root/TestTable",
                NYdb::NScheme::TModifyPermissionsSettings()
                    .AddGrantPermissions(NYdb::NScheme::TPermissions(
                        "user@builtin", {"ydb.granular.describe_schema"}))
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto userSession = kikimr.GetTableClient(
            NYdb::NTable::TClientSettings().AuthToken("user@builtin"))
            .CreateSession().GetValueSync().GetSession();
        {
            auto result = userSession.ExecuteSchemeQuery(R"(
                TRUNCATE TABLE `/Root/TestTable`;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAUTHORIZED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Access denied",
                result.GetIssues().ToString());
        }

        {
            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root/TestTable",
                NYdb::NScheme::TModifyPermissionsSettings()
                    .AddGrantPermissions(NYdb::NScheme::TPermissions(
                        "user@builtin", {"ydb.granular.erase_row"}))
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = userSession.ExecuteSchemeQuery(R"(
                TRUNCATE TABLE `/Root/TestTable`;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TruncateTableDoesNotResetSerialSequence) {
        NKikimrConfig::TFeatureFlags featureFlags;
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/SerialTable` (
                    Key   Serial,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(R"(
                INSERT INTO `/Root/SerialTable` (Value) VALUES ("a"), ("b"), ("c");
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Verify rows exist with keys 1, 2, 3
        {
            auto result = session.ExecuteDataQuery(R"(
                SELECT Key, Value FROM `/Root/SerialTable` ORDER BY Key;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(!result.GetResultSets().empty(), "result sets are empty");
            CompareYson(R"([[1;["a"]];[2;["b"]];[3;["c"]]])",
                FormatResultSetYson(result.GetResultSet(0)));
        }

        // TRUNCATE TABLE deletes all rows but must NOT reset the sequence
        {
            auto result = session.ExecuteSchemeQuery(R"(
                TRUNCATE TABLE `/Root/SerialTable`;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(R"(
                INSERT INTO `/Root/SerialTable` (Value) VALUES ("d"), ("e");
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(R"(
                SELECT Key, Value FROM `/Root/SerialTable` ORDER BY Key;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(!result.GetResultSets().empty(), "result sets are empty");

            // Keys must be 4 and 5, not 1 and 2 — sequence was NOT reset by TRUNCATE
            CompareYson(R"([[4;["d"]];[5;["e"]]])",
                FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST(TruncateTableWithTtl) {
        NKikimrConfig::TFeatureFlags featureFlags;
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/TtlTable` (
                    Key   Uint32,
                    Ts    Timestamp,
                    Value String,
                    PRIMARY KEY (Key)
                ) WITH (
                    TTL = Interval("P1D") ON Ts
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(R"(
                UPSERT INTO `/Root/TtlTable` (Key, Ts, Value) VALUES
                    (1, Timestamp("2020-01-01T00:00:00.000000Z"), "a"),
                    (2, Timestamp("2020-01-02T00:00:00.000000Z"), "b"),
                    (3, Timestamp("2020-01-03T00:00:00.000000Z"), "c");
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                TRUNCATE TABLE `/Root/TtlTable`;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                SELECT COUNT(*) FROM `/Root/TtlTable`;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto resultSet = result.GetResultSet(0);
            TResultSetParser parser(resultSet);
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), 0u);
        }
    }

    Y_UNIT_TEST(TruncateNonExistentTable) {
        NKikimrConfig::TFeatureFlags featureFlags;
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/TestTable` (
                    k Uint32,
                    v String,
                    PRIMARY KEY(k)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteSchemeQuery(R"(
                TRUNCATE TABLE `/Root/WrongTable`;
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Path `/Root/WrongTable` does not exist");
        }
    }

    Y_UNIT_TEST_TWIN(AlterTableCompactSql, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableForcedCompactions(true);
        TKikimrRunner kikimr(featureFlags);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        {
            auto query = R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                ) WITH (
                    PARTITION_AT_KEYS = (250, 500, 750)
                );)sql";
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            TString upsertQuery = R"sql(
                UPSERT INTO `/Root/TestTable` (Key, Value)
                    VALUES
                        (100, "value_1"),
                        (400, "value_2"),
                        (700, "value_3"),
                        (1000, "value_4");
                )sql";
            auto result = session.ExecuteDataQuery(upsertQuery, TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto query = R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = 2, CASCADE = false);
            )sql";
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }

        NYdb::NOperation::TOperationClient opClient(kikimr.GetDriver());
        auto compactOps = opClient.List<NYdb::NTable::TCompactionOperation>().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(compactOps.GetStatus(), EStatus::SUCCESS, compactOps.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(compactOps.GetList().size(), 1);

        auto compactOp = compactOps.GetList()[0];
        UNIT_ASSERT_VALUES_EQUAL_C(compactOp.Status().GetStatus(), EStatus::SUCCESS, compactOp.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(AlterTableCompactColumnTableSql, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableForcedColumnCompactions(true);
        TKikimrRunner kikimr(featureFlags);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        {
            auto query = R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64 NOT NULL,
                    Value String,
                    PRIMARY KEY (Key)
                ) WITH (
                    STORE = COLUMN
                );)sql";
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            // A standalone (tiling++) column table supports forced compaction; an empty table already
            // has no intersecting portions, so it completes successfully.
            auto query = R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = 2, CASCADE = false);
            )sql";
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }
        {
            // Cascade compaction is not supported for column tables.
            auto query = R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = 2, CASCADE = true);
            )sql";
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, query);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Cascade compaction is not supported for column tables",
                result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(AlterTableCompactPublicApi) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableForcedCompactions(true);
        TKikimrRunner kikimr(featureFlags);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().ExtractValueSync().GetSession();

        TExplicitPartitions partitions;
        partitions.AppendSplitPoints(TValueBuilder().BeginTuple().AddElement().OptionalUint64(250).EndTuple().Build());
        partitions.AppendSplitPoints(TValueBuilder().BeginTuple().AddElement().OptionalUint64(500).EndTuple().Build());
        partitions.AppendSplitPoints(TValueBuilder().BeginTuple().AddElement().OptionalUint64(750).EndTuple().Build());

        auto builder = TTableBuilder()
            .AddNullableColumn("Key", EPrimitiveType::Uint64)
            .AddNullableColumn("Value", EPrimitiveType::String)
            .SetPrimaryKeyColumn("Key")
            .SetPartitionAtKeys(partitions);

        auto result = session.CreateTable("/Root/TestTable", builder.Build()).ExtractValueSync();
        if (!result.IsSuccess()) {
            ythrow yexception() << "Unexpected status create table: " << result.GetStatus() << ": " << result.GetIssues().ToString();
        }

        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct().AddMember("Key").Uint64(100).AddMember("Value").String("value_1").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("Key").Uint64(400).AddMember("Value").String("value_2").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("Key").Uint64(700).AddMember("Value").String("value_3").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("Key").Uint64(1000).AddMember("Value").String("value_4").EndStruct();
        rows.EndList();

        result = db.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto settings = NYdb::NTable::TAlterTableSettings().Compact(TCompact());
        auto opId = session.AlterTableLong("/Root/TestTable", settings).ExtractValueSync().Id();

        bool ready = false;
        TMaybe<NYdb::NTable::TCompactionOperation> op;
        while (!ready) {
            Sleep(TDuration::MilliSeconds(100));
            NYdb::NOperation::TOperationClient opClient(kikimr.GetDriver());
            op = opClient.Get<NYdb::NTable::TCompactionOperation>(opId).GetValueSync();
            ready = op->Ready();
        }
        if (!op->Status().IsSuccess()) {
            ythrow yexception() << "Unexpected status of compaction operation: " << op->Status().GetStatus() << ": " << op->Status().GetIssues().ToString();
        }
    }

    Y_UNIT_TEST_TWIN(AlterTableCompactAccessDenied, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableForcedCompactions(true);
        TKikimrRunner kikimr(featureFlags);

        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto rootQueryClient = kikimr.GetQueryClient();
        {
            auto result = ExecuteGeneric<UseQueryService>(rootQueryClient, rootSession, R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )sql");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = rootSession.ExecuteDataQuery(R"sql(
                UPSERT INTO `/Root/TestTable` (Key, Value) VALUES (1, "a"), (2, "b");
            )sql", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        kikimr.GetTestClient().GrantConnect("user@builtin");

        // grant only read-only (describe) access, not ALTER
        {
            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root/TestTable",
                NYdb::NScheme::TModifyPermissionsSettings()
                    .AddGrantPermissions(NYdb::NScheme::TPermissions(
                        "user@builtin", {"ydb.granular.describe_schema"}))
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto userSession = kikimr.GetTableClient(
            NYdb::NTable::TClientSettings().AuthToken("user@builtin"))
            .CreateSession().GetValueSync().GetSession();
        auto userQueryClient = kikimr.GetQueryClient(NQuery::TClientSettings().AuthToken("user@builtin"));
        {
            auto result = ExecuteGeneric<UseQueryService>(userQueryClient, userSession, R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = 2, CASCADE = true);
            )sql");
            if constexpr (UseQueryService) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAUTHORIZED, result.GetIssues().ToString());
            } else {
                // TODO: should be UNAUTHORIZED?
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            }
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Unauthorized", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(AlterTableCompactNotPositiveParallel, UseQueryService) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableForcedCompactions(true);
        TKikimrRunner kikimr(featureFlags);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        {
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"sql(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )sql");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // SQL level
        {
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = -4);
            )sql");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "extraneous input '-'", result.GetIssues().ToString());
        }
        {
            auto result = ExecuteGeneric<UseQueryService>(queryClient, session, R"sql(
                ALTER TABLE `/Root/TestTable` COMPACT WITH (PARALLEL = 0);
            )sql");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "positive", result.GetIssues().ToString());
        }

        // public API level
        {
            auto settings = NYdb::NTable::TAlterTableSettings().Compact(TCompact(false, 0));
            auto result = session.AlterTableLong("/Root/TestTable", settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status().GetStatus(), EStatus::BAD_REQUEST, result.Status().GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.Status().GetIssues().ToString(), "MAX_SHARDS_IN_FLIGHT",
                result.Status().GetIssues().ToString());
        }
    }
}

Y_UNIT_TEST_SUITE(KqpOlapScheme) {

    Y_UNIT_TEST(CreateTableWithLocalIndexAndDuplicateColumns) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto description = TTableBuilder()
            .SetStoreType(EStoreType::Column)
            .AddNonNullableColumn("Key", EPrimitiveType::Uint64)
            .AddNullableColumn("Value", EPrimitiveType::Utf8)
            .AddNullableColumn("Value", EPrimitiveType::Utf8)
            .SetPrimaryKeyColumn("Key")
            .AddSecondaryIndex("bloom", EIndexType::LocalBloomFilter, "Value")
            .Build();
        const auto result = session.CreateTable("/Root/Table", std::move(description)).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Duplicate column 'Value'");
    }

    Y_UNIT_TEST(CreateTableWithInvalidLocalIndexColumnType) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto description = TTableBuilder()
            .SetStoreType(EStoreType::Column)
            .AddNonNullableColumn("Key", EPrimitiveType::Uint64)
            .AddNullableColumn("Value", EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("Key")
            .AddSecondaryIndex("ngram", EIndexType::LocalBloomNgramFilter, "Value")
            .Build();
        const auto result = session.CreateTable("/Root/Table", std::move(description)).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Invalid index 'ngram'");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "inappropriate column type");
    }

    Y_UNIT_TEST(DropTable) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable
            .SetName("/Root/ColumnTableTest")
            .SetPrimaryKey({ "id", "id_second" })
            .SetSharding({ "id" })
            .SetMinPartitionsCount(16)
            .SetSchema(schema);
        testHelper.CreateTable(testTable);
        auto sender = testHelper.GetRuntime().AllocateEdgeActor();
        auto tabletIds = GetColumnTableShards(&testHelper.GetKikimr().GetTestServer(), sender, "/Root/ColumnTableTest");
        for (auto tablet: tabletIds) {
            UNIT_ASSERT_C(testHelper.GetKikimr().GetTestClient().TabletExistsInHive(&testHelper.GetRuntime(), tablet), ToString(tablet) + " not alive");
        }
        testHelper.DropTable("/Root/ColumnTableTest");
        for (auto tablet: tabletIds) {
            testHelper.WaitTabletDeletionInHive(tablet, TDuration::Seconds(5));
            UNIT_ASSERT_C(!testHelper.GetKikimr().GetTestClient().TabletExistsInHive(&testHelper.GetRuntime(), tablet), ToString(tablet) + " is alive");
        }
    }

    Y_UNIT_TEST(AddColumnLongPk) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTable testTable;

        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "id_second"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            schema.push_back(TTestHelper::TColumnSchema().SetName("new_column").SetType(NScheme::NTypeIds::Uint64));
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CreateTableWithTtl) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"created_at", "id_second"}).SetSharding({"created_at"}).SetSchema(schema).SetTTL("created_at", "Interval(\"PT1H\")");
        testHelper.CreateTable(testTable);

        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            UNIT_ASSERT(description.GetTtlSettings());
            UNIT_ASSERT_VALUES_EQUAL(description.GetTtlSettings()->GetDateTypeColumn().GetExpireAfter(), TDuration::Hours(1));
        }
    }

    Y_UNIT_TEST(CreateTableWithoutTtl) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "id_second"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            UNIT_ASSERT(!description.GetTtlSettings());
        }
    }

    Y_UNIT_TEST(InvalidColumnInTieringRule) {
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);
        Tests::NCommon::TLoggerInit(testHelper.GetKikimr()).Initialize();

        const TString tableName = "/Root/ColumnTableTest";

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName(tableName).SetPrimaryKey({"created_at", "id_second"}).SetSharding({"created_at"}).SetSchema(schema).SetTTL("created_at", "Interval(\"PT1H\")");
        testHelper.CreateTable(testTable);
        testHelper.CreateTier("tier1");

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add(1).Add(7).Add((TInstant::Now() - TDuration::Days(30)).MilliSeconds());
            tableInserter.AddRow().Add(1).Add(2).Add(7).Add((TInstant::Now() - TDuration::Days(30)).MilliSeconds());
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        testHelper.SetTiering(tableName, "/Root/tier1", "created_at");

        while (csController->GetTieringUpdates().Val() == 0) {
            Cout << "Wait tiering..." << Endl;
            Sleep(TDuration::Seconds(2));
        }

        testHelper.RebootTablets(tableName);
    }

    Y_UNIT_TEST(AddColumnWithTtl, ELocalIndexAsSchemeObject) {
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TTestHelper testHelper(settings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "id_second"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);
        testHelper.CreateTier("tier1");

        {
            auto alterQuery = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << testTable.GetName() << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_value1, TYPE=MAX, FEATURES=`{\"column_name\": \"created_at\"}`))";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());

        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`SET (TTL = Interval(\"PT1H\") ON created_at);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(description.GetTtlSettings()->GetDateTypeColumn().GetExpireAfter(), TDuration::Hours(1));
        }
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 5);
            UNIT_ASSERT_VALUES_EQUAL(description.GetTtlSettings()->GetDateTypeColumn().GetExpireAfter(), TDuration::Hours(1));
        }
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`SET (TTL = Interval(\"PT10S\") TO EXTERNAL DATA SOURCE `/Root/tier1`, Interval(\"PT1H\") DELETE ON created_at);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            UNIT_ASSERT(describeResult.GetTableDescription().GetTtlSettings());
            auto ttl = describeResult.GetTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(ttl->GetTiers().size(), 2);
            auto evictTier = ttl->GetTiers()[0];
            UNIT_ASSERT(std::holds_alternative<TTtlEvictToExternalStorageAction>(evictTier.GetAction()));
            UNIT_ASSERT_VALUES_EQUAL(std::get<TTtlEvictToExternalStorageAction>(evictTier.GetAction()).GetStorage(), "/Root/tier1");
            UNIT_ASSERT_VALUES_EQUAL(std::get<TDateTypeColumnModeSettings>(evictTier.GetExpression()).GetExpireAfter(), TDuration::Seconds(10));
            auto deleteTier = ttl->GetTiers()[1];
            UNIT_ASSERT(std::holds_alternative<TTtlDeleteAction>(deleteTier.GetAction()));
            UNIT_ASSERT_VALUES_EQUAL(std::get<TDateTypeColumnModeSettings>(deleteTier.GetExpression()).GetExpireAfter(), TDuration::Hours(1));
        }
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() <<  R"(` RESET (TTL);)";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            UNIT_ASSERT(!description.GetTtlSettings());
        }
    }

    Y_UNIT_TEST(TtlRunInterval) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().ExtractValueSync().GetSession();

        const auto ttl = TTtlSettings("Ts", TDuration::Zero())
            .SetRunInterval(TDuration::Minutes(30));

        // create with ttl
        {
            auto result = session.CreateTable("/Root/table", TTableBuilder()
                .AddNullableColumn("Key", EPrimitiveType::Uint64)
                .AddNullableColumn("Ts", EPrimitiveType::Timestamp)
                .SetPrimaryKeyColumn("Key")
                .SetTtlSettings(ttl)
                .Build()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.DescribeTable("/Root/table").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetTtlSettings()->GetRunInterval(), ttl.GetRunInterval());
        }

        {
            auto result = session.AlterTable("/Root/table", TAlterTableSettings()
                .BeginAlterTtlSettings()
                    .Drop()
                .EndAlterTtlSettings()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // alter table set ttl
        {
            auto result = session.AlterTable("/Root/table", TAlterTableSettings()
                .BeginAlterTtlSettings()
                    .Set(ttl)
                .EndAlterTtlSettings()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.DescribeTable("/Root/table").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetTableDescription().GetTtlSettings()->GetRunInterval(), ttl.GetRunInterval());
        }
    }

    class TestAddColumn {
    private:
        TString ReaderPolicyName;

    public:
        TestAddColumn(const TString& reader)
            : ReaderPolicyName(reader) {
        }

        void Run() {
            TKikimrSettings runnerSettings;
            runnerSettings.WithSampleTables = false;
            runnerSettings.SetColumnShardAlterObjectEnabled(true);
            TTestHelper testHelper(runnerSettings);

            TVector<TTestHelper::TColumnSchema> schema = {
                TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
                TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
                TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
            };

            Tests::NCommon::TLoggerInit(testHelper.GetKikimr()).Initialize();
            TTestHelper::TColumnTable testTable;

            testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSharding({ "id" }).SetSchema(schema);
            testHelper.CreateTable(testTable);
            {
                auto alterQuery = TStringBuilder()
                                  << "ALTER OBJECT `" << testTable.GetName()
                                  << "` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`" << ReaderPolicyName << "`)";
                auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            {
                TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
                tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
                tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
                testHelper.BulkUpsert(testTable, tableInserter);
            }

            testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");

            {
                schema.push_back(TTestHelper::TColumnSchema().SetName("new_column").SetType(NScheme::NTypeIds::Uint64));
                auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
                auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            {
                auto settings = TDescribeTableSettings().WithTableStatistics(true);
                auto describeResult = testHelper.GetSession().DescribeTable("/Root/ColumnTableTest", settings).GetValueSync();
                UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

                const auto& description = describeResult.GetTableDescription();
                auto columns = description.GetTableColumns();
                UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
            }

            testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;#;[\"test_res_1\"]]]");
            testHelper.ReadData("SELECT new_column FROM `/Root/ColumnTableTest` WHERE id=1", "[[#]]");
            testHelper.ReadData("SELECT resource_id FROM `/Root/ColumnTableTest` WHERE id=1", "[[[\"test_res_1\"]]]");
            Tests::NCommon::TLoggerInit(testHelper.GetKikimr()).Initialize();
            {
                TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
                tableInserter.AddRow().Add(3).Add("test_res_3").Add(123).Add<uint64_t>(200);
                testHelper.BulkUpsert(testTable, tableInserter);
            }

            testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=3", "[[3;[123];[200u];[\"test_res_3\"]]]");
            testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE new_column=200", "[[3;[123];[200u];[\"test_res_3\"]]]");
            testHelper.ReadData("SELECT new_column FROM `/Root/ColumnTableTest` WHERE id=3", "[[[200u]]]");
            testHelper.ReadData("SELECT resource_id FROM `/Root/ColumnTableTest` WHERE id=3", "[[[\"test_res_3\"]]]");
            testHelper.ReadData("SELECT new_column FROM `/Root/ColumnTableTest`", "[[#];[#];[[200u]]]");
        }
    };

    Y_UNIT_TEST(AddColumn) {
        TestAddColumn("PLAIN").Run();
    }

    Y_UNIT_TEST(AddColumnSimpleReader) {
        TestAddColumn("SIMPLE").Run();
    }

    Y_UNIT_TEST(AddColumnOldSchemeBulkUpsert) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;

        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            TVector<TTestHelper::TColumnSchema> newSchema = schema;
            newSchema.push_back(TTestHelper::TColumnSchema().SetName("new_column").SetType(NScheme::NTypeIds::Uint64));
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(newSchema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull().AddNull();
            testHelper.BulkUpsert(testTable, tableInserter);
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;#;[\"test_res_1\"]]]");
    }

/*
    Y_UNIT_TEST(AddColumnOnSchemeChange) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;

        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            testHelper.InsertData(testTable, tableInserter, [&testTable, &testHelper]() {
                auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
                auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            });
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;#;[\"test_res_1\"]]]");
    }
*/
    Y_UNIT_TEST(AddColumnWithStore) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTableStore testTableStore;

        testTableStore.SetName("/Root/TableStoreTest").SetPrimaryKey({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTableStore);
        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/TableStoreTest/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        testHelper.ReadData("SELECT * FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");

        {
            schema.push_back(TTestHelper::TColumnSchema().SetName("new_column").SetType(NScheme::NTypeIds::Uint64));
            auto alterQuery = TStringBuilder() << "ALTER TABLESTORE `" << testTableStore.GetName() << "` ADD COLUMN new_column Uint64;";

            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/TableStoreTest/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 4);
        }

        testHelper.ReadData("SELECT * FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[1;#;#;[\"test_res_1\"]]]");
        testHelper.ReadData("SELECT new_column FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[#]]");
        testHelper.ReadData("SELECT resource_id FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[[\"test_res_1\"]]]");

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(3).Add("test_res_3").Add(123).Add<uint64_t>(200);
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        testHelper.ReadData("SELECT * FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=3", "[[3;[123];[200u];[\"test_res_3\"]]]");
        testHelper.ReadData("SELECT new_column FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=3", "[[[200u]]]");
        testHelper.ReadData("SELECT resource_id FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=3", "[[[\"test_res_3\"]]]");
        testHelper.ReadData("SELECT new_column FROM `/Root/TableStoreTest/ColumnTableTest`", "[[#];[#];[[200u]]]");

        testHelper.RebootTablets(testTable.GetName());
        testHelper.ReadData("SELECT new_column FROM `/Root/TableStoreTest/ColumnTableTest`", "[[#];[#];[[200u]]]");
    }

    Y_UNIT_TEST(AddPgColumnWithStore) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTableStore testTableStore;

        testTableStore.SetName("/Root/TableStoreTest").SetPrimaryKey({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTableStore);
        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/TableStoreTest/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(-123);
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        testHelper.ReadData("SELECT * FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLESTORE `" << testTableStore.GetName() << "` ADD COLUMN new_column pgfloat4;";

            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SCHEME_ERROR, alterResult.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(alterResult.GetIssues().ToString(),
                "Type 'pgfloat4' specified for column 'new_column' is not supported for column tables");
        }

        {
            auto settings = TDescribeTableSettings().WithTableStatistics(true);
            auto describeResult = testHelper.GetSession().DescribeTable("/Root/TableStoreTest/ColumnTableTest", settings).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult.GetIssues().ToString());

            const auto& description = describeResult.GetTableDescription();
            auto columns = description.GetTableColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 3);
        }

        testHelper.ReadData("SELECT * FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");
        testHelper.ReadData("SELECT level FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=2", "[[[-123]]]");

        testHelper.RebootTablets(testTable.GetName());
        testHelper.ReadData("SELECT level FROM `/Root/TableStoreTest/ColumnTableTest` WHERE id=2", "[[[-123]]]");
    }

    Y_UNIT_TEST(AddColumnErrors) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`ADD COLUMN new_column Uint64 NOT NULL;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::BAD_REQUEST, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(NullColumnError) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32).SetNullable(false)
        };
        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<TTestHelper::TColumnSchema> schemaWithNull = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schemaWithNull));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
            testHelper.BulkUpsert(testTable, tableInserter, Ydb::StatusIds::BAD_REQUEST);
        }
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schemaWithNull));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
            testHelper.BulkUpsert(testTable, tableInserter, Ydb::StatusIds::BAD_REQUEST);
        }

        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[]");
    }

    Y_UNIT_TEST(DropColumn) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
            testHelper.BulkUpsert(testTable, tableInserter);
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN resource_id;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#]]");
        testHelper.ReadData("SELECT resource_id FROM `/Root/ColumnTableTest` ", "[[];[]]", EStatus::GENERIC_ERROR);
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN level;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` ", "[[1];[2]]");
    }
/*
    Y_UNIT_TEST(DropColumnOnSchemeChange) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            testHelper.InsertData(testTable, tableInserter, [&testTable, &testHelper]() {
                auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN resource_id;";
                auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            });
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#]]");
    }
*/

    Y_UNIT_TEST(DropColumnOldSchemeBulkUpsert) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;

        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN resource_id;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            testHelper.BulkUpsert(testTable, tableInserter, Ydb::StatusIds::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(DropColumnAfterAdd) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1").AddNull();
            tableInserter.AddRow().Add(2).Add("test_res_2").Add(123);
            testHelper.BulkUpsert(testTable, tableInserter);
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");
        {
            schema.push_back(TTestHelper::TColumnSchema().SetName("new_column").SetType(NScheme::NTypeIds::Uint64));
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN new_column Uint64;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;#;[\"test_res_1\"]]]");
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN new_column;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", "[[1;#;[\"test_res_1\"]]]");
    }

    void TestDropThenAddColumn(bool enableCompaction) {
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
        csController->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("value").SetType(NScheme::NTypeIds::Utf8),
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSharding({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add("test_res_1");
            tableInserter.AddRow().Add(2).Add("test_res_2");
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        if (enableCompaction) {
            csController->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
            csController->WaitCompactions(TDuration::Seconds(5));
            csController->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN value;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN value Uint64;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        schema.back().SetType(NScheme::NTypeIds::Uint64);

        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(3).Add(42);
            tableInserter.AddRow().Add(4).Add(43);
            testHelper.BulkUpsert(testTable, tableInserter);
        }

        if (enableCompaction) {
            csController->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
            csController->WaitCompactions(TDuration::Seconds(5));
        }

        testHelper.ReadData("SELECT value FROM `/Root/ColumnTableTest` ORDER BY value", "[[#];[#];[[42u]];[[43u]]]");
    }

    Y_UNIT_TEST(DropThenAddColumn) {
        TestDropThenAddColumn(false);
    }

    Y_UNIT_TEST(DropThenAddColumnCompaction) {
        TestDropThenAddColumn(true);
    }

    Y_UNIT_TEST(DropTtlColumn, ELocalIndexAsSchemeObject) {
        auto runnerSettings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        runnerSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("id_second").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32),
            TTestHelper::TColumnSchema().SetName("created_at").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);
        {
            auto alterQuery = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << testTable.GetName() << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_pk_int, TYPE=MAX, FEATURES=`{\"column_name\": \"created_at\"}`))";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`SET (TTL = Interval(\"PT1H\") ON created_at);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN created_at;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SCHEME_ERROR, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DropColumnErrors) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTable testTable;

        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN unknown_column;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::GENERIC_ERROR, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`DROP COLUMN id;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::GENERIC_ERROR, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(DropColumnTableStoreErrors) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32)
        };
        TTestHelper::TColumnTableStore testTableStore;

        testTableStore.SetName("/Root/TableStoreTest").SetPrimaryKey({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTableStore);
        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/TableStoreTest/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLESTORE `" << testTableStore.GetName() << "`DROP COLUMN id;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SCHEME_ERROR, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TenThousandColumns) {
        using namespace NArrow;

        // Under sanitizers (tsan/asan/msan) the BulkUpsert of a wide (9901-column)
        // x 10000-row batch cannot complete within the 5-minute RPC timeout due to
        // the 5-15x instrumentation overhead (see GitHub issue #48623). Keep the
        // full column count (the test validates wide-schema behavior) but reduce
        // the row count so the BulkUpsert fits within the timeout. See
        // NSan::PlainOrUnderSanitizer.
        const ui64 numColumns = 9900;
        const ui64 numRows = NSan::PlainOrUnderSanitizer<ui64>(10000, 100);
        const ui64 alterColumnsFrom = 9900;
        const ui64 alterColumnsTo = 9999;

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Uint64).SetNullable(false)
        };

        for (ui64 i = 0; i < numColumns; ++i) {
            schema.emplace_back(TTestHelper::TColumnSchema().SetName("column" + ToString(i)).SetType(NScheme::NTypeIds::Int32).SetNullable(true));
        }

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<NConstruction::IArrayBuilder::TPtr> dataBuilders;
        dataBuilders.push_back(NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
        for (ui64 i = 1; i < schema.size(); ++i) {
            dataBuilders.push_back(std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>(schema[i].GetName()));
        }
        auto batch = NConstruction::TRecordBatchConstructor(dataBuilders).BuildBatch(numRows);
        testHelper.BulkUpsert(testTable, batch);

        testHelper.ReadData("SELECT COUNT(*) FROM `/Root/ColumnTableTest`", TStringBuilder() << "[[" << numRows << "u]]");

        for (ui64 i = alterColumnsFrom; i < alterColumnsTo; ++i) {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN column" << i << " Uint64;";
            Cerr << alterQuery << Endl;
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        testHelper.ReadData("SELECT COUNT(*) FROM `/Root/ColumnTableTest`", TStringBuilder() << "[[" << numRows << "u]]");
    }

    Y_UNIT_TEST(NullKeySchema) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(true),
            TTestHelper::TColumnSchema().SetName("resource_id").SetType(NScheme::NTypeIds::Utf8).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("level").SetType(NScheme::NTypeIds::Int32).SetNullable(false)
        };
        TTestHelper::TColumnTableStore testTableStore;
        testTableStore.SetName("/Root/TableStoreTest").SetPrimaryKey({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTableStore, EStatus::SCHEME_ERROR);

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable, EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(DropColumnAfterInsert) {
        using namespace NArrow;

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Uint64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("int_column").SetType(NScheme::NTypeIds::Int32).SetNullable(true)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<NConstruction::IArrayBuilder::TPtr> dataBuilders;
        dataBuilders.push_back(
            NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
        dataBuilders.push_back(
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>("int_column"));
        auto batch = NConstruction::TRecordBatchConstructor(dataBuilders).BuildBatch(100);
        testHelper.BulkUpsert(testTable, batch);

        auto alterQueryAdd = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN int_column;";
        auto alterAddResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryAdd).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(alterAddResult.GetStatus(), EStatus::SUCCESS, alterAddResult.GetIssues().ToString());

    }

    void TestInsertAddInsertDrop() {
        using namespace NArrow;

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Uint64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("int_column").SetType(NScheme::NTypeIds::Int32).SetNullable(true)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<NConstruction::IArrayBuilder::TPtr> dataBuilders;
        dataBuilders.push_back(
            NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
        dataBuilders.push_back(
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>("int_column"));
        auto batch = NConstruction::TRecordBatchConstructor(dataBuilders).BuildBatch(100);

        for (ui32 i = 0; i < 5; i++) {
            testHelper.BulkUpsert(testTable, batch);
            auto alterQueryAdd = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN column" << i << " Uint64;";
            auto alterAddResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryAdd).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterAddResult.GetStatus(), EStatus::SUCCESS, alterAddResult.GetIssues().ToString());

            TVector<NConstruction::IArrayBuilder::TPtr> newDataBuilders;
            newDataBuilders.push_back(
                NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
            newDataBuilders.push_back(
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>("int_column"));
            newDataBuilders.push_back(
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("column" + ToString(i)));
            auto newBatch = NConstruction::TRecordBatchConstructor(newDataBuilders).BuildBatch(100);

            testHelper.BulkUpsert(testTable, newBatch);
            auto alterQueryDrop = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN column" << i << ";";
            auto alterDropResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryDrop).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterDropResult.GetStatus(), EStatus::SUCCESS, alterDropResult.GetIssues().ToString());

        }
    }

    Y_UNIT_TEST(InsertAddInsertDrop) {
        TestInsertAddInsertDrop();
    }

    Y_UNIT_TEST(DropTableAfterInsert) {
        using namespace NArrow;

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Uint64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("int_column").SetType(NScheme::NTypeIds::Int32).SetNullable(true)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<NConstruction::IArrayBuilder::TPtr> dataBuilders;
        dataBuilders.push_back(
            NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
        dataBuilders.push_back(
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>("int_column"));
        auto batch = NConstruction::TRecordBatchConstructor(dataBuilders).BuildBatch(100);

        testHelper.BulkUpsert(testTable, batch);

        auto alterQueryDrop = TStringBuilder() << "DROP TABLE `" << testTable.GetName() << "`;";
        auto alterDropResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryDrop).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(alterDropResult.GetStatus(), EStatus::SUCCESS, alterDropResult.GetIssues().ToString());
    }

    Y_UNIT_TEST(InsertDropAddColumn) {
        using namespace NArrow;

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();

        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Uint64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("int_column").SetType(NScheme::NTypeIds::Int32).SetNullable(true)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);

        TVector<NConstruction::IArrayBuilder::TPtr> dataBuilders;
        dataBuilders.push_back(
            NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>::BuildNotNullable("id", false));
        dataBuilders.push_back(
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::Int32Type>>>("int_column"));
        auto batch = NConstruction::TRecordBatchConstructor(dataBuilders).BuildBatch(100);

        testHelper.BulkUpsert(testTable, batch);

        auto alterQueryDrop = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN int_column;";
        auto alterDropResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryDrop).GetValueSync();

        auto alterQueryAdd = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` ADD COLUMN int_column Int32;";
        auto alterAddResult = testHelper.GetSession().ExecuteSchemeQuery(alterQueryAdd).GetValueSync();
    }

    Y_UNIT_TEST(DropColumnAndResetTtl, ELocalIndexAsSchemeObject) {
        auto runnerSettings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        runnerSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("timestamp").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto alterQuery = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << testTable.GetName() << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_pk_int, TYPE=MAX, FEATURES=`{\"column_name\": \"timestamp\"}`))";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`SET (TTL = Interval(\"PT1H\") ON timestamp);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN timestamp, RESET (TTL);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(InitTtlSettingsOnShardStart, ELocalIndexAsSchemeObject) {
        auto runnerSettings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        const bool localIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        runnerSettings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("timestamp").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            auto alterQuery = TStringBuilder() << R"(
            --!syntax_v1
            ALTER OBJECT `)" << testTable.GetName() << R"(` (TYPE TABLE) SET (ACTION=UPSERT_INDEX,
                NAME=max_pk_int, TYPE=MAX, FEATURES=`{\"column_name\": \"timestamp\"}`))";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "`SET (TTL = Interval(\"PT1H\") ON timestamp);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` RESET (TTL);";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto alterQuery = TStringBuilder() << "ALTER TABLE `" << testTable.GetName() << "` DROP COLUMN timestamp;";
            auto alterResult = testHelper.GetSession().ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        testHelper.RebootTablets("/Root/ColumnTableTest");
    }

    Y_UNIT_TEST(CreateTableWithCacheModeError) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        TTestHelper testHelper(settings);

        TString tableName = "/Root/ColumnTableTest";
        auto session = testHelper.GetSession();
        auto createQuery = TStringBuilder() << R"(CREATE TABLE `)" << tableName << R"(` (
            Key Uint64 NOT NULL,
            Value1 String,
            Value2 Uint32,
            PRIMARY KEY (Key),
            FAMILY family1 (
                CACHE_MODE = "in_memory"
            ))
            WITH (STORE = COLUMN);)";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(
            result.GetIssues().ToString(),
            "Column FAMILY is not supported for column tables",
            result.GetIssues().ToString());
    }
}

Y_UNIT_TEST_SUITE(KqpOlapTypes) {

    Y_UNIT_TEST(Timestamp) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("timestamp").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("ui64_type").SetType(NScheme::NTypeIds::Uint64).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        auto ts = TInstant::Now();
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add(ts.MicroSeconds()).Add(ts.MicroSeconds());
            testHelper.BulkUpsert(testTable, tableInserter);
        }
        testHelper.ReadData("SELECT * FROM `/Root/ColumnTableTest` WHERE id=1", TStringBuilder() << "[[1;" << ts.MicroSeconds() << "u;" << ts.MicroSeconds() << "u]]");
    }

    Y_UNIT_TEST(Decimal) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("dec").SetType(NScheme::TDecimalType::Default()).SetNullable(false),
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "dec"}).SetSharding({"id", "dec"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TValueBuilder builder;
            builder.BeginList();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(1)
                .AddMember("dec").Decimal(TDecimalValue("10.1", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(2)
                .AddMember("dec").Decimal(TDecimalValue("inf", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(3)
                .AddMember("dec").Decimal(TDecimalValue("-inf", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(4)
                .AddMember("dec").Decimal(TDecimalValue("nan", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(5)
                .AddMember("dec").Decimal(TDecimalValue("-nan", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(6)
                .AddMember("dec").Decimal(TDecimalValue("1.1", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(7)
                .AddMember("dec").Decimal(TDecimalValue("12.1", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(8)
                .AddMember("dec").Decimal(TDecimalValue("inf", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(9)
                .AddMember("dec").Decimal(TDecimalValue("-inf", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(10)
                .AddMember("dec").Decimal(TDecimalValue("2.1", 22, 9))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(11)
                .AddMember("dec").Decimal(TDecimalValue("15.1", 22, 9))
            .EndStruct();
            builder.EndList();
            const auto result = testHelper.GetKikimr().GetTableClient().BulkUpsert(testTable.GetName(), builder.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess() , result.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=1", "[[\"10.1\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=2", "[[\"inf\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=3", "[[\"-inf\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=4", "[[\"nan\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=5", "[[\"nan\"]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"10.1\" As Decimal(22,9))", "[[1]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"inf\" As Decimal(22,9)) ORDER BY id", "[[2];[8]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"-inf\" As Decimal(22,9)) ORDER BY id", "[[3];[9]]");
        // Nan cannot by find.
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"nan\" As Decimal(22,9))", "[]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"-nan\" As Decimal(22,9))", "[]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id > 5 ORDER BY dec", "[[\"-inf\"];[\"1.1\"];[\"2.1\"];[\"12.1\"];[\"15.1\"];[\"inf\"]]");
    }

    Y_UNIT_TEST(Decimal35) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("dec").SetType(NScheme::TDecimalType(35, 10)).SetNullable(false),
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "dec"}).SetSharding({"id", "dec"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TValueBuilder builder;
            builder.BeginList();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(1)
                .AddMember("dec").Decimal(TDecimalValue("1055555555555555.1", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(2)
                .AddMember("dec").Decimal(TDecimalValue("inf", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(3)
                .AddMember("dec").Decimal(TDecimalValue("-inf", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(4)
                .AddMember("dec").Decimal(TDecimalValue("nan", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(5)
                .AddMember("dec").Decimal(TDecimalValue("-nan", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(6)
                .AddMember("dec").Decimal(TDecimalValue("155555555555555.1", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(7)
                .AddMember("dec").Decimal(TDecimalValue("1255555555555555.1", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(8)
                .AddMember("dec").Decimal(TDecimalValue("inf", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(9)
                .AddMember("dec").Decimal(TDecimalValue("-inf", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(10)
                .AddMember("dec").Decimal(TDecimalValue("255555555555555.1", 35, 10))
            .EndStruct();
            builder.AddListItem().BeginStruct()
                .AddMember("id").Int64(11)
                .AddMember("dec").Decimal(TDecimalValue("1555555555555555.1", 35, 10))
            .EndStruct();
            builder.EndList();
            const auto result = testHelper.GetKikimr().GetTableClient().BulkUpsert(testTable.GetName(), builder.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess() , result.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=1", "[[\"1055555555555555.1\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=2", "[[\"inf\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=3", "[[\"-inf\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=4", "[[\"nan\"]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=5", "[[\"nan\"]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"1055555555555555.1\" As Decimal(35, 10))", "[[1]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"inf\" As Decimal(35, 10)) ORDER BY id", "[[2];[8]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"-inf\" As Decimal(35, 10)) ORDER BY id", "[[3];[9]]");
        // Nan cannot by find.
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"nan\" As Decimal(35, 10))", "[]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"-nan\" As Decimal(35, 10))", "[]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id > 5 ORDER BY dec", "[[\"-inf\"];[\"155555555555555.1\"];[\"255555555555555.1\"];[\"1255555555555555.1\"];[\"1555555555555555.1\"];[\"inf\"]]");
    }

    Y_UNIT_TEST(DecimalCsv) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("dec").SetType(NScheme::TDecimalType::Default()).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("dec35").SetType(NScheme::TDecimalType(35, 10)).SetNullable(false),
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id", "dec", "dec35"}).SetSharding({"id", "dec", "dec35"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        {
            TStringBuilder builder;
            builder << "1, 10.1, 1055555555555555.1" << Endl;
            builder << "6, 1.1, 155555555555555.1" << Endl;
            builder << "7, 12.1, 1255555555555555.1" << Endl;
            builder << "10, 2, 255555555555555" << Endl;
            builder << "11, 15.1, 1555555555555555.1" << Endl;
            const auto result = testHelper.GetKikimr().GetTableClient().BulkUpsert(testTable.GetName(), EDataFormat::CSV, builder).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess() , result.GetIssues().ToString());
        }
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id=1", "[[\"10.1\"]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec=CAST(\"10.1\" As Decimal(22,9))", "[[1]]");
        testHelper.ReadData("SELECT dec FROM `/Root/ColumnTableTest` WHERE id > 5 ORDER BY dec", "[[\"1.1\"];[\"2\"];[\"12.1\"];[\"15.1\"]]");
        testHelper.ReadData("SELECT dec35 FROM `/Root/ColumnTableTest` WHERE id=1", "[[\"1055555555555555.1\"]]");
        testHelper.ReadData("SELECT id FROM `/Root/ColumnTableTest` WHERE dec35=CAST(\"1055555555555555.1\" As Decimal(35, 10))", "[[1]]");
        testHelper.ReadData("SELECT dec35 FROM `/Root/ColumnTableTest` WHERE id > 5 ORDER BY dec35", "[[\"155555555555555.1\"];[\"255555555555555\"];[\"1255555555555555.1\"];[\"1555555555555555.1\"]]");
    }

    Y_UNIT_TEST(NegativeTimestampErr) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("timestamp").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("timestamp_max").SetType(NScheme::NTypeIds::Timestamp).SetNullable(false)
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        testHelper.CreateTable(testTable);

        auto ts = TInstant::Max();
        auto now = TInstant::Now();
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).Add(ts.MicroSeconds()).Add(now.MicroSeconds());
            testHelper.BulkUpsert(testTable, tableInserter, Ydb::StatusIds::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(AttributeNegative) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.AlterTable("/Root", TAlterTableSettings()
                .BeginAlterAttributes()
                    .Add("key", "value")
                .EndAlterAttributes()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto result = session.AlterTable("/Root", TAlterTableSettings()
                .BeginAlterAttributes()
                    .Alter("key", "value")
                .EndAlterAttributes()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }

        {
            auto result = session.AlterTable("/Root", TAlterTableSettings()
                .BeginAlterAttributes()
                    .Drop("key")
                .EndAlterAttributes()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(JsonImport) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;

        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("json").SetType(NScheme::NTypeIds::Json).SetNullable(true),
            TTestHelper::TColumnSchema().SetName("json_doc").SetType(NScheme::NTypeIds::JsonDocument).SetNullable(true),
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({ "id" }).SetSharding({ "id" }).SetSchema(schema);
        testHelper.CreateTable(testTable);
        std::string jsonString = R"({"col1": "val1", "obj": {"obj_col2_int": 16}})";
        auto maybeJsonDoc = NBinaryJson::SerializeToBinaryJson(jsonString);
        Y_ABORT_UNLESS(std::holds_alternative<NBinaryJson::TBinaryJson>(maybeJsonDoc));
        const auto& value = std::get<NBinaryJson::TBinaryJson>(maybeJsonDoc);
        const std::string jsonBin(value.Data(), value.Size());
        {
            TTestHelper::TUpdatesBuilder tableInserter(testTable.GetArrowSchema(schema));
            tableInserter.AddRow().Add(1).AddNull().Add(jsonString);
            tableInserter.AddRow().Add(2).Add(jsonString).Add(jsonBin);
            testHelper.BulkUpsert(testTable, tableInserter);
        }
    }

    void CheckPgColumnRejected(const TString& typeName) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("val").SetTypeInfo({NPg::TypeDescFromPgTypeName(typeName)})
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        auto result = testHelper.GetSession().ExecuteSchemeQuery(testTable.BuildQuery()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Type '" << typeName << "' specified for column 'val' is not supported for column tables");
    }

    Y_UNIT_TEST(PgInt2Column) {
        CheckPgColumnRejected("pgint2");
    }

    Y_UNIT_TEST(PgInt4Column) {
        CheckPgColumnRejected("pgint4");
    }

    Y_UNIT_TEST(PgInt8Column) {
        CheckPgColumnRejected("pgint8");
    }

    Y_UNIT_TEST(PgFloat4Column) {
        CheckPgColumnRejected("pgfloat4");
    }

    Y_UNIT_TEST(PgFloat8Column) {
        CheckPgColumnRejected("pgfloat8");
    }

    Y_UNIT_TEST(PgMultipleTypesColumn) {
        TKikimrSettings runnerSettings;
        runnerSettings.WithSampleTables = false;
        TTestHelper testHelper(runnerSettings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("id").SetType(NScheme::NTypeIds::Int32).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("i2").SetTypeInfo({NPg::TypeDescFromPgTypeName("pgint2")}),
            TTestHelper::TColumnSchema().SetName("i4").SetTypeInfo({NPg::TypeDescFromPgTypeName("pgint4")}),
            TTestHelper::TColumnSchema().SetName("i8").SetTypeInfo({NPg::TypeDescFromPgTypeName("pgint8")}),
            TTestHelper::TColumnSchema().SetName("f4").SetTypeInfo({NPg::TypeDescFromPgTypeName("pgfloat4")}),
            TTestHelper::TColumnSchema().SetName("f8").SetTypeInfo({NPg::TypeDescFromPgTypeName("pgfloat8")})
        };

        TTestHelper::TColumnTable testTable;
        testTable.SetName("/Root/ColumnTableTest").SetPrimaryKey({"id"}).SetSharding({"id"}).SetSchema(schema);
        auto result = testHelper.GetSession().ExecuteSchemeQuery(testTable.BuildQuery()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "is not supported for column tables");
    }

    Y_UNIT_TEST(BackupReturnsOperationId) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Create backup collection (uses existing /Root/KeyValue table from TKikimrRunner)
        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_backup`
                    (TABLE `/Root/KeyValue`)
                WITH(
                    STORAGE = 'cluster'
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Execute BACKUP via query service (returns result sets)
        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.ExecuteQuery(R"(
            BACKUP `my_backup`
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        // Verify result set with operation_id
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto rs = result.GetResultSet(0);
        TResultSetParser parser(rs);
        UNIT_ASSERT(parser.TryNextRow());
        auto operationId = parser.ColumnParser("operation_id").GetUtf8();
        UNIT_ASSERT_C(!operationId.empty(), "operation_id should not be empty");
        // Verify operation_id is a valid number (SchemeShard txId)
        UNIT_ASSERT_NO_EXCEPTION(FromString<ui64>(operationId));
    }

    Y_UNIT_TEST(BackupOperationIdCanBeUsedForGet) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_backup_e2e`
                    (TABLE `/Root/KeyValue`)
                WITH(
                    STORAGE = 'cluster',
                    INCREMENTAL_BACKUP_ENABLED = 'true'
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto queryClient = kikimr.GetQueryClient();

        // Full backup first (required before incremental)
        {
            auto result = queryClient.ExecuteQuery(R"(
                BACKUP `my_backup_e2e`
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        Sleep(TDuration::Seconds(1));

        // Incremental backup — returns operation_id usable for Get
        auto result = queryClient.ExecuteQuery(R"(
            BACKUP `my_backup_e2e` INCREMENTAL
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto rs = result.GetResultSet(0);
        TResultSetParser parser(rs);
        UNIT_ASSERT(parser.TryNextRow());
        auto operationId = parser.ColumnParser("operation_id").GetUtf8();
        UNIT_ASSERT_C(!operationId.empty(), "operation_id should not be empty");

        // Construct a proper TOperationId and verify it can be fetched via operation client
        std::string opIdStr = "ydb://incbackup/11?id=" + std::string(operationId);
        NYdb::TOperation::TOperationId opId(opIdStr);

        NYdb::NOperation::TOperationClient opClient(kikimr.GetDriver());
        auto backupOp = opClient.Get<NYdb::NBackup::TIncrementalBackupResponse>(opId).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(backupOp.Status().GetStatus(), EStatus::SUCCESS, backupOp.Status().GetIssues().ToString());
    }

    Y_UNIT_TEST(BackupReturnsOperationIdArrowFormat) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_backup_arrow`
                    (TABLE `/Root/KeyValue`)
                WITH(
                    STORAGE = 'cluster'
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto queryClient = kikimr.GetQueryClient();
        auto settings = NYdb::NQuery::TExecuteQuerySettings()
            .Format(NYdb::TResultSet::EFormat::Arrow);
        auto result = queryClient.ExecuteQuery(R"(
            BACKUP `my_backup_arrow`
        )", NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto rs = result.GetResultSet(0);

        auto schema = NArrow::DeserializeSchema(TString(TArrowAccessor::GetArrowSchema(rs)));
        UNIT_ASSERT_C(schema, "Arrow schema must be deserialized");
        UNIT_ASSERT_VALUES_EQUAL(schema->num_fields(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schema->field(0)->name(), "operation_id");
    }

    Y_UNIT_TEST(BackupIncrementalReturnsOperationId) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_backup_inc`
                    (TABLE `/Root/KeyValue`)
                WITH(
                    STORAGE = 'cluster',
                    INCREMENTAL_BACKUP_ENABLED = 'true'
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Full backup first (required before incremental)
        auto queryClient = kikimr.GetQueryClient();
        {
            auto result = queryClient.ExecuteQuery(R"(
                BACKUP `my_backup_inc`
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        Sleep(TDuration::Seconds(1));

        // Now do incremental backup
        auto result = queryClient.ExecuteQuery(R"(
            BACKUP `my_backup_inc` INCREMENTAL
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto rs = result.GetResultSet(0);
        TResultSetParser parser(rs);
        UNIT_ASSERT(parser.TryNextRow());
        auto operationId = parser.ColumnParser("operation_id").GetUtf8();
        UNIT_ASSERT_C(!operationId.empty(), "operation_id should not be empty");
        UNIT_ASSERT_NO_EXCEPTION(FromString<ui64>(operationId));
    }

    Y_UNIT_TEST(RestoreReturnsOperationId) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBackupService(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(config)
            .SetEnableBackupService(true));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = R"(
                --!syntax_v1
                CREATE BACKUP COLLECTION `my_backup_restore`
                    (TABLE `/Root/KeyValue`)
                WITH(
                    STORAGE = 'cluster'
                );
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Run backup first (needed before restore)
        auto queryClient = kikimr.GetQueryClient();
        {
            auto result = queryClient.ExecuteQuery(R"(
                BACKUP `my_backup_restore`
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Drop the original table before restore (restore doesn't overwrite)
        {
            auto result = session.ExecuteSchemeQuery(R"(
                DROP TABLE `/Root/KeyValue`;
            )").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Execute RESTORE
        auto result = queryClient.ExecuteQuery(R"(
            RESTORE `my_backup_restore`
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto rs = result.GetResultSet(0);
        TResultSetParser parser(rs);
        UNIT_ASSERT(parser.TryNextRow());
        auto operationId = parser.ColumnParser("operation_id").GetUtf8();
        UNIT_ASSERT_C(!operationId.empty(), "operation_id should not be empty");
        UNIT_ASSERT_NO_EXCEPTION(FromString<ui64>(operationId));
    }
}

} // namespace NKqp
} // namespace NKikimr
