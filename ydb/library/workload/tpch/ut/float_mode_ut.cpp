#include <ydb/library/workload/tpch/tpch.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>

#include <atomic>
#include <iterator>

namespace {

class TTableService final : public Ydb::Table::V1::TableService::Service {
public:
    Ydb::Table::DescribeTableResult Table;
    Ydb::Table::DescribeExternalTableResult ExternalTable;
    std::atomic<unsigned> ExternalCalls{0};

    grpc::Status CreateSession(grpc::ServerContext*, const Ydb::Table::CreateSessionRequest*,
            Ydb::Table::CreateSessionResponse* response) override {
        Ydb::Table::CreateSessionResult result;
        result.set_session_id("tpch-session");
        return Success(response, result);
    }

    grpc::Status DescribeTable(grpc::ServerContext*, const Ydb::Table::DescribeTableRequest* request,
            Ydb::Table::DescribeTableResponse* response) override {
        return Describe(request, response, Table);
    }

    grpc::Status DescribeExternalTable(grpc::ServerContext*, const Ydb::Table::DescribeExternalTableRequest* request,
            Ydb::Table::DescribeExternalTableResponse* response) override {
        ++ExternalCalls;
        return Describe(request, response, ExternalTable);
    }

private:
    static grpc::Status Success(auto* response, const auto& result) {
        auto* op = response->mutable_operation();
        op->set_ready(true);
        op->set_status(Ydb::StatusIds::SUCCESS);
        op->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    static grpc::Status Describe(const auto* request, auto* response, const auto& result) {
        if (request->path() == "/Root/s1/lineitem" && result.has_self()) {
            return Success(response, result);
        }
        auto* op = response->mutable_operation();
        op->set_ready(true);
        op->set_status(Ydb::StatusIds::SCHEME_ERROR);
        op->add_issues()->set_message("Table not found");
        return grpc::Status::OK;
    }
};

// Query 11 uses a different scale factor expression for decimal and floating-point tables.
std::string GenerateQuery11(TTableService& service) {
    NTesting::InitPortManagerFromEnv();
    const auto port = NTesting::GetFreePort();
    const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
    auto server = grpc::ServerBuilder()
        .AddListeningPort(endpoint, grpc::InsecureServerCredentials())
        .RegisterService(&service)
        .BuildAndStart();
    UNIT_ASSERT(server);
    NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(endpoint)
        .SetDiscoveryMode(NYdb::EDiscoveryMode::Off).SetDatabase("/Root"));
    Y_DEFER {
        driver.Stop(true);
        server->Shutdown();
    };
    NYdb::NTable::TTableClient client(driver);
    NYdbWorkload::TTpchWorkloadParams params;
    params.DbPath = "/Root";
    params.SetPath("s1");
    params.TableClient = &client;
    const auto queries = params.CreateGenerator()->GetWorkload(0);
    UNIT_ASSERT(queries.size() > 11);
    return std::next(queries.begin(), 11)->Query;
}

Ydb::Type* AddColumn(auto& description, const char* name) {
    auto* column = description.add_columns();
    column->set_name(name);
    return column->mutable_type();
}

} // namespace

Y_UNIT_TEST_SUITE(TpchFloatMode) {
    Y_UNIT_TEST(ExternalDecimal) {
        TTableService service;
        // DescribeTable identifies the external table but does not return its columns.
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        service.ExternalTable.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        AddColumn(service.ExternalTable, "l_orderkey")->set_type_id(Ydb::Type::INT64);
        auto* decimal = AddColumn(service.ExternalTable, "l_tax")->mutable_decimal_type();
        decimal->set_precision(12);
        decimal->set_scale(2);

        UNIT_ASSERT_STRING_CONTAINS(GenerateQuery11(service), "$scale_factor = cast('1' as decimal(35,2));");
        UNIT_ASSERT_VALUES_EQUAL(service.ExternalCalls.load(), 1);
    }

    Y_UNIT_TEST(ExternalOptionalDouble) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        service.ExternalTable.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        AddColumn(service.ExternalTable, "l_tax")->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::DOUBLE);

        UNIT_ASSERT_STRING_CONTAINS(GenerateQuery11(service), "$scale_factor = 1;");
    }

    Y_UNIT_TEST(RegularFloatNeedsOnlyDescribeTable) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        AddColumn(service.Table, "l_tax")->set_type_id(Ydb::Type::FLOAT);

        UNIT_ASSERT_STRING_CONTAINS(GenerateQuery11(service), "$scale_factor = 1;");
        UNIT_ASSERT_VALUES_EQUAL(service.ExternalCalls.load(), 0);
    }

    Y_UNIT_TEST(InvalidTaxType) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        AddColumn(service.Table, "l_tax")->set_type_id(Ydb::Type::UTF8);

        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "Invalid column l_tax type");
    }

    Y_UNIT_TEST(NonPrimitiveTaxType) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        AddColumn(service.Table, "l_tax")->mutable_list_type()->mutable_item()->set_type_id(Ydb::Type::DOUBLE);

        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "Invalid column l_tax type");
    }

    Y_UNIT_TEST(RegularTableMissingTaxColumn) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        AddColumn(service.Table, "l_discount")->set_type_id(Ydb::Type::DOUBLE);

        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "There is no column l_tax in table lineitem");
        UNIT_ASSERT_VALUES_EQUAL(service.ExternalCalls.load(), 0);
    }

    Y_UNIT_TEST(ExternalTableMissingTaxColumn) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        service.ExternalTable.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);

        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "There is no column l_tax in table lineitem");
    }

    Y_UNIT_TEST(DescribeTableFailed) {
        TTableService service;
        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "Cannot describe table /Root/s1/lineitem");
        UNIT_ASSERT_VALUES_EQUAL(service.ExternalCalls.load(), 0);
    }

    Y_UNIT_TEST(DescribeExternalTableFailed) {
        TTableService service;
        service.Table.mutable_self()->set_type(Ydb::Scheme::Entry::EXTERNAL_TABLE);
        UNIT_ASSERT_EXCEPTION_CONTAINS(GenerateQuery11(service), yexception, "Cannot describe external table /Root/s1/lineitem");
    }
}
