#include "mock_query_service.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/arrow/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

    class TArrowQueryService final: public Ydb::Query::V1::QueryService::Service {
    public:
        grpc::Status ExecuteQuery(
            grpc::ServerContext*,
            const Ydb::Query::ExecuteQueryRequest* request,
            grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override {
            if (request->result_set_format() != Ydb::ResultSet::FORMAT_ARROW) {
                return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Expected Arrow format");
            }

            auto writePart = [writer](int index, const char* schema, const std::string& data, bool truncated = false) {
                Ydb::Query::ExecuteQueryResponsePart part;
                part.set_status(Ydb::StatusIds::SUCCESS);
                part.set_result_set_index(index);
                auto* result = part.mutable_result_set();
                result->set_format(Ydb::ResultSet::FORMAT_ARROW);
                result->set_truncated(truncated);
                if (schema) {
                    result->add_columns()->set_name("value");
                    result->mutable_arrow_format_meta()->set_schema(schema);
                }
                result->set_data(data.data(), data.size());
                return writer->Write(part);
            };

            if (!writePart(0, "schema0", std::string("a\0b", 3)) ||
                !writePart(1, "schema1", "other") ||
                !writePart(0, nullptr, "last", true)) {
                return grpc::Status::CANCELLED;
            }
            return grpc::Status::OK;
        }
    };

} // namespace

Y_UNIT_TEST_SUITE(ExecuteQueryArrow) {
    Y_UNIT_TEST(CollectsInterleavedBatchesWithFirstSchemaOnly) {
        NTesting::InitPortManagerFromEnv();
        const auto port = NTesting::GetFreePort();
        const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
        TArrowQueryService service;
        auto server = NTests::StartGrpcServer(endpoint, service);
        UNIT_ASSERT(server);

        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off));
        TQueryClient client(driver);
        const auto settings = TExecuteQuerySettings()
                                  .Format(TResultSet::EFormat::Arrow)
                                  .SchemaInclusionMode(ESchemaInclusionMode::FirstOnly)
                                  .ClientTimeout(TDuration::Seconds(10));
        const auto result = client.ExecuteQuery("SELECT 1; SELECT 2", TTxControl::NoTx(), settings).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto& sets = result.GetResultSets();
        UNIT_ASSERT_VALUES_EQUAL(sets.size(), 2);
        UNIT_ASSERT(TArrowAccessor::Format(sets[0]) == TResultSet::EFormat::Arrow);
        UNIT_ASSERT_VALUES_EQUAL(sets[0].ColumnsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sets[0].GetColumnsMeta()[0].Name, "value");
        UNIT_ASSERT_VALUES_EQUAL(TArrowAccessor::GetArrowSchema(sets[0]), "schema0");
        const auto& batches = TArrowAccessor::GetArrowBatches(sets[0]);
        UNIT_ASSERT_VALUES_EQUAL(batches.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(batches[0], std::string("a\0b", 3));
        UNIT_ASSERT_VALUES_EQUAL(batches[1], "last");

        UNIT_ASSERT_VALUES_EQUAL(TArrowAccessor::GetArrowSchema(sets[1]), "schema1");
        const auto& other = TArrowAccessor::GetArrowBatches(sets[1]);
        UNIT_ASSERT_VALUES_EQUAL(other.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(other[0], "other");
        UNIT_ASSERT(sets[0].Truncated());
        UNIT_ASSERT(!sets[1].Truncated());
    }
} // Y_UNIT_TEST_SUITE(ExecuteQueryArrow)
