#include "mock_query_service.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/event.h>

#include <ydb/public/api/grpc/ydb_query_v1.grpc.pb.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

#include <utility>

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

    class TValueQueryService final: public Ydb::Query::V1::QueryService::Service {
    public:
        grpc::Status ExecuteQuery(
            grpc::ServerContext*,
            const Ydb::Query::ExecuteQueryRequest* request,
            grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override {
            Ydb::Query::ExecuteQueryResponsePart part;
            part.set_status(Ydb::StatusIds::SUCCESS);
            auto* result = part.mutable_result_set();
            result->set_format(Ydb::ResultSet::FORMAT_VALUE);
            const auto& query = request->query_content().text();
            if (query == "empty") {
                return writer->Write(part) ? grpc::Status::OK : grpc::Status::CANCELLED;
            }
            if (query == "wide schema") {
                for (int i = 0; i < 128; ++i) {
                    auto* column = result->add_columns();
                    column->set_name("value" + std::to_string(i));
                    column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::STRING);
                }
                for (int i = 0; i < 256; ++i) {
                    if (!writer->Write(part)) {
                        return grpc::Status::CANCELLED;
                    }
                }
                auto* row = result->add_rows();
                for (int i = 0; i < result->columns_size(); ++i) {
                    row->add_items()->set_bytes_value("last");
                }
                return writer->Write(part) ? grpc::Status::OK : grpc::Status::CANCELLED;
            }
            if (query == "late schema") {
                result->add_rows()->add_items()->set_bytes_value("early");
                if (!writer->Write(part)) {
                    return grpc::Status::CANCELLED;
                }
                result->clear_rows();
            }
            auto* column = result->add_columns();
            column->set_name("value");
            column->mutable_type()->set_type_id(Ydb::Type::STRING);
            result->add_rows()->add_items()->set_bytes_value("first");
            if (!writer->Write(part)) {
                return grpc::Status::CANCELLED;
            }

            if (query == "server error") {
                part.Clear();
                part.set_status(Ydb::StatusIds::BAD_REQUEST);
                return writer->Write(part) ? grpc::Status::OK : grpc::Status::CANCELLED;
            }
            if (query == "cancelled") {
                return grpc::Status::CANCELLED;
            }
            if (query == "interleaved") {
                part.set_result_set_index(1);
                if (!writer->Write(part)) {
                    return grpc::Status::CANCELLED;
                }
                part.set_result_set_index(0);
            }
            if (query == "repeated schema") {
                for (int i = 0; i < 128; ++i) {
                    if (!writer->Write(part)) {
                        return grpc::Status::CANCELLED;
                    }
                }
            }
            result->clear_columns();
            result->clear_rows();
            result->add_rows()->add_items()->set_bytes_value("a\0b", 3);
            result->add_rows()->add_items()->set_bytes_value(std::string(4096, 'x'));
            return writer->Write(part) ? grpc::Status::OK : grpc::Status::CANCELLED;
        }
    };

    class TMockQueryService final: public Ydb::Query::V1::QueryService::Service {
    public:
        TManualEvent Release;

        grpc::Status ExecuteQuery(
            grpc::ServerContext*,
            const Ydb::Query::ExecuteQueryRequest*,
            grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override {
            Ydb::Query::ExecuteQueryResponsePart part;
            part.set_status(Ydb::StatusIds::SUCCESS);
            if (!writer->Write(part)) {
                return grpc::Status::CANCELLED;
            }
            if (!Release.WaitT(TDuration::Seconds(30))) {
                return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "Test release timed out");
            }
            return grpc::Status::OK;
        }
    };

    template <typename TCallback>
    void WithQueryIterator(TCallback callback) {
        NTesting::InitPortManagerFromEnv();
        const auto port = NTesting::GetFreePort();
        const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;

        TMockQueryService service;
        auto server = grpc::ServerBuilder()
                          .AddListeningPort(endpoint, grpc::InsecureServerCredentials())
                          .RegisterService(&service)
                          .BuildAndStart();
        UNIT_ASSERT(server);

        TDriver driver(TDriverConfig()
                           .SetEndpoint(endpoint)
                           .SetDiscoveryMode(EDiscoveryMode::Off)
                           .SetDatabase("/Root/My/DB"));
        TQueryClient client(driver);
        Y_DEFER {
            service.Release.Signal();
        };

        auto iteratorFuture = client.StreamExecuteQuery("SELECT 1", TTxControl::NoTx());
        UNIT_ASSERT(iteratorFuture.Wait(TDuration::Seconds(10)));
        auto iterator = iteratorFuture.ExtractValueSync();
        UNIT_ASSERT(iterator.IsSuccess());

        auto firstPart = iterator.ReadNext();
        UNIT_ASSERT(firstPart.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(firstPart.ExtractValueSync().IsSuccess());

        callback(iterator);
    }

    void AssertCancelled(TAsyncExecuteQueryPart part) {
        UNIT_ASSERT(part.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(part.ExtractValueSync().GetStatus(), EStatus::CLIENT_CANCELLED);
    }

} // namespace

Y_UNIT_TEST_SUITE(ExecuteQueryValues) {
    static TExecuteQueryResult Execute(const std::string& query, EStatsMode stats = EStatsMode::None) {
        NTesting::InitPortManagerFromEnv();
        const auto port = NTesting::GetFreePort();
        const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
        TValueQueryService service;
        auto server = NTests::StartGrpcServer(endpoint, service);
        UNIT_ASSERT(server);

        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off));
        TQueryClient client(driver);
        const auto settings = TExecuteQuerySettings()
                                  .StatsMode(stats)
                                  .SchemaInclusionMode(query == "repeated schema" || query == "wide schema" ? ESchemaInclusionMode::Always : ESchemaInclusionMode::FirstOnly)
                                  .ClientTimeout(TDuration::Seconds(10));
        return client.ExecuteQuery(query, TTxControl::NoTx(), settings).ExtractValueSync();
    }

    Y_UNIT_TEST(CollectsRowsWithFirstSchemaOnly) {
        const auto result = Execute("SELECT value FROM t");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto parser = result.GetResultSetParser(0);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), "first");
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), std::string("a\0b", 3));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), std::string(4096, 'x'));
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST(ParserKeepsBufferedValuesAlive) {
        auto parser = Execute("late schema").GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(parser.RowsCount(), 4);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), "early");
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), "first");
    }

    Y_UNIT_TEST(RepeatedSchemaAndRowsShareArena) {
        const auto set = Execute("repeated schema").GetResultSet(0);
        const auto& proto = TProtoAccessor::GetProto(set);
        UNIT_ASSERT(proto.GetArena());
        UNIT_ASSERT_VALUES_EQUAL(set.ColumnsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(set.RowsCount(), 131);
        for (const auto& row : proto.rows()) {
            UNIT_ASSERT(row.GetArena() == proto.GetArena());
            UNIT_ASSERT(row.items(0).GetArena() == proto.GetArena());
        }
        UNIT_ASSERT_VALUES_EQUAL(proto.rows(130).items(0).bytes_value(), std::string(4096, 'x'));
    }

    Y_UNIT_TEST(RepeatedMetadataDoesNotAccumulate) {
        const auto set = Execute("wide schema").GetResultSet(0);
        const auto& proto = TProtoAccessor::GetProto(set);
        UNIT_ASSERT_VALUES_EQUAL(set.ColumnsCount(), 128);
        UNIT_ASSERT_VALUES_EQUAL(set.RowsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(proto.rows(0).items(127).bytes_value(), "last");
        UNIT_ASSERT(proto.GetArena());
        // Allow ample room for the first schema, the last row and allocator overhead.
        UNIT_ASSERT_C(proto.GetArena()->SpaceUsed() < 2 * 1024 * 1024, proto.GetArena()->SpaceUsed());
    }

    Y_UNIT_TEST(InterleavedSetsHaveIndependentStorage) {
        const auto result = Execute("interleaved");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
        for (const auto& set : result.GetResultSets()) {
            UNIT_ASSERT(!TProtoAccessor::GetProto(set).GetArena());
        }
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).RowsCount(), 1);
        auto parser = result.GetResultSetParser(0);
        UNIT_ASSERT_VALUES_EQUAL(parser.RowsCount(), 3);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), "first");
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetString(), std::string("a\0b", 3));
    }

    Y_UNIT_TEST(EmptyResultKeepsItsIndex) {
        const auto result = Execute("empty");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0);
    }

    Y_UNIT_TEST(StatsKeepHeapStorage) {
        const auto result = Execute("stats", EStatsMode::Full);
        UNIT_ASSERT(!TProtoAccessor::GetProto(result.GetResultSet(0)).GetArena());
    }

    Y_UNIT_TEST(DiscardRowsOnLateFailure) {
        const auto error = Execute("server error");
        UNIT_ASSERT_VALUES_EQUAL(error.GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT(error.GetResultSets().empty());
        const auto cancelled = Execute("cancelled");
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetStatus(), EStatus::CLIENT_CANCELLED);
        UNIT_ASSERT(cancelled.GetResultSets().empty());
    }
} // Y_UNIT_TEST_SUITE(ExecuteQueryValues)

Y_UNIT_TEST_SUITE(ExecuteQueryCancellation) {
    Y_UNIT_TEST(CancelCompletesPendingRead) {
        WithQueryIterator([](TExecuteQueryIterator& iterator) {
            auto part = iterator.ReadNext();
            UNIT_ASSERT(!part.HasValue());

            auto copy = iterator;
            copy.Cancel();
            iterator.Cancel();

            AssertCancelled(part);
            iterator.Cancel();
        });
    }

    Y_UNIT_TEST(CancelBetweenReads) {
        WithQueryIterator([](TExecuteQueryIterator& iterator) {
            iterator.Cancel();
            AssertCancelled(iterator.ReadNext());
        });
    }

    Y_UNIT_TEST(CancelMovedFromIterator) {
        WithQueryIterator([](TExecuteQueryIterator& iterator) {
            auto moved = std::move(iterator);
            auto part = moved.ReadNext();

            iterator.Cancel();
            UNIT_ASSERT(!part.HasValue());

            moved.Cancel();
            AssertCancelled(part);
        });
    }
} // Y_UNIT_TEST_SUITE(ExecuteQueryCancellation)
