#include <ydb/library/workload/vector/vector_data_generator.h>
#include <ydb/library/workload/vector/vector_workload_params.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/tests/unit/client/query/mock_query_service.h>

#include <library/cpp/getopt/last_getopt.h>
#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/mutex.h>

namespace NYdbWorkload {

namespace {

class TVectorIndexQueryService final : public NYdb::NTests::TMockQueryService {
public:
    grpc::Status ExecuteQuery(
        grpc::ServerContext*,
        const Ydb::Query::ExecuteQueryRequest* request,
        grpc::ServerWriter<Ydb::Query::ExecuteQueryResponsePart>* writer) override
    {
        {
            auto guard = Guard(Lock);
            Queries.emplace_back(request->query_content().text());
        }
        Ydb::Query::ExecuteQueryResponsePart response;
        response.set_status(Ydb::StatusIds::SUCCESS);
        return writer->Write(response) ? grpc::Status::OK : grpc::Status::CANCELLED;
    }

    TVector<TString> GetQueries() {
        auto guard = Guard(Lock);
        return Queries;
    }

private:
    TMutex Lock;
    TVector<TString> Queries;
};

} // namespace

Y_UNIT_TEST_SUITE(VectorWorkloadIndexDdl) {
    Y_UNIT_TEST_TWIN(HnswIndex, AutoDetectVectorSettings) {
        TVectorWorkloadParams params;
        params.DbPath = "/Root";
        params.TableOpts.Name = "dataset";
        NLastGetopt::TOpts opts;
        params.ConfigureIndexOpts(opts);
        const char* argv[] = {
            "build-index", "--index-type", "HNSW", "--distance", "cosine",
            "--vector-dimension", AutoDetectVectorSettings ? "0" : "32",
            "--kmeans-tree-clusters", "2", "--kmeans-tree-levels", "1",
        };
        NLastGetopt::TOptsParseResultException parsed(&opts, Y_ARRAY_SIZE(argv), argv);

        const auto query = params.GetBuildIndexQuery();
        UNIT_ASSERT_STRING_CONTAINS(query, "ALTER TABLE `/Root/dataset`");
        UNIT_ASSERT_STRING_CONTAINS(query, "GLOBAL USING hnsw\nON (embedding)");
        UNIT_ASSERT_STRING_CONTAINS(query, "distance=cosine");
        UNIT_ASSERT_STRING_CONTAINS(query, "clusters=2");
        UNIT_ASSERT_STRING_CONTAINS(query, "levels=1");
        UNIT_ASSERT_STRING_CONTAINS(query, "min_rows=1");
        if (AutoDetectVectorSettings) {
            UNIT_ASSERT(!query.Contains("vector_type="));
            UNIT_ASSERT(!query.Contains("vector_dimension="));
        } else {
            UNIT_ASSERT_STRING_CONTAINS(query, "vector_type=float");
            UNIT_ASSERT_STRING_CONTAINS(query, "vector_dimension=32");
        }
    }

    Y_UNIT_TEST(DefaultIndexAndDisabledIndex) {
        TVectorWorkloadParams params;
        params.Distance = "inner_product";
        params.KmeansTreePrefixed = true;
        params.KmeansTreeCovering = true;
        params.HnswMinRows = 1;
        const auto query = params.GetBuildIndexQuery();
        UNIT_ASSERT_STRING_CONTAINS(query, "GLOBAL USING vector_kmeans_tree\nON (prefix, embedding)\nCOVER (id)");
        UNIT_ASSERT_STRING_CONTAINS(query, "similarity=inner_product");
        UNIT_ASSERT(!query.Contains("min_rows="));

        params.IndexType = "None";
        UNIT_ASSERT(params.GetBuildIndexQuery().empty());
        UNIT_ASSERT_VALUES_EQUAL(TWorkloadVectorGenerateDataInitializer(params).PostImport(), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(BuildsHnswIndexAfterImport) {
        NTesting::InitPortManagerFromEnv();
        const auto endpoint = TStringBuilder() << "127.0.0.1:" << NTesting::GetFreePort();
        TVectorIndexQueryService service;
        auto server = NYdb::NTests::StartGrpcServer(endpoint, service);
        UNIT_ASSERT(server);

        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(endpoint)
            .SetDiscoveryMode(NYdb::EDiscoveryMode::Off).SetDatabase("/Root"));
        Y_DEFER {
            driver.Stop(true);
            server->Shutdown();
        };
        NYdb::NQuery::TQueryClient client(driver);
        TVectorWorkloadParams params;
        params.DbPath = "/Root";
        params.IndexType = "HNSW";
        params.Distance = "cosine_similarity";
        params.SetClients(&client, nullptr, nullptr, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(TWorkloadVectorGenerateDataInitializer(params).PostImport(), EXIT_SUCCESS);
        const auto queries = service.GetQueries();
        UNIT_ASSERT_VALUES_EQUAL(queries.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(queries.front(), "ALTER TABLE `/Root/vector_index_workload`");
        UNIT_ASSERT_STRING_CONTAINS(queries.front(), "GLOBAL USING hnsw\nON (embedding)");
        UNIT_ASSERT_STRING_CONTAINS(queries.front(), "similarity=cosine_similarity");
        UNIT_ASSERT(!queries.front().Contains("min_rows="));
    }
}

} // namespace NYdbWorkload
