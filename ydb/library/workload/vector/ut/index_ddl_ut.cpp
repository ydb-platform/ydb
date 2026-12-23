#include <ydb/library/workload/vector/vector_workload_params.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/getopt/last_getopt.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NYdbWorkload {

Y_UNIT_TEST_SUITE(VectorWorkloadIndexDdl) {
    Y_UNIT_TEST_TWIN(HnswIndex, AutoDetectVectorSettings) {
        TVectorWorkloadParams params;
        params.DbPath = "/Root";
        params.TableOpts.Name = "dataset";
        NLastGetopt::TOpts opts;
        params.ConfigureIndexOpts(opts);
        const char* argv[] = {
            "build-index", "--index-type", "HNSW", "--distance", "cosine",
            "--hnsw-min-rows", "1", "--vector-dimension", AutoDetectVectorSettings ? "0" : "32",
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
    }
}

} // namespace NYdbWorkload
