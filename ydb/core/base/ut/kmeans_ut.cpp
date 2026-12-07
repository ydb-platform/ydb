#include "kmeans_clusters.h"

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/xrange.h>

#include <cstring>
#include <limits>

namespace NKikimr::NKMeans {

namespace {

    std::unique_ptr<IClusters> CreateTestClusters() {
        Ydb::Table::VectorIndexSettings settings;
        settings.set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        settings.set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
        settings.set_vector_dimension(2);
        TString error;
        auto clusters = CreateClusters(settings, 1, error);
        UNIT_ASSERT_C(clusters, error);
        return clusters;
    }

} // namespace

Y_UNIT_TEST_SUITE(NKMeans) {

    Y_UNIT_TEST(FindClustersPrefersHigherClusterNumberOnEqualDistance) {
        auto clusters = CreateTestClusters();
        const auto embedding = clusters->GetEmptyRow();
        UNIT_ASSERT(clusters->SetClusters({embedding, embedding}));

        const auto best = clusters->FindCluster(embedding);
        UNIT_ASSERT(best);
        UNIT_ASSERT_VALUES_EQUAL(*best, 1u);

        std::vector<std::pair<ui32, double>> found;
        clusters->FindClusters(embedding, found, 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(found[0].first, *best);

        clusters->FindClusters(embedding, found, 2, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(found[0].first, 1u);
        UNIT_ASSERT_VALUES_EQUAL(found[1].first, 0u);
    }

    Y_UNIT_TEST(FindClustersClearsResultForInvalidEmbedding) {
        auto clusters = CreateTestClusters();
        const auto embedding = clusters->GetEmptyRow();
        UNIT_ASSERT(clusters->SetClusters({embedding}));

        std::vector<std::pair<ui32, double>> found;
        clusters->FindClusters(embedding, found, 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 1u);

        clusters->FindClusters(TStringBuf{}, found, 1, 0);
        UNIT_ASSERT(found.empty());
    }

    Y_UNIT_TEST(FindClustersAgreeAtMaximumFiniteManhattanDistance) {
        Ydb::Table::VectorIndexSettings settings;
        settings.set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN);
        settings.set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.set_vector_dimension(1);
        TString error;
        auto clusters = CreateClusters(settings, 1, error);
        UNIT_ASSERT_C(clusters, error);

        auto centroid = clusters->GetEmptyRow();
        const float zero = 0;
        std::memcpy(centroid.MutRef().data(), &zero, sizeof(zero));
        UNIT_ASSERT(clusters->SetClusters({centroid, centroid}));

        auto embedding = centroid;
        const float maxDistance = std::numeric_limits<float>::max();
        std::memcpy(embedding.MutRef().data(), &maxDistance, sizeof(maxDistance));
        const auto best = clusters->FindCluster(embedding);
        UNIT_ASSERT(best);
        UNIT_ASSERT_VALUES_EQUAL(*best, 1u);

        std::vector<std::pair<ui32, double>> found;
        clusters->FindClusters(embedding, found, 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(found.front().first, *best);
        UNIT_ASSERT_VALUES_EQUAL(found.front().second, static_cast<double>(maxDistance));
    }

    Y_UNIT_TEST(ValidateSettings) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;

        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "vector index settings should be set");

        auto& vectorIndex = *settings.mutable_settings();

        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "either distance or similarity should be set");

        vectorIndex.set_metric((::Ydb::Table::VectorIndexSettings_Metric)UINT32_MAX);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid metric");

        vectorIndex.set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "vector_type should be set");

        vectorIndex.set_vector_type((::Ydb::Table::VectorIndexSettings_VectorType)UINT32_MAX);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid vector_type");

        vectorIndex.set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "vector_dimension should be set");

        vectorIndex.set_vector_dimension(UINT32_MAX);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid vector_dimension");

        vectorIndex.set_vector_dimension(16384);
        vectorIndex.GetReflection()->MutableUnknownFields(&vectorIndex)->AddVarint(10000, 100000);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "vector index settings contain 1 unsupported parameter(s)");

        vectorIndex.GetReflection()->MutableUnknownFields(&vectorIndex)->DeleteByNumber(10000);
        settings.GetReflection()->MutableUnknownFields(&settings)->AddVarint(10000, 100000);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "vector index settings contain 1 unsupported parameter(s)");

        settings.GetReflection()->MutableUnknownFields(&settings)->DeleteByNumber(10000);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "levels should be set");

        settings.set_levels(UINT32_MAX);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid levels");

        settings.set_levels(16);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "clusters should be set");

        settings.set_clusters(UINT32_MAX);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid clusters");

        settings.set_clusters(2048);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid clusters^levels");

        settings.set_clusters(4);
        settings.set_levels(16);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid clusters^levels");

        settings.set_clusters(1024);
        settings.set_levels(3);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid vector_dimension*clusters");

        settings.set_clusters(50);
        settings.set_levels(3);
        settings.set_overlap_clusters(51);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "overlap_clusters should be less than or equal to clusters");

        settings.set_overlap_clusters(0);
        settings.set_overlap_ratio(-1.2);
        UNIT_ASSERT(!ValidateSettings(settings, error));
        UNIT_ASSERT_VALUES_EQUAL(error, "overlap_ratio should be >= 0");

        settings.set_overlap_ratio(0);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }
}

}
