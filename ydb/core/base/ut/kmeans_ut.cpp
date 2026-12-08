#include "kmeans_clusters.h"

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/yql/udfs/common/knn/knn-serializer-shared.h>

#include <library/cpp/testing/unittest/registar.h>
#include <cmath>
#include <limits>
#include <util/stream/str.h>
#include <util/generic/xrange.h>

namespace NKikimr::NKMeans {

namespace {

    template <typename T>
    TString SerializeVector(std::initializer_list<T> values) {
        TString result;
        TStringOutput output(result);
        NKnnVectorSerialization::TSerializer<T> serializer(&output);
        for (const auto& value : values) {
            serializer.HandleElement(value);
        }
        serializer.Finish();
        return result;
    }

    template <typename T>
    TVector<T> DeserializeVector(const TStringBuf data) {
        TVector<T> result;
        NKnnVectorSerialization::TDeserializer<T> deserializer(data);
        result.reserve(deserializer.GetElementCount());
        deserializer.DoDeserialize([&](const T& value) {
            result.push_back(value);
        });
        return result;
    }

    Ydb::Table::VectorIndexSettings MakeCosineSettings(
        Ydb::Table::VectorIndexSettings::VectorType vectorType,
        ui32 dimensions)
    {
        Ydb::Table::VectorIndexSettings settings;
        settings.set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE);
        settings.set_vector_type(vectorType);
        settings.set_vector_dimension(dimensions);
        return settings;
    }

} // namespace

Y_UNIT_TEST_SUITE(NKMeans) {

    Y_UNIT_TEST(AssignmentOnlyDoesNotAllocateAccumulators) {
        TString error;
        const auto settings = MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 3);
        auto assign = CreateClusters(settings, 0, error, EClustersMode::AssignOnly);
        auto recompute = CreateClusters(settings, 0, error);
        UNIT_ASSERT_C(assign && recompute, error);
        const auto first = SerializeVector<float>({1, 0, 0});
        const auto second = SerializeVector<float>({0, 1, 0});
        UNIT_ASSERT(assign->SetClusters(TVector<TString>{first, second}));
        UNIT_ASSERT(recompute->SetClusters(TVector<TString>{first, second}));
        UNIT_ASSERT(assign->GetNextClusterSizes().empty());
        UNIT_ASSERT_VALUES_EQUAL(recompute->GetNextClusterSizes().size(), 2);
        UNIT_ASSERT(assign->FindCluster(first) == recompute->FindCluster(first));
        UNIT_ASSERT(assign->FindCluster(second) == recompute->FindCluster(second));
        UNIT_ASSERT_EXCEPTION(assign->AggregateToCluster(0, {first.data(), first.size()}), yexception);
        UNIT_ASSERT_EXCEPTION(assign->RecomputeClusters(), yexception);
        recompute->AggregateToCluster(0, {first.data(), first.size()});
        UNIT_ASSERT_VALUES_EQUAL(recompute->GetNextClusterSizes()[0], 1);
        recompute->RecomputeClusters();
    }

    Y_UNIT_TEST(IgnoresZeroWeightContribution) {
        TString error;
        const auto settings = MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 3);
        auto clusters = CreateClusters(settings, 1, error);
        UNIT_ASSERT_C(clusters, error);
        const auto initial = SerializeVector<float>({1, 0, 0});
        const auto contribution = SerializeVector<float>({0, 1, 0});
        UNIT_ASSERT(clusters->SetClusters({initial}));

        UNIT_ASSERT_EXCEPTION(clusters->AggregateToCluster(0, {}, 0), yexception);
        // A zero-weight contribution must bypass normalization even for non-finite coordinates.
        const auto zeroWeight = SerializeVector<float>({std::numeric_limits<float>::infinity(), 0, 0});
        clusters->AggregateToCluster(0, zeroWeight, 0);
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetNextClusterSizes()[0], 0);

        clusters->AggregateToCluster(0, contribution);
        clusters->RecomputeClusters();
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetNextClusterSizes()[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters()[0], contribution);
    }

    Y_UNIT_TEST(SparseRecomputeRounds) {
        TString error;
        const auto settings = MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 3);
        auto clusters = CreateClusters(settings, 3, error);
        UNIT_ASSERT_C(clusters, error);
        const auto first = SerializeVector<float>({1, 0, 0});
        const auto second = SerializeVector<float>({0, 1, 0});
        const auto third = SerializeVector<float>({0, 0, 1});
        UNIT_ASSERT(clusters->SetClusters({first, second}));

        clusters->AggregateToCluster(0, third, 2);
        clusters->RecomputeClusters();
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetNextClusterSizes(), (TVector<ui64>{2, 0}));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters(), (TVector<TString>{third, second}));

        // A new recompute scan starts with the centroids from the previous round.
        auto centroids = clusters->GetClusters();
        UNIT_ASSERT(clusters->SetClusters(std::move(centroids)));
        clusters->SetRound(2);
        clusters->AggregateToCluster(0, third);
        clusters->AggregateToCluster(1, first, 3);
        UNIT_ASSERT(!clusters->NextRound());
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusterSizes(), (TVector<ui64>{1, 3}));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters(), (TVector<TString>{third, first}));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetNextClusterSizes(), (TVector<ui64>{0, 0}));

        clusters->AggregateToCluster(1, second);
        UNIT_ASSERT(clusters->NextRound());
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusterSizes(), (TVector<ui64>{1}));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters(), (TVector<TString>{second}));
    }

    Y_UNIT_TEST(EmptyIndexCentroidsKeepLegacyCompatibility) {
        for (const auto vectorType : {
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT16,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BFLOAT16,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT8,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT}) {
            TString error;
            auto clusters = CreateClusters(MakeCosineSettings(vectorType, 3), 0, error);
            UNIT_ASSERT_C(clusters, error);

            const TString empty = clusters->GetEmptyRow();
            TString legacy = empty;
            const size_t trailerSize = vectorType == Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT ? 2 : 1;
            // Older empty indexes used space-filled coordinates with the same format and padding trailer.
            for (size_t i = 0; i + trailerSize < legacy.size(); ++i) {
                legacy[i] = ' ';
            }

            UNIT_ASSERT(clusters->SetClusters(TVector<TString>{legacy}));
            UNIT_ASSERT(clusters->FindCluster(empty) == 0u);
            UNIT_ASSERT(clusters->SetClusters(TVector<TString>{empty}));
            UNIT_ASSERT(clusters->FindCluster(legacy) == 0u);
        }
    }

    Y_UNIT_TEST(ByteAlignedBitIndexCentroidHasZeroPadding) {
        TString error;
        auto clusters = CreateClusters(MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT, 8), 0, error);
        UNIT_ASSERT_C(clusters, error);

        const TString empty = clusters->GetEmptyRow();
        UNIT_ASSERT_VALUES_EQUAL(empty, SerializeVector<bool>({false, false, false, false, false, false, false, false}));
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{empty}));
    }

    Y_UNIT_TEST_TWIN(HalfVectorSettings, BFloat16) {
        using T = std::conditional_t<BFloat16, TBFloat16, TFloat16>;
        const auto vectorType = BFloat16
            ? Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BFLOAT16
            : Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT16;
        TString error;
        Ydb::Table::KMeansTreeSettings settings;
        UNIT_ASSERT(FillSetting(settings, "vector_type", BFloat16 ? "BFloat16" : "Float16", error));
        UNIT_ASSERT_VALUES_EQUAL(settings.settings().vector_type(), vectorType);

        const auto embedding = SerializeVector<T>({T(0.25f), T(-0.5f), T(1.5f)});
        auto vectorSettings = MakeCosineSettings(vectorType, 3);
        UNIT_ASSERT_C(ValidateSettings(vectorSettings, error), error);
        auto clusters = CreateClusters(vectorSettings, 1, error);
        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->IsExpectedFormat(embedding));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetEmptyRow().size(), 7);
        UNIT_ASSERT(clusters->IsExpectedFormat(clusters->GetEmptyRow()));
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<float>({0.25f, -0.5f, 1.5f})));
        using TOtherHalf = std::conditional_t<BFloat16, TFloat16, TBFloat16>;
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<TOtherHalf>({TOtherHalf(0.25f), TOtherHalf(-0.5f), TOtherHalf(1.5f)})));

        vectorSettings.clear_vector_type();
        vectorSettings.clear_vector_dimension();
        UNIT_ASSERT(AutoSelectVectorSettings(vectorSettings, embedding));
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_type(), vectorType);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_dimension(), 3);
        vectorSettings.clear_vector_dimension();
        UNIT_ASSERT(AutoSelectVectorSettings(vectorSettings, embedding));
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_dimension(), 3);

        auto detected = CreateClustersAutoDetect(vectorSettings, embedding, 1, error);
        UNIT_ASSERT_C(detected, error);
        UNIT_ASSERT(detected->IsExpectedFormat(embedding));
        for (const auto& invalid : {TString(1, Format<T>), TString(2, Format<T>), embedding.substr(1)}) {
            UNIT_ASSERT(!clusters->IsExpectedFormat(invalid));
            UNIT_ASSERT(!CreateClustersAutoDetect(vectorSettings, invalid, 1, error));
            vectorSettings.clear_vector_dimension();
            UNIT_ASSERT(!AutoSelectVectorSettings(vectorSettings, invalid));
        }
    }

    Y_UNIT_TEST_TWIN(HalfVectorDistancesAndCentroids, BFloat16) {
        using T = std::conditional_t<BFloat16, TBFloat16, TFloat16>;
        using TSettings = Ydb::Table::VectorIndexSettings;
        const auto vectorType = BFloat16 ? TSettings::VECTOR_TYPE_BFLOAT16 : TSettings::VECTOR_TYPE_FLOAT16;
        const auto first = SerializeVector<T>({T(0.25f), T(-0.5f)});
        const auto second = SerializeVector<T>({T(0.75f), T(0.5f)});
        const auto firstFloat = SerializeVector<float>({0.25f, -0.5f});
        const auto secondFloat = SerializeVector<float>({0.75f, 0.5f});
        for (auto metric : {TSettings::SIMILARITY_INNER_PRODUCT, TSettings::DISTANCE_MANHATTAN,
                TSettings::DISTANCE_EUCLIDEAN, TSettings::SIMILARITY_COSINE, TSettings::DISTANCE_COSINE}) {
            TString error;
            auto settings = MakeCosineSettings(vectorType, 2);
            settings.set_metric(metric);
            auto clusters = CreateClusters(settings, 1, error);
            UNIT_ASSERT_C(clusters, error);
            settings.set_vector_type(TSettings::VECTOR_TYPE_FLOAT);
            auto reference = CreateClusters(settings, 1, error);
            UNIT_ASSERT_C(reference, error);
            UNIT_ASSERT_DOUBLES_EQUAL(clusters->CalcDistance(first, second), reference->CalcDistance(firstFloat, secondFloat), 1e-6);

            UNIT_ASSERT(clusters->SetClusters({first, second}));
            UNIT_ASSERT(reference->SetClusters({firstFloat, secondFloat}));
            UNIT_ASSERT_VALUES_EQUAL(clusters->FindCluster(second), reference->FindCluster(secondFloat));
            std::vector<std::pair<ui32, double>> nearest, expected;
            clusters->FindClusters(second, nearest, 2, 0);
            reference->FindClusters(secondFloat, expected, 2, 0);
            UNIT_ASSERT_VALUES_EQUAL(nearest.size(), expected.size());
            for (size_t i = 0; i < nearest.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(nearest[i].first, expected[i].first);
                UNIT_ASSERT_DOUBLES_EQUAL(nearest[i].second, expected[i].second, 1e-6);
            }

            UNIT_ASSERT(clusters->SetClusters({clusters->GetEmptyRow()}));
            UNIT_ASSERT(reference->SetClusters({reference->GetEmptyRow()}));
            // Weighted sums exceed the half-precision range; the centroid remains fractional.
            clusters->AggregateToCluster(0, first, 300000);
            clusters->AggregateToCluster(0, second, 100000);
            reference->AggregateToCluster(0, firstFloat, 300000);
            reference->AggregateToCluster(0, secondFloat, 100000);
            UNIT_ASSERT(clusters->NextRound());
            UNIT_ASSERT(reference->NextRound());
            UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusterSizes().front(), 400000);
            const auto centroid = DeserializeVector<T>(clusters->GetClusters().front());
            const auto expectedCentroid = DeserializeVector<float>(reference->GetClusters().front());
            UNIT_ASSERT_VALUES_EQUAL(centroid.size(), expectedCentroid.size());
            for (size_t i = 0; i < centroid.size(); ++i) {
                UNIT_ASSERT_DOUBLES_EQUAL(static_cast<float>(centroid[i]), static_cast<float>(T(expectedCentroid[i])), 1e-6);
            }

            const auto zero = SerializeVector<T>({T(0.0f), T(0.0f)});
            UNIT_ASSERT(clusters->SetClusters({zero}));
            clusters->AggregateToCluster(0, zero);
            UNIT_ASSERT(clusters->NextRound());
            UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters().front(), zero);
        }
    }

    Y_UNIT_TEST_TWIN(Float8VectorSettings, E5M2) {
        using T = std::conditional_t<E5M2, TFloat8E5M2, TFloat8E4M3>;
        const auto vectorType = E5M2
            ? Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2
            : Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3;
        TString error;
        Ydb::Table::KMeansTreeSettings settings;
        UNIT_ASSERT(FillSetting(settings, "vector_type", E5M2 ? "Float8_E5M2" : "Float8_E4M3", error));
        UNIT_ASSERT_VALUES_EQUAL(settings.settings().vector_type(), vectorType);

        const auto embedding = SerializeVector<T>({T(0.25f), T(-0.5f), T(1.5f)});
        auto vectorSettings = MakeCosineSettings(vectorType, 3);
        UNIT_ASSERT_C(ValidateSettings(vectorSettings, error), error);
        auto clusters = CreateClusters(vectorSettings, 1, error);
        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->IsExpectedFormat(embedding));
        UNIT_ASSERT_VALUES_EQUAL(clusters->GetEmptyRow().size(), 4);
        UNIT_ASSERT(clusters->IsExpectedFormat(clusters->GetEmptyRow()));
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<float>({0.25f, -0.5f, 1.5f})));
        using TOtherFloat8 = std::conditional_t<E5M2, TFloat8E4M3, TFloat8E5M2>;
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<TOtherFloat8>({TOtherFloat8(0.25f), TOtherFloat8(-0.5f), TOtherFloat8(1.5f)})));

        vectorSettings.clear_vector_type();
        vectorSettings.clear_vector_dimension();
        UNIT_ASSERT(AutoSelectVectorSettings(vectorSettings, embedding));
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_type(), vectorType);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_dimension(), 3);
        vectorSettings.clear_vector_dimension();
        UNIT_ASSERT(AutoSelectVectorSettings(vectorSettings, embedding));
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.vector_dimension(), 3);

        auto detected = CreateClustersAutoDetect(vectorSettings, embedding, 1, error);
        UNIT_ASSERT_C(detected, error);
        UNIT_ASSERT(detected->IsExpectedFormat(embedding));
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<i8>({1, 2, 3})));
        UNIT_ASSERT(!clusters->IsExpectedFormat(SerializeVector<ui8>({1, 2, 3})));
        UNIT_ASSERT(!clusters->IsExpectedFormat(embedding.substr(1)));
        const auto single = SerializeVector<T>({T(0.5f)});
        auto singleSettings = vectorSettings;
        singleSettings.clear_vector_type();
        singleSettings.clear_vector_dimension();
        UNIT_ASSERT(AutoSelectVectorSettings(singleSettings, single));
        UNIT_ASSERT_VALUES_EQUAL(singleSettings.vector_dimension(), 1);
        UNIT_ASSERT(CreateClustersAutoDetect(singleSettings, single, 1, error));
        for (const auto& invalid : {TString(), TString(1, Format<T>), TString(4, '\x7f')}) {
            UNIT_ASSERT(!clusters->IsExpectedFormat(invalid));
            UNIT_ASSERT(!CreateClustersAutoDetect(vectorSettings, invalid, 1, error));
            vectorSettings.clear_vector_dimension();
            UNIT_ASSERT(!AutoSelectVectorSettings(vectorSettings, invalid));
        }
    }

    Y_UNIT_TEST_TWIN(Float8VectorDistancesAndCentroids, E5M2) {
        using T = std::conditional_t<E5M2, TFloat8E5M2, TFloat8E4M3>;
        using TSettings = Ydb::Table::VectorIndexSettings;
        const auto vectorType = E5M2 ? TSettings::VECTOR_TYPE_FLOAT8_E5M2 : TSettings::VECTOR_TYPE_FLOAT8_E4M3;
        const auto first = SerializeVector<T>({T(0.25f), T(-0.5f)});
        const auto second = SerializeVector<T>({T(0.75f), T(0.5f)});
        const auto firstFloat = SerializeVector<float>({0.25f, -0.5f});
        const auto secondFloat = SerializeVector<float>({0.75f, 0.5f});
        for (auto metric : {TSettings::SIMILARITY_INNER_PRODUCT, TSettings::DISTANCE_MANHATTAN,
                TSettings::DISTANCE_EUCLIDEAN, TSettings::SIMILARITY_COSINE, TSettings::DISTANCE_COSINE}) {
            TString error;
            auto settings = MakeCosineSettings(vectorType, 2);
            settings.set_metric(metric);
            auto clusters = CreateClusters(settings, 1, error);
            UNIT_ASSERT_C(clusters, error);
            settings.set_vector_type(TSettings::VECTOR_TYPE_FLOAT);
            auto reference = CreateClusters(settings, 1, error);
            UNIT_ASSERT_C(reference, error);
            UNIT_ASSERT_DOUBLES_EQUAL(clusters->CalcDistance(first, second), reference->CalcDistance(firstFloat, secondFloat), 1e-6);

            UNIT_ASSERT(clusters->SetClusters({first, second}));
            UNIT_ASSERT(reference->SetClusters({firstFloat, secondFloat}));
            UNIT_ASSERT_VALUES_EQUAL(clusters->FindCluster(second), reference->FindCluster(secondFloat));
            std::vector<std::pair<ui32, double>> nearest, expected;
            clusters->FindClusters(second, nearest, 2, 0);
            reference->FindClusters(secondFloat, expected, 2, 0);
            UNIT_ASSERT_VALUES_EQUAL(nearest.size(), expected.size());
            for (size_t i = 0; i < nearest.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(nearest[i].first, expected[i].first);
                UNIT_ASSERT_DOUBLES_EQUAL(nearest[i].second, expected[i].second, 1e-6);
            }

            UNIT_ASSERT(clusters->SetClusters({clusters->GetEmptyRow()}));
            UNIT_ASSERT(reference->SetClusters({reference->GetEmptyRow()}));
            // Weighted sums exceed the FP8 range; the centroid remains fractional.
            clusters->AggregateToCluster(0, first, 300000);
            clusters->AggregateToCluster(0, second, 100000);
            reference->AggregateToCluster(0, firstFloat, 300000);
            reference->AggregateToCluster(0, secondFloat, 100000);
            UNIT_ASSERT(clusters->NextRound());
            UNIT_ASSERT(reference->NextRound());
            UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusterSizes().front(), 400000);
            const auto centroid = DeserializeVector<T>(clusters->GetClusters().front());
            const auto expectedCentroid = DeserializeVector<float>(reference->GetClusters().front());
            UNIT_ASSERT_VALUES_EQUAL(centroid.size(), expectedCentroid.size());
            for (size_t i = 0; i < centroid.size(); ++i) {
                UNIT_ASSERT_DOUBLES_EQUAL(static_cast<float>(centroid[i]), static_cast<float>(T(expectedCentroid[i])), 1e-6);
            }

            const auto zero = SerializeVector<T>({T(0.0f), T(0.0f)});
            UNIT_ASSERT(clusters->SetClusters({zero}));
            clusters->AggregateToCluster(0, zero);
            UNIT_ASSERT(clusters->NextRound());
            UNIT_ASSERT_VALUES_EQUAL(clusters->GetClusters().front(), zero);
        }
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

    Y_UNIT_TEST(CosineCentroidAggregatesNormalizedFloatVectors) {
        TString error;
        auto clusters = CreateClusters(
            MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2),
            1,
            error);

        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{clusters->GetEmptyRow()}));

        const auto first = SerializeVector<float>({100.0f, 0.0f});
        const auto second = SerializeVector<float>({1.0f, 1.0f});
        clusters->AggregateToCluster(0, TArrayRef<const char>(first.data(), first.size()));
        clusters->AggregateToCluster(0, TArrayRef<const char>(second.data(), second.size()));

        UNIT_ASSERT(clusters->NextRound());
        const auto centroid = DeserializeVector<float>(clusters->GetClusters().front());
        UNIT_ASSERT_VALUES_EQUAL(centroid.size(), 2);
        UNIT_ASSERT_GT(centroid[1], 0.0f);
        const double norm = std::sqrt(
            static_cast<double>(centroid[0]) * static_cast<double>(centroid[0]) +
            static_cast<double>(centroid[1]) * static_cast<double>(centroid[1]));
        UNIT_ASSERT_DOUBLES_EQUAL(norm, 1.0, 1e-6);
        UNIT_ASSERT_DOUBLES_EQUAL(
            static_cast<double>(centroid[0]) / static_cast<double>(centroid[1]),
            1.0 + std::sqrt(2.0),
            1e-4);
    }

    Y_UNIT_TEST(CosineCentroidKeepsDirectionForInt8Vectors) {
        TString error;
        auto clusters = CreateClusters(
            MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT8, 2),
            1,
            error);

        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{clusters->GetEmptyRow()}));

        const auto first = SerializeVector<i8>({100, 0});
        const auto second = SerializeVector<i8>({1, 1});
        clusters->AggregateToCluster(0, TArrayRef<const char>(first.data(), first.size()));
        clusters->AggregateToCluster(0, TArrayRef<const char>(second.data(), second.size()));

        UNIT_ASSERT(clusters->NextRound());
        const auto centroid = DeserializeVector<i8>(clusters->GetClusters().front());
        UNIT_ASSERT_VALUES_EQUAL(centroid.size(), 2);
        UNIT_ASSERT_UNEQUAL(centroid[1], 0);
        const auto ratio = static_cast<double>(centroid[0]) / static_cast<double>(centroid[1]);
        UNIT_ASSERT_VALUES_EQUAL(centroid[0], 127);
        UNIT_ASSERT_GT(ratio, 2.0);
        UNIT_ASSERT_LT(ratio, 3.0);
    }

    Y_UNIT_TEST(CosineCentroidUsesNormalizedBitVotes) {
        TString error;
        auto clusters = CreateClusters(
            MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT, 5),
            1,
            error);

        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{clusters->GetEmptyRow()}));

        const auto first = SerializeVector<bool>({true, true, true, true, false});
        const auto second = SerializeVector<bool>({true, false, false, false, true});
        clusters->AggregateToCluster(0, TArrayRef<const char>(first.data(), first.size()));
        clusters->AggregateToCluster(0, TArrayRef<const char>(second.data(), second.size()));

        UNIT_ASSERT(clusters->NextRound());
        const auto centroid = DeserializeVector<bool>(clusters->GetClusters().front());
        UNIT_ASSERT_VALUES_EQUAL(centroid.size(), 5);
        UNIT_ASSERT(centroid[0]);
        UNIT_ASSERT(!centroid[1]);
        UNIT_ASSERT(!centroid[2]);
        UNIT_ASSERT(!centroid[3]);
        UNIT_ASSERT(!centroid[4]);
    }

    Y_UNIT_TEST(FindClustersPrefersLowerClusterNumberOnEqualDistance) {
        TString error;
        auto clusters = CreateClusters(
            MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2),
            1,
            error);

        UNIT_ASSERT_C(clusters, error);
        // 3 equal centroids and 1 different
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{
            SerializeVector<float>({1.0f, 0.0f}),
            SerializeVector<float>({1.0f, 0.0f}),
            SerializeVector<float>({1.0f, 0.0f}),
            SerializeVector<float>({0.0f, 1.0f}),
        }));

        const auto embedding = SerializeVector<float>({2.0f, 0.0f});

        // FindCluster() picks the first of the equally distant clusters,
        // FindClusters() must pick the same one, otherwise rows are distributed
        // between clusters differently during the K-means and the upload passes
        // of the vector index build, which leaves clusters without any rows
        auto single = clusters->FindCluster(embedding);
        UNIT_ASSERT(single);
        UNIT_ASSERT_VALUES_EQUAL(*single, 0u);

        std::vector<std::pair<ui32, double>> found;
        clusters->FindClusters(embedding, found, 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(found[0].first, 0u);

        clusters->FindClusters(embedding, found, 2, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(found[0].first, 0u);
        UNIT_ASSERT_VALUES_EQUAL(found[1].first, 1u);

        // The farthest cluster must still be the last one
        clusters->FindClusters(embedding, found, 4, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(found[3].first, 3u);
    }

    Y_UNIT_TEST(FindClustersClearsResultForInvalidEmbedding) {
        TString error;
        auto clusters = CreateClusters(
            MakeCosineSettings(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2),
            1,
            error);

        UNIT_ASSERT_C(clusters, error);
        UNIT_ASSERT(clusters->SetClusters(TVector<TString>{
            SerializeVector<float>({1.0f, 0.0f}),
            SerializeVector<float>({0.0f, 1.0f}),
        }));

        std::vector<std::pair<ui32, double>> found;
        const auto embedding = SerializeVector<float>({1.0f, 0.0f});
        clusters->FindClusters(embedding, found, 2, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 2u);

        // A vector of a wrong dimension must not be assigned to the clusters
        // found for the previously checked vector
        const auto invalid = SerializeVector<float>({1.0f, 0.0f, 1.0f});
        clusters->FindClusters(invalid, found, 2, 0);
        UNIT_ASSERT_VALUES_EQUAL(found.size(), 0u);
    }

    Y_UNIT_TEST(ComputeOptimalClustersBasic) {
        // L=1: C = sqrt(T * P * N) = sqrt(10 * 1 * 10000) = sqrt(100000) ≈ 316
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(1, 10, 10000, 1.0), 316);

        // L=2: C = ((2 * 10 * 1 * 10000) / (1 + 10))^(1/3) = (200000/11)^(1/3) ≈ 26.3 → 26
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(2, 10, 10000, 1.0), 26);

        // L=3: C = ((3 * 10 * 1 * 10000) / (1 + 20))^(1/4) = (300000/21)^(1/4) ≈ 10.9 → 11
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(3, 10, 10000, 1.0), 11);
    }

    Y_UNIT_TEST(ComputeOptimalClustersWithOverlap) {
        // Overlap: L=1, T=4, P=2.5, N=10000: C = sqrt(4 * 2.5 * 10000) = sqrt(100000) ≈ 316
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(1, 4, 10000, 2.5), 316);

        // Overlap: L=2, T=4, P=2.5, N=10000: C = ((2*4*2.5*10000)/(1+4))^(1/3) = (200000/5)^(1/3) = 40000^(1/3) ≈ 34.2 → 34
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(2, 4, 10000, 2.5), 34);
    }

    Y_UNIT_TEST(ComputeOptimalClustersEdgeCases) {
        // L=1, T=10, N=1, P=1: C = sqrt(10) ≈ 3.16 → 3
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(1, 10, 1, 1.0), 3);

        // L=5, T=10, N=1, P=1: very small, clamped to 2u(2)
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(5, 10, 1, 1.0), 2);

        // Clamped to MaxClusters(2048) when result > 2048
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(1, 10, 1000000000, 1.0), 2048);

        // rowCount = 0: division by zero gives 0 → clamped to 2u
        UNIT_ASSERT_VALUES_EQUAL(ComputeOptimalClusters(1, 10, 0, 1.0), 2);
    }

    Y_UNIT_TEST(ComputeEfficiencyScoreBasic) {
        // S = C + C*T*(L-1) + T*N*P/(C^L)
        // L=1, C=100, T=10, N=1000, P=1: S = 100 + 0 + 10000/100 = 200
        UNIT_ASSERT_DOUBLES_EQUAL(ComputeEfficiencyScore(1, 100, 10, 1000, 1.0), 200.0, 0.001);

        // L=2, C=100, T=10, N=1000, P=1: S = 100 + 1000 + 10000/10000 = 1101
        UNIT_ASSERT_DOUBLES_EQUAL(ComputeEfficiencyScore(2, 100, 10, 1000, 1.0), 1101.0, 0.001);

        // L=1 with overlap: T=4, P=2.5: S = 100 + 0 + 4*1000*2.5/100 = 200
        UNIT_ASSERT_DOUBLES_EQUAL(ComputeEfficiencyScore(1, 100, 4, 1000, 2.5), 200.0, 0.001);
    }

    Y_UNIT_TEST(ComputeEfficiencyScoreMatchesWikiExamples) {
        // Wiki: N=485859, L=2, T=10 -> C=96 (rounded), S=1583
        ui64 c = ComputeOptimalClusters(2, 10, 485859, 1.0);
        UNIT_ASSERT_VALUES_EQUAL(c, 96);
        double score = ComputeEfficiencyScore(2, c, 10, 485859, 1.0);
        // S = 96 + 960 + 4858590/9216 = 1056 + 527.26... = 1583.26...
        UNIT_ASSERT_DOUBLES_EQUAL(score, 1583.26, 0.1);
    }

    Y_UNIT_TEST(AutoSelectKMeansNoneSpecified) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        // rowCount < 100 → levels=1, clusters=2u(2)
        AutoSelectKMeansSettings(settings, 50);
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 2);
        UNIT_ASSERT(ValidateSettings(settings, error));

        settings.clear_levels();
        settings.clear_clusters();

        // rowCount = 99 → levels=1, clusters=2
        AutoSelectKMeansSettings(settings, 99);
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 2);
        UNIT_ASSERT(ValidateSettings(settings, error));

        settings.clear_levels();
        settings.clear_clusters();

        // rowCount = 100 → should auto-select (≥ threshold)
        AutoSelectKMeansSettings(settings, 100);
        UNIT_ASSERT(settings.levels() >= 1);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansMissingLevels) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_clusters(50);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT(settings.has_levels() && settings.levels() >= 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 50);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansMissingClusters) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_levels(2);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 2);
        UNIT_ASSERT(settings.has_clusters() && settings.clusters() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansBothSpecified) {
        Ydb::Table::KMeansTreeSettings settings;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_levels(3);
        settings.set_clusters(50);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 3);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 50);
    }

    Y_UNIT_TEST(AutoSelectKMeansWithOverlap) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_overlap_clusters(3);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT(settings.levels() >= 1);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectOverlapEnabledForLargeDataset) {
        // N=100000: without overlap T=10,P=1 → L=2, so overlap should be auto-enabled.
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT(settings.has_overlap_clusters());
        UNIT_ASSERT_VALUES_EQUAL(settings.overlap_clusters(), 3u);
        UNIT_ASSERT(settings.has_overlap_ratio());
        UNIT_ASSERT_DOUBLES_EQUAL(settings.overlap_ratio(), 1.2, 1e-9);
        UNIT_ASSERT(settings.levels() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectOverlapDisabledForSmallDataset) {
        // N=10000: without overlap T=10,P=1 → L=1 (S < 1500), so overlap should NOT be auto-enabled.
        // S(L=1) = 2*sqrt(10*10000) = 2*316 = 632 < 1500.
        Ydb::Table::KMeansTreeSettings settings;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        AutoSelectKMeansSettings(settings, 10000);
        UNIT_ASSERT(!settings.has_overlap_clusters());
        UNIT_ASSERT(!settings.has_overlap_ratio());
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1u);
    }

    Y_UNIT_TEST(AutoSelectOverlapUserSpecifiedPreserved) {
        // User sets overlap_clusters=2 → must not be overwritten; only overlap_ratio is auto-set.
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_overlap_clusters(2);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.overlap_clusters(), 2u);
        UNIT_ASSERT(settings.has_overlap_ratio());
        UNIT_ASSERT_DOUBLES_EQUAL(settings.overlap_ratio(), 1.2, 1e-9);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectOverlapUserRatioPreserved) {
        // User sets both overlap_clusters=3 and overlap_ratio=1.5 → neither should be overwritten.
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_overlap_clusters(3);
        settings.set_overlap_ratio(1.5);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.overlap_clusters(), 3u);
        UNIT_ASSERT_DOUBLES_EQUAL(settings.overlap_ratio(), 1.5, 1e-9);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectOverlapRatioNotSetWhenOverlapDisabled) {
        // overlap_clusters=1 → overlap is disabled, overlap_ratio must not be auto-set.
        Ydb::Table::KMeansTreeSettings settings;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);
        settings.set_overlap_clusters(1);

        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.overlap_clusters(), 1u);
        UNIT_ASSERT(!settings.has_overlap_ratio());
    }

    Y_UNIT_TEST(AutoSelectOverlapPrefixedSmallEffectiveN) {
        // isPrefixed=true, rowCount=1000000 → effectiveN = sqrt(1000000) = 1000.
        // With effectiveN=1000: S(L=1) = 2*sqrt(10000) = 200 < 1500 → L=1 → no overlap.
        Ydb::Table::KMeansTreeSettings settings;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        AutoSelectKMeansSettings(settings, 1000000, true);
        UNIT_ASSERT(!settings.has_overlap_clusters());
        UNIT_ASSERT(!settings.has_overlap_ratio());
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1u);
    }

    Y_UNIT_TEST(AutoSelectKMeansPrefixed) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        // rowCount = 1000000 with prefixed → N = sqrt(1000000) = 1000
        // non-prefixed with N=1000000 → C clamped to 2048
        // prefixed with N=1000 → C ≈ 100
        AutoSelectKMeansSettings(settings, 1000000, true);
        UNIT_ASSERT(settings.levels() >= 1);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(settings.clusters() < 500);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansLargeRowCount) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        AutoSelectKMeansSettings(settings, 1000000000);
        UNIT_ASSERT(settings.levels() >= 1 && settings.levels() <= 16);
        UNIT_ASSERT(settings.clusters() >= 2 && settings.clusters() <= 2048);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansZeroRowCount) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        AutoSelectKMeansSettings(settings, 0);
        UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(NeedsVectorSettingsAutoSelect) {
        Ydb::Table::VectorIndexSettings settings;

        UNIT_ASSERT(NeedsVectorSettingsAutoSelect(settings));

        settings.set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        UNIT_ASSERT(NeedsVectorSettingsAutoSelect(settings));

        settings.set_vector_dimension(128);
        UNIT_ASSERT(!NeedsVectorSettingsAutoSelect(settings));
    }

    Y_UNIT_TEST(AutoSelectVectorSettings) {
        Ydb::Table::VectorIndexSettings settings;
        settings.set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);

        UNIT_ASSERT(!AutoSelectVectorSettings(settings, TStringBuf()));

        auto embedding = SerializeVector<float>({1.0f, 2.0f, 3.0f, 4.0f});
        UNIT_ASSERT(AutoSelectVectorSettings(settings, embedding));
        UNIT_ASSERT_VALUES_EQUAL(settings.vector_type(), Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        UNIT_ASSERT_VALUES_EQUAL(settings.vector_dimension(), 4);

        settings.set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
        settings.clear_vector_dimension();
        auto uint8embedding = SerializeVector<ui8>({10, 20, 30});
        UNIT_ASSERT(AutoSelectVectorSettings(settings, uint8embedding));
        UNIT_ASSERT_VALUES_EQUAL(settings.vector_type(), Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8);
        UNIT_ASSERT_VALUES_EQUAL(settings.vector_dimension(), 3);
    }

    Y_UNIT_TEST(AutoSelectKMeansClampByVectorDimension) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        // Large dimension: max clusters = 4M / 16384 = 256
        settings.mutable_settings()->set_vector_dimension(16384);

        // Large row count would normally select clusters >= 257 (sqrt(10*1M)=3162, clamped to 2048)
        // But vector_dimension constraint caps at 256
        AutoSelectKMeansSettings(settings, 1000000);
        UNIT_ASSERT(settings.clusters() <= 256);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansClampByPowLevels) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(4);

        // Only levels specified → auto-select clusters. High levels cap clusters tighter.
        // For levels=4: clusters <= 2^(30/4) ≈ 181
        settings.set_levels(4);
        AutoSelectKMeansSettings(settings, 100000000);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));

        // Reset, levels=6: clusters <= 2^(30/6) = 2^5 = 32
        settings.clear_clusters();
        settings.set_levels(6);
        AutoSelectKMeansSettings(settings, 100000000);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(settings.clusters() <= 32);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansClampBothMissing) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(16384);

        // Both levels and clusters missing → auto-select should respect vector_dimension cap
        AutoSelectKMeansSettings(settings, 1000000);
        UNIT_ASSERT(settings.clusters() <= 256); // 4M / 16384
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansClampNeverBelow2u) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT);
        // Bit vector with dimension 1: extremely small per-dimension constraint
        settings.mutable_settings()->set_vector_dimension(1);

        // Both missing → clamp should not dip below 2u
        AutoSelectKMeansSettings(settings, 100);
        UNIT_ASSERT(settings.clusters() >= 2);
        UNIT_ASSERT(ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(AutoSelectKMeansUserClustersNotClamped) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(16384);
        // User-specified clusters, even if exceeding vector_dimension constraint
        settings.set_clusters(500);

        // User-specified clusters should NOT be clamped
        AutoSelectKMeansSettings(settings, 100000);
        UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 500);
        // But ValidateSettings will catch the violation
        UNIT_ASSERT(!ValidateSettings(settings, error));
    }

    Y_UNIT_TEST(ComputeAdaptiveKSmallPrefix) {
        // Small prefix (< 100 rows) should return 2u
        UNIT_ASSERT_VALUES_EQUAL(ComputeAdaptiveK(10, 1, 1, 100), 2u);
        UNIT_ASSERT_VALUES_EQUAL(ComputeAdaptiveK(50, 2, 1, 500), 2u);
        UNIT_ASSERT_VALUES_EQUAL(ComputeAdaptiveK(99, 1, 1, 100), 2u);
    }

    Y_UNIT_TEST(ComputeAdaptiveKModeratePrefix) {
        // Moderate prefix should return K between 2u and maxK
        ui32 k = ComputeAdaptiveK(10000, 1, 1, 500);
        UNIT_ASSERT_GE(k, 2u);
        UNIT_ASSERT_LE(k, 500u);
    }

    Y_UNIT_TEST(ComputeAdaptiveKLargePrefix) {
        // Large prefix should return larger K
        ui32 kSmall = ComputeAdaptiveK(1000, 1, 1, 500);
        ui32 kLarge = ComputeAdaptiveK(1000000, 1, 1, 500);
        UNIT_ASSERT_GE(kLarge, kSmall);
        UNIT_ASSERT_LE(kLarge, 500u);
    }

    Y_UNIT_TEST(ComputeAdaptiveKRespectsMaxClusters) {
        // Result should never exceed maxClusters
        ui32 k = ComputeAdaptiveK(10000000, 1, 1, 10);
        UNIT_ASSERT_LE(k, 10u);
        UNIT_ASSERT_GE(k, 2u);
    }

    Y_UNIT_TEST(ComputeAdaptiveKNeverBelow2u) {
        // Result should never go below 2u (when maxK >= 2u)
        ui32 k = ComputeAdaptiveK(100, 1, 1, 500);
        UNIT_ASSERT_GE(k, 2u);
    }

    Y_UNIT_TEST(ComputeAdaptiveKWithOverlap) {
        // With overlap_clusters > 1, search width changes
        ui32 kNoOverlap = ComputeAdaptiveK(100000, 2, 1, 500);
        ui32 kOverlap = ComputeAdaptiveK(100000, 2, 4, 500);
        // Both should be valid
        UNIT_ASSERT_GE(kNoOverlap, 2u);
        UNIT_ASSERT_GE(kOverlap, 2u);
        UNIT_ASSERT_LE(kNoOverlap, 500u);
        UNIT_ASSERT_LE(kOverlap, 500u);
    }

    Y_UNIT_TEST(FillSettingAutoupdate) {
        for (const auto& [value, expected] : TVector<std::pair<TString, bool>>{
                 {"true", true}, {"false", false}, {"1", true}, {"0", false}, {"TRUE", true}, {"FALSE", false}}) {
            Ydb::Table::KMeansTreeSettings settings;
            TString error;
            UNIT_ASSERT_C(FillSetting(settings, "autoupdate", value, error), error);
            UNIT_ASSERT(settings.has_autoupdate());
            UNIT_ASSERT_VALUES_EQUAL(settings.autoupdate(), expected);
        }

        Ydb::Table::KMeansTreeSettings settings;
        TString error;
        UNIT_ASSERT(!FillSetting(settings, "autoupdate", "maybe", error));
        UNIT_ASSERT_VALUES_EQUAL(error, "Invalid bool value for autoupdate: maybe");
    }

    Y_UNIT_TEST(FillSettingAdaptiveClusters) {
        Ydb::Table::KMeansTreeSettings settings;
        TString error;

        UNIT_ASSERT(FillSetting(settings, "adaptive_clusters", "true", error));
        UNIT_ASSERT(settings.adaptive_clusters());

        settings.Clear();
        UNIT_ASSERT(FillSetting(settings, "adaptive_clusters", "false", error));
        UNIT_ASSERT(!settings.adaptive_clusters());

        settings.Clear();
        UNIT_ASSERT(FillSetting(settings, "adaptive_clusters", "1", error));
        UNIT_ASSERT(settings.adaptive_clusters());

        settings.Clear();
        UNIT_ASSERT(!FillSetting(settings, "adaptive_clusters", "maybe", error));
        UNIT_ASSERT(!error.empty());
    }
}

}
