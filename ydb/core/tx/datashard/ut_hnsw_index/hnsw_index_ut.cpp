#include <ydb/core/tx/datashard/hnsw/journal.h>
#include <ydb/core/tx/datashard/hnsw_index/hnsw_index.h>
#include <ydb/core/tx/datashard/hnsw_index/hnsw_memory_tracker.h>
#include <ydb/core/tx/datashard/hnsw/serialization.h>

#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/library/yql/udfs/common/knn/knn-distance.h>
#include <ydb/library/yql/udfs/common/knn/knn-serializer-shared.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/dot_product/dot_product.h>
#include <library/cpp/dot_product/dot_product_avx2.h>
#include <library/cpp/dot_product/dot_product_simple.h>
#include <library/cpp/dot_product/dot_product_sse.h>
#include <util/generic/array_ref.h>
#include <util/generic/scope.h>
#include <util/system/cpu_id.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wsign-compare"
#pragma clang diagnostic ignored "-Wunused-parameter"
#pragma clang diagnostic ignored "-Wunused-but-set-variable"
#include <ydb/library/nmslib/include/method/hnsw.h>
#include <ydb/library/nmslib/include/method/hnsw_distfunc_opt_impl_inline.h>
#include <ydb/library/nmslib/include/space/space_lp.h>
#pragma clang diagnostic pop

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/generic/yexception.h>
#include <util/random/fast.h>

#include <ydb/library/nmslib/include/logging.h>

#include <atomic>
#include <array>
#include <barrier>
#include <cmath>
#include <limits>
#include <sstream>
#include <thread>

namespace NKikimr::NDataShard {

    namespace {

        TString SerializeFloatVector(TConstArrayRef<float> values) {
            TString result;
            TStringOutput output(result);
            NKnnVectorSerialization::TSerializer<float> serializer(&output);
            for (const auto& value : values) {
                serializer.HandleElement(value);
            }
            serializer.Finish();
            return result;
        }

        TString RandomFloatVector(TFastRng<ui64>& rng, ui32 dimensions) {
            TString result;
            TStringOutput output(result);
            NKnnVectorSerialization::TSerializer<float> serializer(&output);
            for (ui32 i = 0; i < dimensions; ++i) {
                serializer.HandleElement(static_cast<float>(rng.GenRandReal1()) * 2.0f - 1.0f);
            }
            serializer.Finish();
            return result;
        }

        Ydb::Table::VectorIndexSettings MakeSettings(
            Ydb::Table::VectorIndexSettings::Metric metric,
            Ydb::Table::VectorIndexSettings::VectorType vectorType,
            ui32 dimensions)
        {
            Ydb::Table::VectorIndexSettings settings;
            settings.set_metric(metric);
            settings.set_vector_type(vectorType);
            settings.set_vector_dimension(dimensions);
            return settings;
        }

        TString KeyFor(ui32 i) {
            return "key-" + ToString(i);
        }

        // Returns the set of keys among `numRows` random vectors that are the true
        // (brute-force) top-K nearest neighbors of `target` under `settings`.
        THashSet<TString> BruteForceTopK(
            const Ydb::Table::VectorIndexSettings& settings,
            const std::vector<std::pair<TString, TString>>& keysAndVectors,
            const TString& target,
            size_t k)
        {
            TString error;
            auto clusters = NKMeans::CreateClusters(settings, 0, error);
            UNIT_ASSERT_C(clusters, error);

            std::vector<std::pair<double, TString>> distances;
            distances.reserve(keysAndVectors.size());
            for (const auto& [key, vec] : keysAndVectors) {
                distances.emplace_back(clusters->CalcDistance(vec, target), key);
            }
            Sort(distances.begin(), distances.end());

            THashSet<TString> result;
            for (size_t i = 0; i < Min(k, distances.size()); ++i) {
                result.insert(distances[i].second);
            }
            return result;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(THnswIndexTest) {
        Y_UNIT_TEST(InnerProductRankingSurvivesUnchangedUpsert) {
#if defined(_sse2_) && (defined(_x86_64_) || defined(_i386_))
            const auto saved = NDotProductImpl::DotProductFloatImpl;
            Y_DEFER { NDotProductImpl::DotProductFloatImpl = saved; };
            NDotProductImpl::DotProductFloatImpl = &DotProductSse;
#endif

            std::array<float, 32> target, cancellation{}, alternative{};
            target.fill(1.0f);
            cancellation[0] = cancellation[8] = 16777216.0f;
            cancellation[4] = cancellation[12] = -16777216.0f;
            cancellation[16] = 1.0f;
            alternative[0] = 0.5f;
            const auto query = SerializeFloatVector(target);
            const auto embedding = SerializeFloatVector(cancellation);
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, target.size());

            TString error;
            auto index = THnswIndex::Build(settings, {{"cancellation", embedding}, {"alternative", SerializeFloatVector(alternative)}},
                1_MB, error);
            UNIT_ASSERT_C(index, error);
            const auto before = index->Search(query, 2);
            UNIT_ASSERT(before.Covered);
            UNIT_ASSERT_VALUES_EQUAL(before.Results.size(), 2u);
            UNIT_ASSERT(index->Upsert("cancellation", embedding, {10, 0}));
            const auto after = index->Search(query, 2, {10, 0});
            UNIT_ASSERT(after.Covered);
            UNIT_ASSERT_VALUES_EQUAL(after.Results, before.Results);
            const auto best = index->Search(query, 1, {10, 0});
            UNIT_ASSERT(best.Covered);
            UNIT_ASSERT_VALUES_EQUAL(best.Results.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(best.Results.front().first, before.Results.front().first);
        }

        Y_UNIT_TEST(InnerProductSimdTailsSurviveSnapshotRoundTrip) {
            // The test runner normally disables AVX dispatch. Exercise both kernels
            // in this forked subtest and restore the process-local dispatcher.
            const auto saved = NDotProductImpl::DotProductFloatImpl;
            Y_DEFER { NDotProductImpl::DotProductFloatImpl = saved; };
            std::vector<decltype(NDotProductImpl::DotProductFloatImpl)> kernels{&DotProductSimple, saved};
            if (NX86::HaveAVX2() && NX86::HaveFMA()) {
                kernels.push_back(&DotProductAvx2);
            }
            for (auto kernel : kernels) {
                NDotProductImpl::DotProductFloatImpl = kernel;
                for (const ui32 dimension : {1, 3, 4, 7, 8, 15, 16, 31, 32, 199, 200, 201, 257}) {
                    TFastRng<ui64> rng(42);
                    auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT,
                        Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimension);
                    settings.set_m(4);
                    std::vector<std::pair<TString, TString>> rows;
                    for (ui32 i = 0; i < 16; ++i) {
                        rows.emplace_back(KeyFor(i), RandomFloatVector(rng, dimension));
                    }
                    const auto target = RandomFloatVector(rng, dimension);
                    THashMap<TString, double> expected;
                    for (const auto& [key, vector] : rows) {
                        double distance = 0;
                        for (ui32 d = 0; d < dimension; ++d) {
                            float lhs, rhs;
                            std::memcpy(&lhs, vector.data() + d * sizeof(float), sizeof(float));
                            std::memcpy(&rhs, target.data() + d * sizeof(float), sizeof(float));
                            distance -= static_cast<double>(lhs) * rhs;
                        }
                        expected.emplace(key, distance);
                    }
                    TString error;
                    auto original = THnswIndex::Build(settings, rows, 1_MB, error);
                    UNIT_ASSERT_C(original, error);
                    std::ostringstream out(std::ios::binary);
                    original->SaveGraph(out);
                    std::istringstream in(out.str(), std::ios::binary);
                    auto restored = THnswIndex::LoadGraph(in, settings, 1_MB, error);
                    UNIT_ASSERT_C(restored, error);
                    for (const auto* index : {original.get(), restored.get()}) {
                        const auto result = index->Search(target, rows.size(), TRowVersion::Max(), 32);
                        UNIT_ASSERT(result.Covered);
                        UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), rows.size());
                        for (const auto& [key, distance] : result.Results) {
                            UNIT_ASSERT_DOUBLES_EQUAL_C(distance, expected.at(key), 1e-4,
                                "dimension=" << dimension << " key=" << key);
                        }
                    }
                }
            }
        }

        Y_UNIT_TEST(EuclideanSimdTailsSurviveSnapshotRoundTrip) {
            for (const ui32 dimension : {1, 3, 4, 7, 8, 15, 16, 31, 32, 191, 192, 193, 257}) {
                TFastRng<ui64> rng(42);
                auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                    Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimension);
                settings.set_m(4);
                std::vector<std::pair<TString, TString>> rows;
                for (ui32 i = 0; i < 16; ++i) {
                    rows.emplace_back(KeyFor(i), RandomFloatVector(rng, dimension));
                }
                const auto target = RandomFloatVector(rng, dimension);
                THashMap<TString, double> expected;
                for (const auto& [key, vector] : rows) {
                    double distance = 0;
                    for (ui32 d = 0; d < dimension; ++d) {
                        float lhs, rhs;
                        std::memcpy(&lhs, vector.data() + d * sizeof(float), sizeof(float));
                        std::memcpy(&rhs, target.data() + d * sizeof(float), sizeof(float));
                        const double delta = static_cast<double>(lhs) - rhs;
                        distance += delta * delta;
                    }
                    expected.emplace(key, std::sqrt(distance));
                }
                TString error;
                auto original = THnswIndex::Build(settings, rows, 1_MB, error);
                UNIT_ASSERT_C(original, error);
                std::ostringstream out(std::ios::binary);
                original->SaveGraph(out);
                std::istringstream in(out.str(), std::ios::binary);
                auto restored = THnswIndex::LoadGraph(in, settings, 1_MB, error);
                UNIT_ASSERT_C(restored, error);
                for (const auto* index : {original.get(), restored.get()}) {
                    const auto result = index->Search(target, rows.size(), TRowVersion::Max(), 32);
                    UNIT_ASSERT(result.Covered);
                    UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), rows.size());
                    for (const auto& [key, distance] : result.Results) {
                        UNIT_ASSERT_DOUBLES_EQUAL_C(distance, expected.at(key), 1e-3,
                            "dimension=" << dimension << " key=" << key);
                    }
                }
            }
        }

        Y_UNIT_TEST(PortableL2KernelHandlesUnalignedVectorsAndTails) {
            for (size_t dimension : {0u, 1u, 3u, 4u, 7u, 8u, 15u, 16u, 31u, 32u, 199u, 200u, 257u}) {
                std::vector<float> lhs(dimension + 2, 1000000), rhs(dimension + 2, -1000000);
                double expected = 0;
                for (size_t i = 0; i < dimension; ++i) {
                    lhs[i + 1] = float(i % 17) * 0.25f;
                    rhs[i + 1] = float(i % 23) * -0.125f;
                    const double delta = double(lhs[i + 1]) - rhs[i + 1];
                    expected += delta * delta;
                }
                alignas(32) float scratch[8];
                const auto actual = similarity::L2SqrExt(lhs.data() + 1, rhs.data() + 1, dimension, scratch);
                UNIT_ASSERT_DOUBLES_EQUAL_C(actual, expected, expected * 1e-6 + 1e-5, dimension);
            }
        }

        Y_UNIT_TEST(LosslessByteL2RejectsNonfiniteAndOutOfRangeValues) {
            for (float value : {std::numeric_limits<float>::quiet_NaN(),
                    std::numeric_limits<float>::infinity(), -std::numeric_limits<float>::infinity(),
                    -0.25f, 255.25f, 256.0f}) {
                // A single node avoids comparing nonfinite distances during construction.
                similarity::SpaceLp<float> space(2);
                similarity::Object object(0, -1, sizeof(value), &value);
                similarity::ObjectVector objects{&object};
                similarity::Hnsw<float> index(false, space, objects);
                index.CreateIndex(similarity::AnyParams(std::vector<std::string>{"indexThreadQty=1"}));
                UNIT_ASSERT(!index.EnableLosslessL2Bytes());
            }
        }

        Y_UNIT_TEST(LosslessByteL2Eligibility) {
            for (const float special : {0.0f, 0.5f, -1.0f, 256.0f}) {
                similarity::SpaceLp<float> space(2);
                std::vector<std::unique_ptr<similarity::Object>> owners;
                similarity::ObjectVector objects;
                for (int i = 0; i < 8; ++i) {
                    const float values[] = {float(i), special};
                    owners.push_back(std::make_unique<similarity::Object>(i, -1, sizeof(values), values));
                    objects.push_back(owners.back().get());
                }
                similarity::Hnsw<float> index(false, space, objects);
                index.CreateIndex(similarity::AnyParams(std::vector<std::string>{
                    "M=4", "efConstruction=16", "indexThreadQty=1"}));
                UNIT_ASSERT_VALUES_EQUAL(index.EnableLosslessL2Bytes(), special == 0 && NX86::HaveAVX2());
            }
        }

        Y_UNIT_TEST(LosslessByteL2TailsFallbackAndSnapshotRoundTrip) {
            const auto serialize = [](const std::vector<float>& values) {
                TString result;
                TStringOutput output(result);
                NKnnVectorSerialization::TSerializer<float> serializer(&output);
                for (float value : values) {
                    serializer.HandleElement(value);
                }
                serializer.Finish();
                return result;
            };
            for (const ui32 dimension : {1, 3, 7, 8, 15, 16, 31, 32, 63, 64, 65, 127, 128, 191, 192, 193, 255, 256, 257, 513}) {
                for (const bool fractionalGraph : {false, true}) {
                    auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                        Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimension);
                    settings.set_m(4);
                    std::vector<std::vector<float>> vectors;
                    std::vector<std::pair<TString, TString>> rows;
                    for (ui32 i = 0; i < 16; ++i) {
                        auto& values = vectors.emplace_back(dimension);
                        for (ui32 d = 0; d < dimension; ++d) {
                            values[d] = i == 0 ? 0 : i == 1 ? 255 : (i * 13 + d * 17) % 256;
                        }
                        if (fractionalGraph && i == 15) {
                            values[dimension / 2] += 0.5f;
                        }
                        rows.emplace_back(KeyFor(i), serialize(values));
                    }
                    TString error;
                    auto original = THnswIndex::Build(settings, rows, 1_MB, error);
                    UNIT_ASSERT_C(original, error);
                    std::ostringstream out(std::ios::binary);
                    original->SaveGraph(out);
                    std::istringstream in(out.str(), std::ios::binary);
                    auto restored = THnswIndex::LoadGraph(in, settings, 1_MB, error);
                    UNIT_ASSERT_C(restored, error);
                    for (const float queryValue : {0.0f, 255.0f, 0.25f, -0.5f, 256.0f}) {
                        const auto target = serialize(std::vector<float>(dimension, queryValue));
                        THashMap<TString, double> expected;
                        for (ui32 i = 0; i < vectors.size(); ++i) {
                            double distance = 0;
                            for (float value : vectors[i]) {
                                const double delta = double(value) - queryValue;
                                distance += delta * delta;
                            }
                            expected.emplace(KeyFor(i), std::sqrt(distance));
                        }
                        for (const auto* index : {original.get(), restored.get()}) {
                            for (const ui32 ef : {32, 1000}) {
                                const auto result = index->Search(target, rows.size(), TRowVersion::Max(), ef);
                                UNIT_ASSERT(result.Covered);
                                UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), rows.size());
                                for (const auto& [key, distance] : result.Results) {
                                    UNIT_ASSERT_DOUBLES_EQUAL_C(distance, expected.at(key),
                                        expected.at(key) * 1e-6 + 1e-5, "dimension=" << dimension << " key=" << key);
                                }
                            }
                        }
                    }
                }
            }
        }

        Y_UNIT_TEST(LongByteL2KeepsPrecisionThroughTraversalAndJournalMerge) {
            constexpr ui32 dimension = 65536;
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimension);
            const auto vector = [](ui32 count, float fill, float last) {
                TString serialized;
                TStringOutput output(serialized);
                NKnnVectorSerialization::TSerializer<float> serializer(&output);
                for (ui32 i = 0; i + 1 < count; ++i) {
                    serializer.HandleElement(fill);
                }
                serializer.HandleElement(last);
                serializer.Finish();
                return serialized;
            };
            const auto target = vector(dimension, 0, 0);
            const auto near = vector(dimension, 254, 0);
            const auto far = vector(dimension, 254, 1);
            const auto maxDistance = vector(dimension, 255, 255);
            const std::vector<std::pair<TString, TString>> rows{
                {"a-far", far}, {"b-max", maxDistance}, {"z-near", near}};

            TString error;
            auto graph = THnswIndex::Build(settings, rows, 8_MB, error);
            UNIT_ASSERT_C(graph, error);
            std::ostringstream snapshot(std::ios::binary);
            graph->SaveGraph(snapshot);
            std::istringstream input(snapshot.str(), std::ios::binary);
            auto restored = THnswIndex::LoadGraph(input, settings, 8_MB, error);
            UNIT_ASSERT_C(restored, error);
            UNIT_ASSERT_VALUES_EQUAL(restored->EstimatedMemoryBytes(), graph->EstimatedMemoryBytes());
            const size_t keyBytes = rows[0].first.size() + rows[1].first.size() + rows[2].first.size();
            const size_t base = THnswIndex::EstimateMemoryBytes(rows.size(), dimension, 16, keyBytes);
            UNIT_ASSERT_VALUES_EQUAL(graph->EstimatedMemoryBytes(),
                base + (NX86::HaveAVX2() ? rows.size() * dimension : 0));
            for (auto* index : {graph.get(), restored.get()}) {
                const auto all = index->Search(target, rows.size());
                UNIT_ASSERT(all.Covered);
                UNIT_ASSERT_VALUES_EQUAL(all.Results.size(), rows.size());
                UNIT_ASSERT_VALUES_EQUAL(all.Results.back().first, "b-max");
                if (NX86::HaveAVX2()) {
                    UNIT_ASSERT_VALUES_EQUAL(all.Results.back().second, 65280.0f);
                    UNIT_ASSERT_VALUES_EQUAL(all.Results[0].first, "z-near");
                    UNIT_ASSERT_VALUES_EQUAL(all.Results[1].first, "a-far");
                    // These two distances round to the same public float score.
                    UNIT_ASSERT_VALUES_EQUAL(all.Results[0].second, all.Results[1].second);
                    for (const ui32 ef : {32, 1000}) {
                        const auto top = index->Search(target, 1, TRowVersion::Max(), ef);
                        UNIT_ASSERT(top.Covered);
                        UNIT_ASSERT_VALUES_EQUAL(top.Results.size(), 1u);
                        UNIT_ASSERT_VALUES_EQUAL(top.Results.front().first, "z-near");
                    }
                    UNIT_ASSERT(index->Upsert("z-near", near, {10, 0}));
                    const auto afterNoOp = index->Search(target, 1, {10, 0});
                    UNIT_ASSERT(afterNoOp.Covered);
                    UNIT_ASSERT_VALUES_EQUAL(afterNoOp.Results.size(), 1u);
                    UNIT_ASSERT_VALUES_EQUAL(afterNoOp.Results.front().first, "z-near");
                    UNIT_ASSERT(index->Upsert("a-far", vector(dimension, 254, 0.5f), {20, 0}));
                    const auto afterFractional = index->Search(target, 1, {20, 0});
                    UNIT_ASSERT(afterFractional.Covered);
                    UNIT_ASSERT_VALUES_EQUAL(afterFractional.Results.size(), 1u);
                    UNIT_ASSERT_VALUES_EQUAL(afterFractional.Results.front().first, "z-near");
                }
            }

            settings.set_vector_dimension(dimension + 1);
            UNIT_ASSERT(!THnswIndex::Build(settings, rows, 8_MB, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "vector_dimension");
            settings.clear_vector_dimension();
            UNIT_ASSERT(!THnswIndex::Build(settings, {{"key", vector(dimension + 1, 0, 0)}}, 8_MB, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "vector_dimension");
        }

        Y_UNIT_TEST(LosslessByteL2ConcurrentQueries) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 4);
            std::vector<std::pair<TString, TString>> rows;
            for (ui32 i = 0; i < 32; ++i) {
                rows.emplace_back(KeyFor(i), SerializeFloatVector({float(i), 255, 0, 17}));
            }
            TString error;
            auto index = THnswIndex::Build(settings, rows, 1_MB, error);
            UNIT_ASSERT_C(index, error);
            std::atomic<bool> correct = true;
            std::barrier start(8);
            std::vector<std::thread> threads;
            for (ui32 i = 0; i < 8; ++i) {
                threads.emplace_back([&, i] {
                    start.arrive_and_wait();
                    for (ui32 j = 0; j < 32; ++j) {
                        const auto& target = rows[(i + j) % rows.size()];
                        const auto result = index->Search(target.second, 1, TRowVersion::Max(), 32 + i);
                        if (!result.Covered || result.Results.size() != 1
                                || result.Results.front().first != target.first || result.Results.front().second != 0) {
                            correct = false;
                        }
                    }
                });
            }
            for (auto& thread : threads) {
                thread.join();
            }
            UNIT_ASSERT(correct);
        }

        Y_UNIT_TEST(ReportsSqlScoresOnlyForCompatibleKernels) {
            for (const bool euclidean : {false, true}) {
                using TSettings = Ydb::Table::VectorIndexSettings;
                const auto settings = MakeSettings(euclidean ? TSettings::DISTANCE_EUCLIDEAN
                    : TSettings::SIMILARITY_INNER_PRODUCT, TSettings::VECTOR_TYPE_FLOAT, 5);
                const auto first = euclidean ? SerializeFloatVector({5, 6, 7, 8, 9})
                    : SerializeFloatVector({4096, -4096, 0, 0, 1});
                const auto target = euclidean ? SerializeFloatVector({9, 6, 1, 8, 9})
                    : SerializeFloatVector({4096, 4096, 0, 0, 1});
                const auto second = SerializeFloatVector({5, 9, 2, 8, 3});
                const std::vector<std::pair<TString, TString>> rows{{"a", first}, {"b", second}};
                TString error;
                auto index = THnswIndex::Build(settings, rows, 1_MB, error, false, nullptr, std::make_shared<int>(0));
                UNIT_ASSERT_C(index, error);
                const auto result = index->Search(target, 2);
                UNIT_ASSERT(result.Covered);
                UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(result.ScoresMatchSql, !euclidean || NX86::HaveAVX2());
                if (result.ScoresMatchSql) {
                    for (const auto& [key, distance] : result.Results) {
                        const auto& vector = key == "a" ? first : second;
                        const auto expected = euclidean ? KnnDistance<float>::EuclideanDistance(vector, target)
                            : KnnDistance<float>::DotProduct(vector, target);
                        UNIT_ASSERT_VALUES_EQUAL(distance, euclidean ? expected.value() : -expected.value());
                    }
                }
                if (euclidean) {
                    const auto fractional = SerializeFloatVector({0.25f, 0, 0, 0, 0});
                    UNIT_ASSERT(!index->Search(fractional, 2).ScoresMatchSql);
                }
                UNIT_ASSERT(index->Upsert("a", first));
                UNIT_ASSERT(!index->Search(target, 2).ScoresMatchSql);
            }
        }

        Y_UNIT_TEST(LosslessByteL2PreservesVersionedFloatUpdates) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 4);
            const auto low = SerializeFloatVector({0, 0, 0, 0});
            const auto high = SerializeFloatVector({255, 255, 255, 255});
            const auto middle = SerializeFloatVector({200, 200, 200, 200});
            const auto fractional = SerializeFloatVector({0.25f, 0.25f, 0.25f, 0.25f});
            TString error;
            auto original = THnswIndex::Build(settings, {{"a", low}, {"b", high}, {"c", middle}}, 1_MB, error);
            UNIT_ASSERT_C(original, error);
            std::ostringstream out(std::ios::binary);
            original->SaveGraph(out);
            std::istringstream in(out.str(), std::ios::binary);
            auto restored = THnswIndex::LoadGraph(in, settings, 1_MB, error);
            UNIT_ASSERT_C(restored, error);
            auto changes = std::make_shared<THnswIndexChanges>();
            original->SetSnapshot({10, 0}, changes);
            auto view = restored->CreateView({10, 0}, changes);
            UNIT_ASSERT(original->Upsert("a", fractional, {20, 0}));
            original->Erase("b", {30, 0});
            for (const auto* graph : {original.get(), view.get()}) {
                const auto before = graph->Search(high, 1, {15, 0}, 32);
                UNIT_ASSERT(before.Covered);
                UNIT_ASSERT_VALUES_EQUAL(before.Results.front().first, "b");
                UNIT_ASSERT_VALUES_EQUAL(before.Results.front().second, 0);
                const auto after = graph->Search(fractional, 1, {25, 0}, 32);
                UNIT_ASSERT(after.Covered);
                UNIT_ASSERT_VALUES_EQUAL(after.Results.front().first, "a");
                UNIT_ASSERT_VALUES_EQUAL(after.Results.front().second, 0);
                const auto deleted = graph->Search(high, 1, {35, 0}, 32);
                UNIT_ASSERT(deleted.Covered);
                UNIT_ASSERT_VALUES_EQUAL(deleted.Results.front().first, "c");
                UNIT_ASSERT_VALUES_EQUAL(deleted.Results.front().second, 110);
                const auto all = graph->Search(high, 3, {35, 0}, 32);
                UNIT_ASSERT_VALUES_EQUAL(all.Results.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(all.Results.back().first, "a");
                UNIT_ASSERT_DOUBLES_EQUAL(all.Results.back().second, 509.5, 1e-5);
                TString value;
                UNIT_ASSERT(graph->GetVector("a", value, {25, 0}));
                UNIT_ASSERT_VALUES_EQUAL(value, fractional);
            }
        }

        Y_UNIT_TEST(LosslessByteL2MemoryBudget) {
            const size_t base = THnswIndex::EstimateMemoryBytes(2, 4, 16, 2);
            const size_t withBytes = THnswIndex::EstimateMemoryBytes(2, 4, 16, 2, true);
            UNIT_ASSERT_VALUES_EQUAL(withBytes, base + 2 * 4);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(2, 65537, 16, 2, true),
                THnswIndex::EstimateMemoryBytes(2, 65537, 16, 2));
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 4);
            std::vector<std::pair<TString, TString>> rows{{"a", SerializeFloatVector({0, 0, 0, 0})},
                {"b", SerializeFloatVector({255, 255, 255, 255})}};
            TString error;
            auto tightBuild = THnswIndex::Build(settings, rows, base, error);
            UNIT_ASSERT_C(tightBuild, error);
            UNIT_ASSERT_VALUES_EQUAL(tightBuild->EstimatedMemoryBytes(), base);
            auto index = THnswIndex::Build(settings, rows, withBytes, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT_VALUES_EQUAL(index->EstimatedMemoryBytes(), NX86::HaveAVX2() ? withBytes : base);
            std::ostringstream out(std::ios::binary);
            index->SaveGraph(out);
            std::istringstream insufficient(out.str(), std::ios::binary);
            auto floatOnly = THnswIndex::LoadGraph(insufficient, settings, base, error);
            UNIT_ASSERT_C(floatOnly, error);
            UNIT_ASSERT_VALUES_EQUAL(floatOnly->EstimatedMemoryBytes(), base);
            UNIT_ASSERT_VALUES_EQUAL(floatOnly->Search(rows.front().second, 1).Results.front().second, 0);
            std::istringstream sufficient(out.str(), std::ios::binary);
            auto restored = THnswIndex::LoadGraph(sufficient, settings, withBytes, error);
            UNIT_ASSERT_C(restored, error);
            UNIT_ASSERT_VALUES_EQUAL(restored->EstimatedMemoryBytes(), index->EstimatedMemoryBytes());
            std::ostringstream savedAgain(std::ios::binary);
            restored->SaveGraph(savedAgain);
            UNIT_ASSERT_VALUES_EQUAL(savedAgain.str(), out.str());
        }

        Y_UNIT_TEST(OmittedRebuildThresholdUsesDocumentedDefault) {
            Ydb::Table::VectorIndexSettings settings;
            UNIT_ASSERT_VALUES_EQUAL(GetHnswDeltaRows(settings), 10000u);
            settings.set_delta_rows(5);
            UNIT_ASSERT_VALUES_EQUAL(GetHnswDeltaRows(settings), 5u);
        }

        Y_UNIT_TEST(LegacyPercentageIsNotAnAbsoluteRowCount) {
            Ydb::Table::VectorIndexSettings settings;
            // Former field 8 held 5 percent, not a five-row limit.
            UNIT_ASSERT(settings.ParseFromString(TString("\x40\x05", 2)));
            UNIT_ASSERT(!settings.has_delta_rows());
            UNIT_ASSERT_VALUES_EQUAL(GetHnswDeltaRows(settings), 10000u);
            settings.set_delta_rows(0);
            UNIT_ASSERT_VALUES_EQUAL(GetHnswDeltaRows(settings), 0u);
            settings.set_delta_rows(1ULL << 40);
            UNIT_ASSERT_VALUES_EQUAL(GetHnswDeltaRows(settings), 1ULL << 40);
        }

        Y_UNIT_TEST(BuildAndSearchFindsExactNeighborForTinyDataset) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);

            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f})},
                {"b", SerializeFloatVector({0.0f, 1.0f})},
                {"c", SerializeFloatVector({-1.0f, 0.0f})},
                {"d", SerializeFloatVector({0.9f, 0.1f})},
            };

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT_VALUES_EQUAL(index->Size(), data.size());

            auto result = index->Search(SerializeFloatVector({1.0f, 0.0f}), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.Results[0].first, "a");

            TString stored;
            UNIT_ASSERT(index->GetVector("a", stored));
            UNIT_ASSERT_VALUES_EQUAL(stored, data[0].second);
            UNIT_ASSERT(!index->GetVector("missing", stored));
        }

        Y_UNIT_TEST(BuildAndSearchWithCustomParameters) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            settings.set_m(24);
            settings.set_ef_construction(100);

            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f})},
                {"b", SerializeFloatVector({0.0f, 1.0f})},
                {"c", SerializeFloatVector({-1.0f, 0.0f})},
            };

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT_C(index, error);
            auto result = index->Search(SerializeFloatVector({1.0f, 0.0f}), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.Results[0].first, "a");
        }

        Y_UNIT_TEST(MatchesBruteForceTopKAcrossMetrics) {
            const Ydb::Table::VectorIndexSettings::Metric metrics[] = {
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN,
                Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT,
            };

            constexpr ui32 dimensions = 8;
            constexpr size_t numRows = 200;
            constexpr size_t k = 5;

            TFastRng<ui64> rng(42);
            std::vector<std::pair<TString, TString>> data;
            data.reserve(numRows);
            for (size_t i = 0; i < numRows; ++i) {
                data.emplace_back(KeyFor(i), RandomFloatVector(rng, dimensions));
            }
            const TString target = RandomFloatVector(rng, dimensions);

            for (auto metric : metrics) {
                auto settings = MakeSettings(metric, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimensions);

                TString error;
                auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
                UNIT_ASSERT_C(index, error);

                auto result = index->Search(target, k);
                UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), k);

                auto expected = BruteForceTopK(settings, data, target, k);

                // HNSW is approximate; on a small random dataset with default
                // parameters recall should be at (or extremely close to) 100%.
                size_t hits = 0;
                for (const auto& [key, _] : result.Results) {
                    if (expected.contains(key)) {
                        ++hits;
                    }
                }
                UNIT_ASSERT_C(hits >= k - 1, "metric=" << static_cast<int>(metric) << " hits=" << hits << " of " << k);
            }
        }

        Y_UNIT_TEST(FloatEuclideanRankingSurvivesUnchangedUpsert) {
            for (const ui32 dimension : {256u, 257u}) {
                const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                    Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimension);
                const auto query = SerializeFloatVector(std::vector<float>(dimension, 0.0f));
                std::vector<float> withSmallTerms(dimension, 0.0f);
                std::vector<float> alternative(dimension, 0.0f);
                withSmallTerms[0] = alternative[0] = 4096.0f;
                // The old SSE journal kernel loses these unit squares when
                // accumulating them into the same lane as 4096 squared.
                for (size_t i = 4; i < dimension; i += 4) {
                    withSmallTerms[i] = 1.0f;
                }
                alternative[1] = 3.0f;
                const auto embedding = SerializeFloatVector(withSmallTerms);
                const auto otherEmbedding = SerializeFloatVector(alternative);

                TString error;
                auto index = THnswIndex::Build(settings, {{"a", embedding}, {"b", otherEmbedding}}, 1_MB, error);
                UNIT_ASSERT_C(index, error);
                UNIT_ASSERT_VALUES_EQUAL(index->EstimatedMemoryBytes(), index->EstimatedMemoryBytes(false));
                const auto before = index->Search(query, 2);
                UNIT_ASSERT(before.Covered);
                UNIT_ASSERT_VALUES_EQUAL(before.Results.size(), 2u);
                const auto bestBefore = index->Search(query, 1);
                UNIT_ASSERT(bestBefore.Covered);
                UNIT_ASSERT_VALUES_EQUAL(bestBefore.Results.size(), 1u);

                UNIT_ASSERT(index->Upsert("a", embedding, {10, 0}));
                const auto after = index->Search(query, 2, {10, 0});
                UNIT_ASSERT(after.Covered);
                UNIT_ASSERT_VALUES_EQUAL(after.Results, before.Results);
                const auto bestAfter = index->Search(query, 1, {10, 0});
                UNIT_ASSERT(bestAfter.Covered);
                UNIT_ASSERT_VALUES_EQUAL(bestAfter.Results, bestBefore.Results);

                auto emptyGraph = THnswIndex::Build(settings, {}, 1_MB, error, /*allowEmpty=*/true);
                UNIT_ASSERT_C(emptyGraph, error);
                UNIT_ASSERT(emptyGraph->Upsert("a", embedding, {10, 0}));
                UNIT_ASSERT(emptyGraph->Upsert("b", otherEmbedding, {10, 0}));
                const auto journalOnly = emptyGraph->Search(query, 2, {10, 0});
                UNIT_ASSERT(journalOnly.Covered);
                UNIT_ASSERT_VALUES_EQUAL(journalOnly.Results, before.Results);
            }
        }

        Y_UNIT_TEST(EuclideanGraphAndJournalDistancesUseTheSameScale) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const auto target = SerializeFloatVector({0, 0});
            // Squaring changes which source wins both above and below distance 1.
            for (const auto [graphDistance, journalDistance] : {std::pair{2.0f, 3.0f}, std::pair{0.3f, 0.2f}}) {
                TString error;
                auto index = THnswIndex::Build(settings, {
                    {"base", SerializeFloatVector({graphDistance, 0})},
                    {"changed", SerializeFloatVector({10, 0})},
                }, 0, error);
                UNIT_ASSERT_C(index, error);
                index->SetSnapshot({100, 0}, std::make_shared<THnswIndexChanges>());
                UNIT_ASSERT(index->Upsert("changed", SerializeFloatVector({journalDistance, 0}), {120, 0}));

                const auto before = index->Search(target, 1, {119, 0});
                UNIT_ASSERT_VALUES_EQUAL(before.Results.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(before.Results[0].first, "base");
                UNIT_ASSERT_DOUBLES_EQUAL(before.Results[0].second, graphDistance, 1e-5);

                const auto merged = index->Search(target, 2, {120, 0});
                UNIT_ASSERT_VALUES_EQUAL(merged.Results.size(), 2);
                const auto expectedKey = graphDistance < journalDistance ? "base" : "changed";
                UNIT_ASSERT_VALUES_EQUAL(merged.Results[0].first, expectedKey);
                UNIT_ASSERT_DOUBLES_EQUAL(merged.Results[0].second, Min(graphDistance, journalDistance), 1e-5);
                UNIT_ASSERT_DOUBLES_EQUAL(merged.Results[1].second, Max(graphDistance, journalDistance), 1e-5);
                const auto nearest = index->Search(target, 1, {120, 0});
                UNIT_ASSERT_VALUES_EQUAL(nearest.Results.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(nearest.Results[0].first, expectedKey);
            }
        }

        Y_UNIT_TEST(RequestedCandidatesExpandSearchBreadth) {
            constexpr ui32 dimensions = 8;
            constexpr size_t count = 256;
            constexpr size_t requested = 64;
            TFastRng<ui64> rng(42);
            std::vector<std::pair<TString, TString>> data;
            for (size_t i = 0; i < count; ++i) {
                data.emplace_back(KeyFor(i), RandomFloatVector(rng, dimensions));
            }
            const auto target = RandomFloatVector(rng, dimensions);
            for (const auto metric : {
                     Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                     Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN,
                     Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT}) {
                auto settings = MakeSettings(metric,
                                             Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, dimensions);
                settings.set_m(4);
                TString error;
                auto index = THnswIndex::Build(settings, data, 0, error);
                UNIT_ASSERT_C(index, error);
                const auto result = index->Search(target, requested, TRowVersion::Max(), 1);
                UNIT_ASSERT_C(result.Covered, error);
                UNIT_ASSERT_VALUES_EQUAL_C(result.Results.size(), requested, static_cast<int>(metric));
                THashSet<TString> keys;
                for (const auto& [key, distance] : result.Results) {
                    Y_UNUSED(distance);
                    keys.insert(key);
                }
                UNIT_ASSERT_VALUES_EQUAL(keys.size(), requested);
            }
        }

        Y_UNIT_TEST(QueryLocalEfSearchIsConcurrentAndDoesNotMutateTheGraph) {
            TFastRng<ui64> rng(42);
            std::vector<std::pair<TString, TString>> data;
            for (size_t i = 0; i < 256; ++i) {
                data.emplace_back(KeyFor(i), RandomFloatVector(rng, 8));
            }
            const auto target = RandomFloatVector(rng, 8);
            for (const auto metric : {Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                                      Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                      Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN,
                                      Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT}) {
                auto settings = MakeSettings(metric, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 8);
                settings.set_m(4);
                TString error;
                auto index = THnswIndex::Build(settings, data, 0, error);
                UNIT_ASSERT_C(index, error);
                const std::vector<ui32> widths{1, 15, 50, 1000};
                std::vector<THnswSearchResult> coldResults(widths.size());
                std::barrier start(static_cast<std::ptrdiff_t>(widths.size()));
                std::vector<std::thread> firstReaders;
                for (size_t i = 0; i < widths.size(); ++i) {
                    firstReaders.emplace_back([&, i] {
                        start.arrive_and_wait();
                        coldResults[i] = index->Search(target, 64, TRowVersion::Max(), widths[i]);
                    });
                }
                for (auto& reader : firstReaders) {
                    reader.join();
                }
                std::vector<THnswSearchResult> expected;
                for (ui32 width : widths) {
                    expected.push_back(index->Search(target, 64, TRowVersion::Max(), width));
                    UNIT_ASSERT_VALUES_EQUAL(expected.back().Results.size(), 64u);
                }
                for (size_t i = 0; i < widths.size(); ++i) {
                    UNIT_ASSERT(coldResults[i].Covered);
                    UNIT_ASSERT(coldResults[i].Results == expected[i].Results);
                }
                std::atomic<bool> matches{true};
                std::vector<std::thread> readers;
                for (size_t i = 0; i < widths.size(); ++i) {
                    readers.emplace_back([&, i] {
                        for (size_t attempt = 0; attempt < 20; ++attempt) {
                            const auto result = index->Search(target, 64, TRowVersion::Max(), widths[i]);
                            if (!result.Covered || result.Results != expected[i].Results) {
                                matches.store(false);
                            }
                        }
                    });
                }
                for (auto& reader : readers) {
                    reader.join();
                }
                UNIT_ASSERT(matches.load());
                UNIT_ASSERT(index->Search(target, 64).Results == expected[1].Results);
            }
        }

        Y_UNIT_TEST(RejectsNonFloatVectorType) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8,
                4);

            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 2.0f, 3.0f, 4.0f})},
            };

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT(!index);
            UNIT_ASSERT(!error.empty());
        }

        Y_UNIT_TEST(RejectsWhenOverMemoryBudget) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                4);

            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f, 0.0f, 0.0f})},
                {"b", SerializeFloatVector({0.0f, 1.0f, 0.0f, 0.0f})},
            };

            // A tiny budget that no non-empty index could possibly fit into.
            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 1, error);
            UNIT_ASSERT(!index);
            UNIT_ASSERT(!error.empty());
        }

        Y_UNIT_TEST(MemoryEstimateAccountsForConnectivity) {
            const auto defaultEstimate = THnswIndex::EstimateMemoryBytes(100, 4, 16);
            const auto denseEstimate = THnswIndex::EstimateMemoryBytes(100, 4, 100);
            UNIT_ASSERT_GT(denseEstimate, defaultEstimate);
            // Both the retained pointer graph and optimized ids grow with M.
            UNIT_ASSERT_GE(denseEstimate - defaultEstimate,
                           100 * 2 * (100 - 16) * (sizeof(void*) + sizeof(ui32)));
            UNIT_ASSERT_VALUES_EQUAL(
                THnswIndex::EstimateMemoryBytes(100, 4, 16, 1234),
                defaultEstimate + 1234);
        }

        Y_UNIT_TEST(DenseGraphBudgetIncludesBothNeighborRepresentations) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            settings.set_m(100);
            const std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0, 0})},
                {"b", SerializeFloatVector({1, 0})},
            };
            // ElList_ reserves 2*M+1 pointers per row even after optimization.
            // The optimized graph additionally stores 2*M+1 neighbor ids.
            const size_t neighborBytes = data.size() * (2 * settings.m() + 1)
                * (sizeof(void*) + sizeof(ui32));
            UNIT_ASSERT_GE(THnswIndex::EstimateMemoryBytes(data.size(), 2, settings.m(), 2), neighborBytes);
            TString error;
            UNIT_ASSERT(!THnswIndex::Build(settings, data, neighborBytes - 1, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "exceeds budget");
        }

        Y_UNIT_TEST(BuildHonorsExactMemoryBudget) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0, 0})},
                {"b", SerializeFloatVector({1, 0})},
            };
            const auto budget = THnswIndex::EstimateMemoryBytes(2, 2, 16, 2);
            TString error;
            auto index = THnswIndex::Build(settings, data, budget, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT_VALUES_EQUAL(index->EstimatedMemoryBytes(), budget);
            UNIT_ASSERT(!THnswIndex::Build(settings, data, budget - 1, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "exceeds budget");
        }

        Y_UNIT_TEST(AcceptsHnswConstructionSettings) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            settings.set_ef_construction(64);
            settings.set_min_rows(1);
            settings.set_delta_rows(1000);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f})},
                {"b", SerializeFloatVector({0.0f, 1.0f})},
            };
            TString error;
            for (const auto m : {NKMeans::MinHnswM, 8u}) {
                settings.set_m(m);
                auto index = THnswIndex::Build(settings, data, 0, error);
                UNIT_ASSERT_C(index, error);
                UNIT_ASSERT_VALUES_EQUAL(index->Size(), data.size());
            }
        }

        Y_UNIT_TEST(RejectsUnsafeHnswSettingsBeforeNmslibBuild) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f})},
            };

            TString error;
            for (const auto m : {0u, 1u, NKMeans::MaxHnswM + 1}) {
                settings.set_m(m);
                auto index = THnswIndex::Build(settings, data, 0, error);
                UNIT_ASSERT(!index);
                UNIT_ASSERT_STRING_CONTAINS(error, "M");
            }
        }

        Y_UNIT_TEST(MemoryEstimatesSaturateOnOverflow) {
            const size_t maximum = Max<size_t>();
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(maximum, 4), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(1, maximum), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(1, maximum / (2 * sizeof(float))), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(1, 4, 16, maximum), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(0, 4, 16, 123), 123u);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(maximum, 256, 16, 0, true), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndex::EstimateMemoryBytes(1, 256, 16, maximum, true), maximum);
            UNIT_ASSERT_VALUES_EQUAL(THnswIndexChanges::EstimateBytes("key", maximum), maximum);
        }

        Y_UNIT_TEST(RejectsEmptyInput) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                4);

            std::vector<std::pair<TString, TString>> data;

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT(!index);
            UNIT_ASSERT(!error.empty());
        }

        Y_UNIT_TEST(SkipsMalformedVectorsButBuildsFromTheRest) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);

            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({1.0f, 0.0f})},
                {"bad", "\x01"}, // Too short to be a valid FloatVector.
                {"b", SerializeFloatVector({0.0f, 1.0f})},
            };

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT_VALUES_EQUAL(index->Size(), 2u);
        }

        Y_UNIT_TEST(InsertAfterBuildParticipatesInSearch) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0.0f, 0.0f})},
                {"b", SerializeFloatVector({10.0f, 10.0f})},
            };

            TString error;
            auto index = THnswIndex::Build(settings, data, /* maxMemoryBytes */ 0, error);
            UNIT_ASSERT_C(index, error);

            const TString inserted = SerializeFloatVector({0.1f, 0.1f});
            UNIT_ASSERT(index->Upsert("c", inserted));
            UNIT_ASSERT(index->HasChanges());
            UNIT_ASSERT(index->HasDelta("c"));

            TString vector;
            UNIT_ASSERT(index->GetVector("c", vector));
            UNIT_ASSERT_VALUES_EQUAL(vector, inserted);

            const auto result = index->Search(inserted, 1);
            UNIT_ASSERT(!result.Results.empty());
            UNIT_ASSERT_VALUES_EQUAL(result.Results.front().first, "c");
            UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, 0.0, 1e-6);
        }

        Y_UNIT_TEST(InferredDimensionSkipsInvalidRowsAndRejectsInvalidUpdates) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 0);
            const TString valid = SerializeFloatVector({0, 0});
            const TString wrongDimension = SerializeFloatVector({1, 2, 3});
            const std::vector<std::pair<TString, TString>> data = {
                {"malformed", "bad"},
                {"valid", valid},
                {"mismatched", wrongDimension},
            };
            TString error;
            auto index = THnswIndex::Build(settings, data, 0, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT_VALUES_EQUAL(index->Dimension(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(index->Size(), 1u);
            UNIT_ASSERT(!THnswIndex::IsValidVector(wrongDimension, 2));
            UNIT_ASSERT(!index->Upsert("valid", wrongDimension));
            UNIT_ASSERT(!index->Upsert("valid", "bad"));
            TString stored;
            UNIT_ASSERT(index->GetVector("valid", stored));
            UNIT_ASSERT_VALUES_EQUAL(stored, valid);
            UNIT_ASSERT(!index->HasChanges());
            const auto result = index->Search(valid, 1);
            UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.Results.front().first, "valid");
        }

        Y_UNIT_TEST(UpdateAfterBuildUsesNewVector) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0.0f, 0.0f})},
                {"b", SerializeFloatVector({10.0f, 10.0f})},
            };
            TString error;
            auto index = THnswIndex::Build(settings, data, 0, error);
            UNIT_ASSERT_C(index, error);

            const TString updated = SerializeFloatVector({0.1f, 0.1f});
            UNIT_ASSERT(index->Upsert("b", updated));
            UNIT_ASSERT(index->HasDelta("b"));

            TString vector;
            UNIT_ASSERT(index->GetVector("b", vector));
            UNIT_ASSERT_VALUES_EQUAL(vector, updated);
            const auto result = index->Search(updated, 1);
            UNIT_ASSERT(!result.Results.empty());
            UNIT_ASSERT_VALUES_EQUAL(result.Results.front().first, "b");
            UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, 0.0, 1e-6);
        }

        Y_UNIT_TEST(DeleteExistingRowAfterBuildHidesVector) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0.0f, 0.0f})},
                {"b", SerializeFloatVector({10.0f, 10.0f})},
            };
            TString error;
            auto index = THnswIndex::Build(settings, data, 0, error);
            UNIT_ASSERT_C(index, error);

            index->Erase("a");
            UNIT_ASSERT(index->HasChanges());
            UNIT_ASSERT(index->HasDelta("a"));
            TString vector;
            UNIT_ASSERT(!index->GetVector("a", vector));

            // Graph navigation retains the node, but a visible tombstone removes
            // it from the result set before top-K selection.
            const auto result = index->Search(SerializeFloatVector({0.0f, 0.0f}), 2);
            THashSet<TString> keys;
            for (const auto& [key, _] : result.Results) {
                keys.insert(key);
            }
            UNIT_ASSERT(!keys.contains("a"));
            UNIT_ASSERT(keys.contains("b"));
        }

        Y_UNIT_TEST(DeleteInsertedRowAfterBuildRemovesDeltaCandidate) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0.0f, 0.0f})},
                {"b", SerializeFloatVector({10.0f, 10.0f})},
            };
            TString error;
            auto index = THnswIndex::Build(settings, data, 0, error);
            UNIT_ASSERT_C(index, error);

            UNIT_ASSERT(index->Upsert("c", SerializeFloatVector({0.1f, 0.1f})));
            index->Erase("c");
            TString vector;
            UNIT_ASSERT(!index->GetVector("c", vector));
            const auto result = index->Search(SerializeFloatVector({0.1f, 0.1f}), 1);
            for (const auto& [key, _] : result.Results) {
                UNIT_ASSERT_VALUES_UNEQUAL(key, "c");
            }
        }

        Y_UNIT_TEST(ReinsertDeletedRowAfterBuildUsesLatestVector) {
            auto settings = MakeSettings(
                Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT,
                2);
            std::vector<std::pair<TString, TString>> data = {
                {"a", SerializeFloatVector({0.0f, 0.0f})},
                {"b", SerializeFloatVector({10.0f, 10.0f})},
            };
            TString error;
            auto index = THnswIndex::Build(settings, data, 0, error);
            UNIT_ASSERT_C(index, error);

            index->Erase("a");
            const TString reinserted = SerializeFloatVector({5.0f, 5.0f});
            UNIT_ASSERT(index->Upsert("a", reinserted));
            TString vector;
            UNIT_ASSERT(index->GetVector("a", vector));
            UNIT_ASSERT_VALUES_EQUAL(vector, reinserted);

            const auto result = index->Search(reinserted, 1);
            UNIT_ASSERT(!result.Results.empty());
            UNIT_ASSERT_VALUES_EQUAL(result.Results.front().first, "a");
            UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, 0.0, 1e-6);
        }
        Y_UNIT_TEST(MvccIntermediateInsertSurvivesLaterDelete) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            auto index = THnswIndex::Build(settings, {{"base", SerializeFloatVector({10, 10})}}, 0, error);
            UNIT_ASSERT_C(index, error);
            auto changes = std::make_shared<THnswIndexChanges>();
            index->SetSnapshot({100, 0}, changes);
            const auto near = SerializeFloatVector({0, 0});
            changes->Set("inserted", {120, 0}, near);
            changes->Set("inserted", {160, 0}, std::nullopt);
            UNIT_ASSERT(!index->Search(near, 1, {99, 0}).Covered);
            UNIT_ASSERT_VALUES_EQUAL(index->Search(near, 1, {119, 0}).Results.front().first, "base");
            UNIT_ASSERT_VALUES_EQUAL(index->Search(near, 1, {120, 0}).Results.front().first, "inserted");
            UNIT_ASSERT_VALUES_EQUAL(index->Search(near, 1, {159, 0}).Results.front().first, "inserted");
            UNIT_ASSERT_VALUES_EQUAL(index->Search(near, 1, {160, 0}).Results.front().first, "base");
            TString vector;
            UNIT_ASSERT(index->GetVector("inserted", vector, {150, 0}));
            UNIT_ASSERT_VALUES_EQUAL(vector, near);
            UNIT_ASSERT(!index->GetVector("inserted", vector, {170, 0}));
        }

        Y_UNIT_TEST(MvccRanksOnlyVisibleVector) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            const auto target = SerializeFloatVector({0, 0});
            auto index = THnswIndex::Build(settings,
                                           {{"a", target}, {"b", SerializeFloatVector({1, 0})}}, 0, error);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({100, 0}, std::make_shared<THnswIndexChanges>());
            UNIT_ASSERT(index->Upsert("a", SerializeFloatVector({20, 0}), {120, 1}));
            UNIT_ASSERT_VALUES_EQUAL(index->Search(target, 1, {120, 0}).Results.front().first, "a");
            UNIT_ASSERT_VALUES_EQUAL(index->Search(target, 1, {120, 1}).Results.front().first, "b");
            index->Erase("b", {140, 0});
            const auto results = index->Search(target, 1, {150, 0});
            UNIT_ASSERT_VALUES_EQUAL(results.Results.front().first, "a");
            UNIT_ASSERT_DOUBLES_EQUAL(results.Results.front().second, 20, 1e-5);
        }

        Y_UNIT_TEST(MvccOutOfOrderAndSameVersionWrites) {
            THnswIndexChanges changes;
            changes.Set("key", {120, 2}, TString("second"));
            changes.Set("key", {120, 1}, TString("first"));
            changes.Set("key", {120, 2}, TString("replacement"));
            UNIT_ASSERT_VALUES_EQUAL(changes.Rows.at("key").size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(changes.GetVersionCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(changes.GetEstimatedBytes(),
                                     THnswIndexChanges::EstimateBytes("key", 5) + THnswIndexChanges::EstimateBytes("key", 11));
            UNIT_ASSERT_VALUES_EQUAL(*changes.Find("key", {120, 1}, {100, 0})->Vector, "first");
            UNIT_ASSERT_VALUES_EQUAL(*changes.Find("key", {120, 2}, {100, 0})->Vector, "replacement");
            UNIT_ASSERT(!changes.Find("key", {120, 0}, {100, 0}));
            UNIT_ASSERT(!changes.Find("key", {120, 2}, {120, 2}));
        }

        Y_UNIT_TEST(MvccGenerationsShareHistoryAndRespectCoverage) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const auto oldVector = SerializeFloatVector({10, 0});
            const auto newVector = SerializeFloatVector({0, 0});
            TString error;
            auto old = THnswIndex::Build(settings, {{"a", oldVector}}, 0, error);
            auto current = THnswIndex::Build(settings, {{"a", newVector}}, 0, error);
            UNIT_ASSERT(old && current);
            auto changes = std::make_shared<THnswIndexChanges>();
            old->SetSnapshot({100, 0}, changes, {149, 0});
            changes->Set("a", {120, 0}, newVector);
            current->SetSnapshot({150, 0}, changes);
            changes->Set("a", {170, 0}, std::nullopt);
            TString vector;
            UNIT_ASSERT(old->GetVector("a", vector, {110, 0}));
            UNIT_ASSERT_VALUES_EQUAL(vector, oldVector);
            UNIT_ASSERT(old->GetVector("a", vector, {140, 0}));
            UNIT_ASSERT_VALUES_EQUAL(vector, newVector);
            UNIT_ASSERT(!current->CanRead({140, 0}));
            UNIT_ASSERT(current->GetVector("a", vector, {160, 0}));
            UNIT_ASSERT_VALUES_EQUAL(vector, newVector);
            UNIT_ASSERT(old->CanRead({149, 0}));
            UNIT_ASSERT(!old->CanRead({150, 0}));
            UNIT_ASSERT(!old->Search(newVector, 1, {150, 0}).Covered);
            UNIT_ASSERT(!old->GetVector("a", vector, {150, 0}));
            old.reset();
            changes->PruneThrough({150, 0});
            UNIT_ASSERT_VALUES_EQUAL(changes->Rows.at("a").size(), 1);
            UNIT_ASSERT(current->GetVector("a", vector, {160, 0}));
            UNIT_ASSERT(!current->GetVector("a", vector, {170, 0}));
            changes->Valid = false;
            UNIT_ASSERT(!current->CanRead({160, 0}));
        }

        Y_UNIT_TEST(MvccRebuildThresholdCountsDistinctKeys) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            const auto vector = SerializeFloatVector({0, 0});
            auto index = THnswIndex::Build(settings, {{"a", vector}, {"b", vector}}, 0, error);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({100, 0}, std::make_shared<THnswIndexChanges>());
            UNIT_ASSERT(!index->NeedsRebuild(0));
            index->Upsert("new", vector, {120, 0});
            UNIT_ASSERT(!index->NeedsRebuild(1));
            UNIT_ASSERT(index->NeedsRebuild(0));
            index->Upsert("new", vector, {130, 0});
            UNIT_ASSERT_VALUES_EQUAL(index->ChangeCount(), 1);
            UNIT_ASSERT(!index->NeedsRebuild(1));
            index->Erase("a", {140, 0});
            UNIT_ASSERT(index->NeedsRebuild(1));
            UNIT_ASSERT(!index->NeedsRebuild(2));
            UNIT_ASSERT(!index->NeedsRebuild(1ULL << 40));
        }

        Y_UNIT_TEST(MvccPruneReleasesVersionReservations) {
            THnswIndexChanges changes;
            auto reservation = std::make_shared<int>(0);
            std::weak_ptr<int> weak = reservation;
            changes.Set("key", {120, 0}, TString("vector"), std::move(reservation));
            changes.Set("key", {140, 0}, std::nullopt);
            changes.PruneThrough({119, 0});
            UNIT_ASSERT(!weak.expired());
            changes.PruneThrough({120, 0});
            UNIT_ASSERT(weak.expired());
            UNIT_ASSERT(!changes.Find("key", {140, 0}, {120, 0})->Vector);
            changes.PruneThrough({140, 0});
            UNIT_ASSERT(changes.Rows.empty());
            UNIT_ASSERT_VALUES_EQUAL(changes.GetVersionCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(changes.GetEstimatedBytes(), 0);
        }

        Y_UNIT_TEST(RejectsNonFiniteVectorsBeforeGraphAndJournalScoring) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const auto valid = SerializeFloatVector({1, 0});
            for (float value : {std::numeric_limits<float>::quiet_NaN(),
                                std::numeric_limits<float>::infinity(),
                                -std::numeric_limits<float>::infinity()}) {
                const auto invalid = SerializeFloatVector({value, 0});
                TString unaligned = "x" + invalid;
                UNIT_ASSERT(!THnswIndex::IsValidVector(TStringBuf(unaligned).SubStr(1), 2));
                TString error;
                auto index = THnswIndex::Build(settings, {{"good", valid}, {"bad", invalid}}, 0, error);
                UNIT_ASSERT_C(index, error);
                UNIT_ASSERT_VALUES_EQUAL(index->Size(), 1);
                UNIT_ASSERT(!index->Upsert("good", invalid));
                UNIT_ASSERT(index->Search(invalid, 1).Results.empty());
                UNIT_ASSERT_VALUES_EQUAL(index->Search(valid, 1).Results.front().first, "good");
            }
        }

        Y_UNIT_TEST(ZeroNormCosineUsesExactFallbackForGraphJournalAndTarget) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const auto zero = SerializeFloatVector({0, 0});
            const auto vector = SerializeFloatVector({1, 0});
            TString error;
            auto index = THnswIndex::Build(settings, {{"a", vector}}, 0, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT(!index->Search(zero, 1).Covered);
            UNIT_ASSERT(index->Upsert("zero", zero));
            UNIT_ASSERT(!index->Search(vector, 1).Covered);
            index = THnswIndex::Build(settings, {{"zero", zero}, {"a", vector}}, 0, error);
            UNIT_ASSERT_C(index, error);
            UNIT_ASSERT(!index->Search(vector, 1).Covered);
        }

        Y_UNIT_TEST(BuildLoggingSuppressionIsThreadLocalAndRestoresPreviousState) {
            auto* logger = getGlobalLogger();
            {
                ScopedLoggingDisabled quiet;
                UNIT_ASSERT(!getGlobalLogger());
                { ScopedLoggingDisabled nested; UNIT_ASSERT(!getGlobalLogger()); }
                UNIT_ASSERT(!getGlobalLogger());
                std::atomic<bool> unaffected = false;
                std::thread other([&] { unaffected.store(getGlobalLogger() == logger); });
                other.join();
                UNIT_ASSERT(unaffected.load());
            }
            UNIT_ASSERT(getGlobalLogger() == logger);
        }

        Y_UNIT_TEST(CancelledBuildDoesNotConstructGraph) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            const std::vector<std::pair<TString, TString>> rows = {{"a", SerializeFloatVector({1, 0})}};
            std::atomic<bool> cancelled{true};
            TString error;
            UNIT_ASSERT(!THnswIndex::Build(settings, rows, 0, error, false, &cancelled));
            UNIT_ASSERT_STRING_CONTAINS(error, "cancelled");
            cancelled.store(false);
            UNIT_ASSERT(THnswIndex::Build(settings, rows, 0, error, false, &cancelled));
        }

        Y_UNIT_TEST(MvccCachedCountsFollowOutOfOrderReplacementAndPruning) {
            THnswIndexChanges changes;
            const std::vector<TRowVersion> bases{{100, 0}, {120, 0}, {140, 0}};
            auto check = [&](std::initializer_list<size_t> expected) {
                size_t i = 0;
                for (auto count : expected) {
                    UNIT_ASSERT_VALUES_EQUAL(changes.CountAfter(bases[i++]), count);
                }
            };
            check({0, 0, 0});
            changes.Set("a", {130, 0}, TString("new"));
            check({1, 1, 0});
            changes.Set("a", {110, 0}, TString("old"));
            changes.Set("a", {130, 0}, std::nullopt);
            check({1, 1, 0});
            changes.Set("b", {150, 0}, TString("b"));
            check({2, 2, 1});
            changes.PruneThrough({120, 0});
            check({2, 2, 1});
            changes.PruneThrough({130, 0});
            check({1, 1, 1});
            changes.Clear();
            check({0, 0, 0});
        }

        Y_UNIT_TEST(MvccHotKeysRetainPinnedSnapshotsWithoutUnboundedHistory) {
            auto changes = std::make_shared<THnswIndexChanges>();
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            auto index = THnswIndex::Build(settings, {{"hot", SerializeFloatVector({0, 0})}}, 0, error);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({10, 0}, changes);
            std::weak_ptr<int> obsolete;
            for (ui64 step = 11; step <= 1000; ++step) {
                auto reservation = std::make_shared<int>(0);
                if (step == 12) { obsolete = reservation; }
                changes->AdvanceRetention({step, 0}, {{11, 0}, {20, 0}});
                changes->Set("hot", {step, 0}, SerializeFloatVector({float(step), 0}), std::move(reservation));
            }
            UNIT_ASSERT(obsolete.expired());
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(changes->CountAfter({10, 0}), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes->GetEstimatedBytes(), 3 * THnswIndexChanges::EstimateBytes("hot", 9));
            for (ui64 step : {11, 20, 1000}) {
                const auto result = index->Search(SerializeFloatVector({0, 0}), 1, {step, 0});
                UNIT_ASSERT(result.Covered);
                UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, step, 1e-5);
            }
            UNIT_ASSERT(!index->Search(SerializeFloatVector({0, 0}), 1, {500, 0}).Covered);
            changes->Compact({1000, 0});
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 1);
            // Once history is released, a newly requested old pin cannot resurrect coverage.
            changes->Compact({1000, 0}, {{20, 0}});
            UNIT_ASSERT(!index->CanRead({20, 0}));
        }

        Y_UNIT_TEST(MvccHotKeyReservationsStayBoundedBetweenPrunes) {
            auto tracker = std::make_shared<THnswCacheMemoryTracker>();
            auto changes = std::make_shared<THnswIndexChanges>();
            TString vector(768 * sizeof(float) + 1, '\0');
            vector.back() = 1;
            const ui64 bytes = THnswIndexChanges::EstimateBytes("hot", vector.size());
            tracker->SetLimit(4 * bytes);
            auto reserve = [&] {
                UNIT_ASSERT_C(tracker->TryAcquire(bytes), "Hot-key journal exhausted its four-version budget");
                return std::shared_ptr<void>(new int(0), [tracker, bytes](void* value) {
                    delete static_cast<int*>(value);
                    tracker->Release(bytes);
                });
            };
            std::shared_ptr<void> firstPin, duplicatePin, secondPin;
            std::weak_ptr<void> obsolete;
            for (ui64 step = 11; step <= 5000; ++step) {
                auto reservation = reserve();
                if (step == 12) { obsolete = reservation; }
                changes->AdvanceRetentionFloor({step, 0});
                changes->Set("hot", {step, 0}, vector, std::move(reservation));
                if (step == 11) {
                    firstPin = changes->PinReadVersion({11, 0});
                    duplicatePin = changes->PinReadVersion({11, 0});
                }
                if (step == 20) { secondPin = changes->PinReadVersion({20, 0}); }
                if (step == 100) { duplicatePin.reset(); }
                UNIT_ASSERT_LE(changes->GetVersionCount(), 3u);
            }
            UNIT_ASSERT(obsolete.expired());
            UNIT_ASSERT_VALUES_EQUAL(tracker->GetUsed(), 3 * bytes);
            for (ui64 step : {11, 20, 5000}) {
                UNIT_ASSERT(changes->Covers({step, 0}));
                const auto* visible = changes->Find("hot", {step, 0}, {10, 0});
                UNIT_ASSERT(visible);
                UNIT_ASSERT_VALUES_EQUAL(visible->Version, TRowVersion(step, 0));
            }
            firstPin.reset();
            secondPin.reset();
            changes->AdvanceRetentionFloor({5001, 0});
            changes->Set("hot", {5001, 0}, vector, reserve());
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(tracker->GetUsed(), bytes);
            UNIT_ASSERT(!changes->Covers({11, 0}));
            UNIT_ASSERT(!changes->PinReadVersion({11, 0}));
        }

        Y_UNIT_TEST(MvccBatchedRetentionPreservesWritesAndPinnedSnapshots) {
            auto changes = std::make_shared<THnswIndexChanges>();
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            auto index = THnswIndex::Build(settings, {{"hot", SerializeFloatVector({0, 0})}}, 0, error);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({10, 0}, changes);
            changes->Set("hot", {11, 0}, SerializeFloatVector({11, 0}));
            changes->Compact({20, 0}, {{11, 0}});
            for (ui64 step = 21; step <= 1000; ++step) {
                changes->Set("hot", {step, 0}, SerializeFloatVector({float(step), 0}));
            }
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 981u);
            for (ui64 step : {11, 21, 400, 1000}) {
                const auto result = index->Search(SerializeFloatVector({0, 0}), 1, {step, 0});
                UNIT_ASSERT(result.Covered);
                UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, step, 1e-5);
            }
            changes->Compact({1000, 0}, {{11, 0}, {400, 0}});
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 3u);
            changes->Set("hot", {900, 0}, SerializeFloatVector({900, 0}));
            UNIT_ASSERT_VALUES_EQUAL(changes->GetVersionCount(), 3u);
            for (ui64 step : {11, 400, 1000}) {
                const auto result = index->Search(SerializeFloatVector({0, 0}), 1, {step, 0});
                UNIT_ASSERT(result.Covered);
                UNIT_ASSERT_DOUBLES_EQUAL(result.Results.front().second, step, 1e-5);
            }
            UNIT_ASSERT(!index->CanRead({900, 0}));
        }

        Y_UNIT_TEST(BoundedOverfetchDeclaresUncoveredWhenShadowsHideLiveRows) {
            const auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                               Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            std::vector<std::pair<TString, TString>> rows;
            for (ui32 i = 0; i < 100; ++i) {
                rows.emplace_back(KeyFor(i), SerializeFloatVector({float(i), 0}));
            }
            TString error;
            auto index = THnswIndex::Build(settings, rows, 0, error);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({100, 0}, std::make_shared<THnswIndexChanges>());
            for (ui32 i = 0; i < 50; ++i) { index->Erase(KeyFor(i), {120, 0}); }
            const auto target = SerializeFloatVector({0, 0});
            UNIT_ASSERT(!index->Search(target, 1, {120, 0}, 1).Covered);
            const auto complete = index->Search(target, 1, {120, 0}, 100);
            UNIT_ASSERT(complete.Covered);
            UNIT_ASSERT_VALUES_EQUAL(complete.Results.front().first, KeyFor(50));
        }

        Y_UNIT_TEST(MvccEmptyGenerationAcceptsNewVectors) {
            auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                                         Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
            TString error;
            auto index = THnswIndex::Build(settings, {}, 0, error, true);
            UNIT_ASSERT_C(index, error);
            index->SetSnapshot({100, 0}, std::make_shared<THnswIndexChanges>());
            const auto target = SerializeFloatVector({1, 0});
            UNIT_ASSERT(index->Search(target, 1, {100, 0}).Results.empty());
            UNIT_ASSERT(index->Upsert("new", target, {120, 0}));
            UNIT_ASSERT(index->Search(target, 1, {119, 0}).Results.empty());
            const auto results = index->Search(target, 1, {120, 0});
            UNIT_ASSERT_VALUES_EQUAL(results.Results.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(results.Results[0].first, "new");
            UNIT_ASSERT(index->NeedsRebuild(0));
            UNIT_ASSERT(!index->NeedsRebuild(1));
        }

    Y_UNIT_TEST(JournalSnapshotPreservesVersionsAndDetectsCorruption) {
        THnswJournalSnapshot journal;
        journal.Changes.push_back({"a", {10, 1}, SerializeFloatVector({1, 2})});
        journal.Changes.push_back({"a", {20, 2}, std::nullopt});
        std::ostringstream output(std::ios::binary);
        journal.Save(output);
        const auto bytes = output.str();
        std::istringstream input(bytes, std::ios::binary);
        auto loaded = THnswJournalSnapshot::Load(input, 1_MB);
        UNIT_ASSERT_VALUES_EQUAL(loaded->Changes.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(loaded->Changes[0].Key, "a");
        UNIT_ASSERT_VALUES_EQUAL(loaded->Changes[0].Version, TRowVersion(10, 1));
        UNIT_ASSERT_VALUES_EQUAL(*loaded->Changes[0].Vector, *journal.Changes[0].Vector);
        UNIT_ASSERT(!loaded->Changes[1].Vector);
        for (size_t i = 0; i < bytes.size(); ++i) {
            auto damaged = bytes;
            damaged[i] ^= char(0x80);
            std::istringstream invalid(damaged, std::ios::binary);
            UNIT_ASSERT_EXCEPTION(THnswJournalSnapshot::Load(invalid, 1_MB), yexception);
        }
        std::istringstream tooSmall(bytes, std::ios::binary);
        UNIT_ASSERT_EXCEPTION(THnswJournalSnapshot::Load(tooSmall, 1), yexception);
    }

    Y_UNIT_TEST(SnapshotHeaderIdentifiesKindGeometryAndChecksum) {
        using namespace NHnswSerialization;
        using NKikimrHnsw::TSnapshotHeader;

        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        settings.set_m(4);
        TString error;
        auto graph = THnswIndex::Build(settings, {{"a", SerializeFloatVector({1, 0})}}, 1_MB, error);
        UNIT_ASSERT_C(graph, error);
        std::ostringstream graphOutput(std::ios::binary);
        graph->SaveGraph(graphOutput);
        const auto bytes = graphOutput.str();
        std::istringstream input(bytes, std::ios::binary);
        auto header = ReadHeader(input, TSnapshotHeader::GRAPH);
        const auto payloadOffset = static_cast<size_t>(input.tellg());
        UNIT_ASSERT_VALUES_EQUAL(header.GetVersion(), HnswSnapshotFormatVersion);
        UNIT_ASSERT(header.GetChecksum() == TSnapshotHeader::CRC32C);
        UNIT_ASSERT_VALUES_EQUAL(header.GetEntryCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(header.GetGraph().GetVectorType(), static_cast<ui32>(settings.vector_type()));
        UNIT_ASSERT_VALUES_EQUAL(header.GetGraph().GetMaxM(), 4);
        UNIT_ASSERT_VALUES_EQUAL(header.GetGraph().GetMaxM0(), 8);
        input.seekg(-static_cast<std::streamoff>(sizeof(ui32)), std::ios::end);
        UNIT_ASSERT_VALUES_EQUAL(ReadWord<ui32>(input), Crc32c(bytes.data(), bytes.size() - sizeof(ui32)));

        std::istringstream wrongKind(bytes, std::ios::binary);
        UNIT_ASSERT_EXCEPTION(THnswJournalSnapshot::Load(wrongKind, 1_MB), yexception);

        header.MutableGraph()->SetMaxM0(9);
        std::ostringstream changed(std::ios::binary);
        TSnapshotStreamBuf buffer(changed.rdbuf());
        std::ostream output(&buffer);
        WriteHeader(output, std::move(header));
        output.write(bytes.data() + payloadOffset, bytes.size() - payloadOffset - sizeof(ui32));
        WriteChecksum(changed, buffer.Checksum());
        std::istringstream wrongGeometry(changed.str(), std::ios::binary);
        UNIT_ASSERT(!THnswIndex::LoadGraph(wrongGeometry, settings, 1_MB, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Incompatible HNSW snapshot settings");
    }

    Y_UNIT_TEST(SharedGraphViewsKeepIndependentSnapshotsAndOwnership) {
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto leader = THnswIndex::Build(settings, {{"a", SerializeFloatVector({1, 0})},
            {"b", SerializeFloatVector({2, 0})}}, 1_MB, error);
        UNIT_ASSERT_C(leader, error);
        auto reservation = std::make_shared<int>(1);
        std::weak_ptr<int> lifetime = reservation;
        leader->SetGraphReservation(std::move(reservation));
        auto firstChanges = std::make_shared<THnswIndexChanges>();
        auto secondChanges = std::make_shared<THnswIndexChanges>();
        auto first = leader->CreateView({10, 0}, firstChanges, {20, 0});
        auto second = leader->CreateView({10, 0}, secondChanges, {30, 0});
        UNIT_ASSERT(first->SharesGraphWith(*second));
        UNIT_ASSERT(first->SharesGraphWith(*leader));
        first->Erase("a", {15, 0});
        const auto target = SerializeFloatVector({0, 0});
        UNIT_ASSERT_VALUES_EQUAL(first->Search(target, 1, {20, 0}).Results.front().first, "b");
        UNIT_ASSERT_VALUES_EQUAL(second->Search(target, 1, {20, 0}).Results.front().first, "a");
        UNIT_ASSERT(!first->CanRead({25, 0}));
        UNIT_ASSERT(second->CanRead({25, 0}));
        firstChanges->Valid = false;
        UNIT_ASSERT(!first->CanRead({20, 0}));
        UNIT_ASSERT(second->CanRead({20, 0}));
        leader.reset();
        first.reset();
        UNIT_ASSERT(!lifetime.expired());
        UNIT_ASSERT_VALUES_EQUAL(second->Search(target, 1, {20, 0}).Results.front().first, "a");
        second.reset();
        UNIT_ASSERT(lifetime.expired());
    }

    Y_UNIT_TEST(SnapshotRestoresTopologyVectorsAndCanBeExportedAgain) {
        for (const auto metric : {Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
                Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN,
                Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
                Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT}) {
            auto settings = MakeSettings(metric, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 8);
            settings.set_m(4); // Exercise multiple higher levels in the optimized layout.
            TFastRng<ui64> rng(42);
            std::vector<std::pair<TString, TString>> rows;
            for (ui32 i = 0; i < 1000; ++i)
                rows.emplace_back(KeyFor(i), RandomFloatVector(rng, 8));
            TString error;
            auto original = THnswIndex::Build(settings, rows, 1_MB, error);
            UNIT_ASSERT_C(original, error);
            std::ostringstream out(std::ios::binary);
            original->SaveGraph(out);
            std::istringstream in(out.str(), std::ios::binary);
            auto restored = THnswIndex::LoadGraph(in, settings, original->EstimatedMemoryBytes() + 4096, error);
            UNIT_ASSERT_C(restored, error);
            UNIT_ASSERT(!original->SharesGraphWith(*restored));
            UNIT_ASSERT_VALUES_EQUAL(restored->Size(), original->Size());
            for (const auto& [key, vector] : rows) {
                TString actual;
                UNIT_ASSERT(restored->GetVector(key, actual));
                UNIT_ASSERT_VALUES_EQUAL(actual, vector);
                UNIT_ASSERT_VALUES_EQUAL(restored->Search(vector, 10).Results,
                    original->Search(vector, 10).Results);
            }
            std::ostringstream again(std::ios::binary);
            restored->SaveGraph(again);
            UNIT_ASSERT_VALUES_EQUAL(again.str(), out.str());
        }
    }

    Y_UNIT_TEST(SnapshotRejectsCorruptionTruncationIncompatibilityAndInsufficientMemory) {
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto original = THnswIndex::Build(settings, {{"a", SerializeFloatVector({1, 0})}}, 1_MB, error);
        UNIT_ASSERT_C(original, error);
        std::ostringstream out(std::ios::binary);
        original->SaveGraph(out);
        const auto bytes = out.str();
        for (size_t length = 0; length < bytes.size(); ++length) {
            std::istringstream input(bytes.substr(0, length), std::ios::binary);
            UNIT_ASSERT(!THnswIndex::LoadGraph(input, settings, 1_MB, error));
        }
        for (size_t i = 0; i < bytes.size(); ++i) {
            auto damaged = bytes;
            damaged[i] ^= char(0x80);
            std::istringstream input(damaged, std::ios::binary);
            UNIT_ASSERT(!THnswIndex::LoadGraph(input, settings, 1_MB, error));
        }
        std::istringstream tooSmall(bytes, std::ios::binary);
        UNIT_ASSERT(!THnswIndex::LoadGraph(tooSmall, settings, 1, error));
        settings.set_m(24);
        std::istringstream incompatible(bytes, std::ios::binary);
        UNIT_ASSERT(!THnswIndex::LoadGraph(incompatible, settings, 1_MB, error));
    }

    Y_UNIT_TEST(EmptySnapshotRoundTrip) {
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto original = THnswIndex::Build(settings, {}, 1_MB, error, true);
        UNIT_ASSERT_C(original, error);
        std::ostringstream out(std::ios::binary);
        original->SaveGraph(out);
        std::istringstream input(out.str(), std::ios::binary);
        auto restored = THnswIndex::LoadGraph(input, settings, 1_MB, error);
        UNIT_ASSERT_C(restored, error);
        UNIT_ASSERT_VALUES_EQUAL(restored->Size(), 0);
        UNIT_ASSERT(restored->Search(SerializeFloatVector({1, 0}), 1).Covered);
    }

    Y_UNIT_TEST(SnapshotsRejectTrailingDataAndJournalTruncation) {
        THnswJournalSnapshot journal;
        journal.Changes.push_back({"key", {10, 1}, SerializeFloatVector({1, 2})});
        std::ostringstream output(std::ios::binary);
        journal.Save(output);
        const auto bytes = output.str();
        for (size_t size = 0; size < bytes.size(); ++size) {
            std::istringstream truncated(bytes.substr(0, size), std::ios::binary);
            UNIT_ASSERT_EXCEPTION(THnswJournalSnapshot::Load(truncated, 1_MB), yexception);
        }
        std::istringstream trailingJournal(bytes + "extra", std::ios::binary);
        UNIT_ASSERT_EXCEPTION(THnswJournalSnapshot::Load(trailingJournal, 1_MB), yexception);
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto graph = THnswIndex::Build(settings, {{"key", SerializeFloatVector({1, 2})}}, 1_MB, error);
        UNIT_ASSERT_C(graph, error);
        std::ostringstream snapshot(std::ios::binary);
        graph->SaveGraph(snapshot);
        std::istringstream trailingGraph(snapshot.str() + "extra", std::ios::binary);
        UNIT_ASSERT(!THnswIndex::LoadGraph(trailingGraph, settings, 1_MB, error));
    }

    Y_UNIT_TEST(SnapshotExcludesJournalAndPendingViewState) {
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto index = THnswIndex::Build(settings, {{"base", SerializeFloatVector({1, 2})}}, 1_MB, error);
        UNIT_ASSERT_C(index, error);
        index->SetSnapshot({10, 0}, std::make_shared<THnswIndexChanges>());
        index->Erase("base", {11, 0});
        UNIT_ASSERT(index->Upsert("new", SerializeFloatVector({3, 4}), {12, 0}));
        std::ostringstream output(std::ios::binary);
        index->SaveGraph(output);
        std::istringstream input(output.str(), std::ios::binary);
        auto loaded = THnswIndex::LoadGraph(input, settings, 1_MB, error);
        UNIT_ASSERT_C(loaded, error);
        UNIT_ASSERT_VALUES_EQUAL(loaded->ChangeCount(), 0);
        TString vector;
        UNIT_ASSERT(loaded->GetVector("base", vector));
        UNIT_ASSERT_VALUES_EQUAL(vector, SerializeFloatVector({1, 2}));
        UNIT_ASSERT(!loaded->GetVector("new", vector));
    }

    Y_UNIT_TEST(SharedGraphReservationRemainsChargedUntilLastView) {
        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto graph = THnswIndex::Build(settings, {{"a", SerializeFloatVector({1, 0})}}, 1_MB, error);
        UNIT_ASSERT_C(graph, error);
        auto tracker = std::make_shared<THnswCacheMemoryTracker>();
        tracker->SetLimit(1_MB);
        const auto bytes = graph->EstimatedMemoryBytes();
        graph->SetGraphReservation(TryReserveHnswMemory(tracker, bytes));
        auto view = graph->CreateView({10, 0}, std::make_shared<THnswIndexChanges>());
        auto another = view->CreateView({20, 0}, std::make_shared<THnswIndexChanges>());
        UNIT_ASSERT_VALUES_EQUAL(tracker->GetUsed(), bytes);
        graph.reset();
        view.reset();
        UNIT_ASSERT_VALUES_EQUAL(tracker->GetUsed(), bytes);
        another.reset();
        UNIT_ASSERT_VALUES_EQUAL(tracker->GetUsed(), 0);
    }

    Y_UNIT_TEST(SnapshotWritersRejectFailedChecksumWrite) {
        class TLimitedOutput : public std::streambuf {
        public:
            explicit TLimitedOutput(std::streamsize bytes) : BytesLeft(bytes) {}
        protected:
            std::streamsize xsputn(const char*, std::streamsize size) override {
                const auto accepted = Min(BytesLeft, size);
                BytesLeft -= accepted;
                return accepted;
            }
        private:
            std::streamsize BytesLeft;
        };
        THnswJournalSnapshot journal;
        journal.Changes.push_back({"key", {10, 1}, std::nullopt});
        std::ostringstream bytes(std::ios::binary);
        journal.Save(bytes);
        TLimitedOutput journalBuffer(bytes.str().size() - 1);
        std::ostream journalOutput(&journalBuffer);
        UNIT_ASSERT_EXCEPTION(journal.Save(journalOutput), yexception);

        auto settings = MakeSettings(Ydb::Table::VectorIndexSettings::DISTANCE_COSINE,
            Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT, 2);
        TString error;
        auto graph = THnswIndex::Build(settings, {{"key", SerializeFloatVector({1, 2})}}, 1_MB, error);
        UNIT_ASSERT_C(graph, error);
        std::ostringstream snapshot(std::ios::binary);
        graph->SaveGraph(snapshot);
        TLimitedOutput graphBuffer(snapshot.str().size() - 1);
        std::ostream graphOutput(&graphBuffer);
        UNIT_ASSERT_EXCEPTION(graph->SaveGraph(graphOutput), yexception);
    }

    } // Y_UNIT_TEST_SUITE(THnswIndexTest)

} // namespace NKikimr::NDataShard
