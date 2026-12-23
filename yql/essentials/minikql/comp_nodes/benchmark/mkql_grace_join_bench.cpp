#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/mkql_grace_join_imp.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_grace_join_empty_input.h>

#include <library/cpp/yt/misc/static_initializer.h>

#include <util/generic/noncopyable.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/random/mersenne.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <utility>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

using NTest::EEmptySide;

void GraceJoinEmpty(benchmark::State& state, EJoinKind kind, EEmptySide emptySide) {
    NTest::TCountingGraceJoin join(kind, emptySide);
    benchmark::Counter leftFetches(0, benchmark::Counter::kAvgIterations);
    benchmark::Counter rightFetches(0, benchmark::Counter::kAvgIterations);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = join.Run();
        benchmark::DoNotOptimize(result.Rows);
        leftFetches += result.LeftFetches;
        rightFetches += result.RightFetches;
    }
    state.counters["left_fetches"] = leftFetches;
    state.counters["right_fetches"] = rightFetches;
}

YT_STATIC_INITIALIZER({
    benchmark::RegisterBenchmark("GraceEmpty/Inner/Left", GraceJoinEmpty, EJoinKind::Inner, EEmptySide::Left);
    benchmark::RegisterBenchmark("GraceEmpty/Inner/Right", GraceJoinEmpty, EJoinKind::Inner, EEmptySide::Right);
    benchmark::RegisterBenchmark("GraceEmpty/LeftOnly/Left", GraceJoinEmpty, EJoinKind::LeftOnly, EEmptySide::Left);
    benchmark::RegisterBenchmark("GraceEmpty/LeftSemi/Left", GraceJoinEmpty, EJoinKind::LeftSemi, EEmptySide::Left);
    benchmark::RegisterBenchmark("GraceEmpty/LeftSemi/Right", GraceJoinEmpty, EJoinKind::LeftSemi, EEmptySide::Right);
    benchmark::RegisterBenchmark("GraceEmpty/RightOnly/Right", GraceJoinEmpty, EJoinKind::RightOnly, EEmptySide::Right);
    benchmark::RegisterBenchmark("GraceEmpty/RightSemi/Left", GraceJoinEmpty, EJoinKind::RightSemi, EEmptySide::Left);
    benchmark::RegisterBenchmark("GraceEmpty/RightSemi/Right", GraceJoinEmpty, EJoinKind::RightSemi, EEmptySide::Right);
});

constexpr ui64 MemoryTupleSize = 1'024;
constexpr ui64 TupleValueLimit = 10'000;
constexpr ui64 ManualCopyWidth = 4;
static_assert(MemoryTupleSize % ManualCopyWidth == 0);
constexpr ui64 MemoryBucketCount = 128;
constexpr ui64 MemoryTupleCount = 100'000;
constexpr ui64 MemoryBucketSize = 2 * MemoryTupleCount * (MemoryTupleSize + 1) / MemoryBucketCount;
constexpr ui64 MemoryVectorSize = 2 * MemoryTupleSize * MemoryTupleCount / (MemoryBucketCount - 1);
constexpr size_t MemoryCopyBytes = size_t(1) << 30;

enum class EMemoryPhase {
    WholeCopy,
    VectorInsert,
    BucketCopy,
    ManualCopy,
};

class TGraceMemoryWorkload {
public:
    explicit TGraceMemoryWorkload(EMemoryPhase phase)
        : Phase_(phase)
    {
        TMersenne<ui64> random;
        for (auto& item : Tuple_) {
            item = random.Uniform(TupleValueLimit);
        }
        if (phase == EMemoryPhase::WholeCopy) {
            Source_.resize(MemoryCopyBytes, 1);
            Destination_.resize(MemoryCopyBytes, 2);
        } else {
            PrepareBucketIndexes(random);
            PrepareBuckets();
        }
    }

    void Run() {
        switch (Phase_) {
            case EMemoryPhase::WholeCopy:
                std::memcpy(Destination_.data(), Source_.data(), MemoryCopyBytes);
                break;
            case EMemoryPhase::VectorInsert:
                InsertVectors();
                break;
            case EMemoryPhase::BucketCopy:
                CopyBuckets();
                break;
            case EMemoryPhase::ManualCopy:
                CopyManually();
                break;
        }
        benchmark::ClobberMemory();
    }

    void Check() const {
        if (Phase_ == EMemoryPhase::WholeCopy) {
            Y_ENSURE(std::memcmp(Source_.data(), Destination_.data(), MemoryCopyBytes) == 0, "Incorrect whole-buffer copy");
            return;
        }
        for (size_t bucket = 0; bucket < MemoryBucketCount; ++bucket) {
            const auto usedWords = Phase_ == EMemoryPhase::VectorInsert ? Buckets_[bucket].size() : Positions_[bucket];
            Y_ENSURE(usedWords == ExpectedWords_[bucket], "Incorrect bucket size: " << bucket << ": " << usedWords);
            for (size_t offset = 0; offset < usedWords; offset += MemoryTupleSize) {
                Y_ENSURE(std::equal(Tuple_.begin(), Tuple_.end(), Buckets_[bucket].begin() + offset),
                         "Incorrect tuple copy in bucket " << bucket << " at word " << offset);
            }
        }
    }

    ui64 AllocatedBytes() const {
        ui64 bytes = Source_.capacity() + Destination_.capacity();
        for (const auto& bucket : Buckets_) {
            bytes += bucket.capacity() * sizeof(ui64);
        }
        return bytes;
    }

private:
    void PrepareBucketIndexes(TMersenne<ui64>& random) {
        if (Phase_ == EMemoryPhase::ManualCopy) {
            BucketIndexes_.resize(MemoryTupleCount);
            for (auto& bucket : BucketIndexes_) {
                bucket = random.Uniform(MemoryBucketCount);
                ExpectedWords_[bucket] += MemoryTupleSize;
            }
        } else {
            for (size_t index = 0; index < MemoryTupleCount; ++index) {
                ExpectedWords_[index % MemoryBucketCount] += MemoryTupleSize;
            }
        }
    }

    void PrepareBuckets() {
        for (size_t index = 0; index < MemoryBucketCount; ++index) {
            auto& bucket = Buckets_[index];
            if (Phase_ == EMemoryPhase::VectorInsert) {
                bucket.reserve(MemoryVectorSize);
            } else {
                bucket.resize(MemoryBucketSize, TupleValueLimit);
            }
            Y_ENSURE(ExpectedWords_[index] <= bucket.capacity(), "Insufficient bucket capacity: " << index);
        }
    }

    void InsertVectors() {
        for (auto& bucket : Buckets_) {
            bucket.clear();
        }
        for (ui64 index = 0; index < MemoryTupleCount; ++index) {
            auto& bucket = Buckets_[index % MemoryBucketCount];
            bucket.insert(bucket.end(), Tuple_.begin(), Tuple_.end());
        }
    }

    void CopyBuckets() {
        Positions_.fill(0);
        for (ui64 index = 0; index < MemoryTupleCount; ++index) {
            const ui64 bucket = index % MemoryBucketCount;
            ui64* destination = Buckets_[bucket].data() + Positions_[bucket];
            std::memcpy(destination, Tuple_.data(), MemoryTupleSize * sizeof(ui64));
            Positions_[bucket] += MemoryTupleSize;
        }
    }

    void CopyManually() {
        Positions_.fill(0);
        for (ui64 index = 0; index < MemoryTupleCount; ++index) {
            const ui64 bucket = BucketIndexes_[index];
            ui64* destination = Buckets_[bucket].data() + Positions_[bucket];
            for (ui64 item = 0; item < MemoryTupleSize; item += ManualCopyWidth) {
                destination[item] = Tuple_[item];
                destination[item + 1] = Tuple_[item + 1];
                destination[item + 2] = Tuple_[item + 2];
                destination[item + 3] = Tuple_[item + 3];
            }
            Positions_[bucket] += MemoryTupleSize;
        }
    }

    EMemoryPhase Phase_;
    TVector<char> Source_;
    TVector<char> Destination_;
    std::array<ui64, MemoryTupleSize> Tuple_{};
    std::array<TVector<ui64>, MemoryBucketCount> Buckets_;
    std::array<ui64, MemoryBucketCount> Positions_{};
    std::array<ui64, MemoryBucketCount> ExpectedWords_{};
    TVector<ui64> BucketIndexes_;
};

void GraceMemory(benchmark::State& state, EMemoryPhase phase) {
    TGraceMemoryWorkload workload(phase);
    workload.Run();
    workload.Check();
    const auto processedBytes = phase == EMemoryPhase::WholeCopy
                                    ? MemoryCopyBytes
                                    : MemoryTupleCount * MemoryTupleSize * sizeof(ui64);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        workload.Run();
    }
    workload.Check();
    state.counters["buffer_bytes"] = benchmark::Counter(workload.AllocatedBytes());
    state.counters["processed_bytes"] = benchmark::Counter(processedBytes);
    state.SetBytesProcessed(state.iterations() * processedBytes);
}

YT_STATIC_INITIALIZER({
    benchmark::RegisterBenchmark("GraceMemory/WholeCopy", GraceMemory, EMemoryPhase::WholeCopy);
    benchmark::RegisterBenchmark("GraceMemory/VectorInsert", GraceMemory, EMemoryPhase::VectorInsert);
    benchmark::RegisterBenchmark("GraceMemory/BucketCopy", GraceMemory, EMemoryPhase::BucketCopy);
    benchmark::RegisterBenchmark("GraceMemory/ManualCopy", GraceMemory, EMemoryPhase::ManualCopy);
});

constexpr ui64 GraceBigTableTuples = 600'000;
constexpr ui64 GraceSmallTableTuples = 150'000;

TVector<ui64> MakeRandomGraceJoinKeys() {
    TMersenne<ui64> random;
    TVector<ui64> keys(2 * (GraceSmallTableTuples + 1 + GraceBigTableTuples));
    for (auto& key : keys) {
        key = random.Uniform(GraceSmallTableTuples);
    }
    return keys;
}

TVector<ui64> MakeSequentialGraceJoinKeys() {
    TVector<ui64> keys(Reserve(GraceSmallTableTuples + 1 + GraceBigTableTuples));
    for (ui64 index = 0; index <= GraceSmallTableTuples; ++index) {
        keys.push_back(index);
    }
    for (ui64 index = 0; index < GraceBigTableTuples; ++index) {
        keys.push_back(index % GraceSmallTableTuples);
    }
    return keys;
}

constexpr ui32 ShortStringSize = 4;
constexpr ui32 LongStringSize = 151;
constexpr size_t JoinIntegerColumnCount = 3;
constexpr size_t JoinStringColumnCount = 2;

struct TJoinStrings: private TNonCopyable {
    explicit TJoinStrings(ui32 length)
        : Values{TString(length, 'a'), TString(length, 'b')}
        , Pointers{Values[0].begin(), Values[1].begin()}
        , Sizes{length, length}
    {
    }

    std::array<TString, JoinStringColumnCount> Values;
    std::array<char*, JoinStringColumnCount> Pointers;
    std::array<ui32, JoinStringColumnCount> Sizes;
};

struct TJoinOutput {
    NGraceJoin::TupleData View() {
        return {.IntColumns = Integers.data(), .StrColumns = Strings.data(), .StrSizes = StringSizes.data()};
    }

    std::array<ui64, JoinIntegerColumnCount> Integers{};
    std::array<char*, JoinStringColumnCount> Strings{};
    std::array<ui32, JoinStringColumnCount> StringSizes{};
};

ui64 CountExpectedRandomJoinRows(const TVector<ui64>& keys) {
    const size_t secondPassOffset = GraceSmallTableTuples + 1 + GraceBigTableTuples;
    TVector<ui64> smallKeyCounts(GraceSmallTableTuples, 0);
    for (size_t index = secondPassOffset; index < secondPassOffset + GraceSmallTableTuples + 1; ++index) {
        ++smallKeyCounts[keys[index]];
    }
    ui64 joinedRows = 0;
    for (size_t index = secondPassOffset + GraceSmallTableTuples + 1; index < keys.size(); ++index) {
        joinedRows += smallKeyCounts[keys[index]];
    }
    return joinedRows;
}

enum class EJoinScenario {
    RandomKeys,
    RandomKeyBatches,
    Any,
    Self,
};

struct TJoinCounts {
    ui64 Scanned = 0;
    ui64 Joined = 0;
};

struct TJoinTables {
    explicit TJoinTables(bool isAny)
        : Big(MakeTable(isAny))
        , Small(MakeTable(isAny))
        , Result(MakeTable(isAny))
    {
    }

    NGraceJoin::TTable Big;
    NGraceJoin::TTable Small;
    NGraceJoin::TTable Result;

private:
    static NGraceJoin::TTable MakeTable(bool isAny) {
        return NGraceJoin::TTable(nullptr, 0,
                                  /*numberOfKeyIntColumns=*/1, /*numberOfKeyStringColumns=*/1,
                                  /*numberOfDataIntColumns=*/1, /*numberOfDataStringColumns=*/1,
                                  /*numberOfKeyIColumns=*/0, /*numberOfDataIColumns=*/0,
                                  /*nullsBitmapSize=*/1, /*colInterfaces=*/nullptr, isAny);
    }
};

ui64 ScanTable(NGraceJoin::TTable& table, NGraceJoin::TupleData& output) {
    table.ResetIterator();
    ui64 count = 0;
    while (table.NextTuple(output)) {
        ++count;
    }
    return count;
}

ui64 ReadJoinedRows(NGraceJoin::TTable& table, NGraceJoin::TupleData& left, NGraceJoin::TupleData& right) {
    table.ResetIterator();
    ui64 count = 0;
    while (table.NextJoinedData(left, right)) {
        ++count;
    }
    return count;
}

class TGraceJoinWorkload: private TNonCopyable {
public:
    explicit TGraceJoinWorkload(EJoinScenario scenario)
        : Scenario_(scenario)
        , Keys_(UsesRandomKeys() ? MakeRandomGraceJoinKeys() : MakeSequentialGraceJoinKeys())
    {
    }

    TJoinCounts ExpectedCounts() const {
        if (UsesRandomKeys()) {
            const ui64 scans = Scenario_ == EJoinScenario::RandomKeyBatches ? 1 : 2;
            return {.Scanned = scans * GraceBigTableTuples, .Joined = CountExpectedRandomJoinRows(Keys_)};
        }
        const ui64 rowsPerKey = GraceBigTableTuples / GraceSmallTableTuples;
        return Scenario_ == EJoinScenario::Any
                   ? TJoinCounts{.Scanned = 2 * GraceSmallTableTuples, .Joined = GraceSmallTableTuples}
                   : TJoinCounts{.Scanned = 2 * GraceBigTableTuples, .Joined = GraceBigTableTuples * rowsPerKey};
    }

    TJoinCounts Run() {
        TJoinTables tables(Scenario_ == EJoinScenario::Any);
        NextKey_ = 0;
        Tuple_ = {0, 1, 2};
        if (UsesRandomKeys()) {
            LoadAndClear(tables);
        }
        FillSmallTable(tables.Small);
        const auto counts = Scenario_ == EJoinScenario::RandomKeyBatches ? JoinBatches(tables) : JoinTables(tables);
        Y_ENSURE(NextKey_ == Keys_.size(), "Consumed " << NextKey_ << " of " << Keys_.size() << " JOIN keys");
        return counts;
    }

private:
    static constexpr ui64 BatchSize = 100'000;

    bool UsesRandomKeys() const {
        return Scenario_ == EJoinScenario::RandomKeys || Scenario_ == EJoinScenario::RandomKeyBatches;
    }

    void AddTuple(NGraceJoin::TTable& table, TJoinStrings& strings) {
        table.AddTuple(Tuple_.data(), strings.Pointers.data(), strings.Sizes.data(), /*iColumns=*/nullptr, EmptyOther_);
    }

    void FillTable(NGraceJoin::TTable& table, ui64 count) {
        Y_ENSURE(count <= Keys_.size() - NextKey_, "Insufficient JOIN keys for " << count << " rows");
        for (ui64 index = 0; index < count; ++index) {
            Tuple_[1] = Keys_[NextKey_++];
            Tuple_[2] = Tuple_[1];
            AddTuple(table, ShortStrings_);
        }
    }

    void FillSmallTable(NGraceJoin::TTable& table) {
        AddTuple(table, LongStrings_);
        FillTable(table, GraceSmallTableTuples + 1);
    }

    // The random-key workloads measure loading, clearing and refilling the same tables.
    void LoadAndClear(TJoinTables& tables) {
        FillSmallTable(tables.Small);
        const ui64 batchSize = Scenario_ == EJoinScenario::RandomKeyBatches ? BatchSize : GraceBigTableTuples;
        for (ui64 offset = 0; offset < GraceBigTableTuples; offset += batchSize) {
            FillTable(tables.Big, std::min(batchSize, GraceBigTableTuples - offset));
            tables.Big.Clear();
        }
        tables.Small.Clear();
    }

    TJoinCounts JoinTables(TJoinTables& tables) {
        FillTable(tables.Big, GraceBigTableTuples);
        TJoinCounts counts;
        counts.Scanned = ScanTable(tables.Big, Left_);
        counts.Scanned += ScanTable(tables.Big, Right_);
        auto& leftTable = Scenario_ == EJoinScenario::Self ? tables.Big : tables.Small;
        tables.Result.Join(leftTable, tables.Big);
        counts.Joined = ReadJoinedRows(tables.Result, Left_, Right_);
        return counts;
    }

    TJoinCounts JoinBatches(TJoinTables& tables) {
        TJoinCounts counts;
        for (ui64 offset = 0; offset < GraceBigTableTuples; offset += BatchSize) {
            tables.Big.Clear();
            const auto count = std::min(BatchSize, GraceBigTableTuples - offset);
            FillTable(tables.Big, count);
            counts.Scanned += ScanTable(tables.Big, Left_);
            tables.Result.Join(tables.Small, tables.Big, EJoinKind::Inner,
                               /*hasMoreLeftTuples=*/false, offset + count < GraceBigTableTuples);
            counts.Joined += ReadJoinedRows(tables.Result, Left_, Right_);
        }
        return counts;
    }

    const EJoinScenario Scenario_;
    // AddTuple's default argument would construct an empty table for every row.
    const NGraceJoin::TTable EmptyOther_{};
    TJoinStrings ShortStrings_{ShortStringSize};
    TJoinStrings LongStrings_{LongStringSize};
    const TVector<ui64> Keys_;
    TJoinOutput LeftOutput_;
    TJoinOutput RightOutput_;
    NGraceJoin::TupleData Left_ = LeftOutput_.View();
    NGraceJoin::TupleData Right_ = RightOutput_.View();
    std::array<ui64, JoinIntegerColumnCount> Tuple_{};
    size_t NextKey_ = 0;
};

void GraceJoin(benchmark::State& state, EJoinScenario scenario) {
    TScopedAlloc allocator(__LOCATION__);
    TGraceJoinWorkload workload(scenario);
    const auto expected = workload.ExpectedCounts();
    benchmark::Counter scannedRows(0, benchmark::Counter::kAvgIterations);
    benchmark::Counter joinedRows(0, benchmark::Counter::kAvgIterations);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        const auto counts = workload.Run();
        Y_ENSURE(counts.Scanned == expected.Scanned, "Expected " << expected.Scanned << " scanned rows, got " << counts.Scanned);
        Y_ENSURE(counts.Joined == expected.Joined, "Expected " << expected.Joined << " joined rows, got " << counts.Joined);
        scannedRows += counts.Scanned;
        joinedRows += counts.Joined;
    }
    state.counters["scanned_rows"] = scannedRows;
    state.counters["joined_rows"] = joinedRows;
}

BENCHMARK_CAPTURE(GraceJoin, RandomKeys, EJoinScenario::RandomKeys)->Name("GraceJoin/TestImp1/Total");
BENCHMARK_CAPTURE(GraceJoin, RandomKeyBatches, EJoinScenario::RandomKeyBatches)->Name("GraceJoin/TestImp1Batch/Total");
BENCHMARK_CAPTURE(GraceJoin, Any, EJoinScenario::Any)->Name("GraceJoin/TestImp2/Total");
BENCHMARK_CAPTURE(GraceJoin, Self, EJoinScenario::Self)->Name("GraceJoin/TestImp3/Total");

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
