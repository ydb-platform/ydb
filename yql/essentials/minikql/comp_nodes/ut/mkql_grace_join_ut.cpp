#include "mkql_computation_node_ut.h"
#include <yql/essentials/minikql/mkql_runtime_version.h>
#include <yql/essentials/minikql/comp_nodes/mkql_grace_join_imp.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_counting_test_stream.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <yql/essentials/minikql/computation/mock_spiller_factory_ut.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <array>
#include <cstring>
#include <exception>
#include <vector>
#include <cassert>
#include <cstdlib>
#include <random>

#include <util/system/compiler.h>
#include <util/stream/null.h>
#include <util/system/mem_info.h>

namespace NKikimr::NMiniKQL {

namespace {

constexpr bool IsVerbose = false;
#define CTEST (IsVerbose ? Cerr : Cnull)

} // namespace

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinInterfaceKeysTest) {
Y_UNIT_TEST(PayloadColumnsAndSwappedBuckets) {
    TSetup<false> setup;
    TMemoryUsageHolder memInfo("GraceJoinInterfaceKeys");
    THolderFactory holderFactory(setup.Alloc.Ref(), memInfo, setup.FunctionRegistry.Get());
    auto* keyType = setup.PgmBuilder->NewDataType(NUdf::TDataType<ui64>::Id);
    std::array<NGraceJoin::TColTypeInterface, 2> keyInterfaces{{
        {MakeHashImpl(keyType), MakeEquateImpl(keyType),
         std::make_shared<TValuePacker>(true, keyType), holderFactory},
        {MakeHashImpl(keyType), MakeEquateImpl(keyType),
         std::make_shared<TValuePacker>(true, keyType), holderFactory}}};

    for (bool stringKey : {false, true}) {
        for (bool swapInputs : {false, true}) {
            NGraceJoin::TTable left(nullptr, 0, 0, stringKey, 0, 1, 2, 0, 1, keyInterfaces.data());
            NGraceJoin::TTable right(nullptr, 0, 0, stringKey, 0, 0, 2, 0, 1, keyInterfaces.data());
            NGraceJoin::TTable result(nullptr, 0, 0, stringKey, 0, 0, 2, 0, 1, keyInterfaces.data());
            ui64 nulls = 0;
            std::array<NUdf::TUnboxedValue, 2> key = {
                NUdf::TUnboxedValue(NUdf::TUnboxedValuePod(ui64(7))),
                NUdf::TUnboxedValue(NUdf::TUnboxedValuePod(ui64(777)))};
            std::array<char*, 2> strings = {const_cast<char*>("key"), const_cast<char*>("payload")};
            std::array<ui32, 2> sizes = {3, 7};
            for (ui32 i = 0; i < 3; ++i) {
                left.AddTuple(&nulls, strings.data() + !stringKey, sizes.data() + !stringKey, key.data());
            }
            right.AddTuple(&nulls, strings.data(), sizes.data(), key.data());
            result.Join(swapInputs ? right : left, swapInputs ? left : right);
            std::array<NUdf::TUnboxedValue, 4> keys;
            std::array<ui64, 2> intValues{};
            std::array<char*, 2> stringValues{};
            std::array<ui32, 2> stringSizes{};
            NGraceJoin::TupleData first;
            first.IntColumns = &intValues[0];
            first.StrColumns = stringValues.data();
            first.StrSizes = stringSizes.data();
            first.IColumns = &keys[0];
            NGraceJoin::TupleData second;
            second.IntColumns = &intValues[1];
            second.StrColumns = stringValues.data();
            second.StrSizes = stringSizes.data();
            second.IColumns = &keys[2];
            ui32 count = 0;
            while (result.NextJoinedData(first, second)) {
                UNIT_ASSERT_VALUES_EQUAL(keys[0].Get<ui64>(), 7);
                UNIT_ASSERT_VALUES_EQUAL(keys[1].Get<ui64>(), 777);
                UNIT_ASSERT_VALUES_EQUAL(keys[2].Get<ui64>(), 7);
                UNIT_ASSERT_VALUES_EQUAL(keys[3].Get<ui64>(), 777);
                ++count;
            }
            UNIT_ASSERT_VALUES_EQUAL(count, 3);
        }
    }
}
}

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinMemTest) {
Y_UNIT_TEST(TestMem1) {
    const ui64 TupleSize = 1024;
    const ui64 NBuckets = 128;
    const ui64 NTuples = 100000;
    const ui64 BucketSize = (2 * NTuples * (TupleSize + 1)) / NBuckets;

    ui64* bigTuple = (ui64*)malloc(TupleSize * sizeof(ui64));
    std::array<ui64*, NBuckets> buckets{};
    std::array<ui64, NBuckets> tuplesPos{};

    std::mt19937_64 rng;
    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    for (ui64 i = 0; i < TupleSize; i++)
    {
        bigTuple[i] = dist(rng);
    }

    ui64 bucket = 0;
    ui64 milliseconds = 0;

    const ui64 BitsForData = 30;

    char* a = (char*)malloc(1 << BitsForData);
    char* b = (char*)malloc(1 << BitsForData);
    UNIT_ASSERT(a);
    UNIT_ASSERT(b);

    memset(a, 1, 1 << BitsForData);
    memset(b, 2, 1 << BitsForData);

    std::chrono::steady_clock::time_point begin01 = std::chrono::steady_clock::now();

    memcpy(b, a, 1 << BitsForData);

    std::chrono::steady_clock::time_point end01 = std::chrono::steady_clock::now();

    UNIT_ASSERT(*a == 1);
    UNIT_ASSERT(*b == 1);

    Y_DO_NOT_OPTIMIZE_AWAY(a);
    Y_DO_NOT_OPTIMIZE_AWAY(b);

    ui64 microseconds = std::chrono::duration_cast<std::chrono::microseconds>(end01 - begin01).count();
    CTEST << "Time for memcpy = " << microseconds << "[microseconds]" << Endl;
    CTEST << "Data size =  " << (1 << BitsForData) / (1024 * 1024) << "[MB]" << Endl;
    CTEST << "Memcpy speed = " << ((1 << BitsForData)) / (microseconds) << "MB/sec" << Endl;
    CTEST << Endl;

    std::vector<std::vector<ui64>> vec_buckets;
    vec_buckets.resize(NBuckets);
    for (ui64 i = 0; i < NBuckets; i++)
    {
        vec_buckets[i].resize(2 * TupleSize * NTuples / (NBuckets - 1), 0);
        vec_buckets[i].clear();
        // vec_buckets[i].reserve( 2 * TupleSize * NTuples / (NBuckets - 1));
    }

    for (ui64 i = 0; i < NBuckets; i++) {
        buckets[i] = (ui64*)malloc((BucketSize * sizeof(ui64) * 32) / 32);
        memset(buckets[i], 1, (BucketSize * sizeof(ui64) * 32) / 32);
        tuplesPos[i] = 0;
    }

    std::chrono::steady_clock::time_point begin02 = std::chrono::steady_clock::now();

    std::uniform_int_distribution<ui64> bucketDist(0, NBuckets - 1);
    for (ui64 i = 0; i < NTuples; i++)
    {
        bucket = i % NBuckets;
        // bucket = bucketDist(rng);
        std::vector<ui64>& curr_vec = vec_buckets[bucket];
        curr_vec.insert(curr_vec.end(), bigTuple, bigTuple + TupleSize);
    }

    std::chrono::steady_clock::time_point end02 = std::chrono::steady_clock::now();

    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end02 - begin02).count();
    CTEST << "Time for std::insert = " << milliseconds << "[ms]" << Endl;
    CTEST << "Total MB = " << (TupleSize * NTuples * sizeof(ui64) / (1024 * 1024)) << Endl;
    CTEST << "std::insert speed = " << (TupleSize * NTuples * sizeof(ui64) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();

    for (ui64 i = 0; i < NTuples; i++)
    {
        bucket = i % NBuckets;
        // bucket = bucketDist(rng);

        ui64* dst = buckets[bucket] + tuplesPos[bucket];
        std::memcpy(dst, bigTuple, TupleSize * sizeof(ui64));
        tuplesPos[bucket] += TupleSize;
    }

    std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();

    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    CTEST << "Time for std::memcpy = " << milliseconds << "[ms]" << Endl;
    CTEST << "Total MB = " << (TupleSize * NTuples * sizeof(ui64) / (1024 * 1024)) << Endl;
    CTEST << "std:memcpy speed = " << (TupleSize * NTuples * sizeof(ui64) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    for (auto& tuplePos : tuplesPos) {
        tuplePos = 0;
    }

    std::chrono::steady_clock::time_point begin04 = std::chrono::steady_clock::now();

    for (ui64 i = 0; i < NTuples; i++)
    {
        bucket = bucketDist(rng);

        ui64* dst = buckets[bucket] + tuplesPos[bucket];

        ui64* dst1 = dst + 1;
        ui64* dst2 = dst + 2;
        ui64* dst3 = dst + 3;
        ui64* src = bigTuple;
        ui64* src1 = bigTuple + 1;
        ui64* src2 = bigTuple + 2;
        ui64* src3 = bigTuple + 3;

        for (ui64 i = 0; i < TupleSize; i += 4)
        {
            *dst++ = *src++;
            *dst1++ = *src1++;
            *dst2++ = *src2++;
            *dst3++ = *src3++;
        }
        tuplesPos[bucket] += TupleSize;
    }

    std::chrono::steady_clock::time_point end04 = std::chrono::steady_clock::now();

    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end04 - begin04).count();
    CTEST << "Time for loop copy = " << milliseconds << "[ms]" << Endl;
    CTEST << "Total MB = " << (TupleSize * NTuples * sizeof(ui64) / (1024 * 1024)) << Endl;
    CTEST << "Loop copy speed = " << (TupleSize * NTuples * sizeof(ui64) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    for (auto& bucket : buckets) {
        free(bucket);
    }

    free(b);
    free(a);
    free(bigTuple);

    UNIT_ASSERT(true);
}

} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinMemTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinImpTest) {
constexpr ui64 BigTableTuples = 600000;
constexpr ui64 SmallTableTuples = 150000;
constexpr ui64 BigTupleSize = 40;

Y_UNIT_TEST_TWIN(TestTryToPreallocateMemoryForJoin, EXCEPTION) {
    TSetup<false> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1);

    const ui64 TupleSize = 1024;

    std::array<ui64, TupleSize> bigTuple;

    std::mt19937_64 rng; // deterministic PRNG

    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    for (auto& i : bigTuple) {
        i = dist(rng);
    }

    std::uniform_int_distribution<ui64> smallDist(0, SmallTableTuples - 1);

    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    ui64 allocationsCount = 0;
    if (EXCEPTION) {
        TlsAllocState->SetLimit(1);
        TlsAllocState->SetIncreaseMemoryLimitCallback([&allocationsCount](ui64, ui64 required) {
            // Preallocate memory for some buckets before fail
            if (allocationsCount++ > 5) {
                // NOLINTNEXTLINE(hicpp-exception-baseclass)
                throw TMemoryLimitExceededException();
            }
            TlsAllocState->SetLimit(required);
        });
    }

    bool preallocationResult = joinTable.TryToPreallocateMemoryForJoin(smallTable, bigTable, EJoinKind::Inner, /*hasMoreLeftTuples=*/true, /*hasMoreRightTuples=*/true);
    UNIT_ASSERT_EQUAL(preallocationResult, !EXCEPTION);
}

Y_UNIT_TEST_LLVM(TestImp1) {
    TSetup<LLVM> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NMemInfo::TMemInfo mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage before tables tuples added (MB): " << mi.RSS / (1024 * 1024) << Endl;

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1);

    std::chrono::steady_clock::time_point begin = std::chrono::steady_clock::now();

    const ui64 TupleSize = 1024;

    std::array<ui64, TupleSize> bigTuple;

    std::mt19937_64 rng; // deterministic PRNG

    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    for (auto& i : bigTuple) {
        i = dist(rng);
    }

    ui64 milliseconds = 0;

    std::uniform_int_distribution<ui64> smallDist(0, SmallTableTuples - 1);

    std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();

    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();
    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    CTEST << "Time for hash = " << milliseconds << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage after tables tuples added (MB): " << mi.RSS / (1024 * 1024) << Endl;

    bigTable.Clear();
    smallTable.Clear();

    begin03 = std::chrono::steady_clock::now();

    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = smallDist(rng);
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    end03 = std::chrono::steady_clock::now();
    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    CTEST << "Time for hash = " << milliseconds << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage after tables tuples added (MB): " << mi.RSS / (1024 * 1024) << Endl;

    std::vector<ui64> vals1;
    std::vector<ui64> vals2;
    std::vector<char*> strVals1;
    std::vector<char*> strVals2;
    std::vector<ui32> strSizes1;
    std::vector<ui32> strSizes2;
    NGraceJoin::TupleData td1;
    NGraceJoin::TupleData td2;
    vals1.resize(100);
    vals2.resize(100);
    strVals1.resize(100);
    strVals2.resize(100);
    strSizes1.resize(100);
    strSizes2.resize(100);
    td1.IntColumns = vals1.data();
    td1.StrColumns = strVals1.data();
    td1.StrSizes = strSizes1.data();
    td2.IntColumns = vals2.data();
    td2.StrColumns = strVals2.data();
    td2.StrSizes = strSizes2.data();

    ui64 numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin04 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td1)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 1: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end04 = std::chrono::steady_clock::now();
    CTEST << "Time for get 1 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end04 - begin04).count() << "[ms]" << Endl;
    CTEST << Endl;

    numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin041 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td2)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 2: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end041 = std::chrono::steady_clock::now();
    CTEST << "Time for get 2 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end041 - begin041).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point begin05 = std::chrono::steady_clock::now();

    joinTable.Join(smallTable, bigTable);

    std::chrono::steady_clock::time_point end05 = std::chrono::steady_clock::now();
    CTEST << "Time for join = " << std::chrono::duration_cast<std::chrono::milliseconds>(end05 - begin05).count() << "[ms]" << Endl;
    CTEST << Endl;

    mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage after tables join (MB): " << mi.RSS / (1024 * 1024) << Endl;

    joinTable.ResetIterator();
    ui64 numJoinedTuples = 0;

    std::chrono::steady_clock::time_point begin042 = std::chrono::steady_clock::now();

    while (joinTable.NextJoinedData(td1, td2)) {
        numJoinedTuples++;
    }

    CTEST << "Num of joined tuples : " << numJoinedTuples << Endl;

    std::chrono::steady_clock::time_point end042 = std::chrono::steady_clock::now();
    CTEST << "Time for get joined tuples: = " << std::chrono::duration_cast<std::chrono::milliseconds>(end042 - begin042).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point end = std::chrono::steady_clock::now();
    CTEST << "Time difference = " << std::chrono::duration_cast<std::chrono::milliseconds>(end - begin).count() << "[ms]" << Endl;
    CTEST << Endl;
}

Y_UNIT_TEST_LLVM(TestImp1Batch) {
    TSetup<LLVM> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NMemInfo::TMemInfo mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage before tables tuples added (MB): " << mi.RSS / (1024 * 1024) << Endl;

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1);

    std::chrono::steady_clock::time_point begin = std::chrono::steady_clock::now();

    const ui64 TupleSize = 1024;

    std::array<ui64, TupleSize> bigTuple;

    std::mt19937_64 rng; // deterministic PRNG

    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    for (auto& i : bigTuple) {
        i = dist(rng);
    }

    ui64 millisecondsAdd = 0;
    ui64 millisecondsJoin = 0;
    ui64 millisecondsNextJoinTuple = 0;
    ui64 millisecondsNextTuple = 0;

    const ui64 BatchTuples = 100000;

    std::uniform_int_distribution<ui64> smallDist(0, SmallTableTuples - 1);

    {
        std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();

        smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

        for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
            tuple[1] = smallDist(rng);
            tuple[2] = tuple[1];
            smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
        }

        std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();
        millisecondsAdd += std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    }

    for (ui64 pos = 0; pos < BigTableTuples;) {
        std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();
        ui64 limit = std::min(pos + BatchTuples, BigTableTuples);
        for (; pos < limit; ++pos) {
            tuple[1] = smallDist(rng);
            tuple[2] = tuple[1];
            bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
        }
        bigTable.Clear();
        std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();
        millisecondsAdd += std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    }

    CTEST << "Time for hash = " << millisecondsAdd << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (millisecondsAdd * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage after tables tuples added (MB): " << mi.RSS / (1024 * 1024) << Endl;
    millisecondsAdd = 0;

    smallTable.Clear();

    {
        auto begin03 = std::chrono::steady_clock::now();

        smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

        for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
            tuple[1] = smallDist(rng);
            tuple[2] = tuple[1];
            smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
        }

        auto end03 = std::chrono::steady_clock::now();
        millisecondsAdd += std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    }
    std::vector<ui64> vals1;
    std::vector<ui64> vals2;
    std::vector<char*> strVals1;
    std::vector<char*> strVals2;
    std::vector<ui32> strSizes1;
    std::vector<ui32> strSizes2;
    NGraceJoin::TupleData td1;
    NGraceJoin::TupleData td2;
    vals1.resize(100);
    vals2.resize(100);
    strVals1.resize(100);
    strVals2.resize(100);
    strSizes1.resize(100);
    strSizes2.resize(100);
    td1.IntColumns = vals1.data();
    td1.StrColumns = strVals1.data();
    td1.StrSizes = strSizes1.data();
    td2.IntColumns = vals2.data();
    td2.StrColumns = strVals2.data();
    td2.StrSizes = strSizes2.data();

    ui64 numJoinedTuples = 0;
    ui64 numBigTuples = 0;

    for (ui64 pos = 0; pos < BigTableTuples;) {
        std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();
        bigTable.Clear();
        ui64 limit = std::min(pos + BatchTuples, BigTableTuples);
        for (; pos < limit; ++pos) {
            tuple[1] = smallDist(rng);
            tuple[2] = tuple[1];
            bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
        }
        auto end03 = std::chrono::steady_clock::now();
        millisecondsAdd += std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();

        bigTable.ResetIterator();

        std::chrono::steady_clock::time_point begin04 = std::chrono::steady_clock::now();

        while (bigTable.NextTuple(td1)) {
            numBigTuples++;
        }
        std::chrono::steady_clock::time_point end04 = std::chrono::steady_clock::now();

        millisecondsNextTuple += std::chrono::duration_cast<std::chrono::milliseconds>(end04 - begin04).count();

        std::chrono::steady_clock::time_point begin05 = std::chrono::steady_clock::now();

        joinTable.Join(smallTable, bigTable, EJoinKind::Inner, /*hasMoreLeftTuples=*/false, pos < BigTableTuples);

        std::chrono::steady_clock::time_point end05 = std::chrono::steady_clock::now();
        millisecondsJoin += std::chrono::duration_cast<std::chrono::milliseconds>(end05 - begin05).count();

        joinTable.ResetIterator();

        std::chrono::steady_clock::time_point begin042 = std::chrono::steady_clock::now();
        while (joinTable.NextJoinedData(td1, td2)) {
            numJoinedTuples++;
        }

        std::chrono::steady_clock::time_point end042 = std::chrono::steady_clock::now();
        millisecondsNextJoinTuple += std::chrono::duration_cast<std::chrono::milliseconds>(end042 - begin042).count();
    }
    std::chrono::steady_clock::time_point end = std::chrono::steady_clock::now();

    CTEST << "Num of big tuples 1: " << numBigTuples << Endl;

    CTEST << "Time for get 1 = " << millisecondsNextTuple << "[ms]" << Endl;
    CTEST << Endl;
    CTEST << "Time for join = " << millisecondsJoin << "[ms]" << Endl;
    CTEST << Endl;
    CTEST << "Time for get joined tuples: = " << millisecondsNextJoinTuple << "[ms]" << Endl;
    CTEST << Endl;

    mi = NMemInfo::GetMemInfo();
    CTEST << "Mem usage after tables add and join (MB): " << mi.RSS / (1024 * 1024) << Endl;
    CTEST << "Time for hash = " << millisecondsAdd << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (millisecondsAdd * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    CTEST << "Num of joined tuples : " << numJoinedTuples << Endl;

    CTEST << "Time difference = " << std::chrono::duration_cast<std::chrono::milliseconds>(end - begin).count() << "[ms]" << Endl;
    CTEST << Endl;
}
} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinImpTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinAnyTest) {
Y_UNIT_TEST_LLVM(TestImp2) {
    TSetup<LLVM> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/true);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/true);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/true);

    std::mt19937_64 rng;
    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    std::chrono::steady_clock::time_point begin = std::chrono::steady_clock::now();

    const ui64 TupleSize = 1024;

    std::array<ui64, TupleSize> bigTuple;

    for (auto& i : bigTuple) {
        i = dist(rng);
    }

    ui64 milliseconds = 0;

    const ui64 BigTableTuples = 600000;
    const ui64 SmallTableTuples = 150000;
    const ui64 BigTupleSize = 40;

    std::uniform_int_distribution<ui64> smallDist(0, SmallTableTuples - 1);

    std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();

    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = i;
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = i % SmallTableTuples;
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();
    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    CTEST << "Time for hash = " << milliseconds << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    std::vector<ui64> vals1;
    std::vector<ui64> vals2;
    std::vector<char*> strVals1;
    std::vector<char*> strVals2;
    std::vector<ui32> strSizes1;
    std::vector<ui32> strSizes2;
    NGraceJoin::TupleData td1;
    NGraceJoin::TupleData td2;
    vals1.resize(100);
    vals2.resize(100);
    strVals1.resize(100);
    strVals2.resize(100);
    strSizes1.resize(100);
    strSizes2.resize(100);
    td1.IntColumns = vals1.data();
    td1.StrColumns = strVals1.data();
    td1.StrSizes = strSizes1.data();
    td2.IntColumns = vals2.data();
    td2.StrColumns = strVals2.data();
    td2.StrSizes = strSizes2.data();

    ui64 numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin04 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td1)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 1: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end04 = std::chrono::steady_clock::now();
    CTEST << "Time for get 1 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end04 - begin04).count() << "[ms]" << Endl;
    CTEST << Endl;

    numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin041 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td2)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 2: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end041 = std::chrono::steady_clock::now();
    CTEST << "Time for get 2 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end041 - begin041).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point begin05 = std::chrono::steady_clock::now();

    joinTable.Join(smallTable, bigTable);

    std::chrono::steady_clock::time_point end05 = std::chrono::steady_clock::now();
    CTEST << "Time for join = " << std::chrono::duration_cast<std::chrono::milliseconds>(end05 - begin05).count() << "[ms]" << Endl;
    CTEST << Endl;

    joinTable.ResetIterator();
    ui64 numJoinedTuples = 0;

    std::chrono::steady_clock::time_point begin042 = std::chrono::steady_clock::now();

    while (joinTable.NextJoinedData(td1, td2)) {
        numJoinedTuples++;
    }

    CTEST << "Num of joined tuples : " << numJoinedTuples << Endl;

    std::chrono::steady_clock::time_point end042 = std::chrono::steady_clock::now();
    CTEST << "Time for get joined tuples: = " << std::chrono::duration_cast<std::chrono::milliseconds>(end042 - begin042).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point end = std::chrono::steady_clock::now();
    CTEST << "Time difference = " << std::chrono::duration_cast<std::chrono::milliseconds>(end - begin).count() << "[ms]" << Endl;
    CTEST << Endl;
}
} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinAnyTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceSelfJoinTest) {
Y_UNIT_TEST_LLVM(TestImp3) {
    TSetup<LLVM> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/false);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/false);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1, 0, 0, 1, /*colInterfaces=*/nullptr, /*isAny=*/false);

    std::chrono::steady_clock::time_point begin = std::chrono::steady_clock::now();

    const ui64 TupleSize = 1024;

    std::array<ui64, TupleSize> bigTuple;

    std::mt19937_64 rng;
    std::uniform_int_distribution<ui64> dist(0, 10000 - 1);

    for (auto& i : bigTuple) {
        i = dist(rng);
    }

    ui64 milliseconds = 0;

    const ui64 BigTableTuples = 600000;
    const ui64 SmallTableTuples = 150000;
    const ui64 BigTupleSize = 40;

    std::chrono::steady_clock::time_point begin03 = std::chrono::steady_clock::now();

    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = i;
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = i % SmallTableTuples;
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    std::chrono::steady_clock::time_point end03 = std::chrono::steady_clock::now();
    milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(end03 - begin03).count();
    CTEST << "Time for hash = " << milliseconds << "[ms]" << Endl;
    CTEST << "Adding tuples speed: " << (BigTupleSize * (BigTableTuples + SmallTableTuples) * 1000) / (milliseconds * 1024 * 1024) << "MB/sec" << Endl;
    CTEST << Endl;

    std::vector<ui64> vals1;
    std::vector<ui64> vals2;
    std::vector<char*> strVals1;
    std::vector<char*> strVals2;
    std::vector<ui32> strSizes1;
    std::vector<ui32> strSizes2;
    NGraceJoin::TupleData td1;
    NGraceJoin::TupleData td2;
    vals1.resize(100);
    vals2.resize(100);
    strVals1.resize(100);
    strVals2.resize(100);
    strSizes1.resize(100);
    strSizes2.resize(100);
    td1.IntColumns = vals1.data();
    td1.StrColumns = strVals1.data();
    td1.StrSizes = strSizes1.data();
    td2.IntColumns = vals2.data();
    td2.StrColumns = strVals2.data();
    td2.StrSizes = strSizes2.data();

    ui64 numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin04 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td1)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 1: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end04 = std::chrono::steady_clock::now();
    CTEST << "Time for get 1 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end04 - begin04).count() << "[ms]" << Endl;
    CTEST << Endl;

    numBigTuples = 0;
    bigTable.ResetIterator();

    std::chrono::steady_clock::time_point begin041 = std::chrono::steady_clock::now();

    while (bigTable.NextTuple(td2)) {
        numBigTuples++;
    }

    CTEST << "Num of big tuples 2: " << numBigTuples << Endl;

    std::chrono::steady_clock::time_point end041 = std::chrono::steady_clock::now();
    CTEST << "Time for get 2 = " << std::chrono::duration_cast<std::chrono::milliseconds>(end041 - begin041).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point begin05 = std::chrono::steady_clock::now();

    joinTable.Join(bigTable, bigTable);

    std::chrono::steady_clock::time_point end05 = std::chrono::steady_clock::now();
    CTEST << "Time for join = " << std::chrono::duration_cast<std::chrono::milliseconds>(end05 - begin05).count() << "[ms]" << Endl;
    CTEST << Endl;

    joinTable.ResetIterator();
    ui64 numJoinedTuples = 0;

    std::chrono::steady_clock::time_point begin042 = std::chrono::steady_clock::now();

    while (joinTable.NextJoinedData(td1, td2)) {
        numJoinedTuples++;
    }

    CTEST << "Num of joined tuples : " << numJoinedTuples << Endl;

    std::chrono::steady_clock::time_point end042 = std::chrono::steady_clock::now();
    CTEST << "Time for get joined tuples: = " << std::chrono::duration_cast<std::chrono::milliseconds>(end042 - begin042).count() << "[ms]" << Endl;
    CTEST << Endl;

    std::chrono::steady_clock::time_point end = std::chrono::steady_clock::now();
    CTEST << "Time difference = " << std::chrono::duration_cast<std::chrono::milliseconds>(end - begin).count() << "[ms]" << Endl;
    CTEST << Endl;
}
} // Y_UNIT_TEST_SUITE(TMiniKQLGraceSelfJoinTest)

Y_UNIT_TEST_SUITE(TMiniKQLSelfJoinTest) {

Y_UNIT_TEST_LLVM_SPILLING(TestInner1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                    {ui32(4), TStringBuf("X")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceSelfJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceSelfJoin", "GraceSelfJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("B"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("A"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 6);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestDiffKeys) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, ui32, TStringBuf>>{
                                                                    {ui32(1), ui32(1), TStringBuf("A")},
                                                                    {ui32(2), ui32(1), TStringBuf("B")},
                                                                    {ui32(4), ui32(2), TStringBuf("C")},
                                                                    {ui32(4), ui32(3), TStringBuf("X")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceSelfJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U}, {1U}, {2U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceSelfJoin", "GraceSelfJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("A"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("B"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLSelfJoinTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinTest) {

Y_UNIT_TEST_LLVM_SPILLING(TestInner1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(4), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerDoubleCondition1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, ui32, TStringBuf>>{
                                                                    {ui32(2), ui32(2), TStringBuf("X")},
                                                                    {ui32(4), ui32(2), TStringBuf("Y")},
                                                                    {ui32(4), ui32(1), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 0U}, {0U, 1U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 1);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerManyKeyStrings) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("A1"), TStringBuf("B1"), TStringBuf("A")},
                                                                    {TStringBuf("A2"), TStringBuf("B2"), TStringBuf("B")},
                                                                    {TStringBuf("A3"), TStringBuf("B3"), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("B1"), TStringBuf("A1"), TStringBuf("X")},
                                                                    {TStringBuf("B2"), TStringBuf("A2"), TStringBuf("Y")},
                                                                    {TStringBuf("B3"), TStringBuf("B3"), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 1U}, {1U, 0U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B2"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B1"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerManyKeyUuid) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto key1 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A1A1A1A1A1A1A1A1");
        const auto key2 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A2A2A2A2A2A2A2A2");
        const auto key3 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A3A3A3A3A3A3A3A3");
        const auto key4 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B1B1B1B1B1B1B1B1");
        const auto key5 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B2B2B2B2B2B2B2B2");
        const auto key6 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B3B3B3B3B3B3B3B3");

        const auto payload1 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("AAAAAAAAAAAAAAAA");
        const auto payload2 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("BBBBBBBBBBBBBBBB");
        const auto payload3 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("CCCCCCCCCCCCCCCC");
        const auto payload4 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("XXXXXXXXXXXXXXXX");
        const auto payload5 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("YYYYYYYYYYYYYYYY");
        const auto payload6 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("ZZZZZZZZZZZZZZZZ");

        const auto tupleType1 = pb.NewTupleType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)});

        const auto tupleType2 = pb.NewTupleType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)});

        const auto list1 = pb.NewList(tupleType1, {pb.NewTuple({key1, key4, payload1}),
                                                   pb.NewTuple({key2, key5, payload2}),
                                                   pb.NewTuple({key3, key6, payload3})});

        const auto list2 = pb.NewList(tupleType2, {pb.NewTuple({key4, key1, payload4}),
                                                   pb.NewTuple({key5, key2, payload5}),
                                                   pb.NewTuple({key6, key6, payload6})});

        const auto resultType = pb.NewFlowType(pb.NewMultiType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                                pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 1U}, {1U, 0U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(
                              TString("B2B2B2B2B2B2B2B2"),
                              TString("YYYYYYYYYYYYYYYY"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(
                              TString("B1B1B1B1B1B1B1B1"),
                              TString("XXXXXXXXXXXXXXXX"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerStringKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("1"), TStringBuf("A")},
                                                                    {TStringBuf("2"), TStringBuf("B")},
                                                                    {TStringBuf("4"), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("2"), TStringBuf("X")},
                                                                    {TStringBuf("4"), TStringBuf("Y")},
                                                                    {TStringBuf("4"), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TMiniKQLGraceJoinTestInnerMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 4);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeft1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(3), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(3), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Left, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;
        // use empty TString as replacement for NULL

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Left, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 5);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftSemi1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftSemi, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftOnly1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                    {ui32(3), TStringBuf("D")},
                                                                    {ui32(4), TStringBuf("D")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftOnly, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("D"), 4)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), 1)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftSemiWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftSemi, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftOnlyWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftOnly, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui64>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1 ? t1.Get<ui32>() : Max<ui64>())];
            // replace NULL with <ui64>::max()
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), 1)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), Max<ui64>())], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRight1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(3), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(3), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Right, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightOnly1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightOnly, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Z"), 3)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 1);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightSemi1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightSemi, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Y"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Right, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 5);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightSemiWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightSemi, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Y"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightOnlyWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightOnly, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui64>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1 ? t1.Get<ui32>() : Max<ui64>())];
            // replace NULL with <ui64>::max()
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Z"), 3)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), Max<ui64>())], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestFull1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Full, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 6);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestExclusion1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Exclusion, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinTest)

constexpr std::string_view LeftStreamName = "LeftTestStream";
constexpr std::string_view RightStreamName = "RightTestStream";

TComputationNodeFactory GetNodeFactory(NTest::TTestStreamParams& leftParams, NTest::TTestStreamParams& rightParams) {
    return [&leftParams, &rightParams](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        if (callable.GetType()->GetName() == LeftStreamName) {
            return NTest::WrapTestStream(ctx, leftParams);
        } else if (callable.GetType()->GetName() == RightStreamName) {
            return NTest::WrapTestStream(ctx, rightParams);
        }
        return GetBuiltinFactory()(callable, ctx);
    };
}

TRuntimeNode MakeStream(TSetup<false>& setup, bool isRight) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    TCallableBuilder callableBuilder(*setup.Env, isRight ? RightStreamName : LeftStreamName,
                                     pb.NewStreamType(
                                         pb.NewTupleType({NTest::ConvertToMinikqlType<ui32>(pb),
                                                          NTest::ConvertToMinikqlType<TStringBuf>(pb)})));

    return TRuntimeNode(callableBuilder.Build(), /*isImmediate=*/false);
}

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinEmptyInputTest) {

void RunGraceJoinEmptyCaseTest(EJoinKind joinKind, bool emptyLeft, bool emptyRight) {
    const ui64 streamSize = 5;

    ui64 leftStreamSize = streamSize;
    ui64 rightStreamSize = streamSize;
    ui64 maxExpectedFetchesFromLeftStream = leftStreamSize + 1;
    ui64 maxExpectedFetchesFromRightStream = rightStreamSize + 1;

    if (emptyLeft) {
        leftStreamSize = 0;
        if (NGraceJoin::ShouldSkipRightIfLeftEmpty(joinKind)) {
            maxExpectedFetchesFromRightStream = 1;
        }
    }

    if (emptyRight) {
        rightStreamSize = 0;
        if (NGraceJoin::ShouldSkipLeftIfRightEmpty(joinKind)) {
            maxExpectedFetchesFromLeftStream = 1;
        }
    }

    NTest::TTestStreamParams leftParams(maxExpectedFetchesFromLeftStream, leftStreamSize);
    NTest::TTestStreamParams rightParams(maxExpectedFetchesFromRightStream, rightStreamSize);
    TSetup<false> setup(GetNodeFactory(leftParams, rightParams));
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto leftStream = MakeStream(setup, /*isRight=*/false);
    const auto rightStream = MakeStream(setup, /*isRight=*/true);

    const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                            NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

    const auto joinFlow = pb.GraceJoin(
        pb.ExpandMap(pb.ToFlow(leftStream, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList {
            return {pb.Nth(item, 0U), pb.Nth(item, 1U)};
        }),
        pb.ExpandMap(pb.ToFlow(rightStream, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList {
            return {pb.Nth(item, 0U), pb.Nth(item, 1U)};
        }),
        joinKind,
        {0U}, {0U},
        {1U, 0U}, {1U, 1U},
        resultType);

    const auto pgmReturn = pb.Collect(pb.NarrowMap(joinFlow, [&](TRuntimeNode::TList items) -> TRuntimeNode {
        return pb.NewTuple(items);
    }));

    const auto graph = setup.BuildGraph(pgmReturn);
    const auto iterator = graph->GetValue().GetListIterator();

    NUdf::TUnboxedValue tuple;
    while (iterator.Next(tuple)) {
        // Consume results if any
    }
}

#define ADD_JOIN_TESTS_FOR_KIND(Kind)                            \
    Y_UNIT_TEST(Kind##_EmptyLeft) {                              \
        RunGraceJoinEmptyCaseTest(EJoinKind::Kind, true, false); \
    }                                                            \
    Y_UNIT_TEST(Kind##_EmptyRight) {                             \
        RunGraceJoinEmptyCaseTest(EJoinKind::Kind, false, true); \
    }

ADD_JOIN_TESTS_FOR_KIND(Inner)
ADD_JOIN_TESTS_FOR_KIND(Left)
ADD_JOIN_TESTS_FOR_KIND(LeftOnly)
ADD_JOIN_TESTS_FOR_KIND(LeftSemi)
ADD_JOIN_TESTS_FOR_KIND(Right)
ADD_JOIN_TESTS_FOR_KIND(RightOnly)
ADD_JOIN_TESTS_FOR_KIND(RightSemi)
ADD_JOIN_TESTS_FOR_KIND(Full)
ADD_JOIN_TESTS_FOR_KIND(Exclusion)

#undef ADD_JOIN_TESTS_FOR_KIND
} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinEmptyInputTest)
} // namespace NKikimr::NMiniKQL
