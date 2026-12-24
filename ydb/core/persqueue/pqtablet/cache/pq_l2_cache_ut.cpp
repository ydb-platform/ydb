#include <ydb/core/persqueue/pqtablet/cache/pq_l2_cache.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <utility>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NPQ;

namespace {

constexpr ui64 TabletId = 42;
const TPartitionId Partition(1);
constexpr ui64 MaxSizeMB = 32;
// The limit on the number of blobs in TPersQueueCacheL2.
constexpr ui64 MaxBlobCount = 1_TB / MAX_BLOB_SIZE;

struct TCacheProbe {
    TTestBasicRuntime Runtime{1, false};
    TActorId Edge;
    TActorId Cache;
    NMonitoring::TDynamicCounters::TCounterPtr SizeBytes;
    NMonitoring::TDynamicCounters::TCounterPtr SizeBlobs;
    NMonitoring::TDynamicCounters::TCounterPtr Evictions;

    explicit TCacheProbe(bool catchExceptions = true) {
        TAppPrepare app;
        app.FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(catchExceptions);
        Runtime.Initialize(app.Unwrap());
        Edge = Runtime.AllocateEdgeActor();

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        SizeBytes = counters->GetCounter("NodeCacheSizeBytes", false);
        SizeBlobs = counters->GetCounter("NodeCacheSizeBlobs", false);
        Evictions = counters->GetCounter("NodeCacheEvictions", true);

        TCacheL2Parameters params;
        params.MaxSizeMB = MaxSizeMB;
        params.KeepTime = TDuration::Seconds(10);
        Cache = Runtime.Register(CreateNodePersQueueL2Cache(params, counters));
        Runtime.EnableScheduleForActor(Cache);
    }

    TCacheBlobL2 Blob(ui64 offset, ui64 size) const {
        TKey key = TKey::ForBody(TKeyPrefix::TypeData, Partition, offset, 0, 1, 0);
        TString data(size, 'x');
        auto value = std::make_shared<TCacheValue>(key, data, Edge, TInstant::Seconds(1));
        return {Partition, offset, 0, 1, 0, Nothing(), std::move(value)};
    }

    void Send(THolder<TCacheL2Request> request) {
        Runtime.Send(IEventHandle::Create(Cache, Edge, NActors::NewEvent<TEvPqCache::TEvCacheL2Request>(std::move(request))), 0, true);
    }

    void Add(TCacheBlobL2 blob) {
        auto request = MakeHolder<TCacheL2Request>(TabletId);
        request->StoredBlobs.push_back(std::move(blob));
        Send(std::move(request));
    }

    // Stores `count` blobs of the same size with consecutive offsets.
    void AddMany(ui64 firstOffset, ui64 count, ui64 size) {
        constexpr ui64 BatchSize = 1024;
        for (ui64 i = 0; i < count; i += BatchSize) {
            auto request = MakeHolder<TCacheL2Request>(TabletId);
            for (ui64 j = i; j < Min(i + BatchSize, count); ++j) {
                request->StoredBlobs.push_back(Blob(firstOffset + j, size));
            }
            Send(std::move(request));
        }
    }

    void Rename(TCacheBlobL2 from, TCacheBlobL2 to) {
        auto request = MakeHolder<TCacheL2Request>(TabletId);
        request->RenamedBlobs.emplace_back(std::move(from), std::move(to));
        Send(std::move(request));
    }

    void Sync() {
        Runtime.Send(IEventHandle::Create(Cache, Edge, NActors::NewEvent<TEvPqCache::TEvCacheKeysRequest>()), 0, true);
        auto response = Runtime.GrabEdgeEvent<TEvPqCache::TEvCacheKeysResponse>(Edge, TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "L2 cache actor did not answer");
    }
};

} // namespace

Y_UNIT_TEST_SUITE(PQCacheL2) {

Y_UNIT_TEST(RenameOntoExistingKeyKeepsByteCount) {
    // Keeping the source bytes in CurrentSize and the 1-byte destination made
    // the next insert abort on CurrentSize <= Count * MAX_BLOB_SIZE.
    // The cache must keep the renamed source and drop the destination size.
    TCacheProbe probe;
    probe.Add(probe.Blob(1, MAX_BLOB_SIZE));
    probe.Add(probe.Blob(2, 1));
    probe.Sync();
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 2);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), MAX_BLOB_SIZE + 1);

    probe.Rename(probe.Blob(1, 1), probe.Blob(2, 1));
    probe.Sync();
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), MAX_BLOB_SIZE);

    probe.Add(probe.Blob(3, 1));
    probe.Sync();
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 2);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), MAX_BLOB_SIZE + 1);
}

Y_UNIT_TEST(RenameOntoLargerKeyKeepsSourceBytes) {
    TCacheProbe probe;
    probe.Add(probe.Blob(1, 10));
    probe.Add(probe.Blob(2, 30));
    probe.Rename(probe.Blob(1, 10), probe.Blob(2, 30));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 10);
}

Y_UNIT_TEST(RenameOntoSameKeyPreservesSize) {
    TCacheProbe probe;
    probe.Add(probe.Blob(1, 10));
    probe.Rename(probe.Blob(1, 10), probe.Blob(1, 10));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 10);
}

Y_UNIT_TEST(ReinsertReplacesByteCount) {
    TCacheProbe probe;
    probe.Add(probe.Blob(1, 10));
    probe.Add(probe.Blob(1, 10));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 10);

    probe.Add(probe.Blob(2, 7));
    probe.Add(probe.Blob(1, 30));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 2);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 37);

    probe.Add(probe.Blob(1, 4));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 2);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 11);
}

Y_UNIT_TEST(RenameToAbsentKeyPreservesSize) {
    TCacheProbe probe;
    probe.Add(probe.Blob(1, 10));
    probe.Rename(probe.Blob(1, 10), probe.Blob(2, 10));
    probe.Add(probe.Blob(3, 7));
    probe.Sync();

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), 2);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), 17);
}

Y_UNIT_TEST(CountLimitEvictionKeepsByteCount) {
    // The cache is also limited by the number of blobs. Blobs evicted by that
    // limit must leave CurrentSize too.
    constexpr ui64 BlobSize = 100;
    constexpr ui64 Extra = 1000;

    TCacheProbe probe;
    probe.AddMany(0, MaxBlobCount, BlobSize);
    probe.Sync();
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), MaxBlobCount);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), MaxBlobCount * BlobSize);

    probe.AddMany(MaxBlobCount, Extra, BlobSize);
    probe.Sync();
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), MaxBlobCount);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), MaxBlobCount * BlobSize);
    UNIT_ASSERT_VALUES_EQUAL(probe.Evictions->Val(), Extra);
}

Y_UNIT_TEST(LargeBlobsAfterCountLimitEviction) {
    // Small blobs hit the count limit long before the byte limit. Then large blobs
    // push the small ones out, only a few blobs remain, and the bytes leaked by the
    // count limit break CurrentSize <= Count * MAX_BLOB_SIZE.
    constexpr ui64 SmallBlobSize = 100;
    constexpr ui64 SmallBlobs = MaxSizeMB * 1_MB / SmallBlobSize;
    constexpr ui64 LargeBlobs = MaxSizeMB * 1_MB / MAX_BLOB_SIZE;
    static_assert(SmallBlobs > 2 * MaxBlobCount);

    // Otherwise the actor dies silently and the test waits for it until the timeout.
    TCacheProbe probe(/* catchExceptions */ false);
    probe.AddMany(0, SmallBlobs, SmallBlobSize);
    probe.Sync();

    for (ui64 i = 0; i < LargeBlobs; ++i) {
        probe.Add(probe.Blob(SmallBlobs + i, MAX_BLOB_SIZE));
        probe.Sync();
    }

    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBlobs->Val(), LargeBlobs);
    UNIT_ASSERT_VALUES_EQUAL(probe.SizeBytes->Val(), LargeBlobs * MAX_BLOB_SIZE);
}

} // Y_UNIT_TEST_SUITE(PQCacheL2)
