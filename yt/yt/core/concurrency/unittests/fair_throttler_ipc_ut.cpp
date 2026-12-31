#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/invoker_detail.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/fair_throttler.h>
#include <yt/yt/core/concurrency/fair_throttler_ipc.h>
#include <yt/yt/core/concurrency/nonblocking_queue.h>

#include <library/cpp/testing/common/env.h>

#include <util/folder/tempdir.h>

#include <algorithm>
#include <vector>

#include <sys/resource.h>

namespace NYT::NConcurrency {
namespace {

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("Test");

////////////////////////////////////////////////////////////////////////////////

// Run each scheduled update on the test thread after setting up the failure.
class TUpdateInvoker
    : public TInvokerWrapper<false>
{
public:
    TUpdateInvoker()
        : TInvokerWrapper(GetSyncInvoker())
    { }

    using TInvokerWrapper::Invoke;

    void Invoke(TClosure callback) override
    {
        Updates_.Enqueue(std::move(callback));
    }

    TClosure GetNextUpdate()
    {
        auto update = Updates_.Dequeue();
        YT_VERIFY(update.BlockingWait(TDuration::Seconds(5)));
        return update.GetOrCrash().Value();
    }

private:
    TNonblockingQueue<TClosure> Updates_;
};

////////////////////////////////////////////////////////////////////////////////

class TFairThrottlerIpcDeathTest
    : public ::testing::Test
{
protected:
    // The test subprocess is re-executed. Give the parent the same path so it can clean up after Fatal.
    const TTempDir Directory_ = [] {
        auto root = GetOutputPath();
        root.MkDirs();
        auto name = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        return TTempDir((root / Format("fair-throttler-%v", name)).GetPath());
    }();
    const std::string Path_ = std::string(Directory_.Name());
    const TIntrusivePtr<TUpdateInvoker> Invoker_ = New<TUpdateInvoker>();

    IFairThrottlerPtr Throttler_;

    void SetUp() override
    {
        GTEST_FLAG_SET(death_test_style, "threadsafe");

        auto config = New<TFairThrottlerConfig>();
        config->IpcPath = Path_;
        Throttler_ = CreateFairThrottler(std::move(config), Logger, NProfiling::TProfiler{}, Invoker_);
    }
};

TEST_F(TFairThrottlerIpcDeathTest, MissingLeaderFile)
{
    EXPECT_DEATH({
        (Directory_.Path() / "shared.v1").DeleteIfExists();
        Invoker_->GetNextUpdate().Run();
    }, "YT_LOG_FATAL.*Failed to update fair throttler limits.*can't open.*/shared[.]v1");
}

TEST_F(TFairThrottlerIpcDeathTest, DescriptorLimitWhileListingBuckets)
{
    EXPECT_DEATH({
        Invoker_->GetNextUpdate().Run();
        auto update = Invoker_->GetNextUpdate();

        // The leader already holds both lock files. The next update needs a descriptor for opendir.
        rlimit limit = {};
        YT_VERIFY(::setrlimit(RLIMIT_NOFILE, &limit) == 0);
        update();
    }, "YT_LOG_FATAL.*Failed to update fair throttler limits.*opendir.*/buckets[.]v1");
}

TEST_F(TFairThrottlerIpcDeathTest, RetryUnreadableBucketOnNextUpdate)
{
    auto owner = CreateFairThrottlerFileIpc(Path_, Logger);
    auto directory = Directory_.Path() / "buckets.v1";

    auto first = owner->CreateBucket();
    TVector<TString> firstFiles;
    directory.ListNames(firstFiles);

    auto second = owner->CreateBucket();
    TVector<TString> lockNames;
    directory.ListNames(lockNames);
    std::erase_if(lockNames, [] (const auto& name) { return !name.EndsWith(".lock"); });
    ASSERT_EQ(2u, lockNames.size());

    for (auto* state : {first->GetState(), second->GetState()}) {
        state->Weight = 1;
        state->Limit = -1;
        state->Demand = 1;
    }

    // The scan order is unspecified. Make each bucket unreadable in turn without moving the data files.
    for (const auto& name : lockNames) {
        auto* unreadable = first->GetState();
        auto* healthy = second->GetState();
        if (std::ranges::find(firstFiles, name) == firstFiles.end()) {
            std::swap(unreadable, healthy);
        }

        // Opening a directory for writing fails with EISDIR.
        auto lockPath = directory / name;
        auto savedLock = Directory_.Path() / "saved.lock";
        lockPath.RenameTo(savedLock);
        lockPath.MkDir();

        Invoker_->GetNextUpdate().Run();
        EXPECT_EQ(0, unreadable->InFlow.exchange(0));
        EXPECT_GT(healthy->InFlow.exchange(0), 0);

        lockPath.DeleteIfExists();
        savedLock.RenameTo(lockPath);
        Invoker_->GetNextUpdate().Run();
        EXPECT_GT(unreadable->InFlow.exchange(0), 0);
        EXPECT_GT(healthy->InFlow.exchange(0), 0);
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFairThrottlerIpcTest, ShareBuckets)
{
    std::string path = (GetOutputPath() / ToString(TGuid::Create())).GetPath();

    auto a = CreateFairThrottlerFileIpc(path, Logger);
    auto b = CreateFairThrottlerFileIpc(path, Logger);

    ASSERT_TRUE(a->TryLock());
    ASSERT_FALSE(b->TryLock());

    ASSERT_EQ(0u, a->ListBuckets().size());
    ASSERT_EQ(0u, b->ListBuckets().size());

    auto b0 = a->CreateBucket();

    ASSERT_EQ(0u, a->ListBuckets().size());
    ASSERT_EQ(1u, b->ListBuckets().size());

    auto b1 = b->ListBuckets()[0];
    for (int i = 0; i < 100; i++) {
        b0->GetState()->Limit.store(i);
        EXPECT_EQ(b1->GetState()->Limit.load(), i);
    }

    b0.Reset();

    ASSERT_EQ(0u, a->ListBuckets().size());
    ASSERT_EQ(0u, b->ListBuckets().size());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NConcurrency
