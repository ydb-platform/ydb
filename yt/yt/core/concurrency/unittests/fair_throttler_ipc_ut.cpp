#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/fair_throttler_ipc.h>

#include <library/cpp/testing/common/env.h>

namespace NYT::NConcurrency {
namespace {

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("Test");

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
