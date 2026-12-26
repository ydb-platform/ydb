#include <ydb/library/actors/interconnect/rdma/mem_pool.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <sys/mman.h>
#include <cerrno>
#include <cstring>

namespace {
    thread_local bool FailHugePageAdvice = false;
}

extern "C" int __real_madvise(void*, size_t, int);
extern "C" int __wrap_madvise(void* addr, size_t size, int advice) {
    if (FailHugePageAdvice && advice == MADV_HUGEPAGE) {
        FailHugePageAdvice = false;
        errno = EINVAL;
        return -1;
    }
    return __real_madvise(addr, size, advice);
}

TEST(RdmaMemPool, MadviseFailureIsNonFatal) {
    auto pool = NInterconnect::NRdma::CreateSlotMemPool(nullptr, {});
    testing::internal::CaptureStderr();
    FailHugePageAdvice = true;
    auto region = pool->Alloc(4096, 0);
    const auto diagnostic = testing::internal::GetCapturedStderr();

    ASSERT_FALSE(FailHugePageAdvice);
    ASSERT_TRUE(region);
    EXPECT_NE(diagnostic.find(std::to_string(EINVAL) + " (" + strerror(EINVAL) + ")"), std::string::npos);
}
