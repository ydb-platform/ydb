#include <ydb/core/kqp/arrow_memory_pool/kqp_arrow_memory_pool.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/comp_nodes/operator_memory_quota/dq_operator_memory_quota.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <memory>
#include <thread>

namespace NKikimr::NMiniKQL {

Y_UNIT_TEST_SUITE(TQuotedArrowMemoryPoolTest) {
    Y_UNIT_TEST(AllocateResizeAndFreeWithoutAllocState) {
        UNIT_ASSERT(!TlsAllocState);
        auto* pool = GetQuotedArrowMemoryPool();
        uint8_t* data = nullptr;
        UNIT_ASSERT(pool->Allocate(17, &data).ok());
        UNIT_ASSERT(data);
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(data) % 64, 0);
        for (uint8_t i = 0; i < 17; ++i) {
            data[i] = i;
        }

        UNIT_ASSERT(pool->Reallocate(17, 129, &data).ok());
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(data) % 64, 0);
        for (uint8_t i = 0; i < 17; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(data[i], i);
        }
        data[128] = 1;
        UNIT_ASSERT(pool->Reallocate(129, 5, &data).ok());
        for (uint8_t i = 0; i < 5; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(data[i], i);
        }
        UNIT_ASSERT_VALUES_EQUAL(pool->bytes_allocated(), -1);
        UNIT_ASSERT_VALUES_EQUAL(pool->max_memory(), -1);
        pool->Free(data, 5);
    }

    Y_UNIT_TEST(ResizeFromAndToZero) {
        auto* pool = GetQuotedArrowMemoryPool();
        uint8_t* data = nullptr;
        UNIT_ASSERT(pool->Allocate(0, &data).ok());
        UNIT_ASSERT(pool->Reallocate(0, 1, &data).ok());
        data[0] = 42;
        auto* original = data;
        UNIT_ASSERT(pool->Reallocate(1, -1, &data).IsInvalid());
        UNIT_ASSERT(data == original);
        UNIT_ASSERT_VALUES_EQUAL(data[0], 42);
        UNIT_ASSERT(pool->Reallocate(1, 0, &data).ok());
        pool->Free(data, 0);
    }

    Y_UNIT_TEST(QuotaCoversBothBuffersDuringResize) {
        auto* pool = GetQuotedArrowMemoryPool();
        auto quota = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32, 32);
        NYql::NDq::TDqArrowMemoryQuotaScope scope(quota);
        uint8_t* data = nullptr;
        UNIT_ASSERT(pool->Allocate(33, &data).IsOutOfMemory());
        UNIT_ASSERT(!data);
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);

        UNIT_ASSERT(pool->Allocate(16, &data).ok());
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 16);
        auto* original = data;
        data[0] = 42;
        UNIT_ASSERT(pool->Reallocate(16, 24, &data).IsOutOfMemory());
        UNIT_ASSERT(data == original);
        UNIT_ASSERT_VALUES_EQUAL(data[0], 42);
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 16);

        UNIT_ASSERT(pool->Reallocate(16, 8, &data).ok());
        UNIT_ASSERT_VALUES_EQUAL(data[0], 42);
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 8);
        UNIT_ASSERT(pool->Reallocate(8, 0, &data).ok());
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);
        pool->Free(data, 0);
    }

    Y_UNIT_TEST(ResizeChargesCurrentQueryAndFreeUsesOriginalOwner) {
        auto* pool = GetQuotedArrowMemoryPool();
        auto first = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32, 32);
        auto second = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32, 32);
        uint8_t* data = nullptr;
        {
            NYql::NDq::TDqArrowMemoryQuotaScope scope(first);
            UNIT_ASSERT(pool->Allocate(17, &data).ok());
        }
        UNIT_ASSERT_VALUES_EQUAL(first->GetCurrentQuota(), 17);
        {
            NYql::NDq::TDqArrowMemoryQuotaScope scope(second);
            UNIT_ASSERT(pool->Reallocate(17, 29, &data).ok());
        }
        UNIT_ASSERT_VALUES_EQUAL(first->GetCurrentQuota(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->GetCurrentQuota(), 29);

        std::thread worker([&] {
            NYql::NDq::TDqArrowMemoryQuotaScope scope(first);
            pool->Free(data, 29);
        });
        worker.join();
        UNIT_ASSERT_VALUES_EQUAL(first->GetCurrentQuota(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->GetCurrentQuota(), 0);
    }

    Y_UNIT_TEST(BufferOutlivesQuery) {
        auto* pool = GetQuotedArrowMemoryPool();
        NYql::NDq::IMemoryQuotaManager::TWeakPtr owner;
        uint8_t* data = nullptr;
        {
            auto quota = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(32, 32);
            owner = quota;
            NYql::NDq::TDqArrowMemoryQuotaScope scope(quota);
            UNIT_ASSERT(pool->Allocate(32, &data).ok());
            UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 32);
        }
        UNIT_ASSERT(owner.expired());
        pool->Free(data, 32);
    }
}

} // namespace NKikimr::NMiniKQL
