#include "mkql_mem_info.h"
#include "mkql_alloc.h"
#include "computation/mkql_computation_node_impl.h"
#include "computation/mkql_computation_node_holders.h"

#include <type_traits>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NMiniKQL {
namespace {
class TAccountingValue final: public TComputationValue<TAccountingValue> {
public:
    TAccountingValue(TMemoryUsageInfo* memInfo, ui32& destructions)
        : TComputationValue(memInfo)
        , Destructions_(destructions)
    {
    }

    ~TAccountingValue() override {
        ++Destructions_;
    }

    TAccountingValue* MakeChild(ui32& destructions) const {
        return new TAccountingValue(GetMemInfo(), destructions);
    }

private:
    ui32& Destructions_;
};
} // namespace

static_assert(std::is_standard_layout_v<TMemoryUsageApiV1>);
static_assert(std::is_trivially_copyable_v<TMemoryUsageApiV1>);
static_assert(std::is_same_v<TMemoryUsageInfo, TMemoryUsageApiV1>);
static_assert(std::is_same_v<decltype(std::declval<const THolderFactory&>().GetMemInfo()), TMemoryUsageInfo&>);
static_assert(!std::is_copy_constructible_v<TMemoryUsageHolder>);
static_assert(!std::is_move_constructible_v<TMemoryUsageHolder>);

Y_UNIT_TEST_SUITE(TMiniKQLMemoryUsageApiTest) {
Y_UNIT_TEST(LegacyConstructorsAcceptFactoryAndParentMemoryInfo) {
    TScopedAlloc allocator(__LOCATION__);
    TMemoryUsageHolder holder("legacy");
    THolderFactory factory(allocator.Ref(), holder);
    ui32 destructions = 0;
    auto* parent = new TAccountingValue(&factory.GetMemInfo(), destructions);
    NUdf::TUnboxedValue parentOwner{NUdf::TUnboxedValuePod(parent)};
    NUdf::TUnboxedValue child{NUdf::TUnboxedValuePod(parent->MakeChild(destructions))};
    parentOwner.Clear();
    UNIT_ASSERT_VALUES_EQUAL(destructions, 1);
    child.Clear();
    UNIT_ASSERT_VALUES_EQUAL(destructions, 2);
    UNIT_ASSERT_VALUES_EQUAL(holder.GetUsage(), 0);
    holder.VerifyDebug();
}

Y_UNIT_TEST(SharedAccountingInBothDirections) {
    TMemoryUsageHolder host("host");
    auto& header = host.GetApi();
    UNIT_ASSERT_VALUES_EQUAL(header.Context, &host);
    for (const ui64 size : {0, 1, 32}) {
        char memory;
        MKQL_MEM_TAKE(header, &memory, size);
        UNIT_ASSERT_VALUES_EQUAL(host.GetUsage(), static_cast<i64>(header.GetStats(header.Context).Allocated - header.GetStats(header.Context).Freed));
        MKQL_MEM_RETURN(host, &memory, size);
        MKQL_MEM_TAKE(host, &memory, size);
        MKQL_MEM_RETURN(header, &memory, size);
    }
    UNIT_ASSERT_VALUES_EQUAL(host.GetUsage(), 0);
    UNIT_ASSERT_VALUES_EQUAL(host.GetAllocated(), header.GetStats(header.Context).Allocated);
    UNIT_ASSERT_VALUES_EQUAL(host.GetFreed(), header.GetStats(header.Context).Freed);
    UNIT_ASSERT_VALUES_EQUAL(host.GetPeak(), header.GetStats(header.Context).Peak);
    host.VerifyDebug();
}

Y_UNIT_TEST(ValueOutlivesHolderFactoryWithoutRetainingTracker) {
    TScopedAlloc allocator(__LOCATION__);
    auto host = MakeIntrusive<TMemoryUsageHolder>("host");
    const auto references = host->RefCount();
    NUdf::TUnboxedValue value;
    ui32 destructions = 0;
    {
        THolderFactory factory(allocator.Ref(), host->GetApi());
        value = factory.Create<TAccountingValue>(destructions);
    }
    UNIT_ASSERT_VALUES_EQUAL(host->RefCount(), references);
#ifndef NDEBUG
    UNIT_ASSERT_VALUES_EQUAL(host->GetUsage(), sizeof(TAccountingValue));
#endif
    UNIT_ASSERT_VALUES_EQUAL(destructions, 0);
    value.Clear();
    UNIT_ASSERT_VALUES_EQUAL(destructions, 1);
    UNIT_ASSERT_VALUES_EQUAL(host->GetUsage(), 0);
    host->VerifyDebug();
}

Y_UNIT_TEST(InvalidCallbacks) {
    TMemoryUsageHolder host("host");
    auto api = host.GetApi();
    api.Take = nullptr;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
    api = host.GetApi();
    api.Return = nullptr;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
    api = host.GetApi();
    api.GetStats = nullptr;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
    api = host.GetApi();
    api.OnException = nullptr;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
}

Y_UNIT_TEST(CaughtExceptionPreservesExceptionalTeardown) {
    TMemoryUsageHolder host("caught exception");
    auto& api = host.GetApi();
    char memory;
    MKQL_MEM_TAKE(api, &memory, 1);
    try {
        ythrow yexception() << "operation failed";
    } catch (...) {
        api.OnException(api.Context);
    }
    UNIT_ASSERT(!UncaughtException());
#ifndef NDEBUG
    UNIT_ASSERT_VALUES_EQUAL(host.GetUsage(), 1);
#endif
    // Accounting remains intact, but normal teardown remembers the exception.
}

Y_UNIT_TEST(InvalidVersionAndSize) {
    TMemoryUsageHolder host("host");
    auto api = host.GetApi();
    api.Version = 0;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
    api = host.GetApi();
    api.Size = 0;
    UNIT_ASSERT_EXCEPTION(ValidateMemoryUsageApi(api), yexception);
}

Y_UNIT_TEST(ValueOutlivesInnerAllocator) {
    TScopedAlloc outer(__LOCATION__);
    TMemoryUsageHolder host("host");
    NUdf::TUnboxedValue value;
    ui32 destructions = 0;
    {
        TScopedAlloc inner(__LOCATION__, MakeAllocatorApi(outer));
        auto& header = host.GetApi();
        value = NUdf::TUnboxedValuePod(new TAccountingValue(&header, destructions));
    }
    UNIT_ASSERT_VALUES_EQUAL(destructions, 0);
    value.Clear();
    UNIT_ASSERT_VALUES_EQUAL(host.GetUsage(), 0);
    UNIT_ASSERT_VALUES_EQUAL(destructions, 1);
}

Y_UNIT_TEST(MacrosDispatchThroughCallbacks) {
    struct TCounters {
        ui32 Takes = 0;
        ui32 Returns = 0;
    } counters;
    const TMemoryUsageApiV1 header{
        .Context = &counters,
        .Take = [](void* context, const void*, uint64_t, const char*, uint64_t, uint32_t) noexcept {
            ++static_cast<TCounters*>(context)->Takes;
            return true; },
        .Return = [](void* context, const void*, uint64_t) noexcept { ++static_cast<TCounters*>(context)->Returns; },
        .GetStats = [](void*) noexcept { return TMemoryUsageStatsV1{}; },
        .OnException = [](void*) noexcept {},
    };
    char memory;
    for (const ui64 size : {0, 1, 32}) {
        MKQL_MEM_TAKE(&header, &memory, size);
        MKQL_MEM_RETURN(header, &memory, size);
    }
#ifndef NDEBUG
    UNIT_ASSERT_VALUES_EQUAL(counters.Takes, 3);
    UNIT_ASSERT_VALUES_EQUAL(counters.Returns, 3);
#else
    UNIT_ASSERT_VALUES_EQUAL(counters.Takes, 0);
    UNIT_ASSERT_VALUES_EQUAL(counters.Returns, 0);
#endif
}

#ifndef NDEBUG
Y_UNIT_TEST(FailedTakeDoesNotChangeAccounting) {
    TMemoryUsageHolder host("host");
    auto api = host.GetApi();
    api.Take = [](void*, const void*, uint64_t, const char*, uint64_t, uint32_t) noexcept {
        return false;
    };
    char memory;
    UNIT_ASSERT_EXCEPTION(Take(api, &memory, 1, __LOCATION__), std::bad_alloc);
    UNIT_ASSERT_VALUES_EQUAL(host.GetAllocated(), 0);
    UNIT_ASSERT_VALUES_EQUAL(host.GetFreed(), 0);
    UNIT_ASSERT_VALUES_EQUAL(host.GetPeak(), 0);
}
#endif
} // Y_UNIT_TEST_SUITE(TMiniKQLMemoryUsageApiTest)
} // namespace NKikimr::NMiniKQL
