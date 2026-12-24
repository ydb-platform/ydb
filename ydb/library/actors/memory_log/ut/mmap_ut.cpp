#include <ydb/library/actors/memory_log/memlog.h>
#include <library/cpp/testing/unittest/registar.h>

#include <new>

#ifdef _linux_
#include <cerrno>
#include <sys/mman.h>
#endif

struct TMemoryLogMappingTestAccess {
    using TArea = TMemoryLog::TMMapArea;
#ifdef _win_
    static HANDLE GetMapping(const TArea& area) {
        return area.Mapping;
    }

    static void* MapViewOrClose(HANDLE mapping, size_t amount) {
        return TArea::MapViewOrClose(mapping, amount);
    }
#endif
};

Y_UNIT_TEST_SUITE(TMemoryLogMapping) {
    using TArea = TMemoryLogMappingTestAccess::TArea;
    constexpr size_t MappingSize = 4096;

#if defined(_linux_) || defined(_win_)
    void AssertViewReleased(void* address) {
#ifdef _linux_
        unsigned char residency = 0;
        auto result = ::mincore(address, 1, &residency);
        auto error = errno;
        UNIT_ASSERT_VALUES_EQUAL(result, -1);
        UNIT_ASSERT_VALUES_EQUAL(error, ENOMEM);
#else
        MEMORY_BASIC_INFORMATION info{};
        UNIT_ASSERT(::VirtualQuery(address, &info, sizeof(info)) != 0);
        UNIT_ASSERT_VALUES_EQUAL(info.State, MEM_FREE);
#endif
    }
#endif

#ifdef _win_
    void AssertHandleReleased(HANDLE mapping) {
        DWORD flags = 0;
        auto result = ::GetHandleInformation(mapping, &flags);
        auto error = ::GetLastError();
        UNIT_ASSERT(!result);
        UNIT_ASSERT_VALUES_EQUAL(error, ERROR_INVALID_HANDLE);
    }

    Y_UNIT_TEST(FailedViewClosesMapping) {
        // A read-only mapping cannot provide the writable view requested by the log.
        HANDLE mapping = ::CreateFileMapping(
            INVALID_HANDLE_VALUE, nullptr, PAGE_READONLY, 0, MappingSize, nullptr);
        UNIT_ASSERT(mapping != nullptr);
        UNIT_ASSERT_EXCEPTION(TMemoryLogMappingTestAccess::MapViewOrClose(mapping, MappingSize), std::bad_alloc);
        AssertHandleReleased(mapping);
    }
#endif

    Y_UNIT_TEST(AssignmentReleasesOldMapping) {
        TArea source(MappingSize);
        TArea target(2 * MappingSize);
        auto* sourceAddress = source.GetPtr();
#if defined(_linux_) || defined(_win_)
        auto* oldTargetAddress = target.GetPtr();
#endif
#ifdef _win_
        auto sourceMapping = TMemoryLogMappingTestAccess::GetMapping(source);
        auto oldTargetMapping = TMemoryLogMappingTestAccess::GetMapping(target);
#endif

        target = std::move(source);

#if defined(_linux_) || defined(_win_)
        AssertViewReleased(oldTargetAddress);
#endif
#ifdef _win_
        AssertHandleReleased(oldTargetMapping);
        UNIT_ASSERT(TMemoryLogMappingTestAccess::GetMapping(target) == sourceMapping);
        UNIT_ASSERT(TMemoryLogMappingTestAccess::GetMapping(source) == nullptr);
#endif
        UNIT_ASSERT(target.GetPtr() == sourceAddress);
        UNIT_ASSERT_VALUES_EQUAL(target.GetSize(), MappingSize);
        UNIT_ASSERT(source.GetPtr() == nullptr);
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 0);
    }

    Y_UNIT_TEST(SelfAssignmentKeepsMapping) {
        TArea area(MappingSize);
        auto* address = area.GetPtr();
        auto* alias = &area;
        area = std::move(*alias);
        UNIT_ASSERT(area.GetPtr() == address);
        UNIT_ASSERT_VALUES_EQUAL(area.GetSize(), MappingSize);
    }

    Y_UNIT_TEST(ConstructionTransfersMapping) {
        TArea source(MappingSize);
        auto* address = source.GetPtr();
#ifdef _win_
        auto mapping = TMemoryLogMappingTestAccess::GetMapping(source);
#endif
        {
            TArea target(std::move(source));
            UNIT_ASSERT(target.GetPtr() == address);
            UNIT_ASSERT_VALUES_EQUAL(target.GetSize(), MappingSize);
            UNIT_ASSERT(source.GetPtr() == nullptr);
            UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 0);
#ifdef _win_
            UNIT_ASSERT(TMemoryLogMappingTestAccess::GetMapping(target) == mapping);
            UNIT_ASSERT(TMemoryLogMappingTestAccess::GetMapping(source) == nullptr);
#endif
        }
#if defined(_linux_) || defined(_win_)
        AssertViewReleased(address);
#endif
#ifdef _win_
        AssertHandleReleased(mapping);
#endif
    }
}
