#include "cache_mapping_test.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>
#include <util/system/info.h>

#include <utility>

namespace NKikimr::NSharedCache {

Y_UNIT_TEST_SUITE(TCacheSpaceTest) {
    Y_UNIT_TEST(MappingFactoryReturnsInvalidOnFailureAndTransfersOwnership) {
        const size_t size = NSystemInfo::GetPageSize();
        char marker = 0;
        char* base = &marker;
        UNIT_ASSERT(!TSpaceMapping::Create(2 * size, size, base));
        UNIT_ASSERT(!base);

        auto mapping = TSpaceMapping::Create(size, size, base);
        UNIT_ASSERT(mapping);
        UNIT_ASSERT(base);
        base[0] = 17;
        auto moved = std::move(mapping);
        UNIT_ASSERT(!mapping);
        UNIT_ASSERT(moved);
        mapping = std::move(moved);
        UNIT_ASSERT(!moved);
        UNIT_ASSERT(mapping);
        UNIT_ASSERT_VALUES_EQUAL(base[0], 17);
    }

    Y_UNIT_TEST(CancelRejectedResizeSkipsCleanup) {
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t pageSize = NSystemInfo::GetPageSize();
        const size_t reserved = 2 * pageSize;
        char* base = nullptr;
        auto mapping =
            TSpaceMapping::Create(reserved, reserved, base, TSpaceMapping::EAddressMode::Stable);
        UNIT_ASSERT(mapping);
        base[pageSize - 1] = 17;
        base[reserved - 1] = 29;

        char* candidate = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(pageSize, candidate));
        mapping.PublishResize(candidate, pageSize);

        auto failCleanup = [](EStep step) noexcept {
            return step != EStep::Unmap
                && step != EStep::ShrinkBacking
                && step != EStep::DiscardTail;
        };
        TSpaceMappingTestAccess::SetHook(mapping, failCleanup);
        for (size_t rejected : { size_t{ 0 }, reserved + pageSize }) {
            UNIT_ASSERT(!mapping.PrepareResize(rejected, candidate));
            UNIT_ASSERT(!candidate);
            UNIT_ASSERT(mapping.Cancel(candidate, rejected));
            UNIT_ASSERT(!candidate);
            UNIT_ASSERT(mapping.NeedsRelease(base, reserved, base, pageSize));
            UNIT_ASSERT_VALUES_EQUAL(base[reserved - 1], 29);
        }

        TSpaceMappingTestAccess::ClearHook(mapping);
        void* old = base;
        UNIT_ASSERT(mapping.ReleaseRetired(old, reserved, base, pageSize));
        UNIT_ASSERT(!mapping.NeedsRelease(old, reserved, base, pageSize));
        UNIT_ASSERT_VALUES_EQUAL(base[pageSize - 1], 17);
    }

    Y_UNIT_TEST(MappingCancellationRetainsPartialAliasAndBackingProgress) {
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t small = NSystemInfo::GetPageSize() * 2;
        const size_t large = small * 2;
        for (bool failAfterMap : { false, true }) {
            void* base = nullptr;
            auto mapping = TSpaceMapping::Create(small, large, base);
            UNIT_ASSERT(mapping);
            static_cast<char*>(base)[0] = 17;
            static_cast<char*>(base)[small - 1] = 29;
            bool failUnmap = true;
            bool failTruncate = true;
            ui32 maps = 0;
            ui32 unmaps = 0;
            ui32 truncates = 0;
            auto hook = [&](EStep step) noexcept {
                switch (step) {
                    case EStep::Map:
                        ++maps;
                        return failAfterMap;
                    case EStep::AfterMap:
                        return false;
                    case EStep::Unmap:
                        ++unmaps;
                        return !failUnmap;
                    case EStep::ShrinkBacking:
                        ++truncates;
                        return !failTruncate;
                    default:
                        return true;
                }
            };
            TSpaceMappingTestAccess::SetHook(mapping, hook);
            char* candidate = nullptr;
            const bool prepared = mapping.PrepareResize(large, candidate);
            Y_DEFER {
                TSpaceMappingTestAccess::ClearHook(mapping);
                mapping.Cancel(candidate, large);
            };
            if (maps == 0) {
                // Stable reserved backends have no disposable aliases
                continue;
            }
            UNIT_ASSERT(!prepared);
            UNIT_ASSERT_VALUES_EQUAL(bool(candidate), failAfterMap);
            const auto partial = candidate;
            UNIT_ASSERT(!mapping.Cancel(candidate, large));
            UNIT_ASSERT_VALUES_EQUAL(candidate, partial);
            if (failAfterMap) {
                UNIT_ASSERT_VALUES_EQUAL(unmaps, 1);
                UNIT_ASSERT_VALUES_EQUAL(truncates, 0);
                failUnmap = false;
                UNIT_ASSERT(!mapping.Cancel(candidate, large));
            }
            UNIT_ASSERT(!candidate);
            UNIT_ASSERT_VALUES_EQUAL(truncates, 1);
            const ui32 completedUnmaps = unmaps;
            failTruncate = false;
            UNIT_ASSERT(mapping.Cancel(candidate, large));
            UNIT_ASSERT_VALUES_EQUAL(unmaps, completedUnmaps);
            UNIT_ASSERT_VALUES_EQUAL(truncates, 2);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<char*>(base)[0], 17);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<char*>(base)[small - 1], 29);
            TSpaceMappingTestAccess::ClearHook(mapping);
            UNIT_ASSERT(mapping.PrepareResize(large, candidate));
            UNIT_ASSERT(mapping.Cancel(candidate, large));
        }
    }

    Y_UNIT_TEST(SameSizeAndShrinkCancellationPreservePublishedMapping) {
        const size_t small = NSystemInfo::GetPageSize() * 2;
        const size_t large = small * 2;
        for (auto mode : {
            TSpaceMapping::EAddressMode::Default,
            TSpaceMapping::EAddressMode::Stable,
        })
        {
            void* base = nullptr;
            auto mapping = TSpaceMapping::Create(large, large * 2, base, mode);
            UNIT_ASSERT(mapping);
            auto* bytes = static_cast<char*>(base);
            bytes[large - 1] = 53;
            for (size_t target : { large, small }) {
                void* candidate = nullptr;
                UNIT_ASSERT(mapping.PrepareResize(target, candidate));
                UNIT_ASSERT(mapping.Cancel(candidate, target));
                UNIT_ASSERT(!candidate);
                UNIT_ASSERT_VALUES_EQUAL(bytes[large - 1], 53);
            }
        }
    }

    Y_UNIT_TEST(DefaultMappingCancellationPreservesRetiredTail) {
        const size_t small = NSystemInfo::GetPageSize();
        const size_t large = small * 3;
        const size_t reserved = small * 4;
        char* base = nullptr;
        auto mapping = TSpaceMapping::Create(large, reserved, base);
        UNIT_ASSERT(mapping);
        base[large - 1] = 53;

        char* current = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(small, current));
        mapping.PublishResize(current, small);
        for (size_t target : { small, small * 2, reserved }) {
            char* candidate = nullptr;
            UNIT_ASSERT(mapping.PrepareResize(target, candidate));
            UNIT_ASSERT(mapping.Cancel(candidate, target));
            UNIT_ASSERT(!candidate);
            UNIT_ASSERT(mapping.NeedsRelease(nullptr, 0, current, small));
            UNIT_ASSERT_VALUES_EQUAL(base[large - 1], 53);
        }

        void* old = base;
        UNIT_ASSERT(mapping.ReleaseRetired(old, large, current, small));
        UNIT_ASSERT(!mapping.NeedsRelease(old, large, current, small));
    }

    Y_UNIT_TEST(DefaultMappingRetirementRetriesAliasAndBackingCleanup) {
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t small = NSystemInfo::GetPageSize();
        const size_t large = small * 2;
        char* base = nullptr;
        auto mapping = TSpaceMapping::Create(large, large, base);
        UNIT_ASSERT(mapping);
        base[small - 1] = 29;
        base[large - 1] = 53;

        char* current = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(small, current));
        mapping.PublishResize(current, small);
        const bool hasAlias = current != base;
        const EStep tailStep = hasAlias ? EStep::ShrinkBacking : EStep::DiscardTail;

        bool failUnmap = true;
        bool failTail = true;
        ui32 unmaps = 0;
        auto hook = [&](EStep step) noexcept {
            if (step == EStep::Unmap) {
                ++unmaps;
                return !failUnmap;
            }
            return !failTail || step != tailStep;
        };
        TSpaceMappingTestAccess::SetHook(mapping, hook);
        Y_DEFER {
            TSpaceMappingTestAccess::ClearHook(mapping);
        };

        void* old = base;
        UNIT_ASSERT(!mapping.ReleaseRetired(old, large, current, small));
        UNIT_ASSERT_VALUES_EQUAL(old, base);
        UNIT_ASSERT_VALUES_EQUAL(unmaps, hasAlias ? 1 : 0);
        const void* begin = nullptr;
        size_t size = 0;
        mapping.ReleaseRange(old, large, current, small, begin, size);
        UNIT_ASSERT_VALUES_EQUAL(begin, hasAlias ? base : base + small);
        UNIT_ASSERT_VALUES_EQUAL(size, hasAlias ? large : large - small);
        UNIT_ASSERT(mapping.NeedsRelease(nullptr, 0, current, small));
        UNIT_ASSERT_VALUES_EQUAL(base[large - 1], 53);
        UNIT_ASSERT_VALUES_EQUAL(current[small - 1], 29);

        if (hasAlias) {
            failUnmap = false;
            UNIT_ASSERT(!mapping.ReleaseRetired(old, large, current, small));
            UNIT_ASSERT(!old);
            UNIT_ASSERT_VALUES_EQUAL(unmaps, 2);
            UNIT_ASSERT(mapping.NeedsRelease(old, large, current, small));
        }

        const ui32 completedUnmaps = unmaps;
        failTail = false;
        UNIT_ASSERT(mapping.ReleaseRetired(old, large, current, small));
        UNIT_ASSERT_VALUES_EQUAL(unmaps, completedUnmaps);
        UNIT_ASSERT(!mapping.NeedsRelease(old, large, current, small));
        UNIT_ASSERT_VALUES_EQUAL(current[small - 1], 29);
    }

    Y_UNIT_TEST(UnalignedShrinkPreservesLastLiveByte) {
        using EMode = TSpaceMapping::EAddressMode;
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t pageSize = NSystemInfo::GetPageSize();
        const size_t oldSize = pageSize + 2;
        const size_t newSize = pageSize + 1;
        for (auto mode : { EMode::Default, EMode::Stable }) {
            char* base = nullptr;
            auto mapping = TSpaceMapping::Create(oldSize, oldSize, base, mode);
            UNIT_ASSERT(mapping);
            base[pageSize] = 29;

            char* current = nullptr;
            UNIT_ASSERT(mapping.PrepareResize(newSize, current));
            mapping.PublishResize(current, newSize);
            UNIT_ASSERT_VALUES_EQUAL(current[pageSize], 29);

            auto rejectDiscard = [](EStep step) noexcept {
                return step != EStep::DiscardTail;
            };
            TSpaceMappingTestAccess::SetHook(mapping, rejectDiscard);
            Y_DEFER {
                TSpaceMappingTestAccess::ClearHook(mapping);
            };
            void* old = base;
            UNIT_ASSERT(mapping.ReleaseRetired(old, oldSize, current, newSize));
            UNIT_ASSERT_VALUES_EQUAL(current[pageSize], 29);
        }
    }

    Y_UNIT_TEST(StableMappingCancellationRetriesTailCleanup) {
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t small = NSystemInfo::GetPageSize() * 2;
        const size_t large = small * 2;
        void* base = nullptr;
        auto mapping =
            TSpaceMapping::Create(small, large, base, TSpaceMapping::EAddressMode::Stable);
        UNIT_ASSERT(mapping);
        static_cast<char*>(base)[small - 1] = 29;
        void* candidate = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(large, candidate));
        static_cast<char*>(candidate)[large - 1] = 41;
        bool fail = true;
        ui32 cleanups = 0;
        auto hook = [&](EStep step) noexcept {
            if (step == EStep::ShrinkBacking || step == EStep::DiscardTail) {
                ++cleanups;
                return !fail;
            }
            return true;
        };
        TSpaceMappingTestAccess::SetHook(mapping, hook);
        Y_DEFER {
            TSpaceMappingTestAccess::ClearHook(mapping);
            mapping.Cancel(candidate, large);
        };
        UNIT_ASSERT(!mapping.Cancel(candidate, large));
        UNIT_ASSERT_VALUES_EQUAL(cleanups, 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<char*>(base)[small - 1], 29);
        fail = false;
        UNIT_ASSERT(mapping.Cancel(candidate, large));
        UNIT_ASSERT_VALUES_EQUAL(cleanups, 2);
        UNIT_ASSERT(!candidate);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<char*>(base)[small - 1], 29);
    }

    Y_UNIT_TEST(StableMappingCancellationAndRegrowthPreserveLivePrefix) {
        const size_t small = NSystemInfo::GetPageSize() * 2;
        const size_t large = small * 2;
        void* base = nullptr;
        auto mapping =
            TSpaceMapping::Create(small, large * 2, base, TSpaceMapping::EAddressMode::Stable);
        UNIT_ASSERT(mapping);
        auto* bytes = static_cast<char*>(base);
        bytes[0] = 17;
        bytes[small - 1] = 29;

        void* prepared = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(large, prepared));
        UNIT_ASSERT_VALUES_EQUAL(prepared, base);
        static_cast<char*>(prepared)[large - 1] = 41;
        UNIT_ASSERT(mapping.Cancel(prepared, large));
        UNIT_ASSERT_VALUES_EQUAL(bytes[0], 17);
        UNIT_ASSERT_VALUES_EQUAL(bytes[small - 1], 29);

        UNIT_ASSERT(mapping.PrepareResize(large, prepared));
        UNIT_ASSERT_VALUES_EQUAL(prepared, base);
        bytes[large - 1] = 53;
        mapping.PublishResize(prepared, large);
        void* old = base;
        UNIT_ASSERT(mapping.ReleaseRetired(old, small, base, large));
        UNIT_ASSERT_VALUES_EQUAL(bytes[small - 1], 29);

        UNIT_ASSERT(mapping.PrepareResize(small, prepared));
        UNIT_ASSERT(mapping.Cancel(prepared, small));
        UNIT_ASSERT_VALUES_EQUAL(bytes[large - 1], 53);

        UNIT_ASSERT(mapping.PrepareResize(small, prepared));
        mapping.PublishResize(prepared, small);
        for (size_t target : { small, large * 2 }) {
            UNIT_ASSERT(mapping.PrepareResize(target, prepared));
            UNIT_ASSERT(mapping.Cancel(prepared, target));
            UNIT_ASSERT(!prepared);
            const void* begin = nullptr;
            size_t size = 0;
            mapping.ReleaseRange(base, large, base, small, begin, size);
            UNIT_ASSERT_VALUES_EQUAL(begin, bytes + small);
            UNIT_ASSERT_VALUES_EQUAL(size, large - small);
            UNIT_ASSERT_VALUES_EQUAL(bytes[large - 1], 53);
        }
        old = base;
        UNIT_ASSERT(mapping.ReleaseRetired(old, large, base, small));
        UNIT_ASSERT_VALUES_EQUAL(bytes[0], 17);
        UNIT_ASSERT_VALUES_EQUAL(bytes[small - 1], 29);

        UNIT_ASSERT(mapping.PrepareResize(large, prepared));
        UNIT_ASSERT(mapping.Cancel(prepared, large));
        UNIT_ASSERT(!mapping.NeedsRelease(old, large, base, small));

        UNIT_ASSERT(mapping.PrepareResize(large, prepared));
        UNIT_ASSERT_VALUES_EQUAL(prepared, base);
        bytes[large - 1] = 67;
        mapping.PublishResize(prepared, large);
        old = base;
        UNIT_ASSERT(mapping.ReleaseRetired(old, small, base, large));
        UNIT_ASSERT_VALUES_EQUAL(bytes[small - 1], 29);
        UNIT_ASSERT_VALUES_EQUAL(bytes[large - 1], 67);
    }

    Y_UNIT_TEST(StableMappingReleaseRangeUsesBackingExtent) {
        using EStep = TSpaceMappingTestAccess::EStep;
        const size_t small = NSystemInfo::GetPageSize() * 2;
        const size_t middle = small * 2;
        const size_t large = small * 4;
        void* base = nullptr;
        auto mapping =
            TSpaceMapping::Create(small, large, base, TSpaceMapping::EAddressMode::Stable);
        UNIT_ASSERT(mapping);
        auto* bytes = static_cast<char*>(base);
        bytes[small - 1] = 17;

        // A smaller preparation can supersede an earlier growth
        void* prepared = nullptr;
        UNIT_ASSERT(mapping.PrepareResize(large, prepared));
        bytes[large - 1] = 41;
        UNIT_ASSERT(mapping.PrepareResize(middle, prepared));
        UNIT_ASSERT_VALUES_EQUAL(prepared, base);
        bytes[middle - 1] = 29;
        mapping.PublishResize(prepared, middle);
        const void* begin = nullptr;
        size_t size = 0;
        UNIT_ASSERT(mapping.NeedsRelease(base, small, base, middle));
        mapping.ReleaseRange(base, small, base, middle, begin, size);
        UNIT_ASSERT_VALUES_EQUAL(begin, bytes + middle);
        UNIT_ASSERT_VALUES_EQUAL(size, large - middle);

        auto failCleanup = [](EStep step) noexcept {
            return step != EStep::ShrinkBacking && step != EStep::DiscardTail;
        };
        TSpaceMappingTestAccess::SetHook(mapping, failCleanup);
        void* old = base;
        UNIT_ASSERT(!mapping.ReleaseRetired(old, small, base, middle));
        UNIT_ASSERT_VALUES_EQUAL(old, base);
        UNIT_ASSERT(mapping.NeedsRelease(old, small, base, middle));
        mapping.ReleaseRange(old, small, base, middle, begin, size);
        UNIT_ASSERT_VALUES_EQUAL(begin, bytes + middle);
        UNIT_ASSERT_VALUES_EQUAL(size, large - middle);

        TSpaceMappingTestAccess::ClearHook(mapping);
        UNIT_ASSERT(mapping.ReleaseRetired(old, small, base, middle));
        UNIT_ASSERT(!mapping.NeedsRelease(old, small, base, middle));
        UNIT_ASSERT_VALUES_EQUAL(bytes[small - 1], 17);
        UNIT_ASSERT_VALUES_EQUAL(bytes[middle - 1], 29);
    }
}

} // namespace NKikimr::NSharedCache
