#include <ydb/core/tablet_flat/cache/cache_accounting.h>

#include <ydb/library/actors/util/shared_data_backtracing_owner.h>

#include <library/cpp/testing/unittest/registar.h>

#include <type_traits>

namespace NKikimr::NSharedCache {

namespace {

    static_assert(!std::is_move_constructible_v<TCacheAccount>);
    static_assert(!std::is_default_constructible_v<TCacheAccounting>);
    static_assert(std::is_nothrow_move_constructible_v<TCachePendingBuffers>);
    static_assert(!std::is_copy_constructible_v<TCachePendingBuffers>);

    class TDescriptor final : public NPageCollection::IPageCollection {
    public:
        TDescriptor(
            TSharedData raw,
            ui64 fixedBytes,
            ui32 id = 1,
            std::atomic<ui32>* destroyed = nullptr)
            : Id_(77, 1, id)
            , Raw_(std::move(raw))
            , FixedBytes_(fixedBytes)
            , Destroyed_(destroyed)
        {}

        ~TDescriptor() override {
            if (Destroyed_) {
                Destroyed_->fetch_add(1, std::memory_order_relaxed);
            }
        }

        const TLogoBlobID& Label() const noexcept override {
            return Id_;
        }

        ui32 Total() const noexcept override {
            return 0;
        }

        NPageCollection::TInfo Page(ui32) const override {
            return {};
        }

        NPageCollection::TBorder Bounds(ui32) const override {
            return {};
        }

        NPageCollection::TBorder Bounds(const NPageCollection::TPageLocation&) const override {
            return {};
        }

        NPageCollection::TGlobId Glob(ui32) const override {
            return {};
        }

        bool Verify(ui32, TArrayRef<const char>) const override {
            return false;
        }

        bool Verify(const NPageCollection::TPageLocation&, TArrayRef<const char>) const override {
            return false;
        }

        size_t BackingSize() const noexcept override {
            return 0;
        }

        NPageCollection::TPageLocation GetLocation(ui32) const override {
            return {};
        }

        ui64 GetMetadataMemoryUsage() const noexcept override {
            return FixedBytes_ + Raw_.GetAllocationSize();
        }

        const TSharedData& GetMetadataBuffer() const noexcept override {
            return Raw_;
        }

    private:
        const TLogoBlobID Id_;
        const TSharedData Raw_;
        const ui64 FixedBytes_;
        std::atomic<ui32>* const Destroyed_;
    };

} // namespace

Y_UNIT_TEST_SUITE(TCacheAccountingTest) {
    Y_UNIT_TEST(PendingChargeMovesWithTheReplyBuffer) {
        TCacheAccount account;
        TCacheAccounting accounting(account);
        auto first = TSharedData::Uninitialized(100);
        auto second = TSharedData::Uninitialized(100);
        const ui64 bytes = second.GetAllocationSize();
        const auto* identity = second.data();
        auto pending = accounting.TrackPendingBuffers();
        pending.AccountBuffer(accounting, first);
        pending.AccountBuffer(accounting, second);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 2 * bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.PendingBufferBytes(), 2 * bytes);
        auto reply = std::move(pending);
        auto amount = reply.Take(second);
        auto loaded = std::move(second);
        UNIT_ASSERT(!second);
        UNIT_ASSERT(loaded.data() == identity);
        reply.Reset(accounting);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.PendingBufferBytes(), bytes);
        amount.Publish(accounting);
        UNIT_ASSERT_VALUES_EQUAL(accounting.PendingBufferBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.BufferBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.MetadataBytes(), 0);
        accounting.ReleaseBuffer(loaded);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 0);
        UNIT_ASSERT(first && loaded);
    }

    Y_UNIT_TEST(AbandonedReplyRefundsEvenWhileCallerOwnsTheBuffer) {
        auto buffer = TSharedData::Copy(TString(100, 'x'));
        TCacheAccount account;
        TCacheAccounting accounting(account);
        auto reply = TCacheAccounting(account).TrackPendingBuffers();
        reply.AccountBuffer(accounting, buffer);
        const ui64 bytes = buffer.GetAllocationSize();
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), bytes);
        reply.Reset(accounting);
        UNIT_ASSERT_VALUES_EQUAL(accounting.PendingBufferBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(buffer.data()[0], 'x');
    }

    Y_UNIT_TEST(MetadataIOIsChargedWithoutPagePrepayment) {
        auto raw = TSharedData::Uninitialized(64);
        const ui64 bytes = raw.GetAllocationSize();
        TCacheAccount account;
        TCacheAccounting accounting(account);
        auto pending = accounting.TrackMetadataBuffers();
        pending.AccountBuffer(accounting, raw);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.MetadataBytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(accounting.BufferBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(accounting.PendingBufferBytes(), 0);
        pending.Reset(accounting);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 0);
        UNIT_ASSERT(raw);
    }

    Y_UNIT_TEST(ExplicitReleaseUsesFullSizeWithATrimmedOrTracedBuffer) {
        auto raw = TSharedData::Copy(TString(128, 'x'));
        auto trimmed = raw;
        trimmed.TrimBack(16);
        TCacheAccount account;
        TCacheAccounting accounting(account);
        auto pending = accounting.TrackPendingBuffers();
        pending.AccountBuffer(accounting, trimmed);
        TBackTracingOwner::FakeOwner(raw);
        pending.Publish(accounting);
        UNIT_ASSERT_VALUES_EQUAL(accounting.BufferBytes(), raw.GetAllocationSize());
        accounting.ReleaseBuffer(trimmed);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(raw.data()[0], 'x');
    }

    Y_UNIT_TEST(MetadataChargeEndsBeforeDescriptorDestruction) {
        TCacheAccount account;
        TCacheAccounting accounting(account);
        auto raw = TSharedData::Copy(TString(64, 'm'));
        std::atomic<ui32> destroyed = 0;
        auto descriptor = MakeIntrusiveConst<TDescriptor>(raw, ui64{ 12 }, ui32{ 1 }, &destroyed);
        const ui64 footprint = accounting.MetadataFootprint(*descriptor);
        UNIT_ASSERT_VALUES_EQUAL(footprint, raw.GetAllocationSize() + 12);
        UNIT_ASSERT_VALUES_EQUAL(accounting.MetadataBytes(), 0);
        accounting.AddMetadataBytes(footprint);
        UNIT_ASSERT_VALUES_EQUAL(accounting.MetadataBytes(), footprint);
        accounting.RemoveMetadataBytes(footprint);
        UNIT_ASSERT_VALUES_EQUAL(accounting.GetMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        descriptor.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(raw.data()[0], 'm');
    }
}

} // namespace NKikimr::NSharedCache
