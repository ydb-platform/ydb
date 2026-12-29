#pragma once

#include <util/system/compiler.h>
#include <util/system/types.h>
#include <util/system/yassert.h>

#include <atomic>
#include <span>
#include <utility>

namespace NKikimr::NSharedCache {

using TRingItem = ui64;

struct TRingExchangeResult {
    std::atomic<TRingItem>* Slot = nullptr;
    TRingItem Previous = 0;
};

namespace NDetail {

// Slot release/acquire transfers the preceding handle cleanup or membership update to the next token owner.
class TRingCursors {
private:
    struct alignas(64) TCursor {
        explicit TCursor(ui64 value) noexcept
            : Value(value)
        {}

        std::atomic<ui64> Value;
    };

public:
    using TSlots = std::span<std::atomic<TRingItem>>;

    TRingCursors(ui64 headPosition, ui64 tailPosition) noexcept
        : Head_(headPosition)
        , Tail_(tailPosition)
    {}

    Y_FORCE_INLINE TRingExchangeResult PopExchange(TSlots slots) noexcept {
        return PopExchange(slots, [] {
        });
    }

    template <class TOnReserved>
    Y_FORCE_INLINE TRingExchangeResult PopExchange(
        TSlots slots,
        TOnReserved&& onReserved) noexcept(noexcept(std::forward<TOnReserved>(onReserved)()))
    {
        Y_DEBUG_ABORT_UNLESS(slots.data() && !slots.empty());
        const ui64 position = Head_.Value.fetch_add(ui64{ 1 }, std::memory_order_relaxed);
        auto* slot = SlotAt(slots, position);
        std::forward<TOnReserved>(onReserved)();
        return { slot, slot->exchange(0, std::memory_order_acquire) };
    }

    template <bool AdvanceHead, class TOnReserved>
    Y_FORCE_INLINE TRingExchangeResult PutAndPopExchange(
        TSlots slots,
        TRingItem item,
        TOnReserved&& onReserved) noexcept(noexcept(std::forward<TOnReserved>(onReserved)()))
    {
        Y_DEBUG_ABORT_UNLESS(item != 0);
        Y_DEBUG_ABORT_UNLESS(slots.data() && !slots.empty());

        const ui64 position = Tail_.Value.fetch_add(ui64{ 1 }, std::memory_order_relaxed);
        if constexpr (AdvanceHead) {
            Head_.Value.fetch_add(ui64{ 1 }, std::memory_order_relaxed);
        }
        auto* slot = SlotAt(slots, position);
        std::forward<TOnReserved>(onReserved)();
        return { slot, slot->exchange(item, std::memory_order_acq_rel) };
    }

private:
    // Counter rollover can repeat or skip slots in a non-power-of-two ring
    Y_FORCE_INLINE static std::atomic<TRingItem>* SlotAt(TSlots slots, ui64 position) noexcept {
        return slots.data() + position % slots.size();
    }

    TCursor Head_;
    TCursor Tail_;
};

} // namespace NDetail

class TRingState {
private:
    struct TBacking {
        NDetail::TRingCursors Cursors;
    };

public:
    using TSlots = NDetail::TRingCursors::TSlots;

    class TRing {
    public:
        TRing(TBacking& backing, TSlots slots) noexcept
            : Backing_(backing)
            , Slots_(slots)
        {}

        size_t Capacity() const noexcept {
            return Slots_.size();
        }

        Y_FORCE_INLINE TRingItem PutAndPop(TRingItem item) const noexcept {
            const auto result = PutAndPopWithHook(item, [] {
            });
            return result.Previous;
        }

        Y_FORCE_INLINE TRingItem Pop() const noexcept {
            return Backing_.Cursors.PopExchange(Slots_).Previous;
        }

    private:
        friend class TCacheCyclicBufferTestAccess;

        template <class TOnReserved>
        Y_FORCE_INLINE TRingExchangeResult
        PutAndPopWithHook(TRingItem item, TOnReserved&& onReserved) const
            noexcept(noexcept(std::forward<TOnReserved>(onReserved)()))
        {
            return Backing_.Cursors.PutAndPopExchange<true>(
                Slots_, item, std::forward<TOnReserved>(onReserved));
        }

        template <class TOnReserved>
        Y_FORCE_INLINE TRingItem PopWithHook(TOnReserved&& onReserved) const
            noexcept(noexcept(std::forward<TOnReserved>(onReserved)()))
        {
            return Backing_.Cursors.PopExchange(Slots_, std::forward<TOnReserved>(onReserved))
                .Previous;
        }

        TBacking& Backing_;
        TSlots Slots_;
    };

    explicit TRingState(ui64 initialPosition = 0) noexcept
        : Backing_{ { initialPosition, initialPosition } }
    {}

    [[nodiscard]] TRing MakeRing(TSlots slots) & noexcept {
        return TRing(Backing_, slots);
    }

private:
    TBacking Backing_;
};

static_assert(sizeof(TRingState) == 128);

class TFreeRingState {
private:
    struct TBacking {
        NDetail::TRingCursors Cursors;
        std::atomic<ui64> Count;

        Y_FORCE_INLINE void RemoveOne() noexcept {
            const ui64 previous = Count.fetch_sub(1, std::memory_order_relaxed);
            Y_DEBUG_ABORT_UNLESS(previous > 0);
        }
    };

public:
    using TSlots = NDetail::TRingCursors::TSlots;

    class TRing {
    public:
        TRing(TBacking& backing, TSlots slots) noexcept
            : Backing_(backing)
            , Slots_(slots)
        {}

        Y_FORCE_INLINE TRingExchangeResult Pop() const noexcept {
            return Pop([] {
            });
        }

        Y_FORCE_INLINE TRingExchangeResult Return(TRingItem item) const noexcept {
            return Return(item, [] {
            });
        }

    private:
        friend class TCacheCyclicBufferTestAccess;

        // Hooks run after the slot changes and must not throw
        template <class TOnExchange>
        Y_FORCE_INLINE TRingExchangeResult Pop(TOnExchange&& onExchange) const noexcept {
            if (Backing_.Count.load(std::memory_order_relaxed) == 0) {
                return {};
            }
            const auto result = Backing_.Cursors.PopExchange(Slots_);
            std::forward<TOnExchange>(onExchange)();
            if (result.Previous != 0) {
                Backing_.RemoveOne();
            }
            return result;
        }

        template <class TOnExchange>
        Y_FORCE_INLINE TRingExchangeResult
        Return(TRingItem item, TOnExchange&& onExchange) const noexcept
        {
            Backing_.Count.fetch_add(1, std::memory_order_relaxed);
            const auto result = Backing_.Cursors.PutAndPopExchange<false>(Slots_, item, [] {
            });
            std::forward<TOnExchange>(onExchange)();
            if (Y_UNLIKELY(result.Previous != 0)) {
                Backing_.RemoveOne();
            }
            return result;
        }

        TBacking& Backing_;
        TSlots Slots_;
    };

    TFreeRingState(ui64 headPosition, ui64 tailPosition, ui64 count) noexcept
        : Backing_{ { headPosition, tailPosition }, { count } }
    {}

    [[nodiscard]] TRing MakeRing(TSlots slots) & noexcept {
        return TRing(Backing_, slots);
    }

    ui64 Count() const noexcept {
        return Backing_.Count.load(std::memory_order_relaxed);
    }

private:
    friend class TCacheCyclicBufferTestAccess;

    // Clears may target slots in a retired mapping
    Y_FORCE_INLINE TRingItem Clear(std::atomic<TRingItem>* slot) noexcept;

    Y_FORCE_INLINE bool ClearSafe(std::atomic<TRingItem>* slot, TRingItem expected) noexcept;

private:
    TBacking Backing_;
};

// Inline implementations

Y_FORCE_INLINE TRingItem TFreeRingState::Clear(std::atomic<TRingItem>* slot) noexcept {
    Y_DEBUG_ABORT_UNLESS(slot);
    const TRingItem previous = slot->exchange(0, std::memory_order_acquire);
    if (previous != 0) {
        Backing_.RemoveOne();
    }
    return previous;
}

Y_FORCE_INLINE bool TFreeRingState::ClearSafe(std::atomic<TRingItem>* slot, TRingItem expected)
    noexcept
{
    Y_DEBUG_ABORT_UNLESS(slot && expected != 0);
    if (!slot->compare_exchange_strong(
            expected, 0, std::memory_order_acquire, std::memory_order_relaxed))
    {
        return false;
    }
    Backing_.RemoveOne();
    return true;
}

} // namespace NKikimr::NSharedCache
