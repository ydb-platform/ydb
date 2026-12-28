#include "fresh_segment.h"

#include <atomic>

namespace NKikimr {

    namespace NFreshSegment {
        namespace {
            // Limit the packed arrays allocated while original indexes can still be pinned.
            constexpr size_t IndexPackingBudgetBytes = 64 * 1024 * 1024;
            constinit std::atomic<size_t> ReservedIndexPackingBytes{0};
        }

        TIndexPackingReservation::TIndexPackingReservation(size_t bytes) {
            size_t used = ReservedIndexPackingBytes.load(std::memory_order_relaxed);
            while (bytes && bytes <= IndexPackingBudgetBytes - used) {
                if (ReservedIndexPackingBytes.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed)) {
                    Bytes = bytes;
                    break;
                }
            }
        }

        TIndexPackingReservation::TIndexPackingReservation(TIndexPackingReservation&& other) noexcept
            : Bytes(std::exchange(other.Bytes, 0))
        {}

        TIndexPackingReservation::~TIndexPackingReservation() {
            if (Bytes) {
                ReservedIndexPackingBytes.fetch_sub(Bytes, std::memory_order_relaxed);
            }
        }

        size_t TIndexPackingReservation::GetAvailableBytes() {
            return IndexPackingBudgetBytes - ReservedIndexPackingBytes.load(std::memory_order_relaxed);
        }
    } // NFreshSegment

    template class TFreshIndexAndDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
    template class TFreshIndexAndDataSnapshot<TKeyBarrier, TMemRecBarrier>;
    template class TFreshIndexAndDataSnapshot<TKeyBlock, TMemRecBlock>;

    template class TFreshIndexAndData<TKeyLogoBlob, TMemRecLogoBlob>;
    template class TFreshIndexAndData<TKeyBarrier, TMemRecBarrier>;
    template class TFreshIndexAndData<TKeyBlock, TMemRecBlock>;

    template class TFreshSegmentSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
    template class TFreshSegmentSnapshot<TKeyBarrier, TMemRecBarrier>;
    template class TFreshSegmentSnapshot<TKeyBlock, TMemRecBlock>;

    template class TFreshSegment<TKeyLogoBlob, TMemRecLogoBlob>;
    template class TFreshSegment<TKeyBarrier, TMemRecBarrier>;
    template class TFreshSegment<TKeyBlock, TMemRecBlock>;

} // NKikimr
