#pragma once

#include "defs.h"
#include "tablet_flat_executor.h"
#include "flat_sausagecache.h"

#include <util/generic/intrlist.h>
#include <util/generic/ptr.h>
#include <util/system/hp_timer.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/wilson_ids/wilson.h>

namespace NKikimr {
namespace NTabletFlatExecutor {

    enum class ESeatState {
        None,
        Pending,
        Active,
        ActiveLow,
        Postponed,
        Waiting,
        Done,
    };

    struct TSeat : public TIntrusiveListItem<TSeat> {
    private:
        struct TOffsetHash {
            size_t operator()(TPageOffset offset) const noexcept {
                return offset.IsPageIndex() ? offset.AsPageIndex() : THash<TPageOffset>{}(offset);
            }
        };

        using TPinnedPages = THashMap<TPageOffset, TPrivatePageCache::TPinnedPage, TOffsetHash>;

    public:
        TSeat(const TSeat&) = delete;

        TSeat(ui64 uniqId, TAutoPtr<ITransaction> self)
            : UniqID(uniqId)
            , Self(self)
            , TxType(Self->GetTxType())
        {
        }

        void Describe(IOutputStream &out) const
        {
            out << "Tx{" << UniqID << ", ";
            Self->Describe(out);
            out << "}";
        }

        bool IsTerminated() const {
            return TerminationReason != ETerminationReason::None;
        }

        void Complete(const TActorContext& ctx, bool isRW);

        void StartEnqueuedSpan() {
            WaitingSpan = NWilson::TSpan(TWilsonTablet::TabletDetailed, Self->TxSpan.GetTraceId(), "Tablet.Transaction.Enqueued");
        }

        void FinishEnqueuedSpan() {
            WaitingSpan.EndOk();
        }

        void CreatePendingSpan() {
            WaitingSpan = NWilson::TSpan(TWilsonTablet::TabletDetailed, Self->TxSpan.GetTraceId(), "Tablet.Transaction.Pending");
        }

        void FinishPendingSpan() {
            WaitingSpan.EndOk();
        }

        NWilson::TTraceId GetTxTraceId() const {
            return Self->TxSpan.GetTraceId();
        }

        const ui64 UniqID;
        const TAutoPtr<ITransaction> Self;
        const TTxType TxType;
        NWilson::TSpan WaitingSpan;
        ui64 Retries = 0;
        THashMap<TLogoBlobID, TPinnedPages> Pinned;

        THPTimer LatencyTimer;
        THPTimer CommitTimer;

        double CPUExecTime = 0;
        double CPUBookkeepingTime = 0;

        ui64 MemoryTouched = 0;
        ui64 RequestedMemory = 0;

        ui64 CurrentTxDataLimit = 0;
        ui64 CurrentMemoryLimit = 0;
        ui32 NotEnoughMemoryCount = 0;
        ui64 TaskId = 0;

        ESeatState State = ESeatState::None;
        bool LowPriority = false;
        bool Cancelled = false;

        TAutoPtr<TMemoryToken> AttachedMemory;
        TIntrusivePtr<TMemoryGCToken> CapturedMemory;
        TVector<std::function<void()>> OnPersistent;

        ETerminationReason TerminationReason = ETerminationReason::None;

        TSeat *NextCommitTx = nullptr;
    };


}
}
