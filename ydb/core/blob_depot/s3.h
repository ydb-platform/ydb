#pragma once

#include "defs.h"
#include "blob_depot_tablet.h"
#include "cooling_index.h"

#include <ydb/core/util/backoff.h>

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TS3Manager {
        TBlobDepot* const Self;
        // Set by NodeWarden after it has bound this tablet generation to a concrete router.
        TActorId WrapperId;
        ui32 RouterGeneration = 0;
        TString BasePath;
        TString Bucket;
        std::shared_ptr<const TString> DeleteRoute;


        ui64 NextKeyId = 1;

    public:
        TS3Manager(TBlobDepot *self);
        ~TS3Manager();

        void Init(const NKikimrBlobDepot::TS3BackendSettings *settings);
        void TerminateAllActors();

        void Handle(TAutoPtr<IEventHandle> ev);

        const TActorId& GetWrapperId() const { return WrapperId; }
        void MaybeScheduleCooling();

        TInstant GetPutWatchRetireAt() const { return TActivationContext::Now() + PutWatchWindow; }
        void RunPutProbe();
        void SetNumPutWatches(ui64 count) {
            NumPutWatches = count;
            Self->TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_COOLING_UNFINISHED_PUT_WATCHES] = count;
        }
        void EnqueuePutWatch(TS3Locator locator, TInstant retireAt, NTabletFlatExecutor::TTransactionContext& txc);
        void AddTrashToCollect(TS3Locator locator);

        ui64 GetTotalS3TrashObjects() const { return TotalS3TrashObjects; }
        ui64 GetTotalS3TrashSize() const { return TotalS3TrashSize; }

        void OnDataLoaded();

    private: ///////////////////////////////////////////////////////////////////////////////////////////////////////////
        class TTxPrepareWriteS3;
        friend class TBlobDepot;

        TS3Locator AllocateS3Locator(ui32 len);

        // Throttling state for S3 SlowDown responses on agent put requests. Puts are issued by agents (one per
        // node), but throttling is centralized at the tablet by postponing TEvPrepareWriteS3Result.
        static constexpr ui32 SuccessesPerWriteConcurrencyStepUp = 3;

        TBackoff PutBackoff{TDuration::MilliSeconds(100), TDuration::Seconds(60)};
        TMonotonic PutThrottleUntil;
        bool PutWakeupScheduled = false;
        ui32 CurrentMaxWritesInFlight = 32;
        ui32 ConsecutiveSuccessfulWriteBatches = 0;
        ui32 S3WritesInFlight = 0;
        static constexpr size_t MaxPendingPrepareWrites = 1024;
        static constexpr size_t MaxPendingPrepareBytes = 32'000'000;
        std::deque<TEvBlobDepot::TEvPrepareWriteS3::TPtr> PendingPrepareWrites;
        size_t PendingPrepareBytes = 0;

        ui32 MaxWritesInFlight() const { return S3ControlLimit(Self->S3MaxWritesInFlight); }

        void ApplyMaxWritesInFlight() {
            if (ClampToS3ControlLimit(CurrentMaxWritesInFlight, Self->S3MaxWritesInFlight)) {
                Self->TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_S3_PUT_MAX_WRITES_IN_FLIGHT] =
                    CurrentMaxWritesInFlight;
            }
        }

        void HandlePrepareWriteS3(TEvBlobDepot::TEvPrepareWriteS3::TPtr ev);
        void StartPrepareWriteS3(TAgent& agent, TEvBlobDepot::TEvPrepareWriteS3::TPtr ev);
        void NotifyPutSlowDown();
        void HandlePutThrottleWakeup();
        void RunPendingPrepareWritesIfPossible();
        void DropPendingPrepareWrites(const TActorId& pipeServerId);
        void OnS3WriteInFlightAdded(ui32 count);
        void OnS3WriteInFlightRemoved(bool success);
        void OnS3WritesInFlightAbandoned(ui32 count);

    private: ///////////////////////////////////////////////////////////////////////////////////////////////////////////
        class TUploaderActor;
        struct TEvUploadResult;
        class TTxStageCoolingPack;
        class TTxPublishCoolingPack;

        using TPack = TCoolingIndex::TPack;
        using TPackOutcome = TCoolingIndex::TPackOutcome;
        ui32 UploadPutsInFlight = 0;
        THashSet<TS3ObjectKey> CoolingObjectsInFlight;
        THashMap<TActorId, std::pair<TS3Locator, TPack>> ActiveUploaders;

        bool CoolingRunScheduled = false;
        TWakeupTimer CoolingTimer;
        void ScheduleCooling(TMonotonic when);
        void HandleCoolingWakeup(TAutoPtr<IEventHandle> ev);
        void HandleUploadResult(TAutoPtr<IEventHandle> ev);
        void RunCooling();
        void FinishCoolingPack(TS3Locator locator, const TPack& pack, const TPackOutcome& outcome = {});
        bool CanCollectScannedObject(const TS3Locator& locator) const;

    private: ///////////////////////////////////////////////////////////////////////////////////////////////////////////
        class TScannerActor;
        class TTxProcessScannedKeys;
        struct TEvScanFound;

        class TUnfinishedPutProbe;
        enum class EProbeResult { Missing, Deleted, Error };
        struct TEvProbeFinished;
        struct TPutWatch {
            TS3Locator Locator;
            TInstant Due;
            TInstant RetireAt;
            TDuration Interval;
        };
        TDuration PutWatchWindow = TDuration::Hours(1);
        ui64 NumPutWatches = 0;
        std::deque<TPutWatch> DuePutWatches;
        bool ReadingPutWatches = false;
        bool PutWatchPageChanged = false;
        TActorId PutProbe;
        TMonotonic NextProbeAt;
        TWakeupTimer ProbeTimer;
        void ReadDuePutWatches();
        void SchedulePutProbe(TInstant when);
        void UpdatePutWatchCount(NTabletFlatExecutor::TTransactionContext& txc, bool added);
        void HandleProbeWakeup(TAutoPtr<IEventHandle> ev);
        void HandleProbeFinished(TAutoPtr<IEventHandle> ev);

        TActorId ScannerActorId;
        TBackoff ScanRetryBackoff{TDuration::Minutes(1), TDuration::Hours(1)};
        TInstant NextOrphanScan; // set when the first finite watch retires
        TString ScanMarker;
        bool ScanScheduled = false;
        void ScheduleScan(TDuration delay);

        void RunScannerActor();
        void HandleResumeScanner();
        void HandleScanner(TAutoPtr<IEventHandle> ev);

    private: ///////////////////////////////////////////////////////////////////////////////////////////////////////////
        class TDeleterActor;
        class TTxDeleteTrashS3;
        struct TEvDeleteResult;

        static constexpr ui32 SuccessesPerConcurrencyStepUp = 3;

        // items we are definitely going to delete (must be present in TrashS3)
        std::deque<TS3Locator> DeleteQueue;
        THashSet<TActorId> ActiveDeleters;
        ui32 NumDeleteTxInFlight = 0;
        ui64 TotalS3TrashObjects = 0;
        ui64 TotalS3TrashSize = 0;

        // Retry delay for failed deletes. SlowDown also decreases concurrency.
        TBackoff DeleteBackoff{TDuration::MilliSeconds(100), TDuration::Seconds(60)};
        TMonotonic DeleteThrottleUntil;
        bool DeleteWakeupScheduled = false;
        ui32 CurrentMaxDeletesInFlight = 3;
        ui32 ConsecutiveSuccessfulDeleteBatches = 0;

        ui32 MaxDeletesInFlight() const { return S3ControlLimit(Self->S3MaxDeletesInFlight); }
        ui32 MaxObjectsToDeleteAtOnce() const { return S3ControlLimit(Self->S3MaxObjectsToDeleteAtOnce); }

        void ApplyMaxDeletesInFlight() {
            if (ClampToS3ControlLimit(CurrentMaxDeletesInFlight, Self->S3MaxDeletesInFlight)) {
                Self->TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_S3_DELETE_MAX_IN_FLIGHT] =
                    CurrentMaxDeletesInFlight;
            }
        }

        void RunDeletersIfNeeded();
        void HandleDeleter(TAutoPtr<IEventHandle> ev);
        void HandleDeleteThrottleWakeup();
    };

} // NKikimr::NBlobDepot
