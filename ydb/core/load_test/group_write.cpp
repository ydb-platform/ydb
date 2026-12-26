#include "service_actor.h"
#include "size_gen.h"
#include "interval_gen.h"
#include "quantile.h"
#include "speed.h"

#include <ydb/library/yverify_stream/yverify_stream.h>
#include <ydb/core/util/lz4_data_generator.h>
#include <ydb/core/jaeger_tracing/throttler.h>

#include <google/protobuf/text_format.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/datetime/cputimer.h>
#include <util/generic/queue.h>
#include <util/generic/set.h>
#include <util/system/type_name.h>
#include <util/random/fast.h>
#include <util/random/shuffle.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_LOAD_TEST

namespace NKikimr {

namespace {

TRcBuf GenDataAsRcBuf(size_t size, IRcBufAllocator* allocator) {
    struct TRcBufWrap : public TRcBuf {
        using TRcBuf::TRcBuf;

        TRcBufWrap(const TRcBuf& rcbuf)
            : TRcBuf(rcbuf)
        {}

        TRcBufWrap(TRcBuf&& rcbuf)
            : TRcBuf(std::move(rcbuf))
        {}

        char* mutable_data() {
            return this->GetDataMut();
        }

        static TRcBufWrap Uninitialized(size_t size) {
            return TRcBuf::Uninitialized(size);
        }
    };

    TRcBufWrap data = allocator->AllocRcBuf(size, 0, 0);

    FastGenDataForLZ4<TRcBufWrap>(size, 0, data);

    return data;
}

class TLogWriterLoadTestActor : public TActorBootstrapped<TLogWriterLoadTestActor> {
    class TWakeupQueue {
        using TCallback = std::function<void(const TActorContext&)>;

        struct TEvent {
            TMonotonic Timestamp;
            TCallback Callback;

            TEvent(TMonotonic timestamp, TCallback callback)
                : Timestamp(timestamp)
                , Callback(std::move(callback))
            {}

            friend bool operator <(const TEvent& x, const TEvent& y) {
                return y.Timestamp < x.Timestamp;
            }
        };

        TPriorityQueue<TEvent> Events;

    public:
        void Wakeup(const TActorContext& ctx) {
            while (Events && TActivationContext::Monotonic() >= Events.top().Timestamp) {
                TCallback callback = std::move(Events.top().Callback);
                Events.pop();
                callback(ctx);
            }
        }

        TMaybe<TMonotonic> GetNextWakeupTime() const {
            return Events ? Events.top().Timestamp : TMaybe<TMonotonic>();
        }

        void Put(TMonotonic timestamp, TCallback callback, const TActorContext& /*ctx*/) {
            Events.emplace(timestamp, callback);
        }
    };

    class TQueryDispatcher {
        using TCallback = std::function<void(IEventBase*, const TActorContext&)>;

        ui64 NextCookie = 1;
        THashMap<ui64, TCallback> Callbacks;

    public:
        ui64 ObtainCookie(TCallback callback) {
            ui64 cookie = NextCookie++;
            Callbacks.emplace(cookie, std::move(callback));
            return cookie;
        }

        template<typename TEventPtr>
        void ProcessEvent(TEventPtr& ev, const TActorContext& ctx) {
            auto iter = Callbacks.find(ev->Cookie);
            Y_ABORT_UNLESS(iter != Callbacks.end(), "Cookie# %" PRIu64 " Type# %s", ev->Cookie, TypeName<TEventPtr>().data());
            iter->second(ev->Get(), ctx);
            Callbacks.erase(iter);
        }
    };

    struct TReqInfo {
        TDuration SendTime;
        TEvBlobStorage::EEv EvType;
        ui64 Size;
        NKikimrBlobStorage::EPutHandleClass PutHandleClass;
    };

    using TContentType = NKikimr::TEvLoadTestRequest::TStorageLoad::TContentType::E;
    using EContentType = NKikimr::TEvLoadTestRequest::TStorageLoad::TContentType;

    static TRcBuf GenerateBuffer(const TLogoBlobID& blobId, TContentType contentType,
            TRcBuf* pregenerated, bool rdmaMem, const TActorContext& ctx) {
        IRcBufAllocator* allocator = rdmaMem ? ctx.ActorSystem()->GetRcBufAllocator() : GetDefaultRcBufAllocator();
        switch (contentType) {
        case EContentType::Random: {
            if (!pregenerated || blobId.BlobSize() > pregenerated->size()) {
                return GenDataAsRcBuf(blobId.BlobSize(), allocator);
            }
            TRcBuf buffer(*pregenerated);
            buffer.TrimBack(blobId.BlobSize());
            return buffer;
        }
        case EContentType::Validated: {
            TRcBuf buffer = allocator->AllocRcBuf(blobId.BlobSize(), 0, 0);
            char* data = buffer.Detach();
            const char* src = reinterpret_cast<const char*>(&blobId);
            for (ui32 pos = 0; pos < blobId.BlobSize(); pos += sizeof(TLogoBlobID)) {
                memcpy(data + pos, src, std::min(static_cast<ui32>(sizeof(TLogoBlobID)),
                        blobId.BlobSize() - pos));
            }
            return buffer;
        }
        }
    }

    static bool ValidateBuffer(const TLogoBlobID& blobId, const char* buffer, TContentType contentType) {
        switch (contentType) {
        case EContentType::Random: {
            return true;
        }
        case EContentType::Validated: {
            const char* reference = reinterpret_cast<const char*>(&blobId);
            for (ui32 i : xrange(blobId.BlobSize())) {
                if (buffer[i] != reference[i % sizeof(TLogoBlobID)]) {
                    return false;
                }
            }
            return true;
        }
        }
    }

    struct TInFlightTracker {
    public:
        TInFlightTracker(ui32 maxRequestsInFlight = 0, ui64 maxBytesInFlight = 0)
            : MaxRequestsInFlight(maxRequestsInFlight)
            , MaxBytesInFlight(maxBytesInFlight)
            , RequestsInFlight(0)
            , BytesInFlight(0)
        {}

        bool LimitReached() const {
            return (MaxRequestsInFlight && RequestsInFlight >= MaxRequestsInFlight) ||
                    (MaxBytesInFlight && BytesInFlight >= MaxBytesInFlight);
        }

        void Request(ui64 size) {
            BytesInFlight += size;
            ++RequestsInFlight;
        }

        void Response(ui64 size) {
            Y_DEBUG_ABORT_UNLESS(BytesInFlight >= size && RequestsInFlight > 0);
            BytesInFlight -= size;
            --RequestsInFlight;
        }

        TString ToString()  const{
            return TStringBuilder() << "{"
                << " Requests# " << RequestsInFlight << "/" << MaxRequestsInFlight
                << " Bytes# " << BytesInFlight << "/" << MaxBytesInFlight
                << " }";
        }

        ui32 MaxRequestsInFlight;
        ui64 MaxBytesInFlight;
        ui32 RequestsInFlight;
        ui64 BytesInFlight;
    };

    class TInitialAllocation {
    public:
        using TProtoSettings = NKikimr::TEvLoadTestRequest::TStorageLoad::TInitialBlobAllocation;

        TInitialAllocation() = default;

        TInitialAllocation(const TProtoSettings& proto)
            : SizeGenerator(proto.GetBlobSizes())
            , SizeToWrite(proto.GetTotalSize())
            , BlobsToWrite(proto.GetBlobsNumber())
            , CollectedBlobsPerMille(std::min(proto.GetCollectedBlobsPerMille(), (ui32)1000))
            , InFlightTracker(proto.GetMaxWritesInFlight(), proto.GetMaxWriteBytesInFlight())
        {
            if (proto.HasPutHandleClass()) {
                PutHandleClass = proto.GetPutHandleClass();
            }
        }

    public:
        size_t ConfirmedSize() const {
            return ConfirmedBlobs.size();
        }

        const TLogoBlobID& operator[](ui32 idx) const {
            return ConfirmedBlobs[idx];
        }

        bool IsEmpty() const {
            return SizeToWrite == 0 && BlobsToWrite == 0;
        }

        bool CanSendRequest() {
            if (InFlightTracker.LimitReached()) {
                return false;
            }
            return !EnoughBlobsWritten(true);
        }

        bool EnoughBlobsWritten(bool countPending = false) {
            if (SizeToWrite > 0) {
                return ConfirmedDataSize + InFlightTracker.BytesInFlight * countPending >= SizeToWrite;
            } else if (BlobsToWrite > 0) {
                return ConfirmedBlobs.size() + InFlightTracker.RequestsInFlight * countPending >= BlobsToWrite;
            }
            return true;
        }

        void ConfirmBlob(const TLogoBlobID& id, bool success) {
            InFlightTracker.Response(id.BlobSize());
            if (success) {
                ConfirmedBlobs.push_back(id);
                ConfirmedDataSize += id.BlobSize();
            }
        }

        std::unique_ptr<TEvBlobStorage::TEvPut> MakePutMessage(ui64 tabletId, ui32 gen, ui32 step, ui32 channel,
                TContentType contentType, const TActorContext& ctx) {
            Y_DEBUG_ABORT_UNLESS(CanSendRequest());
            ui32 blobSize = SizeGenerator.Generate();
            const TLogoBlobID id(tabletId, gen, step, channel, blobSize, BlobCookie++);
            const TRcBuf buffer = GenerateBuffer(id, contentType, nullptr, false, ctx);

            auto ev = std::make_unique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = id,
                .Buffer = TRope(buffer),
                .Deadline = TInstant::Max(),
                .HandleClass = PutHandleClass,
                .WriteSource = TWriteSource::GroupWriteLoadActor,
            });
            InFlightTracker.Request(blobSize);
            return std::move(ev);
        }

        std::unique_ptr<TEvBlobStorage::TEvCollectGarbage> ManageKeepFlags(ui64 tabletId, ui32 gen, ui32 step,
                ui32 channel, bool keep) {
            auto blobsToKeep = std::make_unique<TVector<TLogoBlobID>>();
            auto blobsToCollect = std::make_unique<TVector<TLogoBlobID>>();

            if (keep) {
                for (const TLogoBlobID& blobId : ConfirmedBlobs) {
                    if (RandomNumber<ui32>(1000) < CollectedBlobsPerMille) {
                        blobsToCollect->push_back(blobId);
                    } else {
                        blobsToKeep->push_back(blobId);
                    }
                }
            } else {
                blobsToCollect->assign(ConfirmedBlobs.begin(), ConfirmedBlobs.end());
            }

            ConfirmedDataSize = 0;
            ConfirmedBlobs.clear();
            ConfirmedBlobs.assign(blobsToKeep->begin(), blobsToKeep->end());
            for (const TLogoBlobID& blobId : ConfirmedBlobs) {
                ConfirmedDataSize += blobId.BlobSize();
            }

            return std::make_unique<TEvBlobStorage::TEvCollectGarbage>(tabletId, gen, step, channel,
                    !keep, gen, step, blobsToKeep.release(), blobsToCollect.release(), TInstant::Max(), false,
                    TWriteSource::GroupWriteLoadActor, false, false);
        }

        TLogoBlobID GetRandomBlobId() {
            Y_ABORT_UNLESS(!ConfirmedBlobs.empty());
            auto idx = RandomNumber(ConfirmedBlobs.size());
            return ConfirmedBlobs[idx];
        }

        TString ToString() {
            return TStringBuilder() << "TInitialAllocation# {"
                << " PutHandleClass# " << NKikimrBlobStorage::EPutHandleClass_Name(PutHandleClass)
                << " SizeToWrite# " << SizeToWrite
                << " BlobsToWrite# " << BlobsToWrite
                << " PendingWrites# " << InFlightTracker.ToString()
                << " ConfirmedSize# " << ConfirmedDataSize
                << " ConfirmedBlobs.size()# " << ConfirmedBlobs.size() << " }";
        }

    private:
        TSizeGenerator SizeGenerator;
        NKikimrBlobStorage::EPutHandleClass PutHandleClass = NKikimrBlobStorage::EPutHandleClass::UserData;

        ui64 SizeToWrite = 0;
        ui32 BlobsToWrite = 0;
        ui64 ConfirmedDataSize = 0;
        TVector<TLogoBlobID> ConfirmedBlobs;
        ui32 CollectedBlobsPerMille = 0;

        TInFlightTracker InFlightTracker;

        ui64 BlobCookie = 0;
    };

    struct TRequestDelayManager {
        virtual ~TRequestDelayManager() = default;

        virtual void Start(TMonotonic now) = 0;
        virtual TDuration CalculateDelayForNextRequest(TMonotonic now) = 0;
        virtual void CountResponse() = 0;

        virtual TString DumpState() const {
            return "";
        }
    };

    struct TRandomIntervalDelayManager : public TRequestDelayManager {
        TRandomIntervalDelayManager(const TIntervalGenerator& intervalGenerator)
            : IntervalGenerator(intervalGenerator) {
        }

        void Start(TMonotonic/* now*/) override {
            return;
        }

        TDuration CalculateDelayForNextRequest(TMonotonic/* now*/) override {
            return IntervalGenerator.Generate();
        }

        void CountResponse() override {}

        TIntervalGenerator IntervalGenerator;
    };

    struct THardRateDelayManager : public TRequestDelayManager {
        THardRateDelayManager(double requestsPerSecondAtStart, double requestsPerSecondOnFinish, const TMaybe<TDuration>& duration)
            : EpochDuration(TDuration::MilliSeconds(100))
            , RequestRateAtStart((EpochDuration / TDuration::Seconds(1)) * requestsPerSecondAtStart)
            , RequestRateOnFinish((EpochDuration / TDuration::Seconds(1)) * requestsPerSecondOnFinish)
            , LoadDuration(duration) {
        }

        const TDuration EpochDuration;

        const double RequestRateAtStart;
        const double RequestRateOnFinish;

        double RequestsPerEpoch;
        TMonotonic CurrentEpochEnd;

        TDuration CurrentDelay = TDuration::Seconds(0);
        TMonotonic Now = TMonotonic::Max();

        TMonotonic LoadStart;
        const TMaybe<TDuration> LoadDuration;

        double PlannedForCurrentEpoch;
        ui32 ResponsesAwaiting = 0;

        void Start(TMonotonic now) override {
            LoadStart = now;
            CurrentEpochEnd = now;
            PlannedForCurrentEpoch = std::max(1., CalculateRequestRate(now));
            CalculateDelayForNextRequest(now);
        }

        double CalculateRequestRate(TMonotonic now) {
            double ratio = LoadDuration ? (now - LoadStart) / *LoadDuration : 0;
            return ratio * (RequestRateOnFinish - RequestRateAtStart) + RequestRateAtStart;
        }

        TDuration CalculateDelayForNextRequest(TMonotonic now) override {
            Now = now;
            while (now >= CurrentEpochEnd) {
                CurrentEpochEnd += EpochDuration;
                RequestsPerEpoch = CalculateRequestRate(now);
                PlannedForCurrentEpoch += RequestsPerEpoch;
            }

            if (PlannedForCurrentEpoch < 1) {
                CurrentDelay = EpochDuration / RequestsPerEpoch * (1 - PlannedForCurrentEpoch);
            } else {
                TDuration remainingTime = CurrentEpochEnd - now;
                CurrentDelay = remainingTime / (PlannedForCurrentEpoch + 1);
            }
            ResponsesAwaiting += 1;
            PlannedForCurrentEpoch -= 1;
            return CurrentDelay;
        }

        void CountResponse() override {
            if (ResponsesAwaiting > 0) {
                ResponsesAwaiting -= 1;
            } else {
                PlannedForCurrentEpoch -= 1;
            }
        }

        TString DumpState() const override {
            TStringStream str;

            str <<  "EpochDuration# " << EpochDuration
                << " RequestRateAtStart# " << RequestRateAtStart
                << " RequestRateOnFinish# " << RequestRateOnFinish
                << " RequestsPerEpoch# " << RequestsPerEpoch
                << " CurrentEpochEnd# " << CurrentEpochEnd
                << " CurrentDelay# " << CurrentDelay
                << " PlannedForCurrentEpoch# " << PlannedForCurrentEpoch
                << " ResponsesAwaiting# " << ResponsesAwaiting
                << " LoadStart# " << LoadStart
                << " Now# " << Now;

            return str.Str();
        }
    };

    struct TRequestDispatchingState {
        explicit TRequestDispatchingState(std::shared_ptr<TRequestDelayManager> delayManager, TInFlightTracker inFlightTracker)
            : DelayManager(std::move(delayManager))
            , InFlightTracker(std::move(inFlightTracker))
        {}

        void Start(TMonotonic now) {
            if (Started) {
                return;
            }
            Started = true;
            NextRequestTimestamp = now;
            DelayManager->Start(now);
        }

        bool CanIssueRequest(TMonotonic now) const {
            return Started && !InFlightTracker.LimitReached() && now >= NextRequestTimestamp;
        }

        bool IsWaitingForNextRequest(TMonotonic now) const {
            return Started && !InFlightTracker.LimitReached() && now < NextRequestTimestamp;
        }

        std::shared_ptr<TRequestDelayManager> DelayManager;
        TInFlightTracker InFlightTracker;
        TMonotonic NextRequestTimestamp = TMonotonic();
        size_t NextWriteWriterIndex = 0;
        size_t NextReadWriterIndex = 0;
        bool Started = false;
        bool WriteWakeupScheduled = false;
        bool ReadWakeupScheduled = false;
    };

    friend class TTabletWriter;
    class TTabletWriter {
    public:
        struct TRequestDispatchingSettings {
            bool LoadEnabled = true;
            std::optional<TSizeGenerator> SizeGen;
            std::shared_ptr<TRequestDispatchingState> DispatchingState;
            bool SharedAcrossWriters = false;
            const ui64 MaxTotalBytes;
            const ui32 RdmaMode;
        };

    private:
        using TLatencyTrackerUs = NMonitoring::TPercentileTrackerLg<5, 5, 10>;
        static_assert(TLatencyTrackerUs::TRACKER_LIMIT >= 100e6,
                "TLatencyTrackerUs must have limit grater than 100 second");

        const TVector<float> Percentiles{0.1, 0.15, 0.5, 0.9, 0.99, 0.999, 1.0};

        const TDuration ExposePeriod = TDuration::Seconds(10);

        TLogWriterLoadTestActor& Self;
        TIntrusivePtr<::NMonitoring::TDynamicCounters> TagCounters;
        TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
        const ui64 TabletId;
        const ui32 Channel;
        ui32 Generation;
        ui32 GarbageCollectStep;
        ui32 WriteStep;
        ui32 Cookie;
        ui32 GroupBlockRetries;
        const ui32 GroupId;
        TContentType ContentType;

        // Writes
        const NKikimrBlobStorage::EPutHandleClass PutHandleClass;
        TRequestDispatchingSettings WriteSettings;
        ui64 TotalBytesWritten = 0;
        ui64 OkPutResults = 0;
        ui64 BadPutResults = 0;
        THashMap<ui64, ui64> SentTimestamp;
        ui64 WriteQueryId = 0;
        bool NextWriteInQueue = false;
        TDeque<std::pair<ui64, ui64>> WritesInFlightTimestamps;
        TSpeedTracker<ui64> MegabytesPerSecondST;
        TQuantileTracker<ui64> MegabytesPerSecondQT;
        TSpeedTracker<ui64> PutsPerSecondST;
        TQuantileTracker<ui64> PutsPerSecondQT;
        std::unique_ptr<TLatencyTrackerUs> ResponseQT;
        TQuantileTracker<ui32> WritesInFlightQT;
        TQuantileTracker<ui64> WriteBytesInFlightQT;
        TDeque<TMonotonic> IssuedWriteTimestamp;

        // Reads
        const NKikimrBlobStorage::EGetHandleClass GetHandleClass;
        TRequestDispatchingSettings ReadSettings;
        ui64 TotalBytesRead = 0;
        THashMap<ui64, ui64> ReadSentTimestamp;
        ui64 ReadQueryId = 0;
        bool NextReadInQueue = false;
        TSpeedTracker<ui64> ReadMegabytesPerSecondST;
        TQuantileTracker<ui64> ReadMegabytesPerSecondQT;
        std::unique_ptr<TLatencyTrackerUs> ReadResponseQT;
        TQuantileTracker<ui32> ReadsInFlightQT;
        TQuantileTracker<ui64> ReadBytesInFlightQT;

        ::NMonitoring::TDynamicCounters::TCounterPtr MaxInFlightLatency;
        ::NMonitoring::TDynamicCounters::TCounterPtr OkPutResultsCounter;
        ::NMonitoring::TDynamicCounters::TCounterPtr BadPutResultsCounter;

        bool IsWorkingNow = true;

        TMonotonic LastLatencyTrackerUpdate;

        TMonotonic StartTimestamp;
        TDuration ScriptedRoundDuration;
        // Incremented in every write request
        ui64 ScriptedCounter;
        // Incremented on cycle;
        ui64 ScriptedRound;
        TVector<TReqInfo> ScriptedRequests;

        // Initial allocation
        TInitialAllocation InitialAllocation;

        bool MainCycleStarted = false;
        // Blobs management
        TDeque<TLogoBlobID> ConfirmedBlobIds;

        // Garbage collection
        ui32 GarbageCollectionsInFlight = 0;
        TMonotonic NextGarbageCollectionTimestamp;
        bool NextGarbageCollectionInQueue = false;
        TIntervalGenerator GarbageCollectIntervalGen;
        // There is no point in having more than 1 active garbage collection request at the moment
        constexpr static ui32 MaxGarbageCollectionsInFlight = 1;

        TIntrusivePtr<NJaegerTracing::TThrottler> TracingThrottler;

        bool BarrierLoadEnabled = false;
        ui32 MaxBarriersInFlight = 10;
        ui32 BarrierChannelCount = 100;
        TIntervalGenerator BarrierIntervalGen;
        ui32 BarriersInFlight = 0;
        ui64 BarrierTabletId = 0;
        ui32 BarrierChannel = 0;
        TMonotonic NextBarrierTimestamp;
        bool NextBarrierInQueue = false;

        bool WriteKeepFlags = false;

    public:
        bool UsesWriteDispatchingState(const std::shared_ptr<TRequestDispatchingState>& state) const {
            return WriteSettings.DispatchingState == state;
        }

        bool UsesReadDispatchingState(const std::shared_ptr<TRequestDispatchingState>& state) const {
            return ReadSettings.DispatchingState == state;
        }

        std::shared_ptr<TRequestDispatchingState> GetSharedWriteDispatchingState() const {
            if (WriteSettings.SharedAcrossWriters && WriteSettings.LoadEnabled) {
                return WriteSettings.DispatchingState;
            }
            return nullptr;
        }

        std::shared_ptr<TRequestDispatchingState> GetSharedReadDispatchingState() const {
            if (ReadSettings.SharedAcrossWriters && ReadSettings.LoadEnabled) {
                return ReadSettings.DispatchingState;
            }
            return nullptr;
        }

        ui32 IssueWriteIfUsesState(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx,
                ui32 maxRequests = Max<ui32>()) {
            if (!UsesWriteDispatchingState(state)) {
                return 0;
            }
            NextWriteInQueue = false;
            return IssueWriteIfPossible(ctx, maxRequests);
        }

        ui32 IssueReadIfUsesState(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx,
                ui32 maxRequests = Max<ui32>()) {
            if (!UsesReadDispatchingState(state)) {
                return 0;
            }
            NextReadInQueue = false;
            return IssueReadIfPossible(ctx, maxRequests);
        }

        TTabletWriter(TIntrusivePtr<::NMonitoring::TDynamicCounters> counters,
                TLogWriterLoadTestActor& self, ui64 tabletId, ui32 channel,
                TMaybe<ui32> generation, ui32 groupId, TContentType contentType,
                NKikimrBlobStorage::EPutHandleClass putHandleClass, const TRequestDispatchingSettings& writeSettings,
                NKikimrBlobStorage::EGetHandleClass getHandleClass, const TRequestDispatchingSettings& readSettings,
                TIntervalGenerator garbageCollectIntervalGen,
                TDuration scriptedRoundDuration, TVector<TReqInfo>&& scriptedRequests,
                const TInitialAllocation& initialAllocation,
                const TIntrusivePtr<NJaegerTracing::TThrottler>& tracingThrottler,
                bool barrierLoadEnabled, ui32 maxBarriersInFlight,
                ui32 barrierChannelCount, TIntervalGenerator barrierIntervalGen,
                bool writeKeepFlags)
            : Self(self)
            , TagCounters(counters->GetSubgroup("tag", Sprintf("%" PRIu64, Self.Tag)))
            , Counters(TagCounters->GetSubgroup("channel", Sprintf("%" PRIu32, channel)))
            , TabletId(tabletId)
            , Channel(channel)
            , Generation(generation ? *generation : 0)
            , GarbageCollectStep(1)
            , WriteStep(3)
            , Cookie(1)
            , GroupBlockRetries(3)
            , GroupId(groupId)
            , ContentType(contentType)
            , PutHandleClass(putHandleClass)
            , WriteSettings(writeSettings)
            , MegabytesPerSecondST(TDuration::Seconds(3)) // average speed at last 3 seconds
            , MegabytesPerSecondQT(ExposePeriod, Counters->GetSubgroup("metric", "writeSpeed"),
                    "bytesPerSecond", Percentiles)
            , PutsPerSecondST(TDuration::Seconds(3)) // average speed at last 3 seconds
            , PutsPerSecondQT(ExposePeriod, Counters->GetSubgroup("metric", "writeSpeed"),
                    "putsPerSecond", Percentiles)
            , ResponseQT(new TLatencyTrackerUs())
            , WritesInFlightQT(ExposePeriod, Counters->GetSubgroup("metric", "writesInFlight"),
                    "items", Percentiles)
            , WriteBytesInFlightQT(ExposePeriod, Counters->GetSubgroup("metric", "writeBytesInFlight"),
                    "bytes", Percentiles)
            , GetHandleClass(getHandleClass)
            , ReadSettings(readSettings)
            , ReadMegabytesPerSecondST(TDuration::Seconds(3))
            , ReadMegabytesPerSecondQT(ExposePeriod, Counters->GetSubgroup("metric", "readSpeed"),
                    "bytesPerSecond", Percentiles)
            , ReadResponseQT(new TLatencyTrackerUs())
            , ReadsInFlightQT(ExposePeriod, Counters->GetSubgroup("metric", "readsInFlight"),
                    "items", Percentiles)
            , ReadBytesInFlightQT(ExposePeriod, Counters->GetSubgroup("metric", "readBytesInFlight"),
                    "bytes", Percentiles)
            , ScriptedRoundDuration(scriptedRoundDuration)
            , ScriptedCounter(0)
            , ScriptedRound(0)
            , ScriptedRequests(std::move(scriptedRequests))
            , InitialAllocation(initialAllocation)
            , GarbageCollectIntervalGen(garbageCollectIntervalGen)
            , TracingThrottler(tracingThrottler)
            , BarrierLoadEnabled(barrierLoadEnabled)
            , MaxBarriersInFlight(maxBarriersInFlight)
            , BarrierChannelCount(barrierChannelCount)
            , BarrierIntervalGen(std::move(barrierIntervalGen))
            , BarrierTabletId(tabletId + 1)
            , WriteKeepFlags(writeKeepFlags)
        {
            *Counters->GetCounter("tabletId") = tabletId;
            const auto& percCounters = Counters->GetSubgroup("sensor", "microseconds");
            MaxInFlightLatency = percCounters->GetCounter("MaxInFlightLatency");
            OkPutResultsCounter = percCounters->GetCounter("OkPutResults", true);
            BadPutResultsCounter = percCounters->GetCounter("BadPutResults", true);
            ResponseQT->Initialize(percCounters->GetSubgroup("metric", "writeResponse"), Percentiles);
            ReadResponseQT->Initialize(percCounters->GetSubgroup("metric", "readResponse"), Percentiles);
        }

        TString PrintMe() {
            return TStringBuilder() << "TabletId# " << TabletId << " Generation# " << Generation;
        }

        ~TTabletWriter() {
            TagCounters->ResetCounters();
        }

        template<typename T>
        bool CheckStatus(const TActorContext& ctx, T *ev, const TVector<NKikimrProto::EReplyStatus>& goodStatuses) {
            if (goodStatuses.empty() || Count(goodStatuses, ev->Status)) {
                return true;
            } else {
                YDB_LOG_ERROR_CTX(ctx, "Received not OK",
                    {"printMe", PrintMe()},
                    {"msg", ev->ToString()});
                IsWorkingNow = false;
                ctx.Send(ctx.SelfID, new TEvStopTest());
                return false;
            }
        }

        // Issue TEvDiscover
        void Bootstrap(const TActorContext& ctx) {
            NextGarbageCollectionTimestamp = TActivationContext::Monotonic();
            auto ev = std::make_unique<TEvBlobStorage::TEvDiscover>(TabletId, Generation, false, true, TInstant::Max(), 0, true);
            YDB_LOG_DEBUG_CTX(ctx, "Is bootstrapped, going to send",
                {"printMe", PrintMe()},
                {"ev", ev->ToString()});
            auto callback = [this] (IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvDiscoverResult *>(event);
                Y_ABORT_UNLESS(res);
                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK, NKikimrProto::EReplyStatus::NODATA})) {
                    return;
                }
                YDB_LOG_INFO_CTX(ctx, "Received",
                    {"printMe", PrintMe()},
                    {"res", res->ToString()});
                Generation = res->BlockedGeneration + 1;
                IssueTEvBlock(ctx);
            };
            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void IssueTEvBlock(const TActorContext& ctx) {
            auto ev = std::make_unique<TEvBlobStorage::TEvBlock>(TabletId, Generation, TInstant::Max(),
                    TWriteSource::GroupWriteLoadActor);
            YDB_LOG_DEBUG_CTX(ctx, "Going to send",
                {"printMe", PrintMe()},
                {"ev", ev->ToString()});
            auto callback = [this] (IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvBlockResult *>(event);
                Y_ABORT_UNLESS(res);
                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK, NKikimrProto::EReplyStatus::ALREADY})) {
                    return;
                } else if (res->Status == NKikimrProto::EReplyStatus::ALREADY && GroupBlockRetries-- > 0) {
                    YDB_LOG_INFO_CTX(ctx, "Received",
                        {"printMe", PrintMe()},
                        {"res", res->ToString()});
                    IssueTEvBlock(ctx);
                    return;
                }

                YDB_LOG_INFO_CTX(ctx, "Received",
                    {"printMe", PrintMe()},
                    {"res", res->ToString()});
                // For work use next generation after blocked
                ++Generation;
                IssueLastBlob(ctx);
            };
            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void IssueLastBlob(const TActorContext& ctx) {
            const ui32 size = 1;
            const ui32 lastStep = Max<ui32>();
            const TLogoBlobID id(TabletId, Generation, lastStep, Channel, size, 0);
            TRcBuf buffer = GenerateBuffer(id, ContentType, &Self.BlobData, WriteSettings.RdmaMode > 0, ctx);
            auto ev = std::make_unique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = id,
                .Buffer = TRope(std::move(buffer)),
                .Deadline = TInstant::Max(),
                .HandleClass = PutHandleClass,
                .WriteSource = TWriteSource::GroupWriteLoadActor,
            });

            auto callback = [this] (IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvPutResult *>(event);
                Y_ABORT_UNLESS(res);
                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK})) {
                    return;
                }

                IssueTEvCollectGarbageOnce(ctx);
            };

            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void IssueTEvCollectGarbageOnce(const TActorContext& ctx) {
            auto ev = TEvBlobStorage::TEvCollectGarbage::CreateHardBarrier(TabletId, Generation, GarbageCollectStep,
                    Channel, Generation, 0, TInstant::Max(), TWriteSource::GroupWriteLoadActor);
            YDB_LOG_DEBUG_CTX(ctx, "Going to send",
                {"printMe", PrintMe()},
                {"ev", ev->ToString()});
            ++GarbageCollectStep;
            auto callback = [this] (IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult *>(event);
                Y_ABORT_UNLESS(res);
                --GarbageCollectionsInFlight;
                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK})) {
                    return;
                }
                YDB_LOG_INFO_CTX(ctx, "Received",
                    {"printMe", PrintMe()},
                    {"res", res->ToString()});
                MakeInitialAllocation(ctx);
            };

            ++GarbageCollectionsInFlight;
            SendToBSProxy(ctx, GroupId, ev.Release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void StartWorking(const TActorContext& ctx) {
            MainCycleStarted = true;
            StartTimestamp = TActivationContext::Monotonic();
            InitializeTrackers(StartTimestamp);
            WriteSettings.DispatchingState->Start(StartTimestamp);
            ReadSettings.DispatchingState->Start(StartTimestamp);
            if (ScriptedRequests) {
                UpdateNextTimestemps(false);
            }
            if (!GetSharedWriteDispatchingState()) {
                IssueWriteIfPossible(ctx);
            }
            if (!GetSharedReadDispatchingState()) {
                IssueReadIfPossible(ctx);
            }
            IssueGarbageCollectionIfPossible(ctx);
            if (BarrierLoadEnabled) {
                NextBarrierTimestamp = TActivationContext::Monotonic();
                IssueBarrierIfPossible(ctx);
            }
            ExposeCounters(ctx);
        }

        void MakeInitialAllocation(const TActorContext& ctx) {
            if (InitialAllocation.IsEmpty()) {
                Self.InitialAllocationCompleted(ctx);
                return;
            }
            YDB_LOG_DEBUG_CTX(ctx, "Going to make initial allocation",
                {"printMe", PrintMe()},
                {"initialAllocation", InitialAllocation.ToString()});
            while (InitialAllocation.CanSendRequest()) {
                IssueInitialPut(ctx);
            }
        }

        void IssueInitialPut(const TActorContext& ctx) {
            auto ev = InitialAllocation.MakePutMessage(TabletId, Generation, GarbageCollectStep, Channel, ContentType, ctx);

            auto callback = [this](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvPutResult*>(event);
                Y_ABORT_UNLESS(res);

                InitialAllocation.ConfirmBlob(res->Id, CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK}));
                while (InitialAllocation.CanSendRequest()) {
                    IssueInitialPut(ctx);
                }
                if (InitialAllocation.EnoughBlobsWritten()) {
                    SetKeepFlagsOnInitialAllocation(ctx);
                }
            };

            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void SetKeepFlagsOnInitialAllocation(const TActorContext& ctx) {
            auto ev = InitialAllocation.ManageKeepFlags(TabletId, Generation, GarbageCollectStep, Channel, true);

            YDB_LOG_DEBUG_CTX(ctx, "Going to set keep flags on initally allocated blobs",
                {"printMe", PrintMe()},
                {"ev", ev->Print(false)});
            auto callback = [this](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult*>(event);
                Y_ABORT_UNLESS(res);

                if (!MainCycleStarted) {
                    Self.InitialAllocationCompleted(ctx);
                }
            };

            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
        }

        void StopWorking(const TActorContext& ctx) {
            auto ev = TEvBlobStorage::TEvCollectGarbage::CreateHardBarrier(TabletId, Generation, GarbageCollectStep,
                    Channel, Generation, Max<ui32>(), TInstant::Max(),
                    TWriteSource::GroupWriteLoadActor);
            YDB_LOG_DEBUG_CTX(ctx, "End working, going to send",
                {"printMe", PrintMe()},
                {"ev", ev->ToString()});
            ++GarbageCollectStep;
            auto callback = [this](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult *>(event);
                Y_ABORT_UNLESS(res);
                --GarbageCollectionsInFlight;

                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK})) {
                    return;
                }
                YDB_LOG_INFO_CTX(ctx, "Received",
                    {"printMe", PrintMe()},
                    {"res", res->ToString()});

                if (IsWorkingNow) {
                    ctx.Send(ctx.SelfID, new TEvStopTest());
                }
            };
            SendToBSProxy(ctx, GroupId, ev.Release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));

            ++GarbageCollectionsInFlight;
        }

        void InitializeTrackers(TMonotonic now) {
            LastLatencyTrackerUpdate = now;

            MegabytesPerSecondST.Add(now, 0);
            MegabytesPerSecondQT.Add(now, 0);

            PutsPerSecondST.Add(now, 0);
            PutsPerSecondQT.Add(now, 0);

            ReadMegabytesPerSecondST.Add(now, 0);
            ReadMegabytesPerSecondQT.Add(now, 0);

            WritesInFlightQT.Add(now, 0);
            WriteBytesInFlightQT.Add(now, 0);
            ReadsInFlightQT.Add(now, 0);
            ReadBytesInFlightQT.Add(now, 0);
        }

        void UpdateQuantile(TMonotonic now) {
            ui64 speed;
            MegabytesPerSecondST.Add(now, TotalBytesWritten);
            if (MegabytesPerSecondST.CalculateSpeed(&speed)) {
                MegabytesPerSecondQT.Add(now, speed);
            }
            PutsPerSecondST.Add(now, OkPutResults);
            if (PutsPerSecondST.CalculateSpeed(&speed)) {
                PutsPerSecondQT.Add(now, speed);
            }
            ReadMegabytesPerSecondST.Add(now, TotalBytesRead);
            if (ReadMegabytesPerSecondST.CalculateSpeed(&speed)) {
                ReadMegabytesPerSecondQT.Add(now, speed);
            }
            WritesInFlightQT.Add(now, WriteSettings.DispatchingState->InFlightTracker.RequestsInFlight);
            WriteBytesInFlightQT.Add(now, WriteSettings.DispatchingState->InFlightTracker.BytesInFlight);
            ReadsInFlightQT.Add(now, ReadSettings.DispatchingState->InFlightTracker.RequestsInFlight);
            ReadBytesInFlightQT.Add(now, ReadSettings.DispatchingState->InFlightTracker.BytesInFlight);
            if (now > LastLatencyTrackerUpdate + TDuration::Seconds(1)) {
                LastLatencyTrackerUpdate = now;
                ResponseQT->Update();
                ReadResponseQT->Update();
                if (WritesInFlightTimestamps) {
                    const auto& maxLatency = CyclesToDuration(GetCycleCountFast() - WritesInFlightTimestamps.front().second);
                    *MaxInFlightLatency = maxLatency.MicroSeconds();
                }
            }
        }

        static TString PercentileName(int value) {
            return Sprintf("%d.%04d", value / 10000, value % 10000);
        }

        void ExposeCounters(const TActorContext &ctx) {
            MegabytesPerSecondQT.CalculateQuantiles();
            PutsPerSecondQT.CalculateQuantiles();
            ReadMegabytesPerSecondQT.CalculateQuantiles();

            WritesInFlightQT.CalculateQuantiles();
            WriteBytesInFlightQT.CalculateQuantiles();
            ReadsInFlightQT.CalculateQuantiles();
            ReadBytesInFlightQT.CalculateQuantiles();

            using namespace std::placeholders;
            Self.WakeupQueue.Put(TActivationContext::Monotonic() + ExposePeriod,
                    std::bind(&TTabletWriter::ExposeCounters, this, _1), ctx);
        }

        void DumpState(IOutputStream& str, bool finalResult) {
#define DUMP_PARAM_IMPL(NAME, INCLUDE_IN_FINAL) \
            if (!finalResult || INCLUDE_IN_FINAL) { \
                TABLER() { \
                    TABLED() { str << #NAME; } \
                    TABLED() { str << NAME; } \
                } \
            }
#define DUMP_PARAM(NAME) DUMP_PARAM_IMPL(NAME, false)
#define DUMP_PARAM_FINAL(NAME) DUMP_PARAM_IMPL(NAME, true)

            HTML(str) {
                TDuration EarliestTimestamp = TDuration::Zero();
                const ui64 nowCycles = GetCycleCountFast();
                for (const auto& [writeId, issued] : WritesInFlightTimestamps) {
                    EarliestTimestamp = Max(EarliestTimestamp, CyclesToDuration(nowCycles - issued));
                }
                const auto nextWriteTimestamp = WriteSettings.DispatchingState->NextRequestTimestamp;
                const auto nextReadTimestamp = ReadSettings.DispatchingState->NextRequestTimestamp;

                DUMP_PARAM(TabletId)
                DUMP_PARAM(Channel)
                DUMP_PARAM(Generation)
                DUMP_PARAM(GarbageCollectStep)
                DUMP_PARAM(WriteStep)
                DUMP_PARAM(Cookie)
                DUMP_PARAM(GroupId)
                DUMP_PARAM(PutHandleClass)
                DUMP_PARAM(GetHandleClass)
                if (EarliestTimestamp != TDuration::Zero()) {
                    DUMP_PARAM(EarliestTimestamp)
                }
                DUMP_PARAM(nextWriteTimestamp)
                DUMP_PARAM(WriteSettings.DispatchingState->InFlightTracker.ToString())
                DUMP_PARAM_FINAL(TotalBytesWritten)
                DUMP_PARAM_FINAL(OkPutResults)
                DUMP_PARAM_FINAL(BadPutResults)
                DUMP_PARAM_FINAL(WriteSettings.MaxTotalBytes)
                DUMP_PARAM_FINAL(TotalBytesRead)
                DUMP_PARAM(nextReadTimestamp)
                DUMP_PARAM(ReadSettings.DispatchingState->InFlightTracker.ToString())
                DUMP_PARAM(ConfirmedBlobIds.size())
                DUMP_PARAM(InitialAllocation.ToString())
                DUMP_PARAM(GarbageCollectionsInFlight)

                static constexpr size_t count = 5;
                std::array<size_t, count> nums{{9000, 9900, 9990, 9999, 10000}};
                std::array<ui64, count> qSpeed, qPPS;
                MegabytesPerSecondQT.CalculateQuantiles(count, nums.data(), 10000, qSpeed.data());
                PutsPerSecondQT.CalculateQuantiles(count, nums.data(), 10000, qPPS.data());

                TABLER() {
                    TABLED() { str << "Writes per second"; }
                    if (IssuedWriteTimestamp.size() > 1) {
                        const double intervalSec = (IssuedWriteTimestamp.back() - IssuedWriteTimestamp.front()).SecondsFloat();
                        const double rps = intervalSec > 0 ? IssuedWriteTimestamp.size() / intervalSec : 0;
                        TABLED() { str << Sprintf("%.2lf", rps); }
                    } else {
                        TABLED() { str << "no writes"; }
                    }
                }

                for (size_t i = 0; i < count; ++i) {
                    TABLER() {
                        TABLED() { str << Sprintf("WriteSpeed@ %d.%02d%%", int(nums[i] / 100), int(nums[i] % 100)); }
                        ui64 x = qSpeed[i] * 100 / 1048576;
                        TABLED() { str << Sprintf("%" PRIu64 ".%02d MB/s", x / 100, int(x % 100)); }
                    }

                    TABLER() {
                        TABLED() { str << Sprintf("WriteSpeed@ %d.%02d%%", int(nums[i] / 100), int(nums[i] % 100)); }
                        ui64 x = qPPS[i] * 100;
                        TABLED() { str << Sprintf("%" PRIu64 ".%02d Puts/s", x / 100, int(x % 100)); }
                    }
                }

                ReadMegabytesPerSecondQT.CalculateQuantiles(count, nums.data(), 10000, qSpeed.data());

                for (size_t i = 0; i < count; ++i) {
                    TABLER() {
                        TABLED() { str << Sprintf("ReadSpeed@ %d.%02d%%", int(nums[i] / 100), int(nums[i] % 100)); }
                        ui64 x = qSpeed[i] * 100 / 1048576;
                        TABLED() { str << Sprintf("%" PRIu64 ".%02d MB/s", x / 100, int(x % 100)); }
                    }
                }
            }
#undef DUMP_PARAM_IMPL
#undef DUMP_PARAM
#undef DUMP_PARAM_FINAL
        }

    private:
        void UpdateNextWakeups(const TActorContext& ctx, const TMonotonic& now) {
            const TMonotonic nextWriteTimestamp = WriteSettings.DispatchingState->NextRequestTimestamp;
            if (!WriteSettings.SharedAcrossWriters && now < nextWriteTimestamp && !NextWriteInQueue) {
                Self.WakeupQueue.Put(nextWriteTimestamp, [this](const TActorContext& ctx) {
                    IssueWriteIfPossible(ctx);
                }, ctx);
                NextWriteInQueue = true;
            }

            const TMonotonic nextReadTimestamp = ReadSettings.DispatchingState->NextRequestTimestamp;
            if (!ReadSettings.SharedAcrossWriters && now < nextReadTimestamp && !NextReadInQueue) {
                Self.WakeupQueue.Put(nextReadTimestamp, [this](const TActorContext& ctx) {
                    IssueReadIfPossible(ctx);
                }, ctx);
                NextReadInQueue = true;
            }

            if (now < NextGarbageCollectionTimestamp && !NextGarbageCollectionInQueue) {
                using namespace std::placeholders;
                Self.WakeupQueue.Put(NextGarbageCollectionTimestamp, std::bind(&TTabletWriter::IssueGarbageCollectionIfPossible, this, _1), ctx);
                NextGarbageCollectionInQueue = true;
            }

            if (BarrierLoadEnabled && now < NextBarrierTimestamp && !NextBarrierInQueue) {
                using namespace std::placeholders;
                Self.WakeupQueue.Put(NextBarrierTimestamp, std::bind(&TTabletWriter::IssueBarrierIfPossible, this, _1), ctx);
                NextBarrierInQueue = true;
            }
        }

        ui32 IssueWriteIfPossible(const TActorContext& ctx, ui32 maxRequests = Max<ui32>()) {
            if (Self.Stopping) {
                return 0;
            }
            const TMonotonic now = TActivationContext::Monotonic();
            ui32 issued = 0;
            while (WriteSettings.LoadEnabled && WriteSettings.DispatchingState->CanIssueRequest(now) &&
                    (TotalBytesWritten + WriteSettings.DispatchingState->InFlightTracker.BytesInFlight < WriteSettings.MaxTotalBytes ||
                        !WriteSettings.MaxTotalBytes) &&
                    issued < maxRequests &&
                    (!ScriptedRequests || ScriptedRequests[ScriptedCounter].EvType == TEvBlobStorage::EvPut)) {
                IssueWriteRequest(ctx);
                ++issued;
            }

            if (ScriptedRequests) {
                UpdateNextTimestemps(false);
            }
            UpdateNextWakeups(ctx, now);
            return issued;
        }

        void IssueWriteRequest(const TActorContext& ctx) {
            ui32 size;
            NKikimrBlobStorage::EPutHandleClass putHandleClass;
            if (ScriptedRequests) {
                const auto& req = ScriptedRequests[ScriptedCounter];
                size = req.Size;
                putHandleClass = req.PutHandleClass;
            } else {
                size = WriteSettings.SizeGen->Generate();
                putHandleClass = PutHandleClass;
            }
            const TLogoBlobID id(TabletId, Generation, WriteStep, Channel, size, Cookie);
            TRcBuf buffer = GenerateBuffer(id, ContentType, &Self.BlobData, WriteSettings.RdmaMode > 0, ctx);
            auto ev = std::make_unique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = id,
                .Buffer = TRope(std::move(buffer)),
                .Deadline = TInstant::Max(),
                .HandleClass = putHandleClass,
                .WriteSource = TWriteSource::GroupWriteLoadActor,
            });
            const ui64 writeQueryId = ++WriteQueryId;

            auto writeCallback = [this, writeQueryId](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvPutResult *>(event);
                Y_ABORT_UNLESS(res);

                WriteSettings.DispatchingState->DelayManager->CountResponse();
                const bool ok = CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK});
                ++ (ok ? OkPutResults : BadPutResults);
                ++ *(ok ? OkPutResultsCounter : BadPutResultsCounter);

                const TLogoBlobID& id = res->Id;
                const ui32 size = id.BlobSize();

                if (ok) {
                    if (WriteKeepFlags) {
                        auto gcCallback = [](IEventBase *event, const TActorContext&) {
                            auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult *>(event);
                            Y_ABORT_UNLESS(res);
                        };

                        auto ev = std::make_unique<TEvBlobStorage::TEvCollectGarbage>(TabletId, Generation,
                                GarbageCollectStep, Channel, false, Generation, GarbageCollectStep,
                                new TVector<TLogoBlobID>({id}), nullptr, TInstant::Max(), false,
                                TWriteSource::GroupWriteLoadActor, false, false);
                        SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(gcCallback)));
                    }

                    // this blob has been confirmed -- update set
                    if (!ConfirmedBlobIds || id > ConfirmedBlobIds.back()) {
                        ConfirmedBlobIds.push_back(id);
                    } else {
                        // most likely inserted somewhere near the end
                        ConfirmedBlobIds.insert(std::lower_bound(ConfirmedBlobIds.begin(), ConfirmedBlobIds.end(), id), id);
                    }
                    TotalBytesWritten += size;
                }

                WriteSettings.DispatchingState->InFlightTracker.Response(size);


                auto it = SentTimestamp.find(writeQueryId);
                Y_ABORT_UNLESS(it != SentTimestamp.end());
                const auto sendCycles = it->second;
                const TDuration response = CyclesToDuration(GetCycleCountFast() - sendCycles);
                SentTimestamp.erase(it);

                // It's very likely that "writeQueryId" will be found at the start
                auto itInFlight = Find(WritesInFlightTimestamps, std::make_pair(writeQueryId, sendCycles));
                Y_ABORT_UNLESS(itInFlight != WritesInFlightTimestamps.end());
                WritesInFlightTimestamps.erase(itInFlight);

                ResponseQT->Increment(response.MicroSeconds());
                if (WriteSettings.SharedAcrossWriters) {
                    Self.KickSharedWriteDispatching(WriteSettings.DispatchingState, ctx);
                } else {
                    IssueWriteIfPossible(ctx);
                }

                if (ConfirmedBlobIds.size() == 1 && InitialAllocation.IsEmpty()) {
                    if (ReadSettings.DispatchingState->NextRequestTimestamp == TMonotonic()) {
                        ReadSettings.DispatchingState->NextRequestTimestamp = TActivationContext::Monotonic();
                    }
                    if (ReadSettings.SharedAcrossWriters) {
                        Self.KickSharedReadDispatching(ReadSettings.DispatchingState, ctx);
                    } else {
                        IssueReadIfPossible(ctx);
                    }
                }
            };

            NWilson::TTraceId traceId = (TracingThrottler && !TracingThrottler->Throttle())
                    ? NWilson::TTraceId::NewTraceId(15, ::Max<ui32>())
                    : NWilson::TTraceId{};

            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(writeCallback)),
                    std::move(traceId));
            const auto nowCycles = GetCycleCountFast();
            WritesInFlightTimestamps.emplace_back(writeQueryId, nowCycles);
            SentTimestamp.emplace(writeQueryId, nowCycles);
            IssuedWriteTimestamp.push_back(TActivationContext::Monotonic());
            while (IssuedWriteTimestamp.size() > 10000 || IssuedWriteTimestamp.back() - IssuedWriteTimestamp.front() >= TDuration::Seconds(5)) {
                IssuedWriteTimestamp.pop_front();
            }

            ++Cookie;

            WriteSettings.DispatchingState->InFlightTracker.Request(size);

            if (ScriptedRequests) {
                UpdateNextTimestemps(true);
            } else {
                // calculate time of next write request
                const TMonotonic now = TActivationContext::Monotonic();
                const TMonotonic current = Max(WriteSettings.DispatchingState->NextRequestTimestamp, now);
                const TDuration delay = WriteSettings.DispatchingState->DelayManager->CalculateDelayForNextRequest(now);
                WriteSettings.DispatchingState->NextRequestTimestamp = current + delay;
            }

            NextWriteInQueue = false;
        }

        // scripted requests
        void UpdateNextTimestemps(bool incrementCounter) {
            Y_ABORT_UNLESS(ScriptedRequests);

            if (incrementCounter) {
                if (++ScriptedCounter == ScriptedRequests.size()) {
                    ScriptedCounter = 0;
                    ++ScriptedRound;
                }
            }
            TDuration duration = ScriptedRequests[ScriptedCounter].SendTime;
            duration += ScriptedRound * ScriptedRoundDuration;

            switch (ScriptedRequests[ScriptedCounter].EvType) {
            case TEvBlobStorage::EvGet:
                ReadSettings.DispatchingState->NextRequestTimestamp = StartTimestamp + duration;
                break;
            case TEvBlobStorage::EvPut:
                WriteSettings.DispatchingState->NextRequestTimestamp = StartTimestamp + duration;
                break;
            default:
                Y_FAIL_S("Unsupported request type# " << (ui64)ScriptedRequests[ScriptedCounter].EvType);
                break;
            }
        }

        void IssueGarbageCollectionIfPossible(const TActorContext& ctx) {
            const TMonotonic now = TActivationContext::Monotonic();
            while (GarbageCollectionsInFlight < MaxGarbageCollectionsInFlight &&
                    NextGarbageCollectionTimestamp <= now) {
                IssueGarbageCollectRequest(ctx);
            }
            UpdateNextWakeups(ctx, now);
        }

        void IssueGarbageCollectRequest(const TActorContext& ctx) {
            // just as we have sent this request, we have to trim all confirmed blobs which are going to be deleted
            const auto it = std::lower_bound(ConfirmedBlobIds.begin(), ConfirmedBlobIds.end(),
                    TLogoBlobID(TabletId, Generation, GarbageCollectStep, Channel, TLogoBlobID::MaxBlobSize,
                    TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId));

            TVector<TLogoBlobID>* doNotKeeps = nullptr;
            if (WriteKeepFlags) {
                doNotKeeps = new TVector<TLogoBlobID>(ConfirmedBlobIds.begin(), it);
            }

            auto ev = std::make_unique<TEvBlobStorage::TEvCollectGarbage>(TabletId, Generation, GarbageCollectStep, Channel,
                    true, Generation, GarbageCollectStep, nullptr, doNotKeeps, TInstant::Max(), false,
                    TWriteSource::GroupWriteLoadActor, false, false);
            ConfirmedBlobIds.erase(ConfirmedBlobIds.begin(), it);
            auto callback = [this](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult *>(event);
                Y_ABORT_UNLESS(res);
                --GarbageCollectionsInFlight;
                IssueGarbageCollectionIfPossible(ctx);
            };
            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
            ++GarbageCollectionsInFlight;
            ++GarbageCollectStep;
            ++WriteStep;
            Cookie = 1;

            NextGarbageCollectionTimestamp += GarbageCollectIntervalGen.Generate();
            NextGarbageCollectionInQueue = false;
        }

        void IssueBarrierIfPossible(const TActorContext& ctx) {
            const TMonotonic now = TActivationContext::Monotonic();
            while (BarrierLoadEnabled && BarriersInFlight < MaxBarriersInFlight && NextBarrierTimestamp <= now) {
                IssueBarrierRequest(ctx);
            }
            UpdateNextWakeups(ctx, now);
        }

        void IssueBarrierRequest(const TActorContext& ctx) {
            auto ev = TEvBlobStorage::TEvCollectGarbage::CreateHardBarrier(
                    BarrierTabletId,
                    std::numeric_limits<ui32>::max(),
                    std::numeric_limits<ui32>::max(),
                    BarrierChannel,
                    std::numeric_limits<ui32>::max(),
                    std::numeric_limits<ui32>::max(),
                    TInstant::Max());

            if (++BarrierChannel == BarrierChannelCount) {
                BarrierChannel = 0;
                ++BarrierTabletId;
            }

            auto callback = [this](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvCollectGarbageResult *>(event);
                Y_ABORT_UNLESS(res);
                --BarriersInFlight;
                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK})) {
                    return;
                }
                IssueBarrierIfPossible(ctx);
            };

            ++BarriersInFlight;
            SendToBSProxy(ctx, GroupId, ev.Release(), Self.QueryDispatcher.ObtainCookie(std::move(callback)));
            NextBarrierTimestamp += BarrierIntervalGen.Generate();
            NextBarrierInQueue = false;
        }

        ui32 IssueReadIfPossible(const TActorContext& ctx, ui32 maxRequests = Max<ui32>()) {
            if (Self.Stopping) {
                return 0;
            }
            const TMonotonic now = TActivationContext::Monotonic();
            ui32 issued = 0;

            while (ReadSettings.LoadEnabled && ReadSettings.DispatchingState->CanIssueRequest(now) &&
                    issued < maxRequests &&
                    ConfirmedBlobIds.size() + InitialAllocation.ConfirmedSize() > 0 &&
                    (!ScriptedRequests || ScriptedRequests[ScriptedCounter].EvType == TEvBlobStorage::EvGet)) {
                IssueReadRequest(ctx);
                ++issued;
            }

            if (ScriptedRequests) {
                UpdateNextTimestemps(false);
            }
            UpdateNextWakeups(ctx, now);
            return issued;
        }

        void IssueReadRequest(const TActorContext& ctx) {
            TLogoBlobID id;
            ui32 confirmedBlobs = ConfirmedBlobIds.size();
            ui32 initialBlobs = InitialAllocation.ConfirmedSize();
            Y_ABORT_UNLESS(confirmedBlobs + initialBlobs > 0);
            ui32 blobIdx = RandomNumber(confirmedBlobs + initialBlobs);

            if (blobIdx < confirmedBlobs) {
                auto iter = ConfirmedBlobIds.begin();
                std::advance(iter, blobIdx);
                id = *iter;
            } else {
                id = InitialAllocation[blobIdx - confirmedBlobs];
            }

            ui32 size = Max<ui32>();
            if (ScriptedRequests) {
                const auto& req = ScriptedRequests[ScriptedCounter];
                size = req.Size ? req.Size : id.BlobSize();
            } else if (ReadSettings.SizeGen) {
                size = ReadSettings.SizeGen->Generate();
            }
            size = Min(size, id.BlobSize());

            const ui32 offset = RandomNumber<ui32>(id.BlobSize() - size + 1);
            auto ev = std::make_unique<TEvBlobStorage::TEvGet>(id, offset, size, TInstant::Max(),
                GetHandleClass);
            const ui64 readQueryId = ++ReadQueryId;

            auto readCallback = [this, size, readQueryId](IEventBase *event, const TActorContext& ctx) {
                auto *res = dynamic_cast<TEvBlobStorage::TEvGetResult*>(event);
                Y_ABORT_UNLESS(res);

                ReadSettings.DispatchingState->DelayManager->CountResponse();

                if (ContentType != EContentType::Random) {
                    for (ui32 i : xrange(res->ResponseSz)) {
                        TEvBlobStorage::TEvGetResult::TResponse response = res->Responses[i];
                        TString buffer = response.Buffer.ConvertToString();
                        if (!ValidateBuffer(response.Id, buffer.data(), ContentType)) {
                            YDB_LOG_ERROR_CTX(ctx, "Data corruption detected",
                                {"blobId", response.Id});
                        }
                    }
                }

                if (!CheckStatus(ctx, res, {NKikimrProto::EReplyStatus::OK})) {
                    return;
                }

                ReadSettings.DispatchingState->InFlightTracker.Response(size);
                TotalBytesRead += size;

                auto it = ReadSentTimestamp.find(readQueryId);
                Y_ABORT_UNLESS(it != ReadSentTimestamp.end());
                const TDuration response = CyclesToDuration(GetCycleCountFast() - it->second);
                ReadSentTimestamp.erase(it);

                ReadResponseQT->Increment(response.MicroSeconds());
                if (ReadSettings.SharedAcrossWriters) {
                    Self.KickSharedReadDispatching(ReadSettings.DispatchingState, ctx);
                } else {
                    IssueReadIfPossible(ctx);
                }
            };

            NWilson::TTraceId traceId = (TracingThrottler && !TracingThrottler->Throttle())
                    ? NWilson::TTraceId::NewTraceId(15, ::Max<ui32>())
                    : NWilson::TTraceId{};

            SendToBSProxy(ctx, GroupId, ev.release(), Self.QueryDispatcher.ObtainCookie(std::move(readCallback)),
                    std::move(traceId));
            ReadSentTimestamp.emplace(readQueryId, GetCycleCountFast());

            ReadSettings.DispatchingState->InFlightTracker.Request(size);

            // calculate time of next read request
            if (ScriptedRequests) {
                UpdateNextTimestemps(true);
            } else {
                const TMonotonic now = TActivationContext::Monotonic();
                const TMonotonic current = Max(ReadSettings.DispatchingState->NextRequestTimestamp, now);
                const TDuration delay = ReadSettings.DispatchingState->DelayManager->CalculateDelayForNextRequest(now);
                ReadSettings.DispatchingState->NextRequestTimestamp = current + delay;
            }
            NextReadInQueue = false;
        }
    };

    enum EWakeupType : ui32 {
        MAIN_CYCLE = 0,
        DELAY_AFTER_INITIAL_WRITE,
    };


    TString ConfigString;
    const ui64 Tag;
    const TActorId Parent;

    TMaybe<TDuration> TestDuration;
    TMonotonic TestStartTime;
    bool EarlyStop = false;

    TVector<std::unique_ptr<TTabletWriter>> TabletWriters;

    TWakeupQueue WakeupQueue;
    TDeque<TMonotonic> WakeupScheduledAt;

    TQueryDispatcher QueryDispatcher;

    ::NMonitoring::TDynamicCounters::TCounterPtr ScheduleCounter;

    ui32 TestStoppedReceived = 0;

    ui64 WakeupsScheduled = 0;

    TMonotonic LastScheduleTime = TMonotonic::Max();
    TMonotonic LastWakeupTime = TMonotonic::Max();

    ui32 WorkersInInitialState = 0;

    ui32 DelayAfterInitialWrite = 0;

    ui32 MaxBlobSize;
    TRcBuf BlobData;
    bool TryRdmaMemory = false;
    bool Stopping = false;
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_LOAD_ACTOR;
    }

    TLogWriterLoadTestActor(const NKikimr::TEvLoadTestRequest::TStorageLoad& cmd, const TActorId& parent,
            TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, ui64 tag)
        : Tag(tag)
        , Parent(parent)
        , ScheduleCounter(counters->GetSubgroup("subsystem", "scheduler")->GetCounter("ScheduleCounter", true))
    {
        google::protobuf::TextFormat::PrintToString(cmd, &ConfigString);
        if (cmd.HasDurationSeconds()) {
            TestDuration = TDuration::Seconds(cmd.GetDurationSeconds());
        }

        std::unordered_map<TString, ui64> tabletIds;
        ui32 maxBlobSize = 0U;
        for (const auto& profile : cmd.GetTablets()) {
            if (!profile.TabletsSize()) {
                ythrow TLoadActorException() << "TPerTabletProfile.Tablets must have at least one item";
            }
            bool enableWrites = profile.WriteSizesSize() && profile.GetPutHandleClass() &&
                    (profile.WriteIntervalsSize() || profile.HasWriteHardRateDispatcher());

            TContentType contentType = profile.HasContentType()
                    ? profile.GetContentType()
                    : EContentType::Random;

            TInitialAllocation initialAllocation;
            if (profile.HasInitialAllocation()) {
                auto initialAllocationProto = profile.GetInitialAllocation();
                initialAllocation = TInitialAllocation(profile.GetInitialAllocation());
                if (initialAllocationProto.HasDelayAfterCompletionSec()) {
                    DelayAfterInitialWrite = std::max(DelayAfterInitialWrite, initialAllocationProto.GetDelayAfterCompletionSec());
                }
            }

            NKikimrBlobStorage::EPutHandleClass putHandleClass = NKikimrBlobStorage::EPutHandleClass::UserData;
            if (profile.HasPutHandleClass()) {
                putHandleClass = profile.GetPutHandleClass();
            }

            auto createWriteDelayManager = [&]() -> std::shared_ptr<TRequestDelayManager> {
                if (profile.HasWriteHardRateDispatcher()) {
                    const auto& dispatcherSettings = profile.GetWriteHardRateDispatcher();
                    double atStart = dispatcherSettings.GetRequestsPerSecondAtStart();
                    double onFinish = dispatcherSettings.GetRequestsPerSecondOnFinish();
                    return std::make_shared<THardRateDelayManager>(atStart, onFinish, TestDuration);
                }
                return std::make_shared<TRandomIntervalDelayManager>(TIntervalGenerator(profile.GetWriteIntervals()));
            };

            TSizeGenerator writeSizeGen(profile.GetWriteSizes());
            maxBlobSize = std::max(maxBlobSize, writeSizeGen.GetMax());
            TryRdmaMemory |= (bool)profile.GetRdmaMode();

            bool enableReads = profile.ReadIntervalsSize() || profile.HasReadHardRateDispatcher();
            NKikimrBlobStorage::EGetHandleClass getHandleClass = NKikimrBlobStorage::EGetHandleClass::FastRead;
            if (profile.HasGetHandleClass()) {
                getHandleClass = profile.GetGetHandleClass();
            }

            auto createReadDelayManager = [&]() -> std::shared_ptr<TRequestDelayManager> {
                if (profile.HasReadHardRateDispatcher()) {
                    const auto& dispatcherSettings = profile.GetReadHardRateDispatcher();
                    double atStart = dispatcherSettings.GetRequestsPerSecondAtStart();
                    double onFinish = dispatcherSettings.GetRequestsPerSecondOnFinish();
                    return std::make_shared<THardRateDelayManager>(atStart, onFinish, TestDuration);
                }
                return std::make_shared<TRandomIntervalDelayManager>(TIntervalGenerator(profile.GetReadIntervals()));
            };

            std::optional<TSizeGenerator> readSizeGen;
            if (profile.ReadSizesSize() > 0) {
                readSizeGen.emplace(profile.GetReadSizes());
            }

            const bool sharedRequestDispatching = profile.GetSharedRequestDispatching();
            const auto sharedWriteDispatchingState = sharedRequestDispatching
                ? std::make_shared<TRequestDispatchingState>(
                    createWriteDelayManager(),
                    TInFlightTracker(profile.GetMaxInFlightWriteRequests(), profile.GetMaxInFlightWriteBytes()))
                : nullptr;
            const auto sharedReadDispatchingState = sharedRequestDispatching
                ? std::make_shared<TRequestDispatchingState>(
                    createReadDelayManager(),
                    TInFlightTracker(profile.GetMaxInFlightReadRequests(), profile.GetMaxInFlightReadBytes()))
                : nullptr;

            TIntervalGenerator garbageCollectIntervalGen(profile.GetFlushIntervals());

            const bool barrierLoadEnabled = profile.BarrierIntervalsSize() > 0;
            const ui32 maxBarriersInFlight = profile.GetMaxBarriersInFlight();
            const ui32 barrierChannelCount = profile.GetBarrierChannelCount();
            TIntervalGenerator barrierIntervalGen(profile.GetBarrierIntervals());

            TIntrusivePtr<NJaegerTracing::TThrottler> tracingThrottler;

            ui32 throttlerRate = profile.GetTracingThrottlerRate();
            if (throttlerRate) {
                tracingThrottler = MakeIntrusive<NJaegerTracing::TThrottler>(throttlerRate, profile.GetTracingThrottlerBurst(),
                        TAppData::TimeProvider);
            }

            for (const auto& tablet : profile.GetTablets()) {
                auto scriptedRoundDuration = TDuration::MicroSeconds(tablet.GetScriptedCycleDurationSec() * 1e6);
                TVector<TReqInfo> scriptedRequests;
                for (const auto& req : tablet.GetRequests()) {
                    scriptedRequests.push_back(TReqInfo{
                            TDuration::Seconds(req.GetSendTime()),
                            static_cast<TEvBlobStorage::EEv>(req.GetType()),
                            req.GetSize(),
                            req.HasPutHandleClass() ? req.GetPutHandleClass() : NKikimrBlobStorage::EPutHandleClass::UserData
                            });
                }

                if (!tablet.HasChannel() || !tablet.HasGroupId()) {
                    ythrow TLoadActorException() << "TTabletInfo.{Channel,GroupId} fields are mandatory";
                }
                if (!tablet.HasTabletName() && !tablet.HasTabletId()) {
                    ythrow TLoadActorException() << "One of TTabletInfo.{TabletName,TabletId} fields must be specified";
                }

                ui64 tabletId;
                if (tablet.HasTabletId()) {
                    tabletId = tablet.GetTabletId();
                } else if (tablet.HasTabletName()) {
                    TString name = tablet.GetTabletName();
                    auto it = tabletIds.find(name);
                    if (it != tabletIds.end()) {
                        tabletId = it->second;
                    } else {
                        tabletId = THash<TString>{}(name) & ((1 << 20) - 1);
                        tabletId = (tabletId << 10) + tag;
                        tabletId = (tabletId << 10) + Parent.NodeId();
                        tabletId &= (1ull << 44) - 1;
                        tabletId = MakeTabletID(false, tabletId);
                        tabletIds[name] = tabletId;
                    }
                } else {
                    Y_FAIL();
                }

                const bool useSharedRequestDispatching = sharedRequestDispatching && scriptedRequests.empty();

                TTabletWriter::TRequestDispatchingSettings writeSettings{
                    .LoadEnabled = enableWrites,
                    .SizeGen = writeSizeGen,
                    .DispatchingState = useSharedRequestDispatching
                        ? sharedWriteDispatchingState
                        : std::make_shared<TRequestDispatchingState>(
                            createWriteDelayManager(),
                            TInFlightTracker(profile.GetMaxInFlightWriteRequests(), profile.GetMaxInFlightWriteBytes())),
                    .SharedAcrossWriters = useSharedRequestDispatching,
                    .MaxTotalBytes = profile.GetMaxTotalBytesWritten(),
                    .RdmaMode = profile.GetRdmaMode(),
                };

                TTabletWriter::TRequestDispatchingSettings readSettings{
                    .LoadEnabled = enableReads,
                    .SizeGen = readSizeGen,
                    .DispatchingState = useSharedRequestDispatching
                        ? sharedReadDispatchingState
                        : std::make_shared<TRequestDispatchingState>(
                            createReadDelayManager(),
                            TInFlightTracker(profile.GetMaxInFlightReadRequests(), profile.GetMaxInFlightReadBytes())),
                    .SharedAcrossWriters = useSharedRequestDispatching,
                    .MaxTotalBytes = ::Max<ui64>(),
                    .RdmaMode = profile.GetRdmaMode(),
                };

                const bool writeKeepFlags = profile.GetWriteKeepFlags();

                TabletWriters.emplace_back(std::make_unique<TTabletWriter>(counters, *this, tabletId,
                    tablet.GetChannel(), tablet.HasGeneration() ?  TMaybe<ui32>(tablet.GetGeneration()) : TMaybe<ui32>(),
                    tablet.GetGroupId(), contentType, putHandleClass, writeSettings,
                    getHandleClass, readSettings,
                    garbageCollectIntervalGen,
                    scriptedRoundDuration, std::move(scriptedRequests),
                    initialAllocation, tracingThrottler,
                    barrierLoadEnabled, maxBarriersInFlight,
                    barrierChannelCount, barrierIntervalGen,
                    writeKeepFlags));

                WorkersInInitialState++;
            }

            ui32 numberOfRandomGroupsToPick = profile.GetNumberOfRandomGroupsToPick();
            if (numberOfRandomGroupsToPick > 0 && numberOfRandomGroupsToPick < TabletWriters.size()) {
                Shuffle(TabletWriters.begin(), TabletWriters.end());
                TabletWriters.resize(numberOfRandomGroupsToPick);
                WorkersInInitialState = numberOfRandomGroupsToPick;
            }
        }
        MaxBlobSize = maxBlobSize;
    }

    void ScheduleSharedWriteWakeup(const std::shared_ptr<TRequestDispatchingState>& state, TMonotonic timestamp,
            const TActorContext& ctx) {
        if (Stopping || !state || state->WriteWakeupScheduled) {
            return;
        }
        WakeupQueue.Put(timestamp, [this, state](const TActorContext& ctx) {
            state->WriteWakeupScheduled = false;
            KickSharedWriteDispatching(state, ctx);
        }, ctx);
        state->WriteWakeupScheduled = true;
    }

    void ScheduleSharedReadWakeup(const std::shared_ptr<TRequestDispatchingState>& state, TMonotonic timestamp,
            const TActorContext& ctx) {
        if (Stopping || !state || state->ReadWakeupScheduled) {
            return;
        }
        WakeupQueue.Put(timestamp, [this, state](const TActorContext& ctx) {
            state->ReadWakeupScheduled = false;
            KickSharedReadDispatching(state, ctx);
        }, ctx);
        state->ReadWakeupScheduled = true;
    }

    void KickSharedWriteDispatching(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx) {
        if (Stopping || !state || TabletWriters.empty()) {
            return;
        }
        DrainSharedWrites(state, ctx);

        if (state->IsWaitingForNextRequest(TActivationContext::Monotonic())) {
            ScheduleSharedWriteWakeup(state, state->NextRequestTimestamp, ctx);
        }
    }

    void KickSharedReadDispatching(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx) {
        if (Stopping || !state || TabletWriters.empty()) {
            return;
        }
        DrainSharedReads(state, ctx);

        if (state->IsWaitingForNextRequest(TActivationContext::Monotonic())) {
            ScheduleSharedReadWakeup(state, state->NextRequestTimestamp, ctx);
        }
    }

    void DrainSharedWrites(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx) {
        auto canIssueRequest = [&] {
            return state->CanIssueRequest(TActivationContext::Monotonic());
        };
        bool madeProgress = true;
        while (madeProgress && canIssueRequest()) {
            madeProgress = false;
            const size_t startWriterIndex = state->NextWriteWriterIndex % TabletWriters.size();
            for (size_t i = 0; i < TabletWriters.size() && canIssueRequest(); ++i) {
                const size_t writerIndex = (startWriterIndex + i) % TabletWriters.size();
                if (TabletWriters[writerIndex]->IssueWriteIfUsesState(state, ctx, 1)) {
                    state->NextWriteWriterIndex = (writerIndex + 1) % TabletWriters.size();
                    madeProgress = true;
                }
            }
        }
    }

    void DrainSharedReads(const std::shared_ptr<TRequestDispatchingState>& state, const TActorContext& ctx) {
        auto canIssueRequest = [&] {
            return state->CanIssueRequest(TActivationContext::Monotonic());
        };
        bool madeProgress = true;
        while (madeProgress && canIssueRequest()) {
            madeProgress = false;
            const size_t startWriterIndex = state->NextReadWriterIndex % TabletWriters.size();
            for (size_t i = 0; i < TabletWriters.size() && canIssueRequest(); ++i) {
                const size_t writerIndex = (startWriterIndex + i) % TabletWriters.size();
                if (TabletWriters[writerIndex]->IssueReadIfUsesState(state, ctx, 1)) {
                    state->NextReadWriterIndex = (writerIndex + 1) % TabletWriters.size();
                    madeProgress = true;
                }
            }
        }
    }

    void StartWorkers(const TActorContext& ctx) {
        if (TestDuration) {
            ctx.Schedule(*TestDuration, new TEvents::TEvPoisonPill());
        }
        TVector<std::shared_ptr<TRequestDispatchingState>> sharedWriteStates;
        TVector<std::shared_ptr<TRequestDispatchingState>> sharedReadStates;

        auto addUniqueState = [](
                TVector<std::shared_ptr<TRequestDispatchingState>>& states,
                const std::shared_ptr<TRequestDispatchingState>& state) {
            if (state && Find(states, state) == states.end()) {
                states.push_back(state);
            }
        };

        for (auto& writer : TabletWriters) {
            writer->StartWorking(ctx);
            addUniqueState(sharedWriteStates, writer->GetSharedWriteDispatchingState());
            addUniqueState(sharedReadStates, writer->GetSharedReadDispatchingState());
        }

        for (const auto& state : sharedWriteStates) {
            KickSharedWriteDispatching(state, ctx);
        }
        for (const auto& state : sharedReadStates) {
            KickSharedReadDispatching(state, ctx);
        }
        TestStartTime = TActivationContext::Monotonic();
        UpdateWakeupQueue(ctx);
    }

    void InitialAllocationCompleted(const TActorContext& ctx) {
        WorkersInInitialState--;
        if (!WorkersInInitialState) {
            if (DelayAfterInitialWrite) {
                ctx.Schedule(TDuration::Seconds(DelayAfterInitialWrite),
                        new TEvents::TEvWakeup(DELAY_AFTER_INITIAL_WRITE));
            } else {
                StartWorkers(ctx);
            }
        }
    }

    void Bootstrap(const TActorContext& ctx) {
        BlobData = GenDataAsRcBuf(MaxBlobSize, TryRdmaMemory ? ctx.ActorSystem()->GetRcBufAllocator() : GetDefaultRcBufAllocator());
        Become(&TLogWriterLoadTestActor::StateFunc);
        EarlyStop = false;
        Stopping = false;
        for (auto& writer : TabletWriters) {
            writer->Bootstrap(ctx);
        }
        HandleUpdateQuantile(ctx);
    }

    void HandlePoison(const TActorContext& ctx) {
        if (Stopping) {
            return;
        }
        Stopping = true;
        if (TestDuration.Defined()) {
            EarlyStop = TActivationContext::Monotonic() - TestStartTime < TestDuration;
        }
        YDB_LOG_DEBUG_CTX(ctx, "Load tablet received PoisonPill, going to die");
        for (auto& writer : TabletWriters) {
            writer->StopWorking(ctx); // Sends TEvStopTest then all garbage is collected
        }
    }

    void HandleStopTest(const TActorContext& ctx) {
        ++TestStoppedReceived;
        if (TestStoppedReceived == TabletWriters.size()) {
            DeathReport(ctx);
        }
    }

    void DeathReport(const TActorContext& ctx) {
        TIntrusivePtr<TEvLoad::TLoadReport> report = nullptr;
        TString errorReason;
        if (EarlyStop) {
            errorReason = "Abort, stop signal received";
        } else {
            report.Reset(new TEvLoad::TLoadReport());
            if (TestDuration.Defined()) {
                report->Duration = TestDuration.GetRef();
            }
            errorReason = "HandleStopTest";
        }

        auto* finishEv = new TEvLoad::TEvLoadTestFinished(Tag, report, errorReason);
        finishEv->LastHtmlPage = RenderHTML(true);
        ctx.Send(Parent, finishEv);
        Die(ctx);
    }

    void HandleUpdateQuantile(const TActorContext& ctx) {
        TMonotonic now = TActivationContext::Monotonic();
        for (auto& writer : TabletWriters) {
            writer->UpdateQuantile(now);
        }
        ctx.Schedule(TDuration::MilliSeconds(5), new TEvUpdateQuantile);
    }

    void HandleWakeup(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        switch (ev->Get()->Tag) {
        case MAIN_CYCLE:
            --WakeupsScheduled;
            UpdateWakeupQueue(ctx);
            break;

        case DELAY_AFTER_INITIAL_WRITE:
            StartWorkers(ctx);
            break;

        default:
            Y_FAIL_S("Unexpected wakeup tag# " << ev->Get()->Tag);
        }
    }

    void UpdateWakeupQueue(const TActorContext& ctx) {
        // erase all scheduled items before this time point, including it
        WakeupScheduledAt.erase(WakeupScheduledAt.begin(), std::upper_bound(WakeupScheduledAt.begin(),
            WakeupScheduledAt.end(), TActivationContext::Monotonic()));

        if (WakeupsScheduled < WakeupScheduledAt.size()) {
            // desynchronization with scheduler time provider occured
            WakeupScheduledAt.erase(WakeupScheduledAt.begin(), WakeupScheduledAt.begin() + WakeupScheduledAt.size() - WakeupsScheduled);
        }

        WakeupQueue.Wakeup(ctx);
        ScheduleWakeup(ctx);
    }

    // schedule next wakeup event according to wakeup queue; should be called in any event handler that can potentially
    // touch wakeup queue
    void ScheduleWakeup(const TActorContext& ctx) {
        TMaybe<TMonotonic> nextWakeupTime = WakeupQueue.GetNextWakeupTime();
        const TMonotonic scheduledWakeupTime = WakeupScheduledAt ? WakeupScheduledAt.front() : TMonotonic::Max();
        TMonotonic now = TActivationContext::Monotonic();
        LastWakeupTime = now;

        auto scheduleWakeup = [&] (TDuration delay) {
            WakeupScheduledAt.push_front(now + delay);
            LastScheduleTime = now;
            ++WakeupsScheduled;
            ctx.Schedule(delay, new TEvents::TEvWakeup);
            ++*ScheduleCounter;
        };

        if (nextWakeupTime && *nextWakeupTime < scheduledWakeupTime && *nextWakeupTime > now) {
            scheduleWakeup(*nextWakeupTime - now);
        } else if (WakeupsScheduled == 0 || WakeupScheduledAt.empty()) {
            scheduleWakeup(TDuration::MilliSeconds(10));
        }
    }

    template<typename TPtr>
    void HandleDispatcher(TPtr& ev, const TActorContext& ctx) {
        QueryDispatcher.ProcessEvent(ev, ctx);
        if (Stopping) {
            return;
        }
        UpdateWakeupQueue(ctx);
    }

    TString RenderHTML(bool finalResult) {
        TStringStream str;
        HTML(str) {
            TABLE_CLASS("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {
                            str << "Parameter";
                        }
                        TABLEH() {
                            str << "Value";
                        }
                    }
                }
                TABLEBODY() {
                    TABLER() {
                        TABLED() {
                            str << "Passed/Total, sec";
                        }
                        TABLED() {
                            if (TestStartTime != TMonotonic()) {
                                str << (TActivationContext::Monotonic() - TestStartTime).Seconds();
                            } else {
                                str << "0";
                            }
                            str << " / ";
                            if (TestDuration.Defined()) {
                                str << TestDuration->Seconds();
                            } else {
                                str << "-";
                            }
                        }
                    }
                    for (auto& writer : TabletWriters) {
                        TABLER() {
                            str << "<td colspan=\"2\">" << "<b>Tablet</b>" << "</td>";
                        }
                        writer->DumpState(str, finalResult);
                    }
                }
            }
            COLLAPSED_BUTTON_CONTENT(Sprintf("configProtobuf%" PRIu64, Tag), "Config") {
                str << "<pre>" << ConfigString << "</pre>";
            }
        }
        return str.Str();
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev, const TActorContext& ctx) {
        TString html = RenderHTML(false);
        ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(html, ev->Get()->SubRequestId));
    }

    void Handle(TEvents::TEvUndelivered::TPtr ev, const TActorContext& /*ctx*/) {
        Y_ABORT("TEvUndelivered# 0x%08" PRIx32 " ActorId# %s", ev->Get()->SourceType, ev->Sender.ToString().data());
    }

    STRICT_STFUNC(StateFunc,
        CFunc(EvStopTest, HandleStopTest);
        CFunc(EvUpdateQuantile, HandleUpdateQuantile);
        HFunc(TEvents::TEvWakeup, HandleWakeup);
        CFunc(TEvents::TSystem::PoisonPill, HandlePoison);
        HFunc(TEvBlobStorage::TEvDiscoverResult, HandleDispatcher);
        HFunc(TEvBlobStorage::TEvBlockResult, HandleDispatcher);
        HFunc(TEvBlobStorage::TEvPutResult, HandleDispatcher);
        HFunc(TEvBlobStorage::TEvGetResult, HandleDispatcher);
        HFunc(TEvBlobStorage::TEvCollectGarbageResult, HandleDispatcher);
        HFunc(NMon::TEvHttpInfo, Handle);
        HFunc(TEvents::TEvUndelivered, Handle);
    )
};

}

IActor *CreateWriterLoadTest(const NKikimr::TEvLoadTestRequest::TStorageLoad& cmd, const TActorId& parent,
        TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, ui64 tag) {
    return new TLogWriterLoadTestActor(cmd, parent, std::move(counters), tag);
}

} // NKikimr
