#pragma once

#include <ydb/core/base/events.h>

#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/test_shard_control.pb.h>
#include <ydb/core/protos/load_test.pb.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/histogram/hdr/histogram.h>
#include <library/cpp/histogram/hdr/histogram_iter.h>
#include <library/cpp/monlib/dynamic_counters/percentile/percentile_lg.h>
#include <library/cpp/json/writer/json_value.h>

#include <google/protobuf/text_format.h>

#include <optional>
#include <variant>

namespace NKikimr {

struct TNbsDbgLikeFinishStats {
    ui64 BytesAccounted = 0;
    ui64 LsnsCompleted = 0;
    ui64 LsnsFailed = 0;
    ui64 WritesIssued = 0;
    ui64 WritesOk = 0;
    ui64 WritesErr = 0;
    ui64 WriteBytes = 0;
    ui64 ReadsPbIssued = 0;
    ui64 ReadsPbOk = 0;
    ui64 ReadsPbBytes = 0;
    ui64 ReadsErr = 0; // measurement-window read errors (counterpart of WritesErr)
    ui64 ReadsDDiskIssued = 0;
    ui64 ReadsDDiskOk = 0;
    ui64 ReadsDDiskBytes = 0;

    // Full-run totals (not gated by the measurement window). Used by the
    // load actor / proxy to render the run summary; the measured fields
    // above feed the service-actor aggregation.
    ui64 WritesOkTotal = 0;
    ui64 WriteBytesTotal = 0;
    ui64 ReadsIssuedTotal = 0;
    ui64 ReadsOkTotal = 0;
    ui64 ReadBytesTotal = 0;

    ui64 RunningMs = 0;
    ui64 MeasuredMs = 0;
    ui32 MaxInFlight = 0;

    // Ok/err/byte counters and latency histograms cover the measurement window only
    // (after DelayBeforeMeasurementsSeconds, before drain). WritesIssued/Reads*Issued
    // are full-run totals. Monlib load/actor counters are not gated.
    static constexpr i64 kLatencyHistMaxUs = 134'000'000;
    static constexpr i32 kLatencyHistPrecision = 2;
    NHdr::THistogram WriteQuorumUs{kLatencyHistMaxUs, kLatencyHistPrecision};
    NHdr::THistogram WriteE2eUs{kLatencyHistMaxUs, kLatencyHistPrecision};
    NHdr::THistogram FlushUs{kLatencyHistMaxUs, kLatencyHistPrecision};
    NHdr::THistogram EraseUs{kLatencyHistMaxUs, kLatencyHistPrecision};
    NHdr::THistogram ReadPbUs{kLatencyHistMaxUs, kLatencyHistPrecision};
    NHdr::THistogram ReadDDiskUs{kLatencyHistMaxUs, kLatencyHistPrecision};
};

// Aggregated statistics parsed from the interconnect load actor's final
// result summary (see NInterconnect::TLoadActor::PublishResults() in
// ydb/library/actors/interconnect/load.cpp), used to render a Speed/IOPS/
// latency-percentiles table for the stress tool (see
// ydb/tools/stress_tool/device_test_tool_interconnect_test.h).
struct TInterconnectLoadFinishStats {
    bool Valid = false;              // whether stats were successfully parsed
    TDuration ThroughputWindow;      // window over which throughput was measured
    ui64 ThroughputBytes = 0;        // bytes transferred within ThroughputWindow
    ui64 ThroughputSamples = 0;      // number of messages accounted within ThroughputWindow
    ui64 BytesPerSecond = 0;         // throughput, bytes/sec (as reported by the load actor)
    TDuration RttWindow;             // window over which RTT samples were collected
    ui64 RttSamples = 0;             // number of RTT samples within RttWindow
    ui64 NumDropped = 0;             // number of dropped (timed out) messages

    // Latency (RTT) percentiles; pair of {quantile in [0..1], value in microseconds}.
    TVector<std::pair<double, ui64>> LatencyPercentilesUs;

    double GetIops() const {
        return RttWindow != TDuration::Zero() ? RttSamples / RttWindow.SecondsFloat() : 0.0;
    }
};

using TLoadWorkerFinishStats = std::variant<TNbsDbgLikeFinishStats, TInterconnectLoadFinishStats>;

struct TEvLoad {
    enum EEv {
        EvLoadTestRequest = EventSpaceBegin(TKikimrEvents::ES_TEST_LOAD),
        EvLoadTestFinished,
        EvLoadTestResponse,
        EvNodeFinishResponse,
        EvYqlSingleQueryResponse,

        EvNbsLoadTabletCreate,
        EvNbsLoadTabletCreateResult,
        EvNbsLoadTabletDelete,
        EvNbsLoadTabletDeleteResult,

        EvNbsLoadTabletGetSummary,
        EvNbsLoadTabletGetSummaryResult,

        // TNbsLoadTabletListPageActor -> TLoadActor with rendered HTML.
        EvNbsTabletListPageReady,

        // Load-worker/tablet I/O and configuration, plus local readiness events.
        // See rfc/nbs_dbg_like/architecture.md for the load-tablet protocol.
        EvNbsWrite,
        EvNbsWriteResult,
        EvNbsRead,
        EvNbsReadResult,
        EvConfigureTablet,

        // In-process (per-DBG worker actor -> proxy tablet): peer-connectivity
        // readiness update so the tablet can answer GetSummary.
        EvNbsDbgActorReady,
        EvNbsDbgLikeLoadControl,
        EvNbsDbgLikeLoadControlResponse,
        EvConfigureTabletResult,
    };

    struct TEvNbsDbgLikeLoadControl : TEventPB<TEvNbsDbgLikeLoadControl,
        NKikimrClient::TNbsDbgLikeLoadControl, EvNbsDbgLikeLoadControl> {};
    struct TEvNbsDbgLikeLoadControlResponse : TEventPB<TEvNbsDbgLikeLoadControlResponse,
        NKikimrClient::TNbsDbgLikeLoadControlResponse, EvNbsDbgLikeLoadControlResponse> {};
    struct TEvConfigureTabletResult : TEventPB<TEvConfigureTabletResult,
        NKikimr::TEvConfigureTabletResult, EvConfigureTabletResult> {};

    struct TEvLoadTestRequest : public TEventPB<TEvLoadTestRequest,
        NKikimr::TEvLoadTestRequest, EvLoadTestRequest>
    {};

    struct TEvLoadTestResponse : public TEventPB<TEvLoadTestResponse,
        NKikimr::TEvLoadTestResponse, EvLoadTestResponse>
    {};

    struct TLoadReport : public TThrRefBase {
        enum ELoadType {
            LOAD_READ,
            LOAD_WRITE,
            LOAD_LOG_WRITE,
            LOAD_ERASE,
        };

        TDuration Duration;
        ui64 Size;
        ui32 InFlight;
        TVector<ui64> RwSpeedBps;
        ELoadType LoadType;
        ui64 MeasuredReadsSent = 0;
        ui64 BackgroundWritesSent = 0;
        // Count actual outgoing PB requests, including warmup and background writes.
        ui64 PBWriteRequestsSent = 0;
        ui64 PBChecksummedWriteRequestsSent = 0;
        ui64 PBPayloadChecksumsSent = 0;
        NMonitoring::TPercentileTrackerLg<10, 4, 1> LatencyUs; // Upper threshold of this tracker is ~134 seconds, size is 256kB

        double GetAverageSpeed() const {
            if (RwSpeedBps.size() < 1) {
                return 0;
            }
            double avg = 0;
            for (const ui64& speed : RwSpeedBps) {
                avg += speed;
            }
            avg /= RwSpeedBps.size();
            return avg;
        }

        double GetSpeedDeviation() const {
            if (RwSpeedBps.size() <= 1) {
                return 0;
            }
            const double avg = GetAverageSpeed();
            double sd = 0;
            for (const ui64& speed : RwSpeedBps) {
                const double delta = static_cast<double>(speed) - avg;
                sd += delta * delta;
            }
            sd /= RwSpeedBps.size();
            return std::sqrt(sd);
        }

        TString LoadTypeName() const {
            switch (LoadType) {
            case LOAD_READ:
                return "read";
            case LOAD_WRITE:
                return "write";
            case LOAD_LOG_WRITE:
                return "log_write";
            case LOAD_ERASE:
                return "erase";
            }
        }
    };

    struct TEvLoadTestFinished : public TEventLocal<TEvLoadTestFinished, TEvLoad::EvLoadTestFinished> {
        ui64 Tag;
        bool TerminationConfirmed = true;
        TVector<NKikimr::TEvNodeFinishResponse::TNbsDbgLikeNodeStats> NbsDbgLikeLoadTablets;
        TIntrusivePtr<TLoadReport> Report; // nullptr indicates an error or an early stop
        TString ErrorReason; // human readable status, might be nonempty even in the case of success
        TString LastHtmlPage;
        NJson::TJsonValue JsonResult;

        // Optional load-worker-specific telemetry (e.g. TNbsDbgLikeFinishStats).
        std::optional<TLoadWorkerFinishStats> WorkerStats;

        TEvLoadTestFinished(ui64 tag, TIntrusivePtr<TLoadReport> report, TString errorReason = {})
            : Tag(tag)
            , Report(report)
            , ErrorReason(errorReason)
        {}
    };

    struct TEvNodeFinishResponse : public TEventPB<TEvNodeFinishResponse,
        NKikimr::TEvNodeFinishResponse, EvNodeFinishResponse>
    {
        TString ToString() const {
            TString str;
            google::protobuf::TextFormat::PrintToString(Record, &str);
            return str;
        }
    };

    struct TEvYqlSingleQueryResponse : public TEventLocal<TEvYqlSingleQueryResponse, TEvLoad::EvYqlSingleQueryResponse> {
        TString Result;  // empty in case if there is an error
        TMaybe<TString> ErrorMessage;
        TMaybe<NKikimrKqp::TQueryResponse> Response;

        TEvYqlSingleQueryResponse(TString result, TMaybe<TString> errorMessage, TMaybe<NKikimrKqp::TQueryResponse> response)
            : Result(std::move(result))
            , ErrorMessage(std::move(errorMessage))
            , Response(std::move(response))
        {}
    };

    struct TEvNbsLoadTabletAllocateGroups : public TEventPB<TEvNbsLoadTabletAllocateGroups,
        NKikimr::TEvNbsLoadTabletAllocateGroups, EvNbsLoadTabletCreate>
    {};

    struct TEvNbsLoadTabletAllocateGroupsResult : public TEventPB<TEvNbsLoadTabletAllocateGroupsResult,
        NKikimr::TEvNbsLoadTabletAllocateGroupsResult, EvNbsLoadTabletCreateResult>
    {};

    struct TEvNbsLoadTabletDelete : public TEventPB<TEvNbsLoadTabletDelete,
        NKikimr::TEvNbsLoadTabletDelete, EvNbsLoadTabletDelete>
    {};

    struct TEvNbsLoadTabletDeleteResult : public TEventPB<TEvNbsLoadTabletDeleteResult,
        NKikimr::TEvNbsLoadTabletDeleteResult, EvNbsLoadTabletDeleteResult>
    {};

    struct TEvNbsLoadTabletGetSummary : public TEventPB<TEvNbsLoadTabletGetSummary,
        NKikimr::TEvNbsLoadTabletGetSummary, EvNbsLoadTabletGetSummary>
    {};

    struct TEvNbsLoadTabletGetSummaryResult : public TEventPB<TEvNbsLoadTabletGetSummaryResult,
        NKikimr::TEvNbsLoadTabletGetSummaryResult, EvNbsLoadTabletGetSummaryResult>
    {};

    struct TEvNbsTabletListPageReady : public TEventLocal<TEvNbsTabletListPageReady, EvNbsTabletListPageReady> {
        ui32 HttpRequestId = 0;
        TString HtmlFragment;
    };

    // ---- Load-worker <-> load-tablet I/O contract --------------------
    //
    // Load workers send these serializable messages through a tablet pipe,
    // potentially across nodes. The tablet forwards to its per-DBG actor while
    // preserving sender and cookie. The load worker times requests using its
    // cookie-keyed in-flight map. Results carry status/reason and, for reads,
    // an attached TRope payload. See rfc/nbs_dbg_like/architecture.md.

    struct TEvNbsWrite : public TEventPB<TEvNbsWrite,
        NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TNbsWrite, EvNbsWrite>
    {
        using TBase = TEventPB<TEvNbsWrite,
            NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TNbsWrite, EvNbsWrite>;

        // Write data carried as a direct TRope on local (same-node) delivery.
        // FillRecord() moves it into the protobuf payload before serialization.
        TRope Payload;

        TEvNbsWrite() = default;
        TEvNbsWrite(ui64 address, ui32 sizeBytes) {
            Record.SetAddress(address);
            Record.SetSizeBytes(sizeBytes);
        }

        ui32 CalculateSerializedSize() const override {
            const_cast<TEvNbsWrite*>(this)->FillRecord();
            return TBase::CalculateSerializedSize();
        }

        bool SerializeToArcadiaStream(NActors::TChunkSerializer* chunker) const override {
            const_cast<TEvNbsWrite*>(this)->FillRecord();
            return TBase::SerializeToArcadiaStream(chunker);
        }

        static TEvNbsWrite* Load(const NActors::TEventSerializedData* data);

    private:
        void FillRecord();
    };

    struct TEvNbsWriteResult : public TEventPB<TEvNbsWriteResult,
        NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TNbsWriteResult, EvNbsWriteResult>
    {
        TEvNbsWriteResult() = default;
        explicit TEvNbsWriteResult(NKikimr::ENbsIoResultStatus status, TString reason = {}) {
            Record.SetStatus(status);
            if (!reason.empty()) {
                Record.SetReason(std::move(reason));
            }
        }
    };

    struct TEvNbsRead : public TEventPB<TEvNbsRead,
        NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TNbsRead, EvNbsRead>
    {
        TEvNbsRead() = default;
        TEvNbsRead(ui64 address, ui32 sizeBytes) {
            Record.SetAddress(address);
            Record.SetSizeBytes(sizeBytes);
        }
    };

    struct TEvNbsReadResult : public TEventPB<TEvNbsReadResult,
        NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TNbsReadResult, EvNbsReadResult>
    {
        // Read payload is attached separately via AddPayload(TRope) and
        // recovered on the receiver via GetPayload(0).
        TEvNbsReadResult() = default;
        explicit TEvNbsReadResult(NKikimr::ENbsIoResultStatus status, TString reason = {}) {
            Record.SetStatus(status);
            if (!reason.empty()) {
                Record.SetReason(std::move(reason));
            }
        }
    };

    struct TEvConfigureTablet : public TEventPB<TEvConfigureTablet,
        NKikimr::TEvLoadTestRequest::TNbsDbgLikeLoad::TConfigureTablet, EvConfigureTablet>
    {};

    // Per-DBG worker actor -> proxy tablet. Reports the worker's current
    // primary persistent-buffer connectivity so the tablet can compute the
    // ready-DBG prefix for GetSummary. Same node, so a local event.
    struct TEvNbsDbgActorReady : public TEventLocal<TEvNbsDbgActorReady, EvNbsDbgActorReady> {
        ui32 DbgIndex = 0;
        ui32 PbConnectedCount = 0;
        TEvNbsDbgActorReady() = default;
        TEvNbsDbgActorReady(ui32 dbgIndex, ui32 pbConnectedCount)
            : DbgIndex(dbgIndex)
            , PbConnectedCount(pbConnectedCount)
        {}
    };
};

inline const TNbsDbgLikeFinishStats* GetNbsDbgLikeFinishStats(
    const TEvLoad::TEvLoadTestFinished& ev)
{
    if (!ev.WorkerStats) {
        return nullptr;
    }
    return std::get_if<TNbsDbgLikeFinishStats>(&*ev.WorkerStats);
}

// Non-const overload: allows std::move of the contained stats without
// resorting to const_cast (TNbsDbgLikeFinishStats is move-only).
inline TNbsDbgLikeFinishStats* GetNbsDbgLikeFinishStats(
    TEvLoad::TEvLoadTestFinished& ev)
{
    if (!ev.WorkerStats) {
        return nullptr;
    }
    return std::get_if<TNbsDbgLikeFinishStats>(&*ev.WorkerStats);
}

inline void SetNbsDbgLikeFinishStats(
    TEvLoad::TEvLoadTestFinished& ev,
    TNbsDbgLikeFinishStats stats)
{
    ev.WorkerStats = TLoadWorkerFinishStats{std::move(stats)};
}

inline const TInterconnectLoadFinishStats* GetInterconnectLoadFinishStats(
    const TEvLoad::TEvLoadTestFinished& ev)
{
    if (!ev.WorkerStats) {
        return nullptr;
    }
    return std::get_if<TInterconnectLoadFinishStats>(&*ev.WorkerStats);
}

inline void SetInterconnectLoadFinishStats(
    TEvLoad::TEvLoadTestFinished& ev,
    TInterconnectLoadFinishStats stats)
{
    ev.WorkerStats = TLoadWorkerFinishStats{std::move(stats)};
}

// Serialize an HDR histogram into the proto carrier as (value, count) pairs for
// the recorded buckets, plus the (lowest, highest, significantDigits) needed to
// reconstruct a compatible histogram. The reconstruction via RecordValues is
// exact within the histogram's resolution.
inline void SerializeNbsDbgLikeHistogram(
    const NHdr::THistogram& src,
    NKikimr::TEvNodeFinishResponse::TNbsDbgLikeHistogram& dst)
{
    dst.SetLowest(src.GetLowestDiscernibleValue());
    dst.SetHighest(src.GetHighestTrackableValue());
    dst.SetSignificantDigits(src.GetNumberOfSignificantValueDigits());
    NHdr::TRecordedValuesIterator it(src);
    while (it.Next()) {
        const i64 count = it.GetCount();
        if (count <= 0) {
            continue;
        }
        dst.AddValues(it.GetValue());
        dst.AddCounts(count);
    }
}

inline void FillNbsDbgLikeLoadStats(const TNbsDbgLikeFinishStats& src,
    NKikimr::TEvNodeFinishResponse::TNbsDbgLikeNodeStats& dst) {
    dst.SetWritesOk(src.WritesOk);
    dst.SetWritesErr(src.WritesErr);
    dst.SetWriteBytes(src.WriteBytes);
    dst.SetReadsOk(src.ReadsPbOk + src.ReadsDDiskOk);
    dst.SetReadsErr(src.ReadsErr);
    dst.SetReadBytes(src.ReadsPbBytes + src.ReadsDDiskBytes);
    dst.SetMeasuredMs(src.MeasuredMs);
    dst.SetMaxInFlight(src.MaxInFlight);
    SerializeNbsDbgLikeHistogram(src.WriteE2eUs, *dst.MutableWriteLatencyUs());
    SerializeNbsDbgLikeHistogram(src.ReadPbUs, *dst.MutableReadLatencyUs());
}

// Reconstruct an HDR histogram from the proto carrier produced by
// SerializeNbsDbgLikeHistogram.
inline NHdr::THistogram DeserializeNbsDbgLikeHistogram(
    const NKikimr::TEvNodeFinishResponse::TNbsDbgLikeHistogram& src)
{
    const i64 lowest = src.HasLowest() && src.GetLowest() >= 1 ? src.GetLowest() : 1;
    const i64 highest = src.HasHighest() && src.GetHighest() > lowest
        ? src.GetHighest()
        : TNbsDbgLikeFinishStats::kLatencyHistMaxUs;
    const i32 digits = src.HasSignificantDigits()
        ? src.GetSignificantDigits()
        : TNbsDbgLikeFinishStats::kLatencyHistPrecision;
    NHdr::THistogram hist(lowest, highest, digits);
    const int n = Min(src.ValuesSize(), src.CountsSize());
    for (int i = 0; i < n; ++i) {
        hist.RecordValues(src.GetValues(i), src.GetCounts(i));
    }
    return hist;
}

}
