#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <array>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

std::optional<TReaderMetrics::TDurations::ECodecKind> TReaderMetrics::TDurations::ClassifyCodec(int codec) noexcept {
    switch (codec) {
        case Ydb::Topic::CODEC_RAW:
        case Ydb::Topic::CODEC_UNSPECIFIED:
            return std::nullopt;
        case Ydb::Topic::CODEC_GZIP:
            return ECodecKind::Gzip;
        case Ydb::Topic::CODEC_LZOP:
            return ECodecKind::Lzop;
        case Ydb::Topic::CODEC_ZSTD:
            return ECodecKind::Zstd;
        case Ydb::Topic::CODEC_KAFKA_BATCH:
            return ECodecKind::KafkaBatch;
        default:
            return codec >= Ydb::Topic::CODEC_CUSTOM && codec <= 19999 ? ECodecKind::Custom : ECodecKind::Unknown;
    }
}

TReaderMetrics::TDurations::TTask::~TTask() {
    HandOver(std::nullopt);
}

void TReaderMetrics::TDurations::TTask::Prepared(int codec, size_t count) noexcept {
    if (const auto kind = ClassifyCodec(codec)) {
        Counts[SeriesIndex(*kind, Outcome)] += count;
    }
    Outcome = EOutcome::LookupError;
}

void TReaderMetrics::TDurations::TTask::Ready() noexcept {
    HandOver(TClock::now());
}

void TReaderMetrics::TDurations::TTask::AddCompression(int codec, double elapsed) noexcept {
    try {
        if (const auto kind = ClassifyCodec(codec)) {
            Compression.emplace_back(SeriesIndex(*kind, Outcome), elapsed);
        }
    } catch (...) {
        // A telemetry allocation failure must not interrupt delivery.
    }
}

void TReaderMetrics::TDurations::TTask::HandOver(std::optional<TClock::time_point> readyAt) noexcept {
    if (Compression.empty() && !readyAt) {
        return;
    }
    bool busy = true;
    size_t stored = 0;
    try {
        std::lock_guard guard(Durations.Lock);
        busy = Durations.Busy;
        const auto store = [&](size_t series, double elapsed, std::uint64_t count) {
            if (Durations.Pending.size() < MaxPendingSamples) { // a pair is stored whole or dropped
                Durations.Pending.push_back({elapsed, count, static_cast<std::uint8_t>(series)});
                ++stored;
            }
        };
        if (readyAt) {
            const auto sinceReceipt = std::chrono::duration<double>(*readyAt - ReceivedAt).count();
            for (size_t series = 0; series < Counts.size(); ++series) {
                if (Counts[series]) {
                    store(SeriesPerHistogram + series, sinceReceipt, Counts[series]);
                }
            }
        }
        for (const auto& [series, elapsed] : Compression) {
            store(series, elapsed, 1);
        }
    } catch (...) {
        // A telemetry allocation failure drops the pairs not stored yet.
    }
    Compression.clear();
    if (stored && !busy) {
        Durations.MarkDirty(); // outside Lock; a busy node is continued by the export thread itself
    }
}

bool TReaderMetrics::TDurations::Export(size_t& budget, bool final) {
    if ((Next == Backlog.size() || !Spare.empty()) && !TakePending()) {
        return true;
    }
    if (!Drain(budget, final)) {
        return false; // out of budget: next turn; RecordMany failed: next cycle
    }
    if (final && TakePending() && !Drain(budget, final)) {
        return false; // hand-overs made before the stop that waited behind the backlog
    }
    bool more = Failed.any();
    {
        std::lock_guard guard(Lock);
        Busy = false;
        more = more || !Pending.empty();
    }
    if (more) {
        MarkDirty(); // handed over during this backlog, or a registration threw: next cycle
    }
    return true;
}

bool TReaderMetrics::TDurations::TakePending() {
    // Pairs left with weight belong to series whose registration threw. They only take the room the
    // new hand-overs leave, oldest dropped first, so they never cost another series a pair.
    Backlog.erase(std::remove_if(Backlog.begin(), Backlog.end(), [](const TSample& sample) { return !sample.Count; }),
        Backlog.end());
    Next = 0;
    Failed.reset();
    if (Spare.empty()) { // else it holds the batch of a merge that threw, older than Pending and still Busy
        std::lock_guard guard(Lock);
        Pending.swap(Spare); // the merge below copies outside the lock that every hand-over takes
        Busy = !Spare.empty() || !Backlog.empty();
    }
    if (Backlog.empty()) {
        Backlog.swap(Spare);
    } else {
        const auto kept = std::min(Backlog.size(), MaxPendingSamples - Spare.size());
        Backlog.erase(Backlog.begin(), Backlog.end() - kept);
        Backlog.insert(Backlog.end(), Spare.begin(), Spare.end()); // after the deferred pairs: hand-over order
        Spare.clear(); // keeps the capacity
    }
    return !Backlog.empty();
}

bool TReaderMetrics::TDurations::Drain(size_t& budget, bool final) {
    while (Next < Backlog.size()) {
        auto& sample = Backlog[Next];
        if (!sample.Count) {
            ++Next; // offered with an earlier pair of its series
            continue;
        }
        if (!budget) {
            return false;
        }
        NMetrics::IHistogram* const histogram = (final || !Failed[sample.Series]) ? Instrument(sample.Series, budget) : nullptr;
        if (!histogram) {
            if (final || Refused[sample.Series]) {
                Refused[sample.Series] = true; // refused, or a throw in a final pass: never published, never asked again
                sample.Count = 0;
            } else {
                Failed[sample.Series] = true; // registration threw: the pair waits for the next cycle, other series go on
            }
            ++Next;
            continue;
        }
        if (!budget) {
            return false; // the registration took the last unit
        }
        // One chunk takes the later pairs of the series too, in hand-over order.
        const auto limit = std::min(budget, MaxRecordManyValues);
        Values.clear();
        for (size_t i = Next; i < Backlog.size() && Values.size() < limit; ++i) {
            auto& pair = Backlog[i];
            if (pair.Series == sample.Series) {
                const auto chunk = static_cast<size_t>(std::min<std::uint64_t>(pair.Count, limit - Values.size()));
                Values.insert(Values.end(), chunk, pair.Elapsed);
                pair.Count -= chunk; // before the call: a chunk is offered once
            }
        }
        budget -= Values.size();
        try {
            histogram->RecordMany(Values);
        } catch (...) {
            // The chunk may be partly applied, so it is not sent again. A final pass has no next cycle: it goes on.
            if (!final) {
                MarkDirty(); // the rest waits for the next cycle
                return false;
            }
        }
    }
    return true;
}

NMetrics::IHistogram* TReaderMetrics::TDurations::Instrument(std::uint8_t series, size_t& budget) {
    if (!Instruments) {
        Instruments = std::make_unique<std::array<std::shared_ptr<NMetrics::IHistogram>, SeriesCount>>();
    }
    auto& instrument = (*Instruments)[series];
    if (!instrument && !Refused[series]) {
        --budget;
        try {
            instrument = MakeHistogram(series);
            Refused[series] = !instrument; // null: the registry does not provide this histogram
        } catch (...) {
            // Transient: kept for the next cycle unless the pass is final.
        }
    }
    return instrument.get();
}

std::shared_ptr<NMetrics::IHistogram> TReaderMetrics::TDurations::MakeHistogram(size_t series) const {
    constexpr std::array<std::string_view, static_cast<size_t>(ECodecKind::Count)> codecNames = {
        "gzip", "lzop", "zstd", "kafka_batch", "custom", "unknown",
    };
    constexpr std::array<std::string_view, OutcomeCount> errorTypes = {
        "", "codec_lookup_error", "decompression_error",
    };
    const auto outcome = series % OutcomeCount;
    auto labels = TopicLabels;
    labels.emplace(std::string(NObs::MetricLabel::kCodec), codecNames[series % SeriesPerHistogram / OutcomeCount]);
    labels.emplace(std::string(NObs::MetricLabel::kOutcome),
        outcome == static_cast<size_t>(EOutcome::Ok) ? "ok" : "error");
    if (outcome != static_cast<size_t>(EOutcome::Ok)) {
        labels.emplace(std::string(NObs::MetricLabel::kErrorType), errorTypes[outcome]);
    }
    const bool compression = series < SeriesPerHistogram;
    // Use the provider's configured buckets. Registration may happen after
    // the meter provider has been shared with other threads.
    return Registry().Histogram(
        std::string(compression ? NObs::MetricName::kTopicReaderCompressionDuration
                                : NObs::MetricName::kTopicReaderMessageProcessingDuration),
        {},
        labels,
        std::string(compression ? NObs::MetricDescription::kTopicReaderCompressionDuration
                                : NObs::MetricDescription::kTopicReaderMessageProcessingDuration),
        std::string(NObs::MetricUnit::kSeconds));
}

void TReaderMetrics::TDurations::Release() noexcept {
    Instruments.reset();
}

namespace {

struct TTopicCounter {
    TReaderMetrics::TCounter TReaderMetrics::TTopic::* Counter;
    std::string_view Name;
    std::string_view Description;
};

constexpr TTopicCounter TopicCounters[] = {
    {&TReaderMetrics::TTopic::ReceivedMessages,
        NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages},
    {&TReaderMetrics::TTopic::DeliveredMessages,
        NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages},
    {&TReaderMetrics::TTopic::CommitQueued,
        NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued},
    {&TReaderMetrics::TTopic::CommitAcknowledged,
        NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged},
};

} // namespace

TReaderMetrics::TTopic::TTopic(TReaderMetrics& owner, NMetrics::TLabels labels)
    : TNode(owner)
    , Labels(std::move(labels))
{
    Enlist();
}

std::uint64_t TReaderMetrics::TTopic::TPartitionOffsets::Lag() const noexcept {
    return Acknowledged && RequestedEnd > *Acknowledged ? RequestedEnd - *Acknowledged : 0;
}

void TReaderMetrics::TTopic::StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset,
    std::optional<std::uint64_t> replacedId) noexcept
{
    if (!Owner.ObservesGauges()) {
        return;
    }
    TPartitionOffsets offsets;
    if (committedOffset >= 0) {
        offsets.RequestedEnd = static_cast<std::uint64_t>(committedOffset);
        offsets.Acknowledged = offsets.RequestedEnd;
    }
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        if (replacedId) {
            RemovePartitionAssignmentLocked(*replacedId);
        }
        try {
            if (PartitionOffsets.try_emplace(incarnationId, offsets).second) {
                PartitionLags.insert(0); // a new assignment has no lag
            }
        } catch (...) {
            PartitionOffsets.erase(incarnationId); // out of memory: this partition session is not counted
        }
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

void TReaderMetrics::TTopic::ClearPartitionAssignments() noexcept {
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        PartitionOffsets.clear();
        PartitionLags.clear();
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

bool TReaderMetrics::TTopic::PublishLocked() noexcept {
    const bool wasActive = Snapshot->Count.load(std::memory_order_relaxed) != 0;
    Snapshot->Lag.store(PartitionLags.empty() ? 0 : *PartitionLags.rbegin(), std::memory_order_relaxed);
    // seq_cst, as Dirty: the hook stores Count and then reads Dirty, the pass clears Dirty and then reads Count.
    Snapshot->Count.store(PartitionOffsets.size());
    return wasActive == PartitionOffsets.empty();
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxRequestedEnd(
    std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept
{
    UpdatePartitionOffsets(incarnationId, requestedEnd, std::nullopt);
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxAcknowledged(
    std::uint64_t incarnationId, std::int64_t committedOffset) noexcept
{
    if (committedOffset >= 0) {
        UpdatePartitionOffsets(incarnationId, std::nullopt, static_cast<std::uint64_t>(committedOffset));
    }
}

void TReaderMetrics::TTopic::UpdatePartitionOffsets(std::uint64_t incarnationId,
    std::optional<std::uint64_t> requested, std::optional<std::uint64_t> acknowledged) noexcept
{
    if (!Owner.ObservesGauges()) {
        return;
    }
    std::lock_guard guard(AssignmentLock);
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        auto& offsets = it->second;
        const auto previousLag = offsets.Lag();
        if (requested) {
            offsets.RequestedEnd = std::max(offsets.RequestedEnd, *requested);
        }
        if (acknowledged) {
            offsets.Acknowledged = std::max(offsets.Acknowledged.value_or(0), *acknowledged);
        }
        if (const auto lag = offsets.Lag(); lag != previousLag) {
            auto node = PartitionLags.extract(PartitionLags.find(previousLag));
            node.value() = lag;
            PartitionLags.insert(std::move(node));
            PublishLocked(); // the lag alone never changes whether the topic is active
        }
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignment(std::uint64_t incarnationId) noexcept {
    if (!Owner.ObservesGauges()) {
        return;
    }
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        RemovePartitionAssignmentLocked(incarnationId);
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept {
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        PartitionLags.erase(PartitionLags.find(it->second.Lag()));
        PartitionOffsets.erase(it);
    }
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    const std::shared_ptr<TGRpcConnectionsImpl>& connections,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
    auto registry = connections->GetExternalMetricRegistry();
    if (!registry || settings.ReaderName_.empty()) {
        return nullptr;
    }

    try {
        NMetrics::TLabels labels{
            {std::string(NObs::MetricLabel::kEndpoint), endpoint},
            {std::string(NObs::MetricLabel::kDatabase), database},
            {std::string(NObs::MetricLabel::kReaderName), settings.ReaderName_},
        };
        if (!settings.WithoutConsumer_) {
            labels.emplace(std::string(NObs::MetricLabel::kConsumer), settings.ConsumerName_);
        }
        return Create(connections->GetMetricExporter(), std::move(registry), std::move(labels));
    } catch (...) {
        return nullptr; // out of memory: the reader works without metrics
    }
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    NMetrics::TLabels labels)
{
    auto metrics = Adopt(new TReaderMetrics(std::move(exporter), std::move(registry), std::move(labels)));
    if (metrics) {
        metrics->GetBufferMetrics().MarkDirty(); // schedules a first snapshot of the buffer series, whatever they hold by then
    }
    return metrics;
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicReaderSessionErrors, NObs::MetricDescription::kTopicReaderSessionErrors)
    , Buffer(std::make_unique<TReaderBufferMetrics>(*this))
{
}

TReaderMetrics::~TReaderMetrics() = default;

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) noexcept {
    try {
        std::lock_guard guard(TopicsLock);
        auto& topic = Topics[path];
        if (!topic) {
            // Built after the insertion: a topic lists itself for good, so it must not die if inserting it throws.
            try {
                auto labels = Labels;
                labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
                topic.reset(new TTopic(*this, std::move(labels)));
            } catch (...) {
                Topics.erase(path); // the map never holds a null topic
                throw;
            }
        }
        return std::shared_ptr<TTopic>(shared_from_this(), topic.get());
    } catch (...) {
        return nullptr; // out of memory: this partition session is not counted
    }
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::StartPartitionAssignment(const std::string& path,
    std::uint64_t incarnationId, std::int64_t committedOffset, std::optional<std::uint64_t> replacedId) noexcept
{
    auto topic = GetTopic(path);
    if (topic) {
        topic->StartPartitionAssignment(incarnationId, committedOffset, replacedId);
    }
    return topic;
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    if (!ObservesGauges()) {
        return;
    }
    std::lock_guard guard(TopicsLock);
    for (const auto& [_, topic] : Topics) {
        topic->ClearPartitionAssignments();
    }
}

void TReaderMetrics::ResetOnAbort() noexcept {
    ResetPartitionAssignments();
    Buffer->Clear();
}

void TReaderMetrics::AddReceivedBytes(std::int64_t bytes) noexcept {
    if (bytes > 0) {
        ReceivedBytes.Bytes.Add(static_cast<std::uint64_t>(bytes));
    }
}

bool TReaderMetrics::TTopic::Export(size_t& budget, bool final) {
    bool done = true;
    for (const auto& counter : TopicCounters) {
        done = ExportCounter(this->*counter.Counter, Labels, counter.Name, counter.Description,
            NObs::MetricUnit::kMessage, budget, final) && done;
    }
    const auto observe = [this](bool lag) {
        return [snapshot = Snapshot, lag]() -> std::optional<double> {
            const auto count = snapshot->Count.load(std::memory_order_acquire);
            if (!count) {
                return std::nullopt;
            }
            return static_cast<double>(lag ? snapshot->Lag.load(std::memory_order_relaxed) : count);
        };
    };
    // A final visit drops both handles, whether the topic is active or not.
    const bool active = !final && Snapshot->Count.load() != 0;
    done = ExportGauge(CountGauge, active, Labels, NObs::MetricName::kTopicReaderPartitionSessionCount,
        NObs::MetricDescription::kTopicReaderPartitionSessionCount, NObs::MetricUnit::kSession, budget,
        observe(false)) && done;
    done = ExportGauge(LagGauge, active, Labels, NObs::MetricName::kTopicReaderCommitOffsetLagMax,
        NObs::MetricDescription::kTopicReaderCommitOffsetLagMax, NObs::MetricUnit::kOffset, budget,
        observe(true)) && done;
    return done;
}

void TReaderMetrics::TTopic::Release() noexcept {
    for (const auto& counter : TopicCounters) {
        ReleaseCounter(this->*counter.Counter);
    }
    CountGauge.reset();
    LagGauge.reset();
}

bool TReaderMetrics::TReceivedBytes::Export(size_t& budget, bool final) {
    return ExportCounter(Bytes, BaseLabels(), NObs::MetricName::kTopicReaderReceivedBytes,
        NObs::MetricDescription::kTopicReaderReceivedBytes, NObs::MetricUnit::kBytes, budget, final,
        /* deltaOnly */ true);
}

void TReaderMetrics::TReceivedBytes::Release() noexcept {
    ReleaseCounter(Bytes);
}

} // namespace NYdb::NTopic
