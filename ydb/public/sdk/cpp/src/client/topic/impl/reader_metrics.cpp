#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <array>
#include <limits>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderDecompressionMetrics::TReaderDecompressionMetrics(NMetrics::TLabels topicLabels)
    : TopicLabels(std::move(topicLabels))
{
}

std::optional<TReaderDecompressionMetrics::ECodecKind> TReaderDecompressionMetrics::ClassifyCodec(int codec) noexcept {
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

TReaderDecompressionMetrics::TTask::~TTask() {
    HandOver(std::nullopt);
}

void TReaderDecompressionMetrics::TTask::Prepared(int codec, size_t count) noexcept {
    if (const auto kind = ClassifyCodec(codec)) {
        Counts[SeriesIndex(*kind, Outcome)] += count;
    }
    Outcome = EOutcome::LookupError;
}

void TReaderDecompressionMetrics::TTask::Ready() noexcept {
    HandOver(TClock::now());
}

void TReaderDecompressionMetrics::TTask::AddCompression(int codec, double elapsed) noexcept {
    try {
        Compression.emplace_back(SeriesIndex(*ClassifyCodec(codec), Outcome), elapsed);
    } catch (...) {
        // A telemetry allocation failure must not interrupt delivery.
    }
}

void TReaderDecompressionMetrics::TTask::HandOver(std::optional<TClock::time_point> readyAt) noexcept {
    if (Compression.empty() && !readyAt) {
        return;
    }
    try {
        std::lock_guard guard(Durations.Lock);
        for (const auto& [series, elapsed] : Compression) {
            Durations.Append(Durations.Series[series], {elapsed, 1});
        }
        if (readyAt) {
            const auto sinceReceipt = std::chrono::duration<double>(*readyAt - ReceivedAt).count();
            for (size_t series = 0; series < Counts.size(); ++series) {
                if (Counts[series]) {
                    Durations.Append(Durations.Series[SeriesPerHistogram + series], {sinceReceipt, Counts[series]});
                }
            }
        }
    } catch (...) {
        // A telemetry allocation failure drops the samples of this task.
    }
    Compression.clear();
}

void TReaderDecompressionMetrics::Append(TSeries& series, TSample sample) {
    sample.Count = std::min(sample.Count, MaxPendingSamples - series.PendingCount);
    if (sample.Count) {
        series.Pending.push_back(sample);
        series.PendingCount += sample.Count;
    }
}

void TReaderDecompressionMetrics::Export(NMetrics::IMetricRegistry& registry) noexcept {
    std::array<std::vector<TSample>, SeriesCount> pending;
    {
        std::lock_guard guard(Lock);
        for (size_t series = 0; series < SeriesCount; ++series) {
            pending[series].swap(Series[series].Pending);
            Series[series].PendingCount = 0;
        }
    }
    std::vector<double> values;
    for (size_t series = 0; series < SeriesCount; ++series) {
        if (!pending[series].empty()) {
            ExportSeries(registry, series, pending[series], values);
        }
    }
}

void TReaderDecompressionMetrics::ExportSeries(NMetrics::IMetricRegistry& registry, size_t series,
    std::vector<TSample>& samples, std::vector<double>& values) noexcept
{
    auto& instrument = Series[series].Instrument;
    size_t sent = 0; // samples before samples[sent] are recorded
    size_t sentCount = 0; // values of samples[sent] that are recorded
    try {
        if (!instrument) {
            instrument = MakeHistogram(registry, series);
        }
        if (instrument) {
            const auto record = [&](size_t sample, size_t count) {
                instrument->RecordMany(values);
                values.clear();
                sent = sample;
                sentCount = count;
            };
            values.reserve(MaxRecordManyValues);
            for (size_t i = 0; i < samples.size(); ++i) {
                for (size_t taken = 0; taken < samples[i].Count;) {
                    const auto chunk = std::min(samples[i].Count - taken, MaxRecordManyValues - values.size());
                    values.insert(values.end(), chunk, samples[i].Elapsed);
                    taken += chunk;
                    if (values.size() == MaxRecordManyValues) {
                        record(i, taken);
                    }
                }
            }
            if (!values.empty()) {
                record(samples.size(), 0);
            }
            return;
        }
    } catch (...) {
        // The failed chunk and the samples after it stay pending. A registry that partly
        // accepted the chunk sees those values again on retry (at-least-once).
    }
    values.clear();
    samples[sent].Count -= sentCount;
    try {
        std::lock_guard guard(Lock);
        for (size_t i = sent; i < samples.size(); ++i) {
            Append(Series[series], samples[i]);
        }
    } catch (...) {
        // A telemetry allocation failure drops the samples.
    }
}

std::shared_ptr<NMetrics::IHistogram> TReaderDecompressionMetrics::MakeHistogram(
    NMetrics::IMetricRegistry& registry, size_t series) const
{
    constexpr std::array<std::string_view, static_cast<size_t>(ECodecKind::Count)> codecNames = {
        "gzip", "lzop", "zstd", "kafka_batch", "custom", "unknown",
    };
    constexpr std::array<std::string_view, OutcomeCount> errorTypes = {
        "", "codec_lookup_error", "decompression_error",
    };
    const auto outcome = series % OutcomeCount;
    auto labels = TopicLabels;
    labels.emplace(std::string(NObservability::MetricLabel::kCodec), codecNames[series % SeriesPerHistogram / OutcomeCount]);
    labels.emplace(std::string(NObservability::MetricLabel::kOutcome),
        outcome == static_cast<size_t>(EOutcome::Ok) ? "ok" : "error");
    if (outcome != static_cast<size_t>(EOutcome::Ok)) {
        labels.emplace(std::string(NObservability::MetricLabel::kErrorType), errorTypes[outcome]);
    }
    const bool compression = series < SeriesPerHistogram;
    // Use the provider's configured buckets. Registration may happen after
    // the meter provider has been shared with other threads.
    return registry.Histogram(
        std::string(compression ? NObservability::MetricName::kTopicReaderCompressionDuration
                                : NObservability::MetricName::kTopicReaderMessageProcessingDuration),
        {},
        labels,
        std::string(compression ? NObservability::MetricDescription::kTopicReaderCompressionDuration
                                : NObservability::MetricDescription::kTopicReaderMessageProcessingDuration),
        std::string(NObservability::MetricUnit::kSeconds));
}

void TReaderDecompressionMetrics::Release() noexcept {
    for (auto& series : Series) {
        series.Instrument.reset();
    }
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
    , Durations(labels)
    , Labels(std::move(labels))
{
    Enlist();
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

    NMetrics::TLabels labels{
        {std::string(NObs::MetricLabel::kEndpoint), endpoint},
        {std::string(NObs::MetricLabel::kDatabase), database},
        {std::string(NObs::MetricLabel::kReaderName), settings.ReaderName_},
    };
    if (!settings.WithoutConsumer_) {
        labels.emplace(std::string(NObs::MetricLabel::kConsumer), settings.ConsumerName_);
    }
    return Create(connections->GetMetricExporter(), std::move(registry), std::move(labels));
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    NMetrics::TLabels labels)
{
    auto* const state = new TReaderMetrics(std::move(exporter), std::move(registry), std::move(labels));
    if (!state->Attach()) {
        delete state; // the driver is stopping: this reader has no metrics
        return nullptr;
    }
    // If the control block cannot be allocated, shared_ptr calls the deleter, which retires the state.
    return std::shared_ptr<TReaderMetrics>(state, [](TReaderMetrics* self) {
        if (!self->Retire()) {
            delete self; // detached when the driver stopped: plain memory
        }
    });
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : TSource(std::move(exporter))
    , Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) noexcept {
    try {
        std::lock_guard guard(TopicsLock);
        auto& topic = Topics[path];
        if (!topic) {
            auto labels = Labels;
            labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
            topic.reset(new TTopic(*this, std::move(labels)));
        }
        return std::shared_ptr<TTopic>(shared_from_this(), topic.get());
    } catch (...) {
        return nullptr; // out of memory: this partition session is not counted
    }
}

void TReaderMetrics::AddNode(TNode& node) noexcept {
    node.NextNode = Nodes.load();
    while (!Nodes.compare_exchange_weak(node.NextNode, &node)) {
    }
}

void TReaderMetrics::Schedule(TNode& node) noexcept {
    if (!node.Dirty.exchange(true)) {
        PushDirty(node);
        RequestExport();
    }
}

void TReaderMetrics::PushDirty(TNode& node) noexcept {
    node.NextDirty = Dirty.load();
    while (!Dirty.compare_exchange_weak(node.NextDirty, &node)) {
    }
}

TReaderMetrics::EPass TReaderMetrics::Export(size_t budget) {
    const bool final = IsRetired();
    if (!Taken) {
        Taken = Dirty.exchange(nullptr);
    }
    while (Taken && budget) {
        TNode& node = *Taken;
        Taken = node.NextDirty; // before Dirty is cleared: a hook may link the node again at once
        node.Dirty.store(false);
        bool done = false;
        try {
            done = node.Export(budget, final);
        } catch (...) {
            // The node keeps what it has not published.
        }
        if (!done && !node.Dirty.exchange(true)) {
            if (budget) {
                PushDirty(node); // the registry refused: next cycle
            } else {
                node.NextDirty = Taken; // out of budget: next turn of this cycle
                Taken = &node;
            }
        }
    }
    if (Taken) {
        return EPass::More;
    }
    if (Dirty.load()) {
        RequestExport(); // marked since the stack was taken: next cycle
        return EPass::Done;
    }
    return final ? EPass::Finished : EPass::Done;
}

void TReaderMetrics::Detach() noexcept {
    // The last pass. It visits every node, marked or not: no later cycle exists, and a published
    // value of a node that nobody marked still has to come back to zero.
    for (TNode* node = Nodes.load(); node; node = node->NextNode) {
        size_t budget = std::numeric_limits<size_t>::max();
        try {
            node->Export(budget, true);
        } catch (...) {
            // What the node could not publish now is not published.
        }
        node->Release();
    }
    Registry.reset();
}

bool TReaderMetrics::TTopic::Export(size_t& budget, bool final) {
    bool done = true;
    for (const auto& counter : TopicCounters) {
        done = ExportCounter(this->*counter.Counter, Labels, counter.Name, counter.Description,
            NObs::MetricUnit::kMessage, budget, final) && done;
    }
    Durations.Export(*Owner.Registry);
    return done;
}

void TReaderMetrics::TTopic::Release() noexcept {
    for (const auto& counter : TopicCounters) {
        ReleaseCounter(this->*counter.Counter);
    }
    Durations.Release();
}

bool TReaderMetrics::TNode::ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
    std::string_view name, std::string_view description, std::string_view unit, size_t& budget, bool final)
{
    if (!counter.Pending.load()) {
        return true;
    }
    if (!counter.Refused && !counter.Instrument) {
        if (!budget) {
            return false;
        }
        --budget;
        try {
            counter.Instrument = Owner.Registry->Counter(
                std::string(name), labels, std::string(description), std::string(unit));
            counter.Refused = !counter.Instrument; // null: the registry does not provide this counter
        } catch (...) {
            if (final) {
                counter.Pending.store(0); // never published, and no later pass will retry
            }
            return final; // transient: the delta stays pending for the next cycle
        }
    }
    if (counter.Refused) {
        counter.Pending.store(0);
        return true;
    }
    if (!budget) {
        return false;
    }
    --budget;
    const auto delta = counter.Pending.exchange(0);
    try {
        counter.Instrument->Add(delta);
    } catch (...) {
        // The registry may have applied a part of the delta, so it is not sent again.
    }
    return true;
}

void TReaderMetrics::TNode::ReleaseCounter(TCounter& counter) noexcept {
    counter.Instrument.reset();
}

} // namespace NYdb::NTopic
