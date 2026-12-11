#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>

#include <util/generic/serialized_enum.h>

#include <algorithm>
#include <cstddef>
#include <limits>
#include <string>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TTopicMetricsSource::TTopicMetricsSource(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
    std::string_view errorName, std::string_view errorDescription)
    : TSource(std::move(exporter))
    , Labels(std::move(labels))
    , Registry(std::move(registry))
    , GaugeRegistry(dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry.get()))
    , ErrorName(errorName)
    , ErrorDescription(errorDescription)
{
}

void TTopicMetricsSource::MarkSessionErrorsTerminal() noexcept {
    SessionErrorsTerminal.store(true);
}

void TTopicMetricsSource::RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept {
    if (status == EStatus::SUCCESS || SessionErrorsTerminal.load()) {
        return;
    }
    try {
        const auto& names = GetEnumNames<EStatus>();
        if (names.find(status) == names.end()) {
            status = EStatus::STATUS_UNDEFINED;
        }
        TSessionError* error = nullptr;
        {
            std::lock_guard guard(SessionErrorsLock);
            if (decision == ESessionErrorRetryDecision::Stop
                    ? SessionErrorsTerminal.exchange(true) : SessionErrorsTerminal.load()) {
                return;
            }
            auto& slot = SessionErrors[{decision, status}];
            if (!slot) {
                slot.reset(new TSessionError(*this, decision, status));
            }
            error = slot.get();
        }
        error->Errors.Add(1); // after the lock: marking may take the exporter mutex
    } catch (...) {
        return; // out of memory: this error is not counted; the stream's recovery decision is unchanged
    }
}

void TTopicMetricsSource::AddNode(TNode& node) noexcept {
    node.NextNode = Nodes.load();
    while (!Nodes.compare_exchange_weak(node.NextNode, &node)) {
    }
}

void TTopicMetricsSource::Schedule(TNode& node) noexcept {
    if (!node.Dirty.exchange(true)) {
        PushDirty(node);
        RequestExport();
    }
}

void TTopicMetricsSource::PushDirty(TNode& node) noexcept {
    node.NextDirty = Dirty.load();
    while (!Dirty.compare_exchange_weak(node.NextDirty, &node)) {
    }
}

TTopicMetricsSource::EPass TTopicMetricsSource::Export(size_t budget) {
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
            node.MarkDirty(); // it keeps what it has not published; a failure goes to the next cycle, like a refusal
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

void TTopicMetricsSource::Detach() noexcept {
    // The last pass. It visits every node, marked or not: no later cycle exists, and a published
    // value of a node that nobody marked still has to come back to zero.
    for (TNode* node = Nodes.load(); node; node = node->NextNode) {
        size_t budget = std::numeric_limits<size_t>::max();
        try {
            node->Export(budget, true);
        } catch (...) {
            node->Release(); // what the node could not publish now is not published
            continue;
        }
        node->Release();
    }
    Registry.reset();
}

bool TTopicMetricsSource::TSessionError::Export(size_t& budget, bool final) {
    if (Labels.empty()) {
        Labels = Owner.SessionErrorLabels(Decision, Status);
    }
    return ExportCounter(Errors, Labels, Owner.ErrorName, Owner.ErrorDescription, NObs::MetricUnit::kError, budget, final);
}

void TTopicMetricsSource::TSessionError::Release() noexcept {
    ReleaseCounter(Errors);
}

NMetrics::TLabels TTopicMetricsSource::SessionErrorLabels(ESessionErrorRetryDecision decision, EStatus status) const {
    auto labels = Labels;
    labels.emplace(std::string(NObs::MetricLabel::kRetryDecision),
        decision == ESessionErrorRetryDecision::Retry ? "retry" : "stop");
    labels.emplace(std::string(NObs::MetricLabel::kStatusCode),
        status == EStatus::STATUS_UNDEFINED ? "unknown" : std::string(GetEnumNames<EStatus>().at(status)));
    labels.emplace(std::string(NObs::SpanAttr::kErrorType), NObs::CategorizeErrorType(status));
    return labels;
}

bool TTopicMetricsSource::TNode::ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
    std::string_view name, std::string_view description, std::string_view unit, size_t& budget, bool final,
    bool deltaOnly)
{
    const auto pending = counter.Pending.load();
    if (!pending) {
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
            counter.Delta = dynamic_cast<NMetrics::IDeltaCounter*>(counter.Instrument.get()) != nullptr;
            if (deltaOnly && !counter.Delta) {
                counter.Instrument.reset(); // its Add() may be one Inc() per unit
            }
            counter.Refused = !counter.Instrument; // null: the registry does not provide this counter
        } catch (...) {
            if (final) {
                counter.Pending.store(0); // never published, and no later pass will retry
            } else {
                MarkDirty(); // transient: the delta stays pending; the node is visited next cycle
            }
            return final;
        }
    }
    if (counter.Refused) {
        counter.Pending.store(0);
        return true;
    }
    if (!budget) {
        return false;
    }
    // An IDeltaCounter takes the whole delta for one unit. Any other counter takes one unit per item, because
    // ICounter's default Add() may call Inc() for each; the rest waits for the next turn.
    const auto delta = counter.Delta ? pending : std::min<std::uint64_t>(pending, budget);
    counter.Pending.fetch_sub(delta); // hooks only add, so Pending still holds at least `pending`
    budget -= counter.Delta ? 1u : delta;
    try {
        counter.Instrument->Add(delta);
    } catch (...) {
        return delta == pending; // the registry may have applied a part of the delta, so it is not sent again
    }
    return delta == pending;
}

void TTopicMetricsSource::TNode::ReleaseCounter(TCounter& counter) noexcept {
    counter.Instrument.reset();
}

void TTopicMetricsSource::TDurationHistogram::Record(double seconds) noexcept {
    {
        std::lock_guard guard(Lock);
        if (Pending.size() == MaxPendingSamples) {
            return; // the export thread lags behind: the sample is dropped
        }
        Pending.push_back(seconds);
    }
    MarkDirty(); // after the lock: marking may take the exporter mutex
}

void TTopicMetricsSource::TDurationHistogram::Record(const std::vector<double>& seconds) noexcept {
    {
        std::lock_guard guard(Lock);
        const auto count = std::min(seconds.size(), MaxPendingSamples - Pending.size());
        Pending.insert(Pending.end(), seconds.begin(), seconds.begin() + static_cast<std::ptrdiff_t>(count));
    }
    MarkDirty(); // after the lock: marking may take the exporter mutex
}

bool TTopicMetricsSource::TDurationHistogram::Export(size_t& budget, bool final) {
    if (Batch.empty()) {
        std::lock_guard guard(Lock);
        Batch.swap(Pending);
    } else if (final) {
        // The last pass also takes what was recorded while this batch waited for a retry.
        std::lock_guard guard(Lock);
        Batch.insert(Batch.end(), Pending.begin(), Pending.end());
        Pending.clear();
    }
    if (Batch.empty()) {
        return true;
    }
    if (!Refused && !Instrument) {
        if (!budget) {
            return false;
        }
        --budget;
        try {
            // The bucket boundaries of ydb.client.operation.duration.
            Instrument = Owner.Registry->Histogram(std::string(Name), {0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10},
                Labels, std::string(Description), std::string(NObs::MetricUnit::kSeconds));
            Refused = !Instrument; // null: the registry does not provide this histogram
        } catch (...) {
            if (!final) {
                MarkDirty(); // transient: the batch waits for the next cycle
                return false;
            }
            Refused = true; // no later pass retries: the batch is dropped
        }
    }
    if (!Refused && !budget) {
        return false;
    }
    // One unit per value, because IHistogram's default RecordMany() calls Record() for each. The values leave
    // the batch before the call: a registry that throws may have recorded a part of them, so they are never
    // offered again. The pass catches the throw.
    auto values = std::exchange(Batch, {});
    if (!Refused) {
        if (values.size() > budget) {
            Batch.assign(values.begin() + static_cast<std::ptrdiff_t>(budget), values.end());
            values.resize(budget);
        }
        budget -= values.size();
        Instrument->RecordMany(values);
        if (!Batch.empty()) {
            return false; // out of budget: the rest goes in the next turn of this cycle
        }
    }
    std::lock_guard guard(Lock);
    return Pending.empty(); // samples recorded while an earlier batch waited need another visit
}

void TTopicMetricsSource::TDurationHistogram::Release() noexcept {
    Instrument.reset();
}

} // namespace NYdb::NTopic
