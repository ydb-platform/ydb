#pragma once

#include "wilson_span.h"

#include <library/cpp/time_provider/monotonic.h>

#include <algorithm>
#include <utility>

namespace NWilson {

    // Separate quotas prevent a burst of regular events from starving terminal
    // events. Producers that already have a wire format can use the quota alone.
    class TEventQuota {
    public:
        bool TryTake(ui32 limit, ui32 reserve, bool terminal) {
            reserve = std::min(limit, reserve);
            auto& count = terminal ? Terminal : Regular;
            if (count >= (terminal ? reserve : limit - reserve)) {
                ++Dropped;
                return false;
            }
            ++count;
            return true;
        }

        ui32 Recorded() const { return Regular + Terminal; }
        ui64 GetDropped() const { return Dropped; }

    private:
        ui32 Regular = 0;
        ui32 Terminal = 0;
        ui64 Dropped = 0;
    };

    // A producer-local budget. It does not establish completeness of a distributed
    // trace: sampling, propagation and other producers have independent coverage.
    // Keep terminal outcome in span attributes even if the terminal reserve fills.
    class TSpanEventBudget {
    public:
        enum class EKind {
            Regular,
            Terminal,
        };

        explicit TSpanEventBudget(ui32 limit = 256, ui32 terminalReserve = 8)
            : Limit(limit)
            , TerminalReserve(std::min(limit, terminalReserve))
        {
        }

        // Build attributes only after sampling, verbosity and budget checks. A
        // builder returns an owning TKeyValueList, never an initializer_list view.
        template <class TBuildAttributes>
        bool Event(TSpan& span, ui8 verbosity, const char* name,
                   TBuildAttributes&& buildAttributes, EKind kind = EKind::Regular) {
            if (!span || span.GetTraceId().GetVerbosity() < verbosity) {
                return false;
            }
            const ui64 sequence = ++Observed;
            if (!Quota.TryTake(Limit, TerminalReserve, kind == EKind::Terminal)) {
                return false;
            }
            auto attributes = std::forward<TBuildAttributes>(buildAttributes)();
            attributes["ydb.event.sequence"] = static_cast<i64>(sequence);
            // Only compare these values within the same producer/process clock
            // domain. They are not remote delivery timestamps.
            attributes["ydb.event.monotonic_us"] = static_cast<i64>(TMonotonic::Now().MicroSeconds());
            span.Event(name, std::move(attributes));
            LastRecordedSequence = sequence;
            return true;
        }

        bool Event(TSpan& span, ui8 verbosity, const char* name, EKind kind = EKind::Regular) {
            return Event(span, verbosity, name, [] { return TKeyValueList{}; }, kind);
        }

        // Call before ending the owning span. Metadata is outside the event budget,
        // so truncation remains visible after both regular and terminal caps fill.
        void Annotate(TSpan& span) const {
            if (span) {
                span.Attribute("ydb.trace.event_budget.limit", static_cast<i64>(Limit));
                span.Attribute("ydb.trace.event_budget.terminal_reserve", static_cast<i64>(TerminalReserve));
                span.Attribute("ydb.trace.events_recorded", static_cast<i64>(Quota.Recorded()));
                span.Attribute("ydb.trace.events_dropped", static_cast<i64>(Quota.GetDropped()));
                span.Attribute("ydb.trace.event_budget.exhausted", Quota.GetDropped() != 0);
                span.Attribute("ydb.trace.last_recorded_sequence", static_cast<i64>(LastRecordedSequence));
            }
        }

    private:
        const ui32 Limit;
        const ui32 TerminalReserve;
        TEventQuota Quota;
        ui64 Observed = 0;
        ui64 LastRecordedSequence = 0;
    };

} // namespace NWilson
