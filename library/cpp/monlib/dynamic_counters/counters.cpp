#include "counters.h"

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/cast.h>

using namespace NMonitoring;

namespace {
    TDynamicCounters* AsDynamicCounters(const TIntrusivePtr<TCountableBase>& ptr) {
        return dynamic_cast<TDynamicCounters*>(ptr.Get());
    }

    TCounterForPtr* AsCounter(const TIntrusivePtr<TCountableBase>& ptr) {
        return dynamic_cast<TCounterForPtr*>(ptr.Get());
    }

    TExpiringCounter* AsExpiringCounter(const TIntrusivePtr<TCountableBase>& ptr) {
        return dynamic_cast<TExpiringCounter*>(ptr.Get());
    }

    TExpiringHistogramCounter* AsExpiringHistogramCounter(const TIntrusivePtr<TCountableBase>& ptr) {
        return dynamic_cast<TExpiringHistogramCounter*>(ptr.Get());
    }

    THistogramCounter* AsHistogram(const TIntrusivePtr<TCountableBase>& ptr) {
        return dynamic_cast<THistogramCounter*>(ptr.Get());
    }

    TIntrusivePtr<TCounterForPtr> AsCounterRef(const TIntrusivePtr<TCountableBase>& ptr) {
        return VerifyDynamicCast<TCounterForPtr*>(ptr.Get());
    }

    TIntrusivePtr<TCounterForPtr> AsRegisteredCounter(const TIntrusivePtr<TCountableBase>& ptr, const TString& label, bool lazy = false) {
        auto counter = AsCounterRef(ptr);
        Y_ENSURE(counter->IsLazy() == lazy, "label '" << label << "' has incompatible lazy rate registration");
        return counter;
    }

    TIntrusivePtr<TDynamicCounters> AsGroupRef(const TIntrusivePtr<TCountableBase>& ptr) {
        return VerifyDynamicCast<TDynamicCounters*>(ptr.Get());
    }

    THistogramPtr AsHistogramRef(const TIntrusivePtr<TCountableBase>& ptr) {
        return VerifyDynamicCast<THistogramCounter*>(ptr.Get());
    }

    THistogramPtr AsRegisteredHistogram(const TIntrusivePtr<TCountableBase>& ptr, const TString& label, bool lazy = false) {
        auto histogram = AsHistogramRef(ptr);
        Y_ENSURE(histogram->IsLazy() == lazy, "label '" << label << "' has incompatible lazy histogram rate registration");
        return histogram;
    }

    bool IsExpiringCounter(const TIntrusivePtr<TCountableBase>& ptr) {
        return AsExpiringCounter(ptr) != nullptr || AsExpiringHistogramCounter(ptr) != nullptr;
    }

    bool IsExpired(const TIntrusivePtr<TCountableBase>& child) {
        return child->RefCount() == 1 && IsExpiringCounter(child);
    }
}

static constexpr TStringBuf INDENT = "    ";

TDynamicCounters::TDynamicCounters(EVisibility vis)
{
    Visibility_ = vis;
}

TDynamicCounters::~TDynamicCounters() {
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetExpiringCounter(const TString& value, bool derivative, EVisibility vis, bool memOnly) {
    return GetExpiringNamedCounter("sensor", value, derivative, vis, memOnly);
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetExpiringNamedCounter(const TString& name, const TString& value, bool derivative, EVisibility vis, bool memOnly) {
    return AsRegisteredCounter(GetNamedCounterImpl<true, TExpiringCounter>(name, value, derivative, vis, memOnly), value);
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetCounter(const TString& value, bool derivative, EVisibility vis, bool memOnly) {
    return GetNamedCounter("sensor", value, derivative, vis, memOnly);
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetNamedCounter(const TString& name, const TString& value, bool derivative, EVisibility vis, bool memOnly) {
    return AsRegisteredCounter(GetNamedCounterImpl<false, TCounterForPtr>(name, value, derivative, vis, memOnly), value);
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetLazyRate(const TString& sensor, EVisibility vis, bool memOnly) {
    return GetNamedLazyRate("sensor", sensor, vis, memOnly);
}

TDynamicCounters::TCounterPtr TDynamicCounters::GetNamedLazyRate(const TString& name, const TString& value, EVisibility vis, bool memOnly) {
    return AsRegisteredCounter(GetNamedCounterImpl<false, TCounterForPtr>(name, value, TCounterForPtr::TLazyRateTag{}, vis, memOnly), value, true);
}

THistogramPtr TDynamicCounters::GetLazyHistogramRate(const TString& sensor, IHistogramCollectorPtr collector, EVisibility vis, bool memOnly) {
    return GetNamedLazyHistogramRate("sensor", sensor, std::move(collector), vis, memOnly);
}

THistogramPtr TDynamicCounters::GetNamedLazyHistogramRate(const TString& name, const TString& value, IHistogramCollectorPtr collector, EVisibility vis, bool memOnly) {
    return AsRegisteredHistogram(GetNamedCounterImpl<false, THistogramCounter>(
        name, value, THistogramCounter::TLazyRateTag{}, std::move(collector), vis, memOnly), value, true);
}

THistogramPtr TDynamicCounters::GetHistogram(const TString& value, IHistogramCollectorPtr collector, bool derivative, EVisibility vis, bool memOnly) {
    return GetNamedHistogram("sensor", value, std::move(collector), derivative, vis, memOnly);
}

THistogramPtr TDynamicCounters::GetNamedHistogram(const TString& name, const TString& value, IHistogramCollectorPtr collector, bool derivative, EVisibility vis, bool memOnly) {
    return AsRegisteredHistogram(GetNamedCounterImpl<false, THistogramCounter>(name, value, std::move(collector), derivative, vis, memOnly), value);
}

THistogramPtr TDynamicCounters::GetExpiringHistogram(const TString& value, IHistogramCollectorPtr collector, bool derivative, EVisibility vis, bool memOnly) {
    return GetExpiringNamedHistogram("sensor", value, std::move(collector), derivative, vis, memOnly);
}

THistogramPtr TDynamicCounters::GetExpiringNamedHistogram(const TString& name, const TString& value, IHistogramCollectorPtr collector, bool derivative, EVisibility vis, bool memOnly) {
    return AsRegisteredHistogram(GetNamedCounterImpl<true, TExpiringHistogramCounter>(name, value, std::move(collector), derivative, vis, memOnly), value);
}

TDynamicCounters::TCounterPtr TDynamicCounters::FindCounter(const TString& value) const {
    return FindNamedCounter("sensor", value);
}

TDynamicCounters::TCounterPtr TDynamicCounters::FindNamedCounter(const TString& name, const TString& value) const {
    return AsCounterRef(FindNamedCounterImpl<TCounterForPtr>(name, value));
}

THistogramPtr TDynamicCounters::FindHistogram(const TString& value) const {
    return FindNamedHistogram("sensor", value);
}

THistogramPtr TDynamicCounters::FindNamedHistogram(const TString& name,const TString& value) const {
    return AsHistogramRef(FindNamedCounterImpl<THistogramCounter>(name, value));
}

void TDynamicCounters::RemoveCounter(const TString &value) {
    RemoveNamedCounter("sensor", value);
}

bool TDynamicCounters::RemoveNamedCounter(const TString& name, const TString &value) {
    auto g = LockForUpdate("RemoveNamedCounter", name, value);
    if (const auto it = Counters.find(TKeyView{name, value}); it != Counters.end() && AsCounter(it->second)) {
        if (AsExpiringCounter(it->second)) {
            AtomicDecrement(ExpiringCount);
        }
        Counters.erase(it);
    }
    return Counters.empty();
}

void TDynamicCounters::RemoveHistogram(const TString &value) {
    RemoveNamedHistogram("sensor", value);
}

bool TDynamicCounters::RemoveNamedHistogram(const TString& name, const TString &value) {
    auto g = LockForUpdate("RemoveNamedHistogram", name, value);
    if (const auto it = Counters.find(TKeyView{name, value}); it != Counters.end() && AsHistogram(it->second)) {
        if (AsExpiringHistogramCounter(it->second)) {
            AtomicDecrement(ExpiringCount);
        }
        Counters.erase(it);
    }
    return Counters.empty();
}

void TDynamicCounters::RemoveSubgroupChain(const std::vector<std::pair<TString, TString>>& chain) {
    std::vector<TIntrusivePtr<TDynamicCounters>> basePointers;
    basePointers.push_back(this);
    for (size_t i = 0; i < chain.size() - 1; ++i) {
        const auto& [name, value] = chain[i];
        auto& base = basePointers.back();
        basePointers.push_back(base->GetSubgroup(name, value));
        Y_ABORT_UNLESS(basePointers.back());
    }
    for (size_t i = chain.size(); i-- && basePointers[i]->RemoveSubgroup(chain[i].first, chain[i].second); ) {}
}

TIntrusivePtr<TDynamicCounters> TDynamicCounters::GetSubgroup(const TString& name, const TString& value) {
    auto res = FindSubgroup(name, value);
    if (!res) {
        auto g = LockForUpdate("GetSubgroup", name, value);
        const TChildId key(name, value);
        if (const auto it = Counters.lower_bound(key); it != Counters.end() && it->first == key) {
            res = AsGroupRef(it->second);
        } else {
            res = MakeIntrusive<TDynamicCounters>(this);
            Counters.emplace_hint(it, key, res);
        }
    }
    return res;
}

TIntrusivePtr<TDynamicCounters> TDynamicCounters::FindSubgroup(const TString& name) const {
    TReadGuard g(Lock);
    const auto it = Counters.lower_bound(TStringBuf(name));
    if (it != Counters.end() && it->first.LabelName == name) {
        const auto it2 = std::next(it);
        if (it2 == Counters.end() || it2->first.LabelName != name) {
            return AsDynamicCounters(it->second);
        }
    }
    return nullptr;
}

TIntrusivePtr<TDynamicCounters> TDynamicCounters::FindSubgroup(const TString& name, const TString& value) const {
    TReadGuard g(Lock);
    const auto it = Counters.find(TKeyView{name, value});
    return it != Counters.end() ? AsDynamicCounters(it->second) : nullptr;
}

bool TDynamicCounters::RemoveSubgroup(const TString& name, const TString& value) {
    auto g = LockForUpdate("RemoveSubgroup", name, value);
    if (const auto it = Counters.find(TKeyView{name, value}); it != Counters.end() && AsDynamicCounters(it->second)) {
        Counters.erase(it);
    }
    return Counters.empty();
}

void TDynamicCounters::ReplaceSubgroup(const TString& name, const TString& value, TIntrusivePtr<TDynamicCounters> subgroup) {
    auto g = LockForUpdate("ReplaceSubgroup", name, value);
    const auto it = Counters.find(TKeyView{name, value});
    Y_ABORT_UNLESS(it != Counters.end() && AsDynamicCounters(it->second));
    it->second = std::move(subgroup);
}

void TDynamicCounters::MergeWithSubgroup(const TString& name, const TString& value) {
    auto g = LockForUpdate("MergeWithSubgroup", name, value);
    auto it = Counters.find(TKeyView{name, value});
    Y_ABORT_UNLESS(it != Counters.end());
    TIntrusivePtr<TDynamicCounters> subgroup = AsDynamicCounters(it->second);
    Y_ABORT_UNLESS(subgroup);
    Counters.erase(it);
    Counters.merge(subgroup->Resign());
    AtomicAdd(ExpiringCount, AtomicSwap(&subgroup->ExpiringCount, 0));
}

void TDynamicCounters::ResetCounters(bool derivOnly) {
    TReadGuard g(Lock);
    for (auto& [key, value] : Counters) {
        if (auto counter = AsCounter(value)) {
            if (!derivOnly || counter->ForDerivative()) {
                counter->Reset();
            }
        } else if (auto histogram = AsHistogram(value); histogram && histogram->IsLazy()) {
            // Group resets historically leave eager histograms untouched.
            histogram->Reset();
        } else if (auto subgroup = AsDynamicCounters(value)) {
            subgroup->ResetCounters(derivOnly);
        }
    }
}

void TDynamicCounters::RegisterCountable(const TString& name, const TString& value, TCountablePtr countable) {
    Y_ABORT_UNLESS(countable);
    auto g = LockForUpdate("RegisterCountable", name, value);
    const bool inserted = Counters.emplace(TChildId(name, value), std::move(countable)).second;
    Y_ABORT_UNLESS(inserted);
}

void TDynamicCounters::RegisterSubgroup(const TString& name, const TString& value, TIntrusivePtr<TDynamicCounters> subgroup) {
    RegisterCountable(name, value, subgroup);
}

void TDynamicCounters::OutputHtml(IOutputStream& os) const {
    HTML(os) {
        PRE() {
            OutputPlainText(os);
        }
    }
}

void TDynamicCounters::EnumerateSubgroups(const std::function<void(const TString& name, const TString& value)>& output) const {
    TReadGuard g(Lock);
    for (const auto& [key, value] : Counters) {
        if (AsDynamicCounters(value)) {
            output(key.LabelName, key.LabelValue);
        }
    }
}

void TDynamicCounters::OutputPlainText(IOutputStream& os, const TString& indent) const {
    auto snap = ReadSnapshot();
    // mark private records in plain text output
    auto outputVisibilityMarker = [] (EVisibility vis) {
        return vis == EVisibility::Private ? "\t[PRIVATE]" : "";
    };

    for (const auto& [key, value] : snap) {
        if (const auto counter = AsCounter(value)) {
            if (counter->IsIdleLazy()) {
                continue;
            }
            os << indent
               << key.LabelName << '=' << key.LabelValue
               << ": " << counter->Val()
               << outputVisibilityMarker(counter->Visibility())
               << '\n';
        } else if (const auto histogram = AsHistogram(value)) {
            if (histogram->IsIdleLazy()) {
                continue;
            }
            os << indent
               << key.LabelName << '=' << key.LabelValue
               << ":"
               << outputVisibilityMarker(histogram->Visibility())
               << "\n";

            auto snapshot = histogram->Snapshot();
            for (ui32 i = 0, count = snapshot->Count(); i < count; i++) {
                os << indent << INDENT << TStringBuf("bin=");
                TBucketBound bound = snapshot->UpperBound(i);
                if (bound == Max<TBucketBound>()) {
                    os << TStringBuf("inf");
                } else {
                   os << bound;
                }
                os << ": " << snapshot->Value(i) << '\n';
            }
        }
    }

    for (const auto& [key, value] : snap) {
        if (const auto subgroup = AsDynamicCounters(value)) {
            os << "\n";
            os << indent << key.LabelName << "=" << key.LabelValue << ":\n";
            subgroup->OutputPlainText(os, indent + INDENT);
        }
    }
}

void TDynamicCounters::Accept(const TString& labelName, const TString& labelValue, ICountableConsumer& consumer) const {
    if (!IsVisible(Visibility(), consumer.Visibility())) {
        return;
    }

    consumer.OnGroupBegin(labelName, labelValue, this);
    for (auto& [key, value] : ReadSnapshot()) {
        value->Accept(key.LabelName, key.LabelValue, consumer);
    }
    consumer.OnGroupEnd(labelName, labelValue, this);
}

template <class TResult, class TSelect>
void TDynamicCounters::ReadSelected(TResult& result, size_t limit, TSelect select) const {
    auto read = [&](bool cleanExpired) {
        const bool hasExpiring = AtomicGet(ExpiringCount) != 0;
        return select([&](auto it, auto end) {
            while (it != end && result.size() < limit) {
                auto current = it++;
                if (hasExpiring && IsExpired(current->second)) {
                    if (!cleanExpired) {
                        return false;
                    }
                    Counters.erase(current);
                    AtomicDecrement(ExpiringCount);
                } else {
                    result.push_back(*current);
                }
            }
            return true;
        });
    };
    {
        TReadGuard guard(Lock);
        if (read(false)) {
            return;
        }
    }
    // Release partial snapshot references before checking expiration again.
    result.clear();
    TWriteGuard guard(Lock);
    read(true);
}

auto TDynamicCounters::ReadSnapshot() const -> TStackVec<TCounters::value_type, 256> {
    TStackVec<TCounters::value_type, 256> result;
    ReadSelected(result, Max<size_t>(), [&](auto copy) {
        return copy(Counters.begin(), Counters.end());
    });
    return result;
}

auto TDynamicCounters::ReadSnapshotExcept(TStringBuf name) const -> TStackVec<TCounters::value_type, 256> {
    TStackVec<TCounters::value_type, 256> result;
    ReadSelected(result, Max<size_t>(), [&](auto copy) {
        return copy(Counters.begin(), Counters.lower_bound(name))
            && copy(Counters.upper_bound(name), Counters.end());
    });
    return result;
}

auto TDynamicCounters::ReadLabelPage(TStringBuf name, const TString* after) const -> TStackVec<TCounters::value_type, 64> {
    constexpr size_t PageSize = 64;
    TStackVec<TCounters::value_type, PageSize> page;
    ReadSelected(page, PageSize, [&](auto copy) {
        const auto first = after ? Counters.upper_bound(TKeyView{name, *after}) : Counters.lower_bound(name);
        return copy(first, Counters.upper_bound(name));
    });
    return page;
}

template <bool expiring, class TCounterType, class... TArgs>
TDynamicCounters::TCountablePtr TDynamicCounters::GetNamedCounterImpl(const TString& name, const TString& value, TArgs&&... args) {
    {
        TReadGuard g(Lock);
        auto it = Counters.find(TKeyView{name, value});
        if (it != Counters.end()) {
            return it->second;
        }
    }

    auto g = LockForUpdate("GetNamedCounterImpl", name, value);
    const TChildId key(name, value);
    auto it = Counters.lower_bound(key);
    if (it == Counters.end() || it->first != key) {
        auto value = MakeIntrusive<TCounterType>(std::forward<TArgs>(args)...);
        it = Counters.emplace_hint(it, key, value);
        if constexpr (expiring) {
            AtomicIncrement(ExpiringCount);
        }
    }
    return it->second;
}

template <class TCounterType>
TDynamicCounters::TCountablePtr TDynamicCounters::FindNamedCounterImpl(const TString& name, const TString& value) const {
    TReadGuard g(Lock);
    auto it = Counters.find(TKeyView{name, value});
    return it != Counters.end() ? it->second : nullptr;
}

