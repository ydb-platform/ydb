#pragma once

#include <library/cpp/monlib/counters/counters.h>
#include <library/cpp/monlib/metrics/histogram_collector.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/cast.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/string/cast.h>
#include <util/system/rwlock.h>

#include <atomic>
#include <functional>

namespace NMonitoring {
    struct TCounterForPtr;
    struct TDynamicCounters;
    struct ICountableConsumer;


    struct TCountableBase: public TAtomicRefCount<TCountableBase> {
        // Private means that the object must not be serialized unless the consumer
        // has explicitly specified this by setting its Visibility to Private.
        //
        // Works only for the methods that accept ICountableConsumer
        enum class EVisibility: ui8 {
            Unspecified,
            Public,
            Private,
        };

        virtual ~TCountableBase() {
        }

        virtual void Accept(
            const TString& labelName, const TString& labelValue,
            ICountableConsumer& consumer) const = 0;

        virtual EVisibility Visibility() const {
            return Visibility_;
        }

        // Written by encoders that support it (JSON, SPACK, protobuf); Prometheus ignores it. Groups ignore it.
        bool IsMemOnly() const {
            return MemOnly_;
        }

    protected:
        class TRateStartTime {
        public:
            bool IsLazy() const noexcept {
                return State_.load(std::memory_order_relaxed) != Inherit;
            }

            bool IsIdle() const noexcept {
                return State_.load(std::memory_order_acquire) == Idle;
            }

            TMaybe<ui32> Get() const noexcept {
                const i64 state = State_.load(std::memory_order_acquire);
                if (state < 0) {
                    return Nothing();
                }
                return static_cast<ui32>(state);
            }

            void Start(TMaybe<ui32> start) {
                if (State_.load(std::memory_order_relaxed) == Idle) {
                    i64 expected = Idle;
                    const ui32 seconds = start ? *start : static_cast<ui32>(TInstant::Now().Seconds());
                    State_.compare_exchange_strong(expected, seconds, std::memory_order_acq_rel, std::memory_order_relaxed);
                }
            }

            void SetIdle() {
                State_.store(Idle, std::memory_order_release);
            }

            void SetUnknown() {
                State_.store(0, std::memory_order_release);
            }

        private:
            static constexpr i64 Inherit = -2; // Eager rates use the stream's start.
            static constexpr i64 Idle = -1;
            // Nonnegative values are per-rate starts in seconds. Zero means unknown.
            std::atomic<i64> State_{Inherit};
        };

        EVisibility Visibility_{EVisibility::Unspecified};
        bool MemOnly_ = false;
    };

    inline bool IsVisible(TCountableBase::EVisibility myLevel, TCountableBase::EVisibility consumerLevel) {
        if (myLevel == TCountableBase::EVisibility::Private
            && consumerLevel != TCountableBase::EVisibility::Private) {

            return false;
        }

        return true;
    }

    struct ICountableConsumer {
        virtual ~ICountableConsumer() {
        }

        virtual void OnCounter(
            const TString& labelName, const TString& labelValue,
            const TCounterForPtr* counter) = 0;

        virtual void OnHistogram(
            const TString& labelName, const TString& labelValue,
            IHistogramSnapshotPtr snapshot, bool derivative) = 0;

        virtual void OnGroupBegin(
            const TString& labelName, const TString& labelValue,
            const TDynamicCounters* group) = 0;

        virtual void OnGroupEnd(
            const TString& labelName, const TString& labelValue,
            const TDynamicCounters* group) = 0;

        virtual TCountableBase::EVisibility Visibility() const {
            return TCountableBase::EVisibility::Unspecified;
        }

        // Forward this call to preserve memOnly for live and replayed histograms.
        virtual void OnHistogramSnapshot(const TString& name, const TString& value,
            IHistogramSnapshotPtr snapshot, bool derivative, bool /* memOnly */) {
            OnHistogram(name, value, std::move(snapshot), derivative);
        }

        // OnHistogramSnapshot retains memOnly. OnHistogram alone receives only the buckets and derivative flag.
        virtual void OnHistogramRate(const TString& name, const TString& value,
            IHistogramSnapshotPtr snapshot, bool memOnly, ui32 /* startTimeSeconds */) {
            OnHistogramSnapshot(name, value, std::move(snapshot), true, memOnly);
        }
    };

#ifdef _MSC_VER
#pragma warning(push)
#pragma warning(disable : 4522) // multiple assignment operators specified
#endif                          // _MSC_VER

    struct TCounterForPtr: public TDeprecatedCounter, public TCountableBase {
        TCounterForPtr(bool derivative = false, EVisibility vis = EVisibility::Public, bool memOnly = false)
            : TDeprecatedCounter(0ULL, derivative)
        {
            Visibility_ = vis;
            MemOnly_ = memOnly;
        }

        struct TLazyRateTag {};
        TCounterForPtr(TLazyRateTag, EVisibility vis, bool memOnly)
            : TCounterForPtr(true, vis, memOnly)
        {
            StartTime_.SetIdle();
        }

        TCounterForPtr(const TCounterForPtr&) = delete;
        TCounterForPtr& operator=(const TCounterForPtr& other) = delete;

        void Accept(
            const TString& labelName, const TString& labelValue,
            ICountableConsumer& consumer) const override {
            if (!IsIdleLazy() && IsVisible(Visibility(), consumer.Visibility())) {
                consumer.OnCounter(labelName, labelValue, this);
            }
        }

        TCountableBase::EVisibility Visibility() const override {
            return Visibility_;
        }

        bool IsLazy() const noexcept { return StartTime_.IsLazy(); }
        bool IsIdleLazy() const noexcept { return StartTime_.IsIdle(); }
        TMaybe<ui32> StartTimeSeconds() const noexcept { return StartTime_.Get(); }

        TValueBase Add(TValueBase delta) { return AddWithStart(delta, Nothing()); }
        TValueBase Add(TValueBase delta, ui32 start) { return AddWithStart(delta, start); }
        TValueBase AddRate(ui64 delta, ui32 start) { return AddWithStart(delta, start); }
        TValueBase Inc() { return Add(1); }
        void operator++() { Inc(); }
        void operator++(int) { Inc(); }
        void operator+=(TValueBase delta) { Add(delta); }

        void Set(TValueBase total) {
            TDeprecatedCounter::Set(total);
            if (IsLazy()) {
                StartTime_.SetUnknown();
            }
        }
        TValueBase operator=(TValueBase total) {
            Set(total);
            return total;
        }
        void Restore(TValueBase total) { Set(total); }

        void Reset() {
            TDeprecatedCounter::Set(0);
            if (IsLazy()) {
                StartTime_.SetIdle();
            }
        }

        using TDeprecatedCounter::operator--;
        using TDeprecatedCounter::operator-=;
        using TDeprecatedCounter::operator=;
        using TDeprecatedCounter::operator!;

    private:
        template <typename T>
        TValueBase AddWithStart(T delta, TMaybe<ui32> start) {
            if (delta > 0) {
                StartTime_.Start(start);
            }
            return TDeprecatedCounter::Add(static_cast<TValueBase>(delta));
        }

        TRateStartTime StartTime_;
    };

    struct TExpiringCounter: public TCounterForPtr {
        explicit TExpiringCounter(bool derivative = false, EVisibility vis = EVisibility::Public, bool memOnly = false)
            : TCounterForPtr{derivative, vis, memOnly}
        {
        }
    };

    struct THistogramCounter: public TCountableBase {
        explicit THistogramCounter(
            IHistogramCollectorPtr collector, bool derivative = true, EVisibility vis = EVisibility::Public,
            bool memOnly = false)
            : Collector_(std::move(collector))
            , Derivative_(derivative)
        {
            Visibility_ = vis;
            MemOnly_ = memOnly;
        }

        struct TLazyRateTag {};
        THistogramCounter(TLazyRateTag, IHistogramCollectorPtr collector, EVisibility vis, bool memOnly)
            : THistogramCounter(std::move(collector), true, vis, memOnly)
        {
            StartTime_.SetIdle();
        }

        bool IsLazy() const noexcept { return StartTime_.IsLazy(); }
        bool IsIdleLazy() const noexcept { return StartTime_.IsIdle(); }
        TMaybe<ui32> StartTimeSeconds() const noexcept { return StartTime_.Get(); }

        void Collect(double value) {
            Collect(value, 1);
        }

        void Collect(i64 value, ui64 count) {
            Collect(static_cast<double>(value), count);
        }

        void Collect(double value, ui64 count) {
            Collect(value, count, Nothing());
        }

        void Collect(double value, ui64 count, TMaybe<ui32> start) {
            Collector_->Collect(value, count);
            if (count) {
                StartTime_.Start(start);
            }
        }

        void Collect(const IHistogramSnapshot& snapshot) {
            for (ui32 i = 0; i < snapshot.Count(); ++i) {
                Collect(snapshot.UpperBound(i), snapshot.Value(i));
            }
        }

        void Accept(
            const TString& labelName, const TString& labelValue,
            ICountableConsumer& consumer) const override
        {
            if (!IsIdleLazy() && IsVisible(Visibility(), consumer.Visibility())) {
                if (const auto start = StartTimeSeconds()) {
                    consumer.OnHistogramRate(labelName, labelValue, Snapshot(), IsMemOnly(), *start);
                } else {
                    consumer.OnHistogramSnapshot(labelName, labelValue, Snapshot(), ForDerivative(), IsMemOnly());
                }
            }
        }

        void Reset() {
            Collector_->Reset();
            if (IsLazy()) {
                StartTime_.SetIdle();
            }
        }

        IHistogramSnapshotPtr Snapshot() const {
            return Collector_->Snapshot();
        }

        bool ForDerivative() const {
            return Derivative_;
        }

    private:
        IHistogramCollectorPtr Collector_;
        TRateStartTime StartTime_;
        bool Derivative_;
    };

    struct TExpiringHistogramCounter: public THistogramCounter {
        using THistogramCounter::THistogramCounter;
    };

    using THistogramPtr = TIntrusivePtr<THistogramCounter>;

#ifdef _MSC_VER
#pragma warning(pop)
#endif

    struct TDynamicCounters;

    typedef TIntrusivePtr<TDynamicCounters> TDynamicCounterPtr;
    struct TDynamicCounters: public TCountableBase {
    public:
        using TCounterPtr = TIntrusivePtr<TCounterForPtr>;
        using TOnLookupPtr = void (*)(const char *methodName, const TString &name, const TString &value);

    private:
        TRWMutex Lock;
        TCounterPtr LookupCounter; // Counts lookups by name
        TOnLookupPtr OnLookup = nullptr; // Called on each lookup if not nullptr, intended for lightweight tracing.

        typedef TIntrusivePtr<TCountableBase> TCountablePtr;

        using TKeyView = std::tuple<TStringBuf, TStringBuf>;

        struct TChildId {
            TString LabelName;
            TString LabelValue;
            TChildId() {
            }
            TChildId(const TString& labelName, const TString& labelValue)
                : LabelName(labelName)
                , LabelValue(labelValue)
            {
            }
            TKeyView AsTuple() const {
                return {LabelName, LabelValue};
            }
            friend bool operator <(const TChildId& x, const TChildId& y) {
                return x.AsTuple() < y.AsTuple();
            }
            friend bool operator <(const TKeyView& key, const TChildId& id) { return key < id.AsTuple(); }
            friend bool operator <(const TChildId& id, const TKeyView& key) { return id.AsTuple() < key; }
            friend bool operator <(const TChildId& id, TStringBuf name) { return id.LabelName < name; }
            friend bool operator <(TStringBuf name, const TChildId& id) { return name < id.LabelName; }
            friend bool operator ==(const TChildId& x, const TChildId& y) {
                return x.AsTuple() == y.AsTuple();
            }
            friend bool operator !=(const TChildId& x, const TChildId& y) {
                return x.AsTuple() != y.AsTuple();
            }
        };

        using TCounters = TMap<TChildId, TCountablePtr, std::less<>>;
        using TLabels = TVector<TChildId>;

        /// XXX: hack for deferred removal of expired counters. Remove once Output* functions are not used for serialization
        mutable TCounters Counters;
        mutable TAtomic ExpiringCount = 0;

    public:
        TDynamicCounters(TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public);

        TDynamicCounters(const TDynamicCounters *origin)
            : LookupCounter(origin->LookupCounter)
            , OnLookup(origin->OnLookup)
        {}

        ~TDynamicCounters() override;

        // This counter allows to track lookups by name within the whole subtree
        void SetLookupCounter(TCounterPtr lookupCounter) {
            TWriteGuard g(Lock);
            LookupCounter = lookupCounter;
        }

        void SetOnLookup(TOnLookupPtr onLookup) {
            TWriteGuard g(Lock);
            OnLookup = onLookup;
        }

        TWriteGuard LockForUpdate(const char *method, const TString& name, const TString& value) {
            auto res = TWriteGuard(Lock);
            if (LookupCounter) {
                ++*LookupCounter;
            }
            if (OnLookup) {
                OnLookup(method, name, value);
            }
            return res;
        }

        TStackVec<TCounters::value_type, 256> ReadSnapshot() const;

        // Snapshot siblings outside the label range, leaving skipped children untouched.
        TStackVec<TCounters::value_type, 256> ReadSnapshotExcept(TStringBuf name) const;

        // Owns up to 64 live entries, strictly after the cursor. Later pages see later changes.
        // A page can visit additional expired entries while filling those 64 slots.
        TStackVec<TCounters::value_type, 64> ReadLabelPage(TStringBuf name, const TString* after) const;

        // Get* reject mixed eager/lazy registration. FindCounter retrieves either kind.
        // Derivative, visibility, memOnly and collector apply only on creation.
        TCounterPtr GetCounter(
            const TString& value,
            bool derivative = false,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        TCounterPtr GetNamedCounter(
            const TString& name,
            const TString& value,
            bool derivative = false,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        // Lookup returns the registered handle even while scrapes omit it. Use positive increments for events
        // or AddRate for unsigned deltas, and Set/Restore for absolute totals. Raw/base writes bypass
        // start tracking. Serialize Reset or Restore with writers when a lifetime boundary matters.
        // A scrape reads start and total separately.
        TCounterPtr GetLazyRate(const TString& sensor, EVisibility visibility = EVisibility::Public, bool memOnly = false);
        TCounterPtr GetNamedLazyRate(const TString& name, const TString& value, EVisibility visibility = EVisibility::Public, bool memOnly = false);

        // Supply an empty collector. A lazy rate stays registered but hidden until the first
        // positive bucket count collected through the handle.
        // Collect(value, count, start) supplies the start in seconds (0 for unknown). Reset hides it again.
        // Serialize Reset and group ResetCounters with Collect when the lifetime boundary matters.
        // An overlapping reset can hide a collected count until the next positive write.
        THistogramPtr GetLazyHistogramRate(const TString& sensor, IHistogramCollectorPtr collector,
            EVisibility visibility = EVisibility::Public, bool memOnly = false);
        THistogramPtr GetNamedLazyHistogramRate(const TString& name, const TString& value, IHistogramCollectorPtr collector,
            EVisibility visibility = EVisibility::Public, bool memOnly = false);

        THistogramPtr GetHistogram(
            const TString& value,
            IHistogramCollectorPtr collector,
            bool derivative = true,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        THistogramPtr GetNamedHistogram(
            const TString& name,
            const TString& value,
            IHistogramCollectorPtr collector,
            bool derivative = true,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        // These counters will be automatically removed from the registry
        // when last reference to the counter expires.
        TCounterPtr GetExpiringCounter(
            const TString& value,
            bool derivative = false,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        TCounterPtr GetExpiringNamedCounter(
            const TString& name,
            const TString& value,
            bool derivative = false,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        THistogramPtr GetExpiringHistogram(
            const TString& value,
            IHistogramCollectorPtr collector,
            bool derivative = true,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        THistogramPtr GetExpiringNamedHistogram(
            const TString& name,
            const TString& value,
            IHistogramCollectorPtr collector,
            bool derivative = true,
            TCountableBase::EVisibility visibility = TCountableBase::EVisibility::Public,
            bool memOnly = false);

        TCounterPtr FindCounter(const TString& value) const;
        TCounterPtr FindNamedCounter(const TString& name, const TString& value) const;

        THistogramPtr FindHistogram(const TString& value) const;
        THistogramPtr FindNamedHistogram(const TString& name,const TString& value) const;

        void RemoveCounter(const TString &value);
        bool RemoveNamedCounter(const TString& name, const TString &value);
        void RemoveHistogram(const TString &value);
        bool RemoveNamedHistogram(const TString& name, const TString &value);
        void RemoveSubgroupChain(const std::vector<std::pair<TString, TString>>& chain);

        TIntrusivePtr<TDynamicCounters> GetSubgroup(const TString& name, const TString& value);
        TIntrusivePtr<TDynamicCounters> FindSubgroup(const TString& name) const;
        TIntrusivePtr<TDynamicCounters> FindSubgroup(const TString& name, const TString& value) const;
        bool RemoveSubgroup(const TString& name, const TString& value);
        void ReplaceSubgroup(const TString& name, const TString& value, TIntrusivePtr<TDynamicCounters> subgroup);

        // Move all counters from specified subgroup and remove the subgroup.
        void MergeWithSubgroup(const TString& name, const TString& value);
        // Recursively reset all/deriv counters to 0.
        void ResetCounters(bool derivOnly = false);

        void RegisterSubgroup(const TString& name,
            const TString& value,
            TIntrusivePtr<TDynamicCounters> subgroup);

        void OutputHtml(IOutputStream& os) const;
        void EnumerateSubgroups(const std::function<void(const TString& name, const TString& value)>& output) const;

        // mostly for debugging purposes -- use accept with encoder instead
        void OutputPlainText(IOutputStream& os, const TString& indent = "") const;

        void Accept(
            const TString& labelName, const TString& labelValue,
            ICountableConsumer& consumer) const override;

    private:
        TCounters Resign() {
            TCounters counters;
            TWriteGuard g(Lock);
            Counters.swap(counters);
            return counters;
        }

        void RegisterCountable(const TString& name, const TString& value, TCountablePtr countable);
        template <class TResult, class TSelect>
        void ReadSelected(TResult& result, size_t limit, TSelect select) const;

        template <bool expiring, class TCounterType, class... TArgs>
        TCountablePtr GetNamedCounterImpl(const TString& name, const TString& value, TArgs&&... args);

        template <class TCounterType>
        TCountablePtr FindNamedCounterImpl(const TString& name, const TString& value) const;
    };

}
