#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/shared_observable_gauge_registry.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace NYdb::inline Dev::NTopic {

TLocalBufferLease::TLocalBufferLease(
    std::shared_ptr<TLocalBufferLedger> ledger, std::uint64_t id, std::uint64_t count) noexcept
    : Ledger_(std::move(ledger))
    , Id_(id)
    , Count_(count)
{
}

TLocalBufferLease::TLocalBufferLease(TLocalBufferLease&& other) noexcept
    : Ledger_(std::move(other.Ledger_))
    , Id_(std::exchange(other.Id_, 0))
    , Count_(std::exchange(other.Count_, 0))
{
}

TLocalBufferLease& TLocalBufferLease::operator=(TLocalBufferLease&& other) noexcept {
    if (this != &other) {
        Discard();
        Ledger_ = std::move(other.Ledger_);
        Id_ = std::exchange(other.Id_, 0);
        Count_ = std::exchange(other.Count_, 0);
    }
    return *this;
}

TLocalBufferLease::~TLocalBufferLease() {
    Discard();
}

void TLocalBufferLease::Deliver() noexcept {
    if (Ledger_ && Count_) {
        Ledger_->Release(Id_, Count_);
        Count_ = 0;
    }
}

void TLocalBufferLease::Discard() noexcept {
    Deliver();
}

void TLocalBufferLease::Reconcile(std::uint64_t logicalMessageCount) noexcept {
    if (Ledger_) {
        Ledger_->Reconcile(Id_, logicalMessageCount);
        Count_ = logicalMessageCount;
    }
}

void TLocalBufferLease::MarkUnavailable() noexcept {
    if (Ledger_) {
        Ledger_->MarkUnavailable(Id_);
    }
}

void TLocalBufferDelivery::Add(TLocalBufferLease&& lease) noexcept {
    if (!lease) {
        return;
    }
    try {
        Leases_.push_back(std::move(lease));
    } catch (...) {
        // If this sidecar cannot grow, the temporary lease destroys itself and
        // discards only this source. Do not expose a numeric undercount for a
        // reader whose source ownership can no longer be tracked completely.
        lease.MarkUnavailable();
        return;
    }
}

void TLocalBufferDelivery::Add(std::vector<TLocalBufferLease>&& leases) noexcept {
    for (auto& lease : leases) {
        Add(std::move(lease));
    }
}

void TLocalBufferDelivery::Deliver() noexcept {
    for (auto& lease : Leases_) {
        lease.Deliver();
    }
    Leases_.clear();
}

std::chrono::steady_clock::time_point TLocalBufferLedger::Now() noexcept {
    return std::chrono::steady_clock::now();
}

TLocalBufferLease TLocalBufferLedger::Acquire(
    std::uint64_t count, std::chrono::steady_clock::time_point receivedAt) noexcept
{
    if (!count) {
        return {};
    }
    try {
        auto self = shared_from_this();
        std::lock_guard guard(Lock_);
        if (Terminal_) {
            return {};
        }
        if (NextId_ == std::numeric_limits<std::uint64_t>::max()) {
            Available_ = false;
            return {};
        }
        const std::uint64_t id = NextId_++;
        const auto [entry, inserted] = Entries_.emplace(std::make_pair(receivedAt, id), count);
        if (!inserted) {
            Available_ = false;
            return {};
        }
        try {
            ById_.emplace(id, entry);
        } catch (...) {
            Entries_.erase(entry);
            Available_ = false;
            return {};
        }
        Count_ += count;
        return TLocalBufferLease(std::move(self), id, count);
    } catch (...) {
        // The ledger is metrics-only. A failed allocation means this source is
        // unobserved, never a phantom entry or a failed read. Report the
        // series as unavailable rather than a false numeric undercount.
        MarkUnavailable();
        return {};
    }
}

void TLocalBufferLedger::Release(std::uint64_t id, std::uint64_t count) noexcept {
    std::lock_guard guard(Lock_);
    const auto byId = ById_.find(id);
    if (byId == ById_.end()) {
        return;
    }
    const auto entry = byId->second;
    const std::uint64_t taken = std::min(count, entry->second);
    entry->second -= taken;
    Count_ -= taken;
    if (!entry->second) {
        Entries_.erase(entry);
        ById_.erase(byId);
    }
}

void TLocalBufferLedger::Reconcile(std::uint64_t id, std::uint64_t count) noexcept {
    std::lock_guard guard(Lock_);
    const auto byId = ById_.find(id);
    if (byId == ById_.end()) {
        return;
    }
    const auto entry = byId->second;
    if (count <= entry->second) {
        Count_ -= entry->second - count;
    } else {
        Count_ += count - entry->second;
    }
    entry->second = count;
    if (!count) {
        Entries_.erase(entry);
        ById_.erase(byId);
    }
}

TLocalBufferLedger::TSnapshot TLocalBufferLedger::Snapshot() const noexcept {
    std::lock_guard guard(Lock_);
    const auto maxValue = std::numeric_limits<std::uint64_t>::max();
    TSnapshot result;
    result.Count = Count_ > maxValue ? maxValue : static_cast<std::uint64_t>(Count_);
    result.Available = Available_;
    if (!Entries_.empty()) {
        result.Oldest = Entries_.begin()->first.first;
    }
    return result;
}

void TLocalBufferLedger::Reset(bool terminal) noexcept {
    std::lock_guard guard(Lock_);
    Terminal_ = Terminal_ || terminal;
    ById_.clear();
    Entries_.clear();
    Count_ = 0;
    Available_ = true;
}

void TLocalBufferLedger::MarkUnavailable() noexcept {
    std::lock_guard guard(Lock_);
    if (!Terminal_) {
        Available_ = false;
    }
}

void TLocalBufferLedger::MarkUnavailable(std::uint64_t id) noexcept {
    std::lock_guard guard(Lock_);
    if (ById_.contains(id)) {
        Available_ = false;
    }
}

class TLocalBufferSeriesSnapshot final {
public:
    bool Add(const std::shared_ptr<TLocalBufferLedger>& ledger) noexcept {
        try {
            std::lock_guard guard(Lock_);
            Contributors_.push_back(ledger);
            return true;
        } catch (...) {
            return false;
        }
    }

    void AddUnavailable() noexcept {
        std::lock_guard guard(Lock_);
        ++UnavailableContributors_;
    }

    void RemoveUnavailable() noexcept {
        std::lock_guard guard(Lock_);
        --UnavailableContributors_;
    }

    double Count() const noexcept {
        try {
            const auto contributors = LiveContributors();
            if (!contributors) {
                return std::numeric_limits<double>::quiet_NaN();
            }
            std::uint64_t total = 0;
            for (const auto& ledger : *contributors) {
                const auto snapshot = ledger->Snapshot();
                if (!snapshot.Available) {
                    return std::numeric_limits<double>::quiet_NaN();
                }
                const auto maxValue = std::numeric_limits<std::uint64_t>::max();
                total = maxValue - total < snapshot.Count ? maxValue : total + snapshot.Count;
            }
            return static_cast<double>(total);
        } catch (...) {
            return std::numeric_limits<double>::quiet_NaN();
        }
    }

    double Age() const noexcept {
        const auto now = TLocalBufferLedger::Now();
        double maxAge = 0;
        try {
            const auto contributors = LiveContributors();
            if (!contributors) {
                return std::numeric_limits<double>::quiet_NaN();
            }
            for (const auto& ledger : *contributors) {
                const auto snapshot = ledger->Snapshot();
                if (!snapshot.Available) {
                    return std::numeric_limits<double>::quiet_NaN();
                }
                if (!snapshot.Count || !snapshot.Oldest) {
                    continue;
                }
                const auto age = std::chrono::duration<double>(now - *snapshot.Oldest).count();
                maxAge = std::max(maxAge, std::max(0.0, age));
            }
        } catch (...) {
            return std::numeric_limits<double>::quiet_NaN();
        }
        return maxAge;
    }

private:
    std::optional<std::vector<std::shared_ptr<TLocalBufferLedger>>> LiveContributors() const {
        std::lock_guard guard(Lock_);
        if (UnavailableContributors_ != 0) {
            return std::nullopt;
        }

        std::vector<std::shared_ptr<TLocalBufferLedger>> result;
        auto output = Contributors_.begin();
        for (auto contributor = Contributors_.begin(); contributor != Contributors_.end(); ++contributor) {
            if (auto ledger = contributor->lock()) {
                result.push_back(std::move(ledger));
                if (output != contributor) {
                    *output = std::move(*contributor);
                }
                ++output;
            }
        }
        Contributors_.erase(output, Contributors_.end());
        return result;
    }

    mutable std::mutex Lock_;
    mutable std::vector<std::weak_ptr<TLocalBufferLedger>> Contributors_;
    size_t UnavailableContributors_ = 0;
};

enum class EReaderGaugeRegistration {
    Unregistered,
    Registering,
    Registered,
    Unavailable,
};

class TLocalBufferSeries final {
public:
    static std::shared_ptr<TLocalBufferSeries> GetOrCreate(
        const std::shared_ptr<NMetrics::IMetricRegistry>& registry,
        const NMetrics::TLabels& labels) noexcept
    {
        if (!registry) {
            return {};
        }
        try {
            using TKey = std::pair<std::uintptr_t, NMetrics::TLabels>;
            const TKey key{reinterpret_cast<std::uintptr_t>(registry.get()), labels};
            static std::mutex cacheLock;
            static std::map<TKey, std::weak_ptr<TLocalBufferSeries>> cache;
            std::shared_ptr<TLocalBufferSeries> result;
            {
                std::lock_guard guard(cacheLock);
                if (const auto found = cache.find(key); found != cache.end()) {
                    result = found->second.lock();
                }
                if (!result) {
                    result = std::shared_ptr<TLocalBufferSeries>(new TLocalBufferSeries(registry));
                    cache[key] = result;
                }
                for (auto entry = cache.begin(); entry != cache.end();) {
                    if (entry->second.expired()) {
                        entry = cache.erase(entry);
                    } else {
                        ++entry;
                    }
                }
            }
            return result;
        } catch (...) {
            return {};
        }
    }

    explicit TLocalBufferSeries(std::shared_ptr<NMetrics::IMetricRegistry> registry)
        : Registry_(std::move(registry))
        , SnapshotState_(std::make_shared<TLocalBufferSeriesSnapshot>())
    {
    }

    bool Add(const std::shared_ptr<TLocalBufferLedger>& ledger) noexcept {
        return SnapshotState_->Add(ledger);
    }

    void AddUnavailable() noexcept {
        SnapshotState_->AddUnavailable();
    }

    void RemoveUnavailable() noexcept {
        SnapshotState_->RemoveUnavailable();
    }

    bool Enabled() const noexcept {
        // A Reader entering during registration must contribute immediately,
        // including work that it accepts before the backend returns.
        return RegistrationState_.load() != EReaderGaugeRegistration::Unavailable;
    }

    void Register(const NMetrics::TLabels& labels) noexcept {
        auto expected = EReaderGaugeRegistration::Unregistered;
        if (!RegistrationState_.compare_exchange_strong(expected, EReaderGaugeRegistration::Registering)) {
            return;
        }

        const std::weak_ptr<TLocalBufferSeriesSnapshot> weak = SnapshotState_;
        try {
            CountRegistration_ = Registry_->ObservableGauge(
                std::string(NObservability::MetricName::kTopicReaderLocalBufferMessages),
                [weak] {
                    if (auto state = weak.lock()) {
                        return state->Count();
                    }
                    return 0.0;
                }, labels,
                std::string(NObservability::MetricDescription::kTopicReaderLocalBufferMessages),
                std::string(NObservability::MetricUnit::kMessage));
        } catch (...) {
            // Observable gauges are optional for older registries. Keep
            // the existing counters usable when only this registration
            // is rejected.
            CountRegistration_.reset();
        }
        try {
            AgeRegistration_ = Registry_->ObservableGauge(
                std::string(NObservability::MetricName::kTopicReaderLocalBufferMessageAgeMax),
                [weak] {
                    if (auto state = weak.lock()) {
                        return state->Age();
                    }
                    return 0.0;
                }, labels,
                std::string(NObservability::MetricDescription::kTopicReaderLocalBufferMessageAgeMax),
                std::string(NObservability::MetricUnit::kSeconds));
        } catch (...) {
            // See the count gauge above: local-buffer export is fail-open.
            AgeRegistration_.reset();
        }
        RegistrationState_.store((CountRegistration_ || AgeRegistration_)
            ? EReaderGaugeRegistration::Registered
            : EReaderGaugeRegistration::Unavailable);
    }

private:
    // The series key uses the registry address. Keep that identity alive
    // until the registration handles have been destroyed.
    const std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    std::shared_ptr<TLocalBufferSeriesSnapshot> SnapshotState_;
    std::atomic<EReaderGaugeRegistration> RegistrationState_{EReaderGaugeRegistration::Unregistered};
    std::shared_ptr<NMetrics::IObservableGauge> CountRegistration_;
    std::shared_ptr<NMetrics::IObservableGauge> AgeRegistration_;
};

class TCreditBalanceContributor final {
public:
    void Start(size_t generation) noexcept {
        std::lock_guard guard(Lock_);
        if (!Terminal_ && Generation_ != generation) {
            Generation_ = generation;
            Balance_ = 0;
        }
    }

    void Add(size_t generation, __int128 delta) noexcept {
        std::lock_guard guard(Lock_);
        if (Generation_ == generation) {
            Balance_ += delta;
        }
    }

    void Finish(size_t generation) noexcept {
        std::lock_guard guard(Lock_);
        if (Generation_ == generation) {
            Generation_.reset();
            Balance_ = 0;
        }
    }

    void MarkUnavailable() noexcept {
        std::lock_guard guard(Lock_);
        Available_ = false;
    }

    void MarkTerminal() noexcept {
        std::lock_guard guard(Lock_);
        Terminal_ = true;
        Generation_.reset();
        Balance_ = 0;
    }

    std::optional<__int128> Snapshot() const noexcept {
        std::lock_guard guard(Lock_);
        if (!Available_ && !Terminal_) {
            return std::nullopt;
        }
        return Balance_;
    }

private:
    mutable std::mutex Lock_;
    // A Topic Reader has one active control stream. Its DirectRead streams
    // use the same generation because the control stream grants their credit.
    std::optional<size_t> Generation_;
    __int128 Balance_ = 0;
    bool Available_ = true;
    bool Terminal_ = false;
};

class TCreditBalanceSeriesSnapshot final {
public:
    bool Add(const std::shared_ptr<TCreditBalanceContributor>& contributor) noexcept {
        try {
            std::lock_guard guard(Lock_);
            Contributors_.push_back(contributor);
            return true;
        } catch (...) {
            return false;
        }
    }

    void AddUnavailable() noexcept {
        std::lock_guard guard(Lock_);
        ++UnavailableContributors_;
    }

    void RemoveUnavailable() noexcept {
        std::lock_guard guard(Lock_);
        --UnavailableContributors_;
    }

    double Balance() const noexcept {
        try {
            std::vector<std::shared_ptr<TCreditBalanceContributor>> contributors;
            {
                std::lock_guard guard(Lock_);
                if (UnavailableContributors_ != 0) {
                    return std::numeric_limits<double>::quiet_NaN();
                }
                auto output = Contributors_.begin();
                for (auto contributor = Contributors_.begin(); contributor != Contributors_.end(); ++contributor) {
                    if (auto live = contributor->lock()) {
                        contributors.push_back(std::move(live));
                        if (output != contributor) {
                            *output = std::move(*contributor);
                        }
                        ++output;
                    }
                }
                Contributors_.erase(output, Contributors_.end());
            }

            __int128 total = 0;
            for (const auto& contributor : contributors) {
                const auto value = contributor->Snapshot();
                if (!value) {
                    return std::numeric_limits<double>::quiet_NaN();
                }
                total += *value;
            }
            return static_cast<double>(total);
        } catch (...) {
            return std::numeric_limits<double>::quiet_NaN();
        }
    }

private:
    mutable std::mutex Lock_;
    mutable std::vector<std::weak_ptr<TCreditBalanceContributor>> Contributors_;
    size_t UnavailableContributors_ = 0;
};

class TCreditBalanceSeries final {
private:
    struct TKey {
        const NMetrics::IMetricRegistry* Registry = nullptr;
        NMetrics::TLabels Labels;

        bool operator<(const TKey& other) const noexcept {
            if (Registry != other.Registry) {
                return std::less<const NMetrics::IMetricRegistry*>{}(Registry, other.Registry);
            }
            return Labels < other.Labels;
        }
    };

public:
    static std::shared_ptr<TCreditBalanceSeries> GetOrCreate(
        const std::shared_ptr<NMetrics::IMetricRegistry>& registry,
        const NMetrics::TLabels& labels) noexcept
    {
        if (!registry) {
            return {};
        }
        std::shared_ptr<TCreditBalanceSeries> result;
        try {
            static std::mutex cacheLock;
            static std::map<TKey, std::weak_ptr<TCreditBalanceSeries>> cache;

            {
                std::lock_guard guard(cacheLock);
                const TKey key{registry.get(), labels};
                if (const auto found = cache.find(key); found != cache.end()) {
                    result = found->second.lock();
                }
                if (!result) {
                    result = std::shared_ptr<TCreditBalanceSeries>(new TCreditBalanceSeries(registry));
                    cache[key] = result;
                }
                for (auto entry = cache.begin(); entry != cache.end();) {
                    if (entry->second.expired()) {
                        entry = cache.erase(entry);
                    } else {
                        ++entry;
                    }
                }
            }
            return result;
        } catch (...) {
            return {};
        }
    }

    bool Add(const std::shared_ptr<TCreditBalanceContributor>& contributor) noexcept {
        return SnapshotState_->Add(contributor);
    }

    void AddUnavailable() noexcept {
        SnapshotState_->AddUnavailable();
    }

    void RemoveUnavailable() noexcept {
        SnapshotState_->RemoveUnavailable();
    }

    bool Enabled() const noexcept {
        // A Reader entering during registration must contribute immediately,
        // including work that it accepts before the backend returns.
        return RegistrationState_.load() != EReaderGaugeRegistration::Unavailable;
    }

    explicit TCreditBalanceSeries(std::shared_ptr<NMetrics::IMetricRegistry> registry)
        : Registry_(std::move(registry))
        , SnapshotState_(std::make_shared<TCreditBalanceSeriesSnapshot>())
    {
    }

    void Register(const NMetrics::TLabels& labels) noexcept {
        auto expected = EReaderGaugeRegistration::Unregistered;
        if (!RegistrationState_.compare_exchange_strong(expected, EReaderGaugeRegistration::Registering)) {
            return;
        }

        const std::weak_ptr<TCreditBalanceSeriesSnapshot> weak = SnapshotState_;
        try {
            Registration_ = Registry_->ObservableGauge(
                std::string(NObservability::MetricName::kTopicReaderCreditBalanceBytes),
                [weak] {
                    if (auto state = weak.lock()) {
                        return state->Balance();
                    }
                    return 0.0;
                },
                labels,
                std::string(NObservability::MetricDescription::kTopicReaderCreditBalanceBytes),
                std::string(NObservability::MetricUnit::kBytes));
        } catch (...) {
            Registration_.reset();
        }
        RegistrationState_.store(Registration_
            ? EReaderGaugeRegistration::Registered
            : EReaderGaugeRegistration::Unavailable);
    }

private:
    // The series key uses the registry address. Keep that identity alive
    // until the registration handles have been destroyed.
    const std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    std::shared_ptr<TCreditBalanceSeriesSnapshot> SnapshotState_;
    std::atomic<EReaderGaugeRegistration> RegistrationState_{EReaderGaugeRegistration::Unregistered};
    std::shared_ptr<NMetrics::IObservableGauge> Registration_;
};

TReaderBufferMetrics::TReaderBufferMetrics(const std::shared_ptr<NMetrics::IMetricRegistry>& registry,
                                         const NMetrics::TLabels& labels) {
    const auto gaugeRegistry = NMetrics::ResolveSharedObservableGaugeRegistry(registry);
    CreditBalanceSeries = TCreditBalanceSeries::GetOrCreate(gaugeRegistry, labels);
    if (CreditBalanceSeries && CreditBalanceSeries->Enabled()) {
        try {
            auto contributor = std::make_shared<TCreditBalanceContributor>();
            if (CreditBalanceSeries->Add(contributor)) {
                CreditBalanceContributor = std::move(contributor);
            }
        } catch (...) {
        }
        if (!CreditBalanceContributor) {
            CreditBalanceSeries->AddUnavailable();
            CreditBalanceContributorUnavailable_ = true;
        }
    }
    LocalBufferSeries_ = TLocalBufferSeries::GetOrCreate(gaugeRegistry, labels);
    if (LocalBufferSeries_ && LocalBufferSeries_->Enabled()) {
        try {
            auto ledger = std::make_shared<TLocalBufferLedger>();
            if (LocalBufferSeries_->Add(ledger)) {
                LocalBufferLedger_ = std::move(ledger);
            }
        } catch (...) {
        }
        if (!LocalBufferLedger_) {
            LocalBufferSeries_->AddUnavailable();
            LocalBufferContributorUnavailable_ = true;
        }
    }
    // Register after attaching both contributors. Registries can scrape synchronously.
    if (CreditBalanceSeries) {
        CreditBalanceSeries->Register(labels);
    }
    if (LocalBufferSeries_) {
        LocalBufferSeries_->Register(labels);
    }
}

TReaderBufferMetrics::~TReaderBufferMetrics() {
    MarkLocalBufferMetricsTerminal();
    MarkCreditBalanceBytesTerminal();
}

const std::shared_ptr<TLocalBufferLedger>& TReaderBufferMetrics::GetLocalBufferLedger() const noexcept {
    static const std::shared_ptr<TLocalBufferLedger> unavailable;
    return LocalBufferSeries_ && LocalBufferSeries_->Enabled() ? LocalBufferLedger_ : unavailable;
}

void TReaderBufferMetrics::ResetLocalBufferMetrics() noexcept {
    if (LocalBufferLedger_) {
        LocalBufferLedger_->Reset(/* terminal= */ false);
    }
}

void TReaderBufferMetrics::MarkLocalBufferMetricsTerminal() noexcept {
    if (LocalBufferLedger_) {
        LocalBufferLedger_->Reset(/* terminal= */ true);
    }
    if (LocalBufferContributorUnavailable_.exchange(false)) {
        LocalBufferSeries_->RemoveUnavailable();
    }
}

bool TReaderBufferMetrics::HasCreditBalanceBytes() const noexcept {
    return CreditBalanceContributor && CreditBalanceSeries->Enabled();
}

void TReaderBufferMetrics::StartCreditStream(size_t generation) noexcept {
    if (HasCreditBalanceBytes()) {
        CreditBalanceContributor->Start(generation);
    }
}

void TReaderBufferMetrics::FinishCreditStream(size_t generation) noexcept {
    if (HasCreditBalanceBytes()) {
        CreditBalanceContributor->Finish(generation);
    }
}

void TReaderBufferMetrics::RecordCreditSent(size_t generation, std::int64_t bytes) noexcept {
    if (HasCreditBalanceBytes() && bytes > 0) {
        CreditBalanceContributor->Add(generation, bytes);
    }
}

void TReaderBufferMetrics::RecordCreditReceived(size_t generation, std::int64_t bytes) noexcept {
    if (HasCreditBalanceBytes() && bytes > 0) {
        CreditBalanceContributor->Add(generation, -static_cast<__int128>(bytes));
    }
}

void TReaderBufferMetrics::MarkCreditBalanceBytesTerminal() noexcept {
    if (CreditBalanceContributor) {
        CreditBalanceContributor->MarkTerminal();
    }
    if (CreditBalanceContributorUnavailable_.exchange(false)) {
        CreditBalanceSeries->RemoveUnavailable();
    }
}

} // namespace NYdb::NTopic
