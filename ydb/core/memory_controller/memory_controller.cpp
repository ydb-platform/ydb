#include "memory_controller.h"
#include "memory_controller_config.h"
#include "consumer_collection.h"
#include "limit_budget.h"
#include "memtable_collection.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/localdb.h>
#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/base/memory_controller_iface.h_serialized.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/mon_alloc/stats.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/protos/memory_controller_config.pb.h>
#include <ydb/core/protos/memory_stats.pb.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/process_stats.h>
#include <ydb/library/services/services.pb.h>
#include <yql/essentials/minikql/aligned_page_pool.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/memory_pool.h>

#include <util/stream/format.h>

#include <tcmalloc/malloc_extension.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::MEMORY_CONTROLLER

namespace NKikimr::NMemory {

::NFormatPrivate::THumanReadableSize HumanReadableBytes(ui64 bytes) {
    return HumanReadableSize(bytes, SF_BYTES);
}

TString HumanReadableBytes(std::optional<ui64> bytes) {
    return bytes.has_value() ? TString(TStringBuilder() << HumanReadableBytes(bytes.value())) : "none";
}

namespace {

using namespace NActors;
using namespace NResourceBroker;
using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;

ui64 SafeDiff(ui64 a, ui64 b) {
    return a - Min(a, b);
}

ui64 GetMemoryMapsCountOrZero() {
    try {
        return GetMemoryMapsCount();
    } catch (const yexception&) {
        return 0;
    }
}

struct TConsumerState {
    const EMemoryConsumerKind Kind;
    const ui64 Consumption;
    const ui64 Demand;
    const ui64 Reclaimable;
    ui64 MinBytes = 0;
    ui64 MaxBytes = 0;
    bool ReduceForSoftPressure = false;
    ui64 RequestedGrowth = 0;
    std::optional<TConsumerCollection::TReport> CollectionReport;

    TConsumerState(EMemoryConsumerKind kind, const TConsumerReport& report)
        : Kind(kind)
        , Consumption(report.Used)
        , Demand(Max(report.Demand, Consumption))
        , Reclaimable(Min(report.Reclaimable, Consumption))
    {
    }

    ui64 GetLimit(double coefficient) const {
        Y_DEBUG_ABORT_UNLESS(MinBytes <= MaxBytes);
        return coefficient == 1.0
            ? MaxBytes
            : MinBytes + static_cast<ui64>(coefficient * (MaxBytes - MinBytes));
    }
};

enum class EBudgetMode {
    Growth,
    Reclaim,
    Proportional,
};

struct TConsumerCounters {
    TCounterPtr Consumption;
    TCounterPtr Demand;
    TCounterPtr Reclaimable;
    TCounterPtr Reservation;
    TCounterPtr LimitBytes;
    TCounterPtr LimitMinBytes;
    TCounterPtr LimitMaxBytes;
};

using TLimitBytesGetter = ui64 (*)(const NKikimrConfig::TMemoryControllerConfig& config, ui64 hardLimitBytes);
// A stats writer adds one consumer's report to its fields of TMemoryStats
using TStatsWriter = void (*)(NKikimrMemory::TMemoryStats& stats, const TConsumerState& consumer, bool summed, bool withLimit, ui64 limitBytes);

#define MEMORY_STATS_WRITER(name) \
    void Write##name##Stats(NKikimrMemory::TMemoryStats& stats, const TConsumerState& consumer, bool summed, bool withLimit, ui64 limitBytes) { \
        if (!summed) { \
            Y_ASSERT(!stats.Has##name##Consumption()); \
        } \
        if (withLimit) { \
            Y_ASSERT(!stats.Has##name##Limit()); \
        } \
        const ui64 base = summed ? stats.Get##name##Consumption() : 0; \
        const ui64 baseDemand = summed ? stats.Get##name##Demand() : 0; \
        const ui64 baseReclaimable = summed ? stats.Get##name##Reclaimable() : 0; \
        stats.Set##name##Consumption(base + consumer.Consumption); \
        stats.Set##name##Demand(baseDemand + consumer.Demand); \
        stats.Set##name##Reclaimable(baseReclaimable + consumer.Reclaimable); \
        if (withLimit) { \
            stats.Set##name##Limit(limitBytes); \
        } \
    }

MEMORY_STATS_WRITER(MemTable)
MEMORY_STATS_WRITER(SharedCache)
MEMORY_STATS_WRITER(Compaction)
MEMORY_STATS_WRITER(QueryExecution)

#undef MEMORY_STATS_WRITER

enum class ELimitDelivery {
    MemTableCompaction, // MC selects memtables and asks them to compact
    LimitShares, // every registrant of the kind is told its own ceiling
    PortionsCacheSetter,
};

struct TConsumerTraits {
    EMemoryConsumerKind Kind;
    bool ElasticLimit; // false: reserve the fixed limit as well as observed usage
    bool ReduceForSoftPressure; // soft pressure may cut below Min; Hard always bounds every grant
    TLimitBytesGetter GetMinBytes;
    TLimitBytesGetter GetMaxBytes;
    ELimitDelivery LimitDelivery;
    TStatsWriter WriteStats;
    bool StatsSummed; // several kinds add up into the same fields
    bool StatsWithLimit; // the kind writes the limit field
    ui64 LimitMultiplier = 1;
};

// One row per EMemoryConsumerKind, in the enum order
constexpr TConsumerTraits ConsumerTraits[] = {
    {
        .Kind = EMemoryConsumerKind::SharedCache,
        .ElasticLimit = true,
        .ReduceForSoftPressure = true,
        .GetMinBytes = &GetSharedCacheMinBytes,
        .GetMaxBytes = &GetSharedCacheMaxBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteSharedCacheStats,
        .StatsSummed = true,
        .StatsWithLimit = true,
    },
    {
        .Kind = EMemoryConsumerKind::MemTable,
        .ElasticLimit = true,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetMemTableMinBytes,
        .GetMaxBytes = &GetMemTableMaxBytes,
        .LimitDelivery = ELimitDelivery::MemTableCompaction,
        .WriteStats = &WriteMemTableStats,
        .StatsSummed = false,
        .StatsWithLimit = true,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesScanGroupedMemory,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesScanGroupedMemoryLimitBytes,
        .GetMaxBytes = &GetColumnTablesScanGroupedMemoryLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteQueryExecutionStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
        .LimitMultiplier = NOlap::TGlobalLimits::ScanGroupedMemoryHardLimitMultiplier,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesCompGroupedMemory,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesCompGroupedMemoryLimitBytes,
        .GetMaxBytes = &GetColumnTablesCompGroupedMemoryLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteCompactionStats,
        .StatsSummed = false,
        .StatsWithLimit = true,
        .LimitMultiplier = NOlap::TGlobalLimits::CompGroupedMemoryHardLimitMultiplier,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesBlobCache,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesBlobCacheLimitBytes,
        .GetMaxBytes = &GetColumnTablesBlobCacheLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteSharedCacheStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesDataAccessorCache,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesDataAccessorCacheLimitBytes,
        .GetMaxBytes = &GetColumnTablesDataAccessorCacheLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteSharedCacheStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesColumnDataCache,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesColumnDataCacheLimitBytes,
        .GetMaxBytes = &GetColumnTablesColumnDataCacheLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteSharedCacheStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesDeduplicationGroupedMemory,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetColumnTablesDeduplicationGroupedMemoryLimitBytes,
        .GetMaxBytes = &GetColumnTablesDeduplicationGroupedMemoryLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteQueryExecutionStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
        .LimitMultiplier = NOlap::TGlobalLimits::DeduplicationGroupedMemoryHardLimitMultiplier,
    },
    {
        .Kind = EMemoryConsumerKind::ColumnTablesPortionsMetaDataCache,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetPortionsMetaDataCacheLimitBytes,
        .GetMaxBytes = &GetPortionsMetaDataCacheLimitBytes,
        .LimitDelivery = ELimitDelivery::PortionsCacheSetter,
        .WriteStats = &WriteSharedCacheStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
    },
    {
        // The compute scheduler: reports the memory of the queries and limits it by the given limit
        .Kind = EMemoryConsumerKind::QueryExecution,
        .ElasticLimit = false,
        .ReduceForSoftPressure = false,
        .GetMinBytes = &GetQueryExecutionLimitBytes,
        .GetMaxBytes = &GetQueryExecutionLimitBytes,
        .LimitDelivery = ELimitDelivery::LimitShares,
        .WriteStats = &WriteQueryExecutionStats,
        .StatsSummed = true,
        .StatsWithLimit = false,
    },
};

constexpr bool ConsumerTraitsFollowEnumOrder() {
    for (size_t i = 0; i < std::size(ConsumerTraits); ++i) {
        if (static_cast<size_t>(ConsumerTraits[i].Kind) != i) {
            return false;
        }
    }
    return true;
}

static_assert(std::size(ConsumerTraits) == GetEnumItemsCount<EMemoryConsumerKind>(), "expected one traits row per EMemoryConsumerKind");
static_assert(ConsumerTraitsFollowEnumOrder(), "expected ConsumerTraits[i].Kind == i");

const TConsumerTraits& GetConsumerTraits(EMemoryConsumerKind kind) {
    const size_t index = static_cast<size_t>(kind);
    Y_ABORT_UNLESS(index < std::size(ConsumerTraits));
    return ConsumerTraits[index];
}

ui64 GetLimitMultiplier(EMemoryConsumerKind kind) {
    return GetConsumerTraits(kind).LimitMultiplier;
}

ui64 GetLimitReservation(EMemoryConsumerKind kind, ui64 limitBytes) {
    return SaturatingMultiply(limitBytes, GetLimitMultiplier(kind));
}

class TMemoryController : public TActorBootstrapped<TMemoryController> {
    using ETargetSource = TMemoryGrantLedger::ETargetSource;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::MEMORY_CONTROLLER;
    }

    TMemoryController(
            TDuration interval,
            TIntrusiveConstPtr<IProcessMemoryInfoProvider> processMemoryInfoProvider,
            const NKikimrConfig::TMemoryControllerConfig& config,
            const TResourceBrokerConfig& resourceBrokerConfig,
            TIntrusivePtr<::NMonitoring::TDynamicCounters> counters)
        : Interval(interval)
        , MemTables(std::make_shared<TMemTableMemoryConsumersCollection>(counters))
        , ProcessMemoryInfoProvider(std::move(processMemoryInfoProvider))
        , Config(config)
        , ResourceBrokerSelfConfig(resourceBrokerConfig)
        , Counters(counters)
    {
        for (auto kind : {EMemoryConsumerKind::MemTable, EMemoryConsumerKind::ColumnTablesPortionsMetaDataCache}) {
            GrantLedger.Register({kind, {}}, Max<ui64>(), GetLimitMultiplier(kind));
        }
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TThis::StateWork);

        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({
                    NKikimrConsole::TConfigItem::MemoryControllerConfigItem}));

        // When profiling memory it's convenient to set initial tcmalloc soft limit
#ifdef PROFILE_MEMORY_ALLOCATIONS
        auto processMemoryInfo = ProcessMemoryInfoProvider->Get();
        bool hasMemTotalHardLimit = false;
        ui64 hardLimitBytes = GetHardLimitBytes(Config, processMemoryInfo, hasMemTotalHardLimit);
        ui64 softLimitBytes = GetSoftLimitBytes(Config, hardLimitBytes);

        tcmalloc::MallocExtension::SetMemoryLimit(softLimitBytes, tcmalloc::MallocExtension::LimitKind::kSoft);

        YDB_LOG_NOTICE_CTX(ctx, "Set tcmalloc soft limit",
            {"softLimitBytes", softLimitBytes});
#endif

        HandleWakeup(ctx);

        YDB_LOG_INFO_CTX(ctx, "Bootstrapped with config",
            {"config", Config});
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, HandleConfig);
            CFunc(TEvents::TEvWakeup::EventType, HandleWakeup);

            HFunc(TEvConsumerDemand, Handle);
            HFunc(TEvents::TEvActorDead, Handle);
            HFunc(TEvConsumerRegister, Handle);
            HFunc(TEvConsumerUnregister, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);

            HFunc(TEvMemTableRegister, Handle);
            HFunc(TEvMemTableUnregister, Handle);
            HFunc(TEvMemTableCompacted, Handle);

            HFunc(TEvResourceBroker::TEvConfigureResult, Handle);
        }
    }

    void HandleConfig(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev, const TActorContext& ctx) {
        Config.Swap(ev->Get()->Record.MutableConfig()->MutableMemoryControllerConfig());
        YDB_LOG_INFO_CTX(ctx, "Config updated",
            {"config", Config});
    }

    void CollectRetiredConsumers() {
        for (auto it = Collections.begin(); it != Collections.end();) {
            for (const auto& registrant : it->second.CollectRetired()) {
                GrantLedger.Forget({it->first, registrant});
            }
            if (it->second.IsEmpty()) {
                ResetConsumerCounters(it->first);
                Collections.erase(it++);
            } else {
                ++it;
            }
        }
    }

    void HandleWakeup(const TActorContext& ctx) noexcept {
        CollectRetiredConsumers();
        auto processMemoryInfo = ProcessMemoryInfoProvider->Get();

        bool hasMemTotalHardLimit = false;
        ui64 hardLimitBytes = GetHardLimitBytes(Config, processMemoryInfo, hasMemTotalHardLimit);
        ui64 softLimitBytes = GetSoftLimitBytes(Config, hardLimitBytes);
        ui64 targetUtilizationBytes = GetTargetUtilizationBytes(Config, hardLimitBytes);
        ui64 activitiesLimitBytes = ResourceBrokerSelfConfig.LimitBytes
            ? ResourceBrokerSelfConfig.LimitBytes // for backward compatibility
            : GetResourceBrokerLimitBytes(Config, hardLimitBytes, Collections.contains(EMemoryConsumerKind::QueryExecution));

        TVector<TConsumerState> consumers(::Reserve(2 + Collections.size()));
        ui64 consumersConsumption = 0;
        const auto addConsumer = [&](TConsumerState consumer) {
            consumersConsumption = SaturatingAdd(consumersConsumption, consumer.Consumption);
            consumers.push_back(std::move(consumer));
        };
        addConsumer(BuildConsumerState(
            EMemoryConsumerKind::MemTable, MemTables->GetReport(), hardLimitBytes));
        const ui64 portionsBytes =
            NOlap::NStorageOptimizer::IOptimizerPlanner::GetNodePortionsConsumption();
        addConsumer(BuildConsumerState(
            EMemoryConsumerKind::ColumnTablesPortionsMetaDataCache,
            TConsumerReport{ .Used = portionsBytes }, hardLimitBytes));
        for (const auto& [kind, collection] : Collections) {
            addConsumer(BuildConsumerState(kind, collection, hardLimitBytes));
        }

        // allocatedMemory = otherConsumption + consumersConsumption
        ui64 otherConsumption = SafeDiff(processMemoryInfo.AllocatedMemory, consumersConsumption);

        ui64 externalConsumption = 0;
        if (hasMemTotalHardLimit && processMemoryInfo.AnonRss.has_value()
                && processMemoryInfo.MemTotal.has_value() && processMemoryInfo.MemAvailable.has_value()) {
            // externalConsumption + AnonRss + MemAvailable = MemTotal
            externalConsumption = SafeDiff(
                SafeDiff(processMemoryInfo.MemTotal.value(), processMemoryInfo.AnonRss.value()),
                processMemoryInfo.MemAvailable.value());
        }

        // targetConsumersConsumption + otherConsumption + externalConsumption = targetUtilizationBytes
        const ui64 targetConsumersConsumption = SafeDiff(
            SafeDiff(targetUtilizationBytes, otherConsumption), externalConsumption);

        const ui64 available = SafeDiff(SafeDiff(hardLimitBytes, otherConsumption), externalConsumption);
        auto planned = PlanConsumerDemands(consumers, available);
        const bool reclaim = consumersConsumption > targetConsumersConsumption;
        auto budgetCoefficient = BinarySearchCoefficient(
            consumers, targetConsumersConsumption, available,
            reclaim ? EBudgetMode::Reclaim : EBudgetMode::Growth);
        const bool retainUsed = !reclaim && budgetCoefficient.has_value();
        if (!budgetCoefficient) {
            // Use nominal limits when the usage-based search cannot meet the budget.
            budgetCoefficient = BinarySearchCoefficient(
                consumers, targetConsumersConsumption, available, EBudgetMode::Proportional);
        }
        const double coefficient = budgetCoefficient.value_or(0.0);
        const std::optional<double> proportionalCoefficient = retainUsed
            ? std::optional{ BinarySearchCoefficient(
                                 consumers, targetConsumersConsumption, available, EBudgetMode::Proportional)
                                 .value_or(0.0) }
            : std::nullopt;

        ui64 requestedGrowth = 0;
        for (auto& consumer : consumers) {
            consumer.RequestedGrowth =
                GetGrowthReservation(consumer, consumer.GetLimit(coefficient));
            requestedGrowth += consumer.RequestedGrowth;
        }
        // Minima shape nominal grants. Only headroom in measured usage can fund their growth.
        const ui64 allowedGrowth =
            Min(requestedGrowth, SafeDiff(targetConsumersConsumption, consumersConsumption));
        const ui64 projectedConsumersConsumption = consumersConsumption + allowedGrowth;

        Counters->GetCounter("Stats/AnonRss")->Set(processMemoryInfo.AnonRss.value_or(0));
        Counters->GetCounter("Stats/CGroupLimit")->Set(processMemoryInfo.CGroupLimit.value_or(0));
        Counters->GetCounter("Stats/MemTotal")->Set(processMemoryInfo.MemTotal.value_or(0));
        Counters->GetCounter("Stats/MemAvailable")->Set(processMemoryInfo.MemAvailable.value_or(0));
        Counters->GetCounter("Stats/MemMapsCount")->Set(GetMemoryMapsCountOrZero());
        Counters->GetCounter("Stats/AllocatedMemory")->Set(processMemoryInfo.AllocatedMemory);
        Counters->GetCounter("Stats/AllocatorCachesMemory")->Set(processMemoryInfo.AllocatorCachesMemory);
        Counters->GetCounter("Stats/HardLimit")->Set(hardLimitBytes);
        Counters->GetCounter("Stats/SoftLimit")->Set(softLimitBytes);
        Counters->GetCounter("Stats/TargetUtilization")->Set(targetUtilizationBytes);
        Counters->GetCounter("Stats/ActivitiesLimitBytes")->Set(activitiesLimitBytes);
        Counters->GetCounter("Stats/ConsumersConsumption")
            ->Set(Min<ui64>(consumersConsumption, Max<i64>()));
        Counters->GetCounter("Stats/OtherConsumption")->Set(otherConsumption);
        Counters->GetCounter("Stats/ExternalConsumption")->Set(externalConsumption);
        Counters->GetCounter("Stats/TargetConsumersConsumption")->Set(targetConsumersConsumption);
        Counters->GetCounter("Stats/Coefficient")->Set(coefficient * 1e9);
        Counters->GetCounter("Stats/ArrowAllocatedMemory")->Set(arrow::default_memory_pool()->bytes_allocated());
        Counters->GetCounter("Stats/ArrowYqlAllocatedMemory")->Set(NYql::NUdf::GetYqlMemoryPool()->bytes_allocated());

        auto *memoryStatsUpdate = new NNodeWhiteboard::TEvWhiteboard::TEvMemoryStatsUpdate();
        auto& memoryStats = memoryStatsUpdate->Record;
        if (processMemoryInfo.AnonRss.has_value()) memoryStats.SetAnonRss(processMemoryInfo.AnonRss.value());
        if (processMemoryInfo.CGroupLimit.has_value()) memoryStats.SetCGroupLimit(processMemoryInfo.CGroupLimit.value());
        if (processMemoryInfo.MemTotal.has_value()) memoryStats.SetMemTotal(processMemoryInfo.MemTotal.value());
        if (processMemoryInfo.MemAvailable.has_value()) memoryStats.SetMemAvailable(processMemoryInfo.MemAvailable.value());
        memoryStats.SetAllocatedMemory(processMemoryInfo.AllocatedMemory);
        memoryStats.SetAllocatorCachesMemory(processMemoryInfo.AllocatorCachesMemory);
        memoryStats.SetHardLimit(hardLimitBytes);
        memoryStats.SetSoftLimit(softLimitBytes);
        memoryStats.SetTargetUtilization(targetUtilizationBytes);
        if (hasMemTotalHardLimit) memoryStats.SetExternalConsumption(externalConsumption);

        const ui64 softLimitExcess = SafeDiff(
            projectedConsumersConsumption + otherConsumption + externalConsumption, softLimitBytes);
        ui64 consumersLimitBytes = 0;
        ui64 resultingConsumersConsumption = consumersConsumption;
        ui64 requiredBudget = 0;
        TVector<TMemoryGrantLedger::TRequest> requests;
        ui64 growthRemainder = 0;
        for (const auto& consumer : consumers) {
            ui64 limitReduction = consumer.ReduceForSoftPressure ? softLimitExcess : 0;
            if (allowedGrowth < requestedGrowth) {
                // Carry fractional grants so the issued growth budget matches the soft projection.
                const auto numerator =
                    static_cast<unsigned __int128>(consumer.RequestedGrowth) * allowedGrowth
                    + growthRemainder;
                const ui64 reservation = static_cast<ui64>(numerator / requestedGrowth);
                growthRemainder = static_cast<ui64>(numerator % requestedGrowth);
                const ui64 growthReduction = consumer.RequestedGrowth - reservation;
                limitReduction += Min(growthReduction, Max<ui64>() - limitReduction);
            }
            const auto plan = PlanConsumerLimits(
                consumer, consumer.GetLimit(coefficient), proportionalCoefficient, limitReduction);
            AppendGrantRequests(consumer, plan, planned, requests);
        }

        for (const auto& request : requests) {
            const ui64 target = request.Source == ETargetSource::ConsumerRequest
                ? planned.at(request.Key) : request.TargetLimit;
            requiredBudget = SaturatingAdd(requiredBudget,
                Max(request.Used, SaturatingMultiply(target, request.Multiplier)));
        }
        const auto granted = ApplyConsumerLimits(std::move(requests), available, planned);
        for (const auto& consumer : consumers) {
            TConsumerLimitPlan effective;
            effective.LimitBytes = granted.Value(consumer.Kind, 0);
            effective.ReservationBytes = GrantLedger.GetUnusedReservation(consumer.Kind);
            consumersLimitBytes = SaturatingAdd(consumersLimitBytes, effective.LimitBytes);
            if (GetConsumerTraits(consumer.Kind).ElasticLimit) {
                resultingConsumersConsumption = SaturatingAdd(resultingConsumersConsumption, effective.ReservationBytes);
            }
            ReportConsumer(ctx, consumer, effective, memoryStats);
        }
        Counters->GetCounter("Stats/RequiredConsumersBudget")->Set(Min<ui64>(requiredBudget, Max<i64>()));

        Counters->GetCounter("Stats/ConsumersLimit")->Set(consumersLimitBytes);
        Counters->GetCounter("Stats/ResultingConsumersConsumption")
            ->Set(Min<ui64>(resultingConsumersConsumption, Max<i64>()));

        YDB_LOG_INFO_CTX(ctx, "Periodic memory stats",
            {"anonRss", HumanReadableBytes(processMemoryInfo.AnonRss)},
            {"CGroupLimit", HumanReadableBytes(processMemoryInfo.CGroupLimit)},
            {"memTotal", HumanReadableBytes(processMemoryInfo.MemTotal)},
            {"memAvailable", HumanReadableBytes(processMemoryInfo.MemAvailable)},
            {"allocatedMemory", HumanReadableBytes(processMemoryInfo.AllocatedMemory)},
            {"allocatorCachesMemory", HumanReadableBytes(processMemoryInfo.AllocatorCachesMemory)},
            {"hardLimit", HumanReadableBytes(hardLimitBytes)},
            {"softLimit", HumanReadableBytes(softLimitBytes)},
            {"targetUtilization", HumanReadableBytes(targetUtilizationBytes)},
            {"activitiesLimitBytes", HumanReadableBytes(activitiesLimitBytes)},
            {"consumersConsumption", HumanReadableBytes(consumersConsumption)},
            {"otherConsumption", HumanReadableBytes(otherConsumption)},
            {"externalConsumption", HumanReadableBytes(externalConsumption)},
            {"targetConsumersConsumption", HumanReadableBytes(targetConsumersConsumption)},
            {"resultingConsumersConsumption", HumanReadableBytes(resultingConsumersConsumption)},
            {"coefficient", coefficient});

        ProcessResourceBrokerConfig(ctx, memoryStats, hardLimitBytes, activitiesLimitBytes);

        Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()), memoryStatsUpdate);

        ctx.Schedule(Interval, new TEvents::TEvWakeup());
    }

    void Handle(TEvConsumerRegister::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        // A kind the controller feeds itself has no registrant and must not be taken over
        Y_ABORT_UNLESS(
            msg->Kind != EMemoryConsumerKind::MemTable
                && msg->Kind != EMemoryConsumerKind::ColumnTablesPortionsMetaDataCache,
            "Consumer kind is owned by the memory controller");
        TIntrusivePtr<IMemoryConsumer> consumer = Collections[msg->Kind].Register(ev->Sender, msg->DemandOnly);
        consumer->SetLimitCeiling(msg->LimitCeiling);
        GrantLedger.Register({msg->Kind, ev->Sender}, msg->InitialLimitBytes, GetLimitMultiplier(msg->Kind));
        YDB_LOG_INFO_CTX(ctx, "Consumer registered",
            {"msgKind", msg->Kind},
            {"sender", ev->Sender});
        Send(ev->Sender, new TEvConsumerRegistered(std::move(consumer)));
    }

    void Handle(TEvConsumerUnregister::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        auto it = Collections.find(msg->Kind);
        if (it == Collections.end() || !it->second.Unregister(ev->Sender, msg->RetainUntilUnused)) {
            YDB_LOG_WARN_CTX(ctx, "Consumer unregister ignored",
                {"msgKind", msg->Kind},
                {"sender", ev->Sender});
            return;
        }
        if (!it->second.IsRetiring(ev->Sender)) {
            GrantLedger.Forget({msg->Kind, ev->Sender});
        }
        if (it->second.IsEmpty()) {
            Collections.erase(it);
            // Nothing updates the gauges of a removed kind any more, so zero them instead of leaving the last values
            ResetConsumerCounters(msg->Kind);
        }
        YDB_LOG_INFO_CTX(ctx, "Consumer unregistered",
            {"msgKind", msg->Kind},
            {"sender", ev->Sender});
    }

    void Handle(TEvConsumerDemand::TPtr& ev, const TActorContext& ctx) {
        const auto* msg = ev->Get();
        auto* collection = Collections.FindPtr(msg->Kind);
        if (!collection || !collection->SetDesired(ev->Sender, msg->Desired, ++RequestOrder)) {
            YDB_LOG_WARN_CTX(ctx, "Consumer demand ignored for an unknown registration",
                {"msgKind", msg->Kind}, {"sender", ev->Sender});
            return;
        }
        // The next periodic allocation uses this target. Do not grant from
        // stale usage here or start another periodic wakeup chain.
        YDB_LOG_INFO_CTX(ctx, "Consumer requested a limit",
            {"msgKind", msg->Kind}, {"sender", ev->Sender}, {"desired", msg->Desired});
    }

    void ResetConsumerCounters(EMemoryConsumerKind kind) {
        auto& counters = GetConsumerCounters(kind);
        counters.Consumption->Set(0);
        counters.Demand->Set(0);
        counters.Reclaimable->Set(0);
        counters.Reservation->Set(0);
        counters.LimitBytes->Set(0);
        counters.LimitMinBytes->Set(0);
        counters.LimitMaxBytes->Set(0);
    }

    void Handle(TEvents::TEvUndelivered::TPtr &ev, const TActorContext& ctx) {
        if (ev->Get()->SourceType != EvConsumerLimit) {
            return;
        }
        ForgetDeadRegistrant(ev->Sender, ctx);
    }

    void Handle(TEvents::TEvActorDead::TPtr& ev, const TActorContext& ctx) {
        ForgetDeadRegistrant(ev->Sender, ctx);
    }

    void ForgetDeadRegistrant(TActorId registrant, const TActorContext& ctx) {
        for (auto it = Collections.begin(); it != Collections.end();) {
            if (it->second.Unregister(registrant)) {
                if (!it->second.IsRetiring(registrant)) {
                    GrantLedger.Forget({it->first, registrant});
                }
                YDB_LOG_INFO_CTX(ctx, "Consumer registrant died",
                    {"msgKind", it->first},
                    {"registrant", registrant});
                Counters->GetCounter("Stats/ConsumerRegistrantDeaths", true)->Inc();
                if (it->second.IsEmpty()) {
                    ResetConsumerCounters(it->first);
                    it = Collections.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }

    void Handle(TEvMemTableRegister::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        auto consumer = MemTables->Register(ev->Sender, msg->Table);
        YDB_LOG_TRACE_CTX(ctx, "MemTable registered",
            {"sender", ev->Sender},
            {"table", msg->Table});
        Send(ev->Sender, new TEvMemTableRegistered(msg->Table, std::move(consumer)));
    }

    void Handle(TEvMemTableUnregister::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        MemTables->Unregister(ev->Sender, msg->Table);
        YDB_LOG_TRACE_CTX(ctx, "MemTable unregistered",
            {"sender", ev->Sender},
            {"table", msg->Table});
    }

    void Handle(TEvMemTableCompacted::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        if (auto consumer = dynamic_cast<TMemTableMemoryConsumer*>(msg->MemoryConsumer.Get())) {
            ui32 table = MemTables->CompactionComplete(consumer);
            YDB_LOG_TRACE_CTX(ctx, "MemTable compacted",
                {"sender", ev->Sender},
                {"table", table});
        }
    }

    void Handle(TEvResourceBroker::TEvConfigureResult::TPtr &ev, const TActorContext& ctx) {
        const auto *msg = ev->Get();
        YDB_LOG_CTX(ctx, msg->Record.GetSuccess() ? NActors::NLog::PRI_INFO : NActors::NLog::PRI_ERROR, "ResourceBroker configure result",
            {"ev", msg->Record});
    }

    std::optional<double> BinarySearchCoefficient(
        const TVector<TConsumerState>& consumers,
        ui64 availableMemory,
        ui64 hardBudget,
        EBudgetMode budgetMode)
    {
        static const ui32 BinarySearchIterations = 20;

        const auto fits = [&](double coefficient) {
            ui64 remaining = availableMemory;
            ui64 hardRemaining = hardBudget;
            for (const auto& consumer : consumers) {
                const auto usage = GetBudgetedConsumption(consumer, coefficient, budgetMode);
                if (!usage || *usage > remaining) {
                    return false;
                }
                remaining -= *usage;
                // Reclaim planning removes unused growth before grants reach the hard-budget ledger.
                if (budgetMode == EBudgetMode::Reclaim) {
                    continue;
                }
                const ui64 limit = consumer.GetLimit(coefficient);
                const ui64 permission = consumer.CollectionReport
                    ? consumer.CollectionReport->GetCappedLimit(limit) : limit;
                const auto charge = GetLimitReservation(consumer.Kind, permission);
                if (charge > hardRemaining) {
                    return false;
                }
                hardRemaining -= charge;
            }
            return true;
        };
        if (fits(1.0)) {
            return 1.0;
        }
        if (!fits(0.0)) {
            return std::nullopt;
        }

        // Find a positive feasible coefficient before spending the refinement iterations.
        double left = 0.5, right = 1.0;
        while (!fits(left)) {
            right = left;
            left /= 2;
        }
        for (ui32 iteration = 0; iteration < BinarySearchIterations; iteration++) {
            double middle = (left + right) / 2;
            if (fits(middle)) {
                left = middle;
            } else {
                right = middle;
            }
        }

        return left;
    }

    std::optional<ui64> GetBudgetedConsumption(
        const TConsumerState& consumer,
        double coefficient,
        EBudgetMode budgetMode) const
    {
        ui64 limitBytes = 0;
        if (GetConsumerTraits(consumer.Kind).ElasticLimit) {
            limitBytes = consumer.GetLimit(coefficient);
            if (budgetMode == EBudgetMode::Reclaim) {
                if (consumer.CollectionReport) {
                    return consumer.CollectionReport->GetUsageAfterReclaim(limitBytes);
                }
                return Max(
                    Min(limitBytes, consumer.Consumption),
                    consumer.Consumption - consumer.Reclaimable);
            }
            if (budgetMode == EBudgetMode::Proportional) {
                return consumer.CollectionReport
                    ? consumer.CollectionReport->GetCappedLimit(limitBytes)
                    : limitBytes;
            }
        }
        const ui64 reservation = GetGrowthReservation(consumer, limitBytes);
        if (reservation > Max<ui64>() - consumer.Consumption) {
            return std::nullopt;
        }
        return consumer.Consumption + reservation;
    }

    ui64 GetGrowthReservation(const TConsumerState& consumer, ui64 limitBytes) const {
        if (!GetConsumerTraits(consumer.Kind).ElasticLimit) {
            return 0;
        }
        return consumer.CollectionReport
            ? consumer.CollectionReport->GetGrowthReservation(limitBytes)
            : SafeDiff(limitBytes, consumer.Consumption);
    }

    TConsumerLimitPlan PlanConsumerLimits(
        const TConsumerState& consumer,
        ui64 limitBytes,
        std::optional<double> proportionalCoefficient,
        ui64 limitReduction) const
    {
        if (consumer.CollectionReport) {
            const bool elastic = GetConsumerTraits(consumer.Kind).ElasticLimit;
            const std::optional<ui64> proportionalLimit = proportionalCoefficient && elastic
                ? std::optional{ consumer.GetLimit(*proportionalCoefficient) }
                : std::nullopt;
            return consumer.CollectionReport->PlanLimits(
                limitBytes, proportionalLimit, limitReduction);
        }
        if (proportionalCoefficient) {
            // Retain already used memory up to the proportional limit without reserving more
            limitBytes = Max(
                limitBytes, Min(consumer.Consumption, consumer.GetLimit(*proportionalCoefficient)));
        }
        limitBytes = SafeDiff(limitBytes, limitReduction);
        return { .Shares = {},
                 .LimitBytes = limitBytes,
                 .ReservationBytes = SafeDiff(limitBytes, consumer.Consumption) };
    }

    TMemoryGrantLedger::TExplicitPlan PlanConsumerDemands(TVector<TConsumerState>& consumers, ui64 available) {
        TVector<TMemoryGrantLedger::TRequest> requests;
        ui64 automaticMinimum = 0;
        for (const auto& consumer : consumers) {
            if (!consumer.CollectionReport) {
                automaticMinimum = SaturatingAdd(automaticMinimum, GetLimitReservation(consumer.Kind, consumer.MinBytes));
                continue;
            }
            auto minimum = consumer.CollectionReport->PlanLimits(consumer.MinBytes);
            size_t index = 0;
            for (const auto& entry : consumer.CollectionReport->Entries) {
                if (entry.Retiring) {
                    continue;
                }
                const auto share = minimum.Shares[index++].Bytes;
                if (entry.Desired) {
                    requests.push_back({.Key = {consumer.Kind, entry.Registrant}, .Used = entry.Report.Used,
                        .TargetLimit = *entry.Desired, .Multiplier = GetLimitMultiplier(consumer.Kind),
                        .Source = ETargetSource::ConsumerRequest, .RequestOrder = entry.RequestOrder});
                } else {
                    automaticMinimum = SaturatingAdd(automaticMinimum, GetLimitReservation(consumer.Kind, share));
                }
            }
        }
        auto planned = GrantLedger.PlanExplicitLimits(requests, available, automaticMinimum);
        for (auto& consumer : consumers) {
            if (consumer.CollectionReport) {
                for (auto& entry : consumer.CollectionReport->Entries) {
                    if (entry.Desired) {
                        entry.PlannedLimit = planned.at(TMemoryGrantLedger::TKey{consumer.Kind, entry.Registrant});
                    }
                }
            }
        }
        return planned;
    }

    void AppendGrantRequests(const TConsumerState& consumer, const TConsumerLimitPlan& plan,
        TMemoryGrantLedger::TExplicitPlan& planned, TVector<TMemoryGrantLedger::TRequest>& requests) const
    {
        const auto multiplier = GetLimitMultiplier(consumer.Kind);
        if (!consumer.CollectionReport) {
            requests.push_back({.Key = {consumer.Kind, {}}, .Used = consumer.Consumption,
                .TargetLimit = plan.LimitBytes, .Multiplier = multiplier});
            return;
        }
        size_t index = 0;
        for (const auto& entry : consumer.CollectionReport->Entries) {
            const ui64 share = entry.Retiring ? 0 : plan.Shares[index++].Bytes;
            if (entry.Desired) {
                planned.at(TMemoryGrantLedger::TKey{consumer.Kind, entry.Registrant}) = share;
            }
            requests.push_back({.Key = {consumer.Kind, entry.Registrant}, .Used = entry.Report.Used,
                .TargetLimit = entry.Desired.value_or(share), .Multiplier = multiplier,
                .Source = entry.Desired ? ETargetSource::ConsumerRequest : ETargetSource::MemoryController,
                .RequestOrder = entry.RequestOrder});
        }
    }

    THashMap<EMemoryConsumerKind, ui64> ApplyConsumerLimits(TVector<TMemoryGrantLedger::TRequest> requests,
        ui64 available, const TMemoryGrantLedger::TExplicitPlan& planned)
    {
        const auto grants = GrantLedger.Allocate(std::move(requests), available, planned);
        THashMap<EMemoryConsumerKind, ui64> limits;
        for (const auto& grant : grants) {
            const auto& [kind, registrant] = grant.Key;
            limits[kind] = SaturatingAdd(limits[kind], grant.Bytes);
            if (const auto* collection = Collections.FindPtr(kind); collection && collection->IsRetiring(registrant)) {
                continue;
            }
            // MC-owned controls keep enforcing the retained cap while growth waits.
            if (!grant.ShouldSend && GetConsumerTraits(kind).LimitDelivery == ELimitDelivery::LimitShares) {
                if (registrant != TActorId{}) {
                    // Waiting must not hide a dead registrant. The runtime
                    // handles this probe without invoking the consumer.
                    SendActorLivenessCheck(registrant);
                }
                continue;
            }
            switch (GetConsumerTraits(kind).LimitDelivery) {
                case ELimitDelivery::LimitShares:
                    Send(registrant, new TEvConsumerLimit(grant.Bytes), IEventHandle::FlagTrackDelivery);
                    break;
                case ELimitDelivery::MemTableCompaction:
                    ApplyMemTableLimit(grant.Bytes);
                    break;
                case ELimitDelivery::PortionsCacheSetter:
                    NKikimr::NOlap::NStorageOptimizer::IOptimizerPlanner::SetPortionsCacheLimit(grant.Bytes);
                    break;
            }
        }
        const auto committed = GrantLedger.GetCommitted();
        Counters->GetCounter("Stats/ConsumersCommitted")->Set(committed);
        Counters->GetCounter("Stats/ConsumersBudgetDeficit")->Set(SafeDiff(committed, available));

        return limits;
    }

    void ApplyMemTableLimit(ui64 limitBytes) const {
        auto consumers = MemTables->SelectForCompaction(limitBytes);
        for (const auto& consumer : consumers) {
            YDB_LOG_TRACE("Request MemTable compaction of table with",
                {"table", consumer.first->Table},
                {"limit", HumanReadableBytes(consumer.second)});
            Send(consumer.first->Owner, new TEvMemTableCompact(consumer.first->Table, consumer.second));
        }
    }

    void ProcessResourceBrokerConfig(const TActorContext& ctx, NKikimrMemory::TMemoryStats& memoryStats, ui64 hardLimitBytes, ui64 activitiesLimitBytes) {
        TResourceBrokerConfig config{
            .LimitBytes = activitiesLimitBytes,
            .QueueLimits = {
                {NLocalDb::KqpResourceManagerQueue, GetQueryExecutionLimitBytes(Config, hardLimitBytes)},
                {NLocalDb::ColumnShardCompactionIndexationQueue, GetColumnTablesCompactionIndexationQueueLimitBytes(Config, hardLimitBytes)},
                {NLocalDb::ColumnShardCompactionTtlQueue, GetColumnTablesTtlQueueLimitBytes(Config, hardLimitBytes)},
                {NLocalDb::ColumnShardCompactionGeneralQueue, GetColumnTablesGeneralQueueQueueLimitBytes(Config, hardLimitBytes)},
                {NLocalDb::ColumnShardCompactionNormalizerQueue, GetColumnTablesNormalizerQueueLimitBytes(Config, hardLimitBytes)},
            }
        };

        for (auto &[name, limitBytes] : ResourceBrokerSelfConfig.QueueLimits) {
            if (config.QueueLimits.contains(name)) {
                config.QueueLimits[name] = limitBytes; // for backward compatibility
            }
        }

        // TODO: counters and logs for all column table queues
        if (Collections.contains(EMemoryConsumerKind::QueryExecution)) {
            memoryStats.SetQueryExecutionLimit(GetQueryExecutionLimitBytes(Config, hardLimitBytes));
        } else {
            ui64 queryExecutionConsumption = TAlignedPagePool::GetGlobalPagePoolSize();
            YDB_LOG_INFO_CTX(ctx, "Consumer QueryExecution state",
                {"consumption", HumanReadableBytes(queryExecutionConsumption)},
                {"limit", HumanReadableBytes(config.QueueLimits[NLocalDb::KqpResourceManagerQueue])});
            Counters->GetCounter("Consumer/QueryExecution/Consumption")->Set(queryExecutionConsumption);
            Counters->GetCounter("Consumer/QueryExecution/Limit")->Set(config.QueueLimits[NLocalDb::KqpResourceManagerQueue]);
            memoryStats.SetQueryExecutionConsumption(memoryStats.GetQueryExecutionConsumption() + queryExecutionConsumption);
            memoryStats.SetQueryExecutionLimit(config.QueueLimits[NLocalDb::KqpResourceManagerQueue]);
        }

        // Note: for now ResourceBroker and its queues aren't MemoryController consumers and don't share limits with other caches
        ApplyResourceBrokerConfig(config);
    }

    void ApplyResourceBrokerConfig(TResourceBrokerConfig config) {
        if (config == CurrentResourceBrokerConfig) {
            return;
        }

        YDB_LOG_INFO("Apply ResourceBroker",
            {"config", config});

        TAutoPtr<TEvResourceBroker::TEvConfigure> configure = new TEvResourceBroker::TEvConfigure();
        configure->Merge = true;

        auto& record = configure->Record;
        record.MutableResourceLimit()->SetMemory(config.LimitBytes);

        for (auto &[name, limitBytes] : config.QueueLimits) {
            auto queue = record.AddQueues();
            queue->SetName(name);
            queue->MutableLimit()->SetMemory(limitBytes);
        }

        Send(MakeResourceBrokerID(), configure.Release());

        CurrentResourceBrokerConfig.emplace(std::move(config));
    }

    TConsumerCounters& GetConsumerCounters(EMemoryConsumerKind consumer) {
        auto it = ConsumerCounters.FindPtr(consumer);
        if (it) {
            return *it;
        }

        return ConsumerCounters.emplace(consumer, TConsumerCounters{
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/Consumption"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/Demand"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/Reclaimable"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/Reservation"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/Limit"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/LimitMin"),
            Counters->GetCounter(TStringBuilder() << "Consumer/" << consumer << "/LimitMax")
        }).first->second;
    }

    void ReportConsumer(
        const TActorContext& ctx,
        const TConsumerState& consumer,
        const TConsumerLimitPlan& plan,
        NKikimrMemory::TMemoryStats& stats)
    {
        YDB_LOG_INFO_CTX(
            ctx, "Consumer state", { "consumerKind", consumer.Kind },
            { "consumption", HumanReadableBytes(consumer.Consumption) },
            { "demand", HumanReadableBytes(consumer.Demand) },
            { "reclaimable", HumanReadableBytes(consumer.Reclaimable) },
            { "limit", HumanReadableBytes(plan.LimitBytes) },
            { "min", HumanReadableBytes(consumer.MinBytes) },
            { "max", HumanReadableBytes(consumer.MaxBytes) });
        auto& counters = GetConsumerCounters(consumer.Kind);
        counters.Consumption->Set(consumer.Consumption);
        counters.Demand->Set(consumer.Demand);
        counters.Reclaimable->Set(consumer.Reclaimable);
        counters.Reservation->Set(plan.ReservationBytes);
        counters.LimitBytes->Set(plan.LimitBytes);
        counters.LimitMinBytes->Set(consumer.MinBytes);
        counters.LimitMaxBytes->Set(consumer.MaxBytes);
        const auto& traits = GetConsumerTraits(consumer.Kind);
        traits.WriteStats(
            stats, consumer, traits.StatsSummed, traits.StatsWithLimit, plan.LimitBytes);
    }

    TConsumerState BuildConsumerState(
        EMemoryConsumerKind kind,
        const TConsumerReport& report,
        ui64 hardLimitBytes) const
    {
        TConsumerState result(kind, report);
        SetLimitBounds(result, hardLimitBytes);
        return result;
    }

    TConsumerState BuildConsumerState(
        EMemoryConsumerKind kind,
        const TConsumerCollection& collection,
        ui64 hardLimitBytes) const
    {
        auto report = collection.GetReport();
        auto result = BuildConsumerState(kind, report.GetTotal(), hardLimitBytes);
        result.CollectionReport = std::move(report);
        return result;
    }

    void SetLimitBounds(TConsumerState& result, ui64 hardLimitBytes) const {
        const auto& traits = GetConsumerTraits(result.Kind);
        result.MinBytes = traits.GetMinBytes(Config, hardLimitBytes);
        result.MaxBytes = traits.GetMaxBytes(Config, hardLimitBytes);
        result.ReduceForSoftPressure = traits.ReduceForSoftPressure;

        if (result.MinBytes > result.MaxBytes) {
            result.MinBytes = result.MaxBytes;
        }
    }

private:
    const TDuration Interval;
    // Kinds fed by event-registered actors; each holds one entry per registrant, keyed by its TActorId
    TMap<EMemoryConsumerKind, TConsumerCollection> Collections;
    TMemoryGrantLedger GrantLedger;
    ui64 RequestOrder = 0;
    std::shared_ptr<TMemTableMemoryConsumersCollection> MemTables;
    const TIntrusiveConstPtr<IProcessMemoryInfoProvider> ProcessMemoryInfoProvider;
    NKikimrConfig::TMemoryControllerConfig Config;
    TResourceBrokerConfig ResourceBrokerSelfConfig;
    const TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TMap<EMemoryConsumerKind, TConsumerCounters> ConsumerCounters;
    std::optional<TResourceBrokerConfig> CurrentResourceBrokerConfig;
};

}

IActor* CreateMemoryController(
        TDuration interval,
        TIntrusiveConstPtr<IProcessMemoryInfoProvider> processMemoryInfoProvider,
        const NKikimrConfig::TMemoryControllerConfig& config,
        const TResourceBrokerConfig& resourceBrokerSelfConfig,
        const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters) {
    return new TMemoryController(
        interval,
        std::move(processMemoryInfoProvider),
        config,
        resourceBrokerSelfConfig,
        GetServiceCounters(counters, "utils")->GetSubgroup("component", "memory_controller"));
}

}
