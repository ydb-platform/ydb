// The real compute scheduler driven by a simulation: the clock, the random delays and the wake-ups of the tasks
// come from the simulation - no actor system. Shared by main.cpp (the line protocol on stdin/stdout) and api.cpp
// (the same scheduler linked into the caller's process).
#pragma once

#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_memory.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/kqp/runtime/scheduler/tree/snapshot.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/monotonic_provider.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/stream/input.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

#include <algorithm>
#include <cmath>

namespace NKikimr::NKqp::NSimulator {

using namespace NKikimr::NKqp;
using namespace NKikimr::NKqp::NScheduler;

// hardcoded from ydb/core/protos/table_service_config.proto
constexpr TDelayParams kDelayParams{
    .MaxDelay = TDuration::MicroSeconds(3'000'000),
    .MinDelay = TDuration::MicroSeconds(10),
    .AttemptBonus = TDuration::MicroSeconds(5),
    .MaxRandomDelay = TDuration::MicroSeconds(100),
};

const TString kDatabaseId = "/sim";

// Not zero: the period of the first snapshot is counted from the start
const TMonotonic kStart = TMonotonic::Seconds(1);

// The clock which moves only when the simulation moves it
class TManualTimeProvider : public NMonotonic::IMonotonicTimeProvider {
public:
    TMonotonic Now() override {
        return Current;
    }

    void Set(TMonotonic now) {
        Y_ENSURE(now >= Current, "The clock goes back: " << now.MicroSeconds() << " < " << Current.MicroSeconds());
        Current = now;
    }

private:
    TMonotonic Current = kStart;
};

class TSimulator {
public:
    explicit TSimulator(ui64 seed)
        : Clock(MakeIntrusive<TManualTimeProvider>())
        , Random(CreateDeterministicRandomProvider(seed))
        , Scheduler(MakeIntrusive<NMonitoring::TDynamicCounters>(), NScheduler::TOptions{
            .DelayParams = kDelayParams,
            .TimeProvider = Clock,
        })
    {}

    ~TSimulator() {
        StopTasks();
    }

    // Returns false on quit
    bool Handle(const TString& line, TStringBuilder& reply) {
        const auto args = StringSplitter(line).Split(' ').SkipEmpty().ToList<TString>();
        if (args.empty()) {
            reply << "error empty command";
            return true;
        }

        const auto& cmd = args[0];
        const auto arg = [&](size_t i) -> const TString& {
            Y_ENSURE(i < args.size(), "Not enough arguments for " << cmd);
            return args[i];
        };
        const auto num = [&](size_t i) {
            return FromString<i64>(arg(i));
        };
        const auto nonNegative = [&](size_t i, const char* name) {
            const auto value = num(i);
            Y_ENSURE(value >= 0, name << " must be nonnegative");
            return static_cast<ui64>(value);
        };

        const auto formatLimit = [](ui64 value) -> TString {
            return value == NHdrf::Infinity() ? TString("-1") : ToString(value);
        };

        if (cmd == "quit") {
            StopTasks();
            return false;
        } else if (cmd == "limits") {
            auto config = Scheduler.GetStaticTree()->Clone();
            config->TotalCpuLimit = num(1);
            config->TotalMemoryLimit = num(2);
            Scheduler.UpdateConfiguration(std::move(config));
            reply << "ok";
        } else if (cmd == "pool") {
            NHdrf::TStaticAttributes attrs;
            if (const auto bytes = num(2); bytes >= 0) {
                attrs.MemoryLimit = bytes;
            }
            if (args.size() > 3) {
                const auto weight = FromString<double>(arg(3));
                Y_ENSURE(std::isfinite(weight) && weight > 0, "Weight must be finite and positive");
                attrs.Weight = weight;
            }
            if (args.size() > 4) {
                if (const auto cpuLimit = num(4); cpuLimit >= 0) {
                    attrs.CpuLimit = cpuLimit;
                }
            }
            if (args.size() > 5) {
                attrs.CpuGuarantee = nonNegative(5, "CpuGuarantee");
            }
            auto config = Scheduler.GetStaticTree()->Clone();
            config->GetOrCreateDatabase(kDatabaseId).GetOrCreatePool(arg(1)).SetAttributes(attrs);
            Scheduler.UpdateConfiguration(std::move(config));
            Y_ENSURE(Scheduler.GetReadQuery(kDatabaseId, arg(1)), "Unable to initialize pool " << arg(1));
            if (arg(1) == NResourcePool::DEFAULT_POOL_ID) {
                DefaultPool = Scheduler.GetOrCreateMemoryPool(kDatabaseId, arg(1)).get();
            }
            if (std::ranges::find(Pools, arg(1)) == Pools.end()) {
                Pools.push_back(arg(1));
            }
            reply << "ok";
        } else if (cmd == "query") {
            const auto qid = num(1);
            Y_ENSURE(!Memories.contains(qid), "Query already exists " << qid);
            const auto elasticPercent = FromString<double>(arg(3));
            Y_ENSURE(std::isfinite(elasticPercent) && elasticPercent >= 0 && elasticPercent <= 100,
                "Elastic percent must be between 0 and 100");
            const ui64 initialDemand = args.size() > 4 ? nonNegative(4, "InitialDemand") : 0;
            if (arg(2) == NResourcePool::DEFAULT_POOL_ID) {
                DefaultPool = Scheduler.GetOrCreateMemoryPool(kDatabaseId, arg(2)).get();
            }
            (void)elasticPercent;
            auto [query, initialMemory] = Scheduler.AddOrUpdateQuery(kDatabaseId, arg(2), qid, initialDemand);
            Memories[qid] = TMemoryEntry{
                .Memory = std::make_shared<TSchedulableMemory>(query),
                .InitialMemory = std::move(initialMemory),
                .Pool = query->GetParent(),
            };
            Queries[qid] = query;
            if (std::ranges::find(Pools, arg(2)) == Pools.end()) {
                Pools.push_back(arg(2));
            }
            reply << "ok";
        } else if (cmd == "default_mem") {
            const auto qid = num(1);
            Y_ENSURE(!Memories.contains(qid), "Memory consumer already exists " << qid);
            const auto elasticPercent = FromString<double>(arg(2));
            Y_ENSURE(std::isfinite(elasticPercent) && elasticPercent >= 0 && elasticPercent <= 100,
                "Elastic percent must be between 0 and 100");
            (void)elasticPercent;
            const TString defaultPoolId(NResourcePool::DEFAULT_POOL_ID);
            auto pool = Scheduler.GetOrCreateMemoryPool(kDatabaseId, defaultPoolId);
            DefaultPool = pool.get();
            Memories[qid] = TMemoryEntry{
                .Memory = std::make_shared<TSchedulableMemory>(pool),
                .Pool = pool.get(),
            };
            if (std::ranges::find(Pools, defaultPoolId) == Pools.end()) {
                Pools.push_back(defaultPoolId);
            }
            reply << "ok";
        } else if (cmd == "query_end") {
            const auto qid = num(1);
            if (const auto memIt = Memories.find(qid); memIt != Memories.end()) {
                StopTasksForQuery(qid);
                if (const ui64 bytes = memIt->second.Usage) {
                    FreeEntryMemory(memIt->second, bytes);
                }
                Memories.erase(memIt);
                if (const auto queryIt = Queries.find(qid); queryIt != Queries.end()) {
                    Queries.erase(queryIt);
                    Scheduler.RemoveQuery(qid, /* isForceRemove = */ true);
                }
            }
            reply << "ok";
        } else if (cmd == "task") {
            const auto tid = num(1);
            const auto qid = num(2);
            Y_ENSURE(!Tasks.contains(tid), "Task already exists " << tid);
            auto task = std::make_unique<TSchedulableBase>(TSchedulableOptions{
                .Query = GetQuery(qid),
                .IsSchedulable = true,
                .TimeProvider = Clock,
                .Random = [this] { return Random->GenRand(); },
            });
            task->RegisterForResume([this, tid] {
                Woken.push_back(tid);
            });
            Tasks[tid] = TTaskEntry{.QueryId = qid, .Task = std::move(task)};
            reply << "ok";
        } else if (cmd == "task_end") {
            const auto tid = num(1);
            auto& task = GetTask(tid);
            if (task.IsExecuting() || task.IsThrottled()) {
                task.StopExecution();
            }
            Tasks.erase(tid);
            reply << "ok";
        } else if (cmd == "at") {
            Clock->Set(kStart + TDuration::MicroSeconds(nonNegative(1, "Timestamp")));
            reply << "ok";
        } else if (cmd == "start") {
            if (const auto delay = GetTask(num(1)).TryStartExecution(Clock->Now())) {
                reply << "delay " << delay->MicroSeconds();
            } else {
                reply << "ok";
            }
        } else if (cmd == "stop") {
            GetTask(num(1)).StopExecution();
            reply << "ok";
        } else if (cmd == "resumed") {
            GetTask(num(1)).NotifyResumed(num(2) != 0);
            reply << "ok";
        } else if (cmd == "mem") {
            const auto qid = num(1);
            const auto bytes = nonNegative(2, "Bytes");
            const bool optional = num(3) != 0;
            auto& entry = GetMemoryEntry(qid);
            const bool ok = entry.Memory->TryIncreaseUsage(bytes, optional);
            if (ok) {
                entry.Usage += bytes;
                if (optional) {
                    entry.ElasticUsage += bytes;
                }
            }
            reply << (ok ? "ok" : "no");
        } else if (cmd == "force_mem") {
            const auto qid = num(1);
            const auto bytes = nonNegative(2, "Bytes");
            auto& entry = GetMemoryEntry(qid);
            entry.Memory->IncreaseUsage(bytes);
            entry.Usage += bytes;
            reply << "ok";
        } else if (cmd == "demand") {
            const auto qid = num(1);
            const auto bytes = nonNegative(2, "Demand");
            auto& entry = GetMemoryEntry(qid);
            if (bytes >= entry.Demand) {
                entry.Memory->IncreaseDemand(bytes - entry.Demand);
            } else {
                entry.Memory->DecreaseDemand(entry.Demand - bytes);
            }
            entry.InitialMemory.reset();
            entry.Demand = bytes;
            reply << "ok";
        } else if (cmd == "free") {
            const auto qid = num(1);
            const auto bytes = nonNegative(2, "Bytes");
            auto& entry = GetMemoryEntry(qid);
            Y_ENSURE(bytes <= entry.Usage, "Cannot free " << bytes << " bytes: query holds " << entry.Usage);
            FreeEntryMemory(entry, bytes);
            reply << "ok";
        } else if (cmd == "avail") {
            reply << GetMemoryEntry(num(1)).Memory->GetAvailability();
        } else if (cmd == "update") {
            LastSnapshot = Scheduler.UpdateFairShare();
            reply << "ok";
        } else if (cmd == "state") {
            reply << "ok";
            const auto database = LastSnapshot ? LastSnapshot->GetDatabase(kDatabaseId) : nullptr;
            for (const auto& poolId : Pools) {
                const auto pool = database
                    ? std::static_pointer_cast<NHdrf::NSnapshot::TPool>(database->GetPool(poolId))
                    : nullptr;
                if (pool) {
                    reply << " " << poolId << ":" << pool->CpuFairShare << ":" << pool->AllMemoryFairShare << ":" << pool->AllMemoryUsage;
                }
            }
        } else if (cmd == "state_full") {
            const auto database = LastSnapshot ? LastSnapshot->GetDatabase(kDatabaseId) : nullptr;
            const ui64 defaultUsage = DefaultPool ? ui64(DefaultPool->AllMemoryUsage) : 0;
            reply << "ok root:" << formatLimit(Scheduler.GetTotalMemoryLimit())
                  << ":" << Scheduler.GetTotalMemoryUsage()
                  << ":" << Scheduler.GetTotalMemoryDemand()
                  << ":" << defaultUsage;
            for (const auto& poolId : Pools) {
                const auto pool = database
                    ? std::static_pointer_cast<NHdrf::NSnapshot::TPool>(database->GetPool(poolId))
                    : nullptr;
                if (pool) {
                    const auto origin = pool->Origin.lock();
                    const ui64 liveShare = origin ? ui64(origin->AllMemoryFairShare) : NHdrf::Infinity();
                    const ui64 liveUsage = origin ? ui64(origin->AllMemoryUsage) : pool->AllMemoryUsage;
                    reply << " " << poolId
                          << ":" << pool->CpuFairShare
                          << ":" << formatLimit(pool->AllMemoryFairShare)
                          << ":" << formatLimit(pool->AllMemoryStartShare)
                          << ":" << formatLimit(liveShare)
                          << ":" << liveUsage
                          << ":" << pool->AllMemoryDemand;
                }
            }
        } else if (cmd == "qstate") {
            reply << "ok";
            TVector<i64> qids;
            qids.reserve(Memories.size());
            for (const auto& [qid, _] : Memories) {
                qids.push_back(qid);
            }
            std::ranges::sort(qids);
            for (const auto qid : qids) {
                const auto& entry = Memories.at(qid);
                const auto queryIt = Queries.find(qid);
                const TString& poolId = std::get<NHdrf::TPoolId>(entry.Pool->GetId());
                const ui64 parentShare = entry.Pool->AllMemoryFairShare;
                const ui64 queryShare = queryIt != Queries.end() ? ui64(queryIt->second->AllMemoryFairShare) : parentShare;
                const ui64 liveDemand = queryIt != Queries.end()
                    ? ui64(queryIt->second->AllMemoryDemand)
                    : entry.Demand;
                reply << " " << qid
                      << ":" << poolId
                      << ":" << formatLimit(queryShare)
                      << ":" << formatLimit(parentShare)
                      << ":" << entry.Usage
                      << ":" << liveDemand
                      << ":" << entry.Memory->GetAvailability();
            }
        } else {
            reply << "error unknown command " << cmd;
        }

        return true;
    }

    void AppendWoken(TStringBuilder& reply) {
        if (Woken.empty()) {
            return;
        }
        reply << " |";
        for (const auto tid : Woken) {
            reply << " " << tid;
        }
        Woken.clear();
    }

private:
    void StopTasks() {
        // Cancel waiting tasks first so releasing CPU slots does not queue wake-ups during shutdown.
        for (auto& [_, entry] : Tasks) {
            if (entry.Task->IsThrottled()) {
                entry.Task->StopExecution();
            }
        }
        for (auto& [_, entry] : Tasks) {
            if (entry.Task->IsExecuting()) {
                entry.Task->StopExecution();
            }
        }
    }

    void StopTasksForQuery(i64 qid) {
        // Cancel waiting tasks of this query first so releasing its CPU slots wakes other queries, not itself.
        for (auto& [_, entry] : Tasks) {
            if (entry.QueryId == qid && entry.Task->IsThrottled()) {
                entry.Task->StopExecution();
            }
        }
        for (auto& [_, entry] : Tasks) {
            if (entry.QueryId == qid && entry.Task->IsExecuting()) {
                entry.Task->StopExecution();
            }
        }
        for (auto it = Tasks.begin(); it != Tasks.end(); ) {
            if (it->second.QueryId == qid) {
                Tasks.erase(it++);
            } else {
                ++it;
            }
        }
    }

    NHdrf::NDynamic::TQueryPtr GetQuery(i64 qid) const {
        const auto it = Queries.find(qid);
        Y_ENSURE(it != Queries.end(), "Unknown query " << qid);
        return it->second;
    }

    struct TMemoryEntry {
        TSchedulableMemoryPtr Memory;
        TSchedulableMemoryPtr InitialMemory;
        NHdrf::NDynamic::TPool* Pool = nullptr;
        ui64 Usage = 0;
        ui64 ElasticUsage = 0;
        ui64 Demand = 0;
    };

    static void FreeEntryMemory(TMemoryEntry& entry, ui64 bytes) {
        const ui64 elasticBytes = Min(bytes, entry.ElasticUsage);
        if (elasticBytes) {
            entry.Memory->DecreaseUsage(elasticBytes, true);
            entry.ElasticUsage -= elasticBytes;
        }
        if (const ui64 mandatoryBytes = bytes - elasticBytes) {
            entry.Memory->DecreaseUsage(mandatoryBytes, false);
        }
        entry.Usage -= bytes;
    }

    TMemoryEntry& GetMemoryEntry(i64 qid) {
        const auto it = Memories.find(qid);
        Y_ENSURE(it != Memories.end(), "Unknown query " << qid);
        return it->second;
    }

    TSchedulableBase& GetTask(i64 tid) const {
        const auto it = Tasks.find(tid);
        Y_ENSURE(it != Tasks.end(), "Unknown task " << tid);
        return *it->second.Task;
    }

private:
    struct TTaskEntry {
        i64 QueryId = 0;
        std::unique_ptr<TSchedulableBase> Task;
    };

    const TIntrusivePtr<TManualTimeProvider> Clock;
    const TIntrusivePtr<IRandomProvider> Random;
    TComputeScheduler Scheduler;
    NHdrf::NSnapshot::TRootPtr LastSnapshot;

    NHdrf::NDynamic::TPool* DefaultPool = nullptr;
    TVector<TString> Pools;
    THashMap<i64, NHdrf::NDynamic::TQueryPtr> Queries;
    THashMap<i64, TMemoryEntry> Memories;
    TVector<i64> Woken;
    THashMap<i64, TTaskEntry> Tasks;
};

}  // namespace NKikimr::NKqp::NSimulator
