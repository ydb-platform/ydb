#pragma once
#include "counters.h"
#include "manager.h"

#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/config.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/events.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NOlap::NGroupedMemoryManager {

namespace {

template<class T>
class TLoadQueue {
    using TLoad = i64;
    std::map<TLoad, std::set<T>> Load;
    std::map<T, TLoad> Items;

public:
    void Add(const T& item) {
        Load[0].emplace(item);
        Items[item] = 0;
    }

    const T& Top() {
        auto loadLevelIt = Load.begin();
        YDB_LOG_VERIFY(loadLevelIt != Load.end(),
            {"error", "Load queue is empty. Please add at least one element to load queue"});
        return *loadLevelIt->second.begin();
    }

    void ChangeLoad(const T& item, i64 delta) {
        if (delta == 0) {
            return;
        }
        auto it = Items.find(item);
        YDB_LOG_VERIFY(it != Items.end(),
            {"error", "Load item is not found"});
        TLoad& load = it->second;
        auto loadLevelIt = Load.find(load);
        loadLevelIt->second.erase(item);
        if (loadLevelIt->second.empty()) {
            Load.erase(loadLevelIt);
        }
        load += delta;
        Load[load].emplace(item);
    }

    TLoad GetLoad(const T& item) const {
        auto it = Items.find(item);
        YDB_LOG_VERIFY(it != Items.end(),
            {"error", "Load item is not found"});
        return it->second;
    }
};

class TMemoryConsumptionAggregator: public TThrRefBase {
public:
    TMemoryConsumptionAggregator(size_t managersCount)
        : ManagerConsumption(managersCount) {
    }

    void SetConsumer(TIntrusivePtr<NKikimr::NMemory::IMemoryConsumer> consumer) {
        std::lock_guard lock(Mutex);
        Consumer = std::move(consumer);
    }

    void SetConsumption(size_t managerIndex, ui64 newConsumption) {
        std::lock_guard lock(Mutex);
        YDB_LOG_VERIFY(managerIndex < ManagerConsumption.size(),
            {"error", "Manager index is out of range"},
            {"index", managerIndex},
            {"managersCount", ManagerConsumption.size()});

        auto& managerConsumption = ManagerConsumption[managerIndex];
        YDB_LOG_VERIFY(managerConsumption <= TotalConsumption,
            {"error", "Manager consumption is more than total consumption"},
            {"managerConsumption", managerConsumption},
            {"totalConsumption", TotalConsumption});

        TotalConsumption -= managerConsumption;
        TotalConsumption += newConsumption;

        managerConsumption = newConsumption;

        if (Consumer) {
            Consumer->SetConsumption(TotalConsumption);
        }
    }

private:
    std::mutex Mutex;
    ui64 TotalConsumption = 0;
    TVector<ui64> ManagerConsumption;
    TIntrusivePtr<NKikimr::NMemory::IMemoryConsumer> Consumer;
};
}

class TManager;
class TMemoryLimiterActor: public NActors::TActorBootstrapped<TMemoryLimiterActor> {
private:
    TVector<std::shared_ptr<TManager>> Managers;
    TLoadQueue<size_t> LoadQueue;
    struct TProcessStats {
        size_t ManagerIndex = 0;
        int Counter = 0;
    };
    TMap<ui64, TProcessStats> ProcessMapping;

    const TConfig Config;
    const TString Name;
    const TIntrusivePtr<::NMonitoring::TDynamicCounters> Signals;
    TVector<std::shared_ptr<TCounters>> Counters;
    TVector<std::shared_ptr<TStageFeatures>> DefaultStages;
    const NMemory::EMemoryConsumerKind ConsumerKind;
    const ui64 HardLimitMultiplier;
    // Background processes go to the extra manager after the regular buckets and are not balanced by LoadQueue.
    const bool HasBackgroundBucket;
    i64 BackgroundLoad = 0;
    TIntrusivePtr<TMemoryConsumptionAggregator> MemoryConsumptionAggregator;

public:
    TMemoryLimiterActor(const TConfig& config, const TString& name, TIntrusivePtr<::NMonitoring::TDynamicCounters> signals,
        const NMemory::EMemoryConsumerKind consumerKind, ui64 hardLimitMultiplier, const bool hasBackgroundBucket = false)
        : Config(config)
        , Name(name)
        , Signals(signals)
        , ConsumerKind(consumerKind)
        , HardLimitMultiplier(hardLimitMultiplier)
        , HasBackgroundBucket(hasBackgroundBucket)
        , MemoryConsumptionAggregator(new TMemoryConsumptionAggregator(Config.GetCountBuckets() + (HasBackgroundBucket ? 1 : 0))) {
    }

    void Handle(NEvents::TEvExternal::TEvStartTask::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvFinishTask::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvTaskUpdated::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvStartGroup::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvFinishGroup::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvStartProcess::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvFinishProcess::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvStartProcessScope::TPtr& ev);
    void Handle(NEvents::TEvExternal::TEvFinishProcessScope::TPtr& ev);
    void Handle(NMemory::TEvConsumerRegistered::TPtr& ev);
    void Handle(NMemory::TEvConsumerLimit::TPtr& ev);
    void Handle(NMon::TEvHttpInfo::TPtr& ev);

    void Bootstrap();

    STFUNC(StateWait) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NEvents::TEvExternal::TEvStartTask, Handle);
            hFunc(NEvents::TEvExternal::TEvFinishTask, Handle);
            hFunc(NEvents::TEvExternal::TEvTaskUpdated, Handle);
            hFunc(NEvents::TEvExternal::TEvStartGroup, Handle);
            hFunc(NEvents::TEvExternal::TEvFinishGroup, Handle);
            hFunc(NEvents::TEvExternal::TEvStartProcess, Handle);
            hFunc(NEvents::TEvExternal::TEvFinishProcess, Handle);
            hFunc(NEvents::TEvExternal::TEvStartProcessScope, Handle);
            hFunc(NEvents::TEvExternal::TEvFinishProcessScope, Handle);
            hFunc(NMemory::TEvConsumerRegistered, Handle);
            hFunc(NMemory::TEvConsumerLimit, Handle);
            hFunc(NMon::TEvHttpInfo, Handle);
            default:
                YDB_LOG_VERIFY(false,
                    {"evType", ev->GetTypeName()});
        }
    }
private:
    size_t AcquireManager(ui64 externalProcessId, const bool background = false);
    size_t ReleaseManager(ui64 externalProcessId);
    std::optional<size_t> GetManager(ui64 externalProcessId);
    bool IsBackgroundManager(const size_t index) const;
    i64 GetLoad(const size_t index) const;
};

}   // namespace NKikimr::NOlap::NGroupedMemoryManager
