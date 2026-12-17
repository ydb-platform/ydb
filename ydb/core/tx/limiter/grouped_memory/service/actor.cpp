#include "actor.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/limiter/grouped_memory/tracing/probes.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>

#include <limits>


namespace NKikimr::NOlap::NGroupedMemoryManager {

LWTRACE_USING(YDB_GROUPED_MEMORY_PROVIDER);

void TMemoryLimiterActor::Bootstrap() {
    TMon* mon = AppData()->Mon;
    if (mon) {
        mon->RegisterActorPage(nullptr, "grouped_memory_limiter_" + Name, "Grouped Memory Limiter: " + Name, false, TActivationContext::ActorSystem(), SelfId());
    }

    NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(YDB_GROUPED_MEMORY_PROVIDER));
    // Config stores a regular bucket's share. Include the background bucket in the same budget.
    const ui64 bucketCount = Config.GetCountBuckets() + (HasBackgroundBucket ? 1 : 0);
    const auto startupShare = [&](std::optional<ui64> perRegularBucket) -> std::optional<ui64> {
        if (!perRegularBucket) {
            return std::nullopt;
        }
        return *perRegularBucket * Config.GetCountBuckets() / bucketCount;
    };
    const auto hard = startupShare(Config.GetHardMemoryLimit());
    const auto soft = startupShare(Config.GetMemoryLimit());
    const auto addManager = [&]() {
        Counters.push_back(std::make_shared<TCounters>(Signals, Name + "_" + ToString(Managers.size())));
        DefaultStages.push_back(std::make_shared<TStageFeatures>("GLOBAL", soft, hard, nullptr, Counters.back()->BuildStageCounters("general"), Config.MakeUnrestrictedSoftBytes(hard)));
        Managers.push_back(std::make_shared<TManager>(SelfId(), Config, Name, Counters.back(), DefaultStages.back()));
    };
    for (ui64 i = 0; i < Config.GetCountBuckets(); i++) {
        LoadQueue.Add(i);
        addManager();
    }
    if (HasBackgroundBucket) {
        addManager();
    }

    ui64 initialLimitBytes = std::numeric_limits<ui64>::max();
    if (const auto hardLimit = Config.GetHardMemoryLimit()) {
        // Config divides the total hard limit into buckets on deserialization.
        const ui64 totalHardLimit = *hardLimit * Config.GetCountBuckets();
        initialLimitBytes = totalHardLimit / HardLimitMultiplier + (totalHardLimit % HardLimitMultiplier != 0);
    }
    Send(NMemory::MakeMemoryControllerId(), new NMemory::TEvConsumerRegister(ConsumerKind, initialLimitBytes, initialLimitBytes));
    Become(&TThis::StateWait);
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvStartTask::TPtr& ev) {
    auto& event = *ev->Get();
    const std::optional<size_t> index = GetManager(event.GetExternalProcessId());
    if (!index) {
        return;
    }
    for (auto&& i : event.GetAllocations()) {
        LWPROBE(StartTask, *index, event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetExternalGroupId(), event.GetStageFeaturesIdx().value_or(std::numeric_limits<ui32>::max()), i->GetIdentifier(), i->GetMemory(), event.GetAllocations().size(), GetLoad(*index));
        Managers[*index]->RegisterAllocation(event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetExternalGroupId(), i,
            event.GetStageFeaturesIdx());
    }
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvFinishTask::TPtr& ev) {
    auto& event = *ev->Get();
    const std::optional<size_t> index = GetManager(event.GetExternalProcessId());
    if (!index) {
        return;
    }
    LWPROBE(FinishTask, *index, event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetAllocationId(), GetLoad(*index));
    Managers[*index]->UnregisterAllocation(event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetAllocationId());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvTaskUpdated::TPtr& ev) {
    auto& event = *ev->Get();
    const std::optional<size_t> index = GetManager(event.GetExternalProcessId());
    if (!index) {
        return;
    }
    LWPROBE(TaskUpdated, *index, event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetAllocationId(), GetLoad(*index));
    Managers[*index]->AllocationUpdated(
        event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetAllocationId(), event.GetVolume());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvFinishGroup::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = ReleaseManager(event.GetExternalProcessId());
    LWPROBE(FinishGroup, index, event.GetExternalProcessId(), event.GetExternalScopeId(), ev->Get()->GetExternalGroupId(), GetLoad(index));
    Managers[index]->UnregisterGroup(event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetExternalGroupId());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvStartGroup::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = AcquireManager(event.GetExternalProcessId());
    LWPROBE(StartGroup, index, event.GetExternalProcessId(), event.GetExternalScopeId(), ev->Get()->GetExternalGroupId(), GetLoad(index));
    Managers[index]->RegisterGroup(event.GetExternalProcessId(), event.GetExternalScopeId(), event.GetExternalGroupId());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvFinishProcess::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = ReleaseManager(event.GetExternalProcessId());
    LWPROBE(FinishProcess, index, event.GetExternalProcessId(), GetLoad(index));
    Managers[index]->UnregisterProcess(event.GetExternalProcessId());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvStartProcess::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = AcquireManager(event.GetExternalProcessId(), event.GetBackground());
    LWPROBE(StartProcess, index, event.GetExternalProcessId(), GetLoad(index));
    for (auto& stage : event.GetStages()) {
        if (!stage) {
            continue;
        }
        stage->AttachOwner(DefaultStages[index]);
        stage->AttachCounters(Counters[index]->BuildStageCounters(stage->GetName()));
    }
    Managers[index]->RegisterProcess(event.GetExternalProcessId(), event.GetStages());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvFinishProcessScope::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = ReleaseManager(event.GetExternalProcessId());
    LWPROBE(FinishProcessScope, index, event.GetExternalProcessId(), event.GetExternalScopeId(), GetLoad(index));
    Managers[index]->UnregisterProcessScope(event.GetExternalProcessId(), event.GetExternalScopeId());
}

void TMemoryLimiterActor::Handle(NEvents::TEvExternal::TEvStartProcessScope::TPtr& ev) {
    auto& event = *ev->Get();
    const size_t index = AcquireManager(event.GetExternalProcessId());
    LWPROBE(StartProcessScope, index, event.GetExternalProcessId(), event.GetExternalScopeId(), GetLoad(index));
    Managers[index]->RegisterProcessScope(event.GetExternalProcessId(), event.GetExternalScopeId());
}

void TMemoryLimiterActor::Handle(NMemory::TEvConsumerRegistered::TPtr& ev) {
    MemoryConsumptionAggregator->SetConsumer(std::move(ev->Get()->Consumer));
    for (size_t i = 0; i < Managers.size(); ++i) {
        Managers[i]->SetMemoryConsumptionUpdateFunction([aggregator = this->MemoryConsumptionAggregator, i](ui64 consumption) {
            aggregator->SetConsumption(i, consumption);
        });
    }
}

void TMemoryLimiterActor::Handle(NMemory::TEvConsumerLimit::TPtr& ev) {
    const ui64 hardLimitBytes = ev->Get()->LimitBytes * HardLimitMultiplier / Managers.size();
    const ui64 limitBytes = hardLimitBytes * NKikimr::NOlap::TGlobalLimits::GroupedMemoryLimiterSoftLimitCoefficient;
    const auto unrestrictedSoft = Config.MakeUnrestrictedSoftBytes(hardLimitBytes);
    for (auto& manager: Managers) {
        manager->UpdateMemoryLimits(limitBytes, hardLimitBytes, unrestrictedSoft);
    }
}

void TMemoryLimiterActor::Handle(NMon::TEvHttpInfo::TPtr& ev) {
    TStringStream html;
    html << "<h2>Common</h2>";
    html << "<b>Name:</b> " << Name << "<br \\>";
    html << "<b>Config:</b> " << Config.DebugString() << "<br \\>";
    html << "<b>Total processes count:</b> " << ProcessMapping.size() << "<br \\>";

    html << "<h2>Load Balancer</h2>";
    for (size_t i = 0; i < Managers.size(); ++i) {
        html << "Manager " << i << ", load " << GetLoad(i) << "<br \\>";
    }

    html << "<h2>Managers</h2>";
    for (size_t i = 0; i < Managers.size(); ++i) {
        html << "<pre>";
        html << "Manager " << i << ", " << Managers[i]->DebugString();
        html << "</pre>";
    }

    Send(ev->Sender, new NMon::TEvHttpInfoRes(html.Str()));
}

size_t TMemoryLimiterActor::AcquireManager(ui64 externalProcessId, const bool background) {
    auto it = ProcessMapping.find(externalProcessId);
    if (it == ProcessMapping.end()) {
        size_t index;
        if (background && HasBackgroundBucket) {
            index = Managers.size() - 1;
            ++BackgroundLoad;
        } else {
            index = LoadQueue.Top();
            LoadQueue.ChangeLoad(index, +1);
        }
        auto& stats = ProcessMapping[externalProcessId];
        stats.Counter++;
        stats.ManagerIndex = index;
        return index;
    }

    auto& stats = it->second;
    stats.Counter++;
    return stats.ManagerIndex;
}

size_t TMemoryLimiterActor::ReleaseManager(ui64 externalProcessId) {
    auto it = ProcessMapping.find(externalProcessId);
    YDB_LOG_VERIFY(it != ProcessMapping.end());
    size_t id = it->second.ManagerIndex;
    it->second.Counter--;
    if (it->second.Counter == 0) {
        if (IsBackgroundManager(id)) {
            --BackgroundLoad;
        } else {
            LoadQueue.ChangeLoad(id, -1);
        }
        ProcessMapping.erase(it);
    }
    return id;
}

std::optional<size_t> TMemoryLimiterActor::GetManager(ui64 externalProcessId) {
    auto it = ProcessMapping.find(externalProcessId);
    return it != ProcessMapping.end() ? std::optional(it->second.ManagerIndex) : std::nullopt;
}

bool TMemoryLimiterActor::IsBackgroundManager(const size_t index) const {
    return HasBackgroundBucket && index + 1 == Managers.size();
}

i64 TMemoryLimiterActor::GetLoad(const size_t index) const {
    return IsBackgroundManager(index) ? BackgroundLoad : LoadQueue.GetLoad(index);
}



}   // namespace NKikimr::NOlap::NGroupedMemoryManager
