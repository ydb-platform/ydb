#include "common.h"
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>
#include "events.h"

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/log.h>

namespace NKikimr::NConveyorComposite {

TString GetScopeId(const std::optional<NKqp::NScheduler::NHdrf::TFullPoolId>& pool, const TCPULimitsConfig& cpuLimits) {
    // Conveyor isolates scopes by task category. Separate resource pools within each category.
    if (pool && cpuLimits.GetCPUGroupThreadsLimitOptional()) {
        return pool->DatabaseId + "/" + pool->PoolId;
    }
    return cpuLimits.GetCPUGroupNameDef(NResourcePool::DEFAULT_POOL_ID);
}

bool TProcessGuard::SendTaskToExecute(const std::shared_ptr<ITask>& task) const {
    YDB_LOG_VERIFY(!Finished);
    if (ServiceActorId && NActors::TlsActivationContext) {
        auto& context = NActors::TActorContext::AsActorContext();
        context.Send(*ServiceActorId, new TEvExecution::TEvNewTask(task, Category, InternalProcessId));
        return true;
    } else {
        task->Execute(nullptr, task);
        return false;
    }
}

void TProcessGuard::Finish() {
    YDB_LOG_VERIFY(!Finished);
    Finished = true;
    if (ServiceActorId && NActors::TlsActivationContext) {
        auto& context = NActors::TActorContext::AsActorContext();
        context.Send(*ServiceActorId, new TEvExecution::TEvUnregisterProcess(Category, InternalProcessId));
    }
}

TProcessGuard::TProcessGuard(const ESpecialTaskCategory category, const TString& scopeId, const ui64 externalProcessId,
    const TCPULimitsConfig& cpuLimits, const std::optional<NActors::TActorId>& actorId,
    const std::optional<ui64> txId, const std::optional<NKqp::NScheduler::NHdrf::TFullPoolId>& schedulerPool)
    : Category(category)
    , ScopeId(scopeId)
    , ExternalProcessId(externalProcessId)
    , ServiceActorId(actorId) {
    if (ServiceActorId) {
        NActors::TActorContext::AsActorContext().Send(
            *ServiceActorId,
            new NConveyorComposite::TEvExecution::TEvRegisterProcess(cpuLimits, category, scopeId, InternalProcessId, txId, schedulerPool));
    }
}

}   // namespace NKikimr::NConveyorComposite
