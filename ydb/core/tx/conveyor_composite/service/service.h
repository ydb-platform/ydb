#pragma once
#include "counters.h"
#include "events.h"

#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>
#include <ydb/core/tx/conveyor_composite/usage/events.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>

#include <ydb/library/accessor/positive_integer.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/signals/owner.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <optional>
#include <queue>
#include <utility>

namespace NKikimr::NConveyorComposite {
class TTasksManager;
class TDistributor: public TActorBootstrapped<TDistributor> {
private:
    using TBase = TActorBootstrapped<TDistributor>;
    NConfig::TConfig Config;
    const TString ConveyorName = "common";
    std::shared_ptr<TTasksManager> Manager;
    TCounters Counters;

    using TFullPoolId = NKqp::NScheduler::NHdrf::TFullPoolId;
    using TSchedulerQueryGroupKey = std::pair<ESpecialTaskCategory, TFullPoolId>;
    struct TSchedulerQueryGroup {
        ui64 SchedulerQueryId;
        ui64 AssignedProcesses = 0;
    };

    // Only the current group accepts new processes. Older groups drain in TQueryRegistry.
    THashMap<TSchedulerQueryGroupKey, TSchedulerQueryGroup> SchedulerQueryGroups;
    THashMap<ui64, TSchedulerQueryGroupKey> SchedulerQueryGroupKeys;

    TSchedulerQueryIdentity ResolveSchedulerQueryIdentity(const TEvExecution::TEvRegisterProcess& event);
    ui64 AssignSchedulerQueryId(ESpecialTaskCategory category, const TFullPoolId& pool, ui64 processId);
    void ForgetSchedulerQueryId(ui64 queryId);

    bool IsUpdateInProcess = false;
    void HandleMain(TEvExecution::TEvNewTask::TPtr& ev);
    void HandleMain(TEvExecution::TEvRegisterProcess::TPtr ev);
    void HandleMain(TEvExecution::TEvUnregisterProcess::TPtr& ev);
    void HandleMain(TEvInternal::TEvTaskProcessedResult::TPtr& ev);
    void HandleMain(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr& ev);
    void HandleMain(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev);
    void HandleMain(NActors::TEvents::TEvUndelivered::TPtr& ev);
    void HandleMain(TEvInternal::TEvRetryConfigSubscription::TPtr& ev);
    void HandleMain(NActors::TEvents::TEvWakeup::TPtr& ev);

    void SubscribeToCompositeConveyorConfig();
    void ScheduleConfigSubscriptionRetry();
    TConclusion<NConfig::TConfig> ParseAndValidateConfig(const NKikimrConfig::TCompositeConveyorConfig& config) const;
    void ReplyConfigNotification(const NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev);
    void TryApplyUpdate();
    void TryReleaseQuery(const TSchedulerQueryIdentity& identity);

public:
    STATEFN(StateMain) {
        //        NActors::TLogContextGuard lGuard = NActors::TLogContextBuilder::Build()("name", ConveyorName)
        //            ("workers", Workers.size())("waiting", Waiting.size())("actor_id", SelfId());
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExecution::TEvNewTask, HandleMain);
            hFunc(TEvInternal::TEvTaskProcessedResult, HandleMain);
            hFunc(TEvExecution::TEvRegisterProcess, HandleMain);
            hFunc(TEvExecution::TEvUnregisterProcess, HandleMain);
            hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, HandleMain);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, HandleMain);
            hFunc(NActors::TEvents::TEvUndelivered, HandleMain);
            hFunc(TEvInternal::TEvRetryConfigSubscription, HandleMain);
            hFunc(NActors::TEvents::TEvWakeup, HandleMain);
            default:
                YDB_LOG_ERROR_COMP(NKikimrServices::TX_CONVEYOR, "",
                    {"problem", "unexpected event for task executor"},
                    {"evType", ev->GetTypeName()});
                break;
        }
    }

    TDistributor(const NConfig::TConfig& config, TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorSignals);

    void Bootstrap();
};

inline NActors::IActor* CreateService(
    const NConfig::TConfig& config, TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorSignals) {
    TServiceOperator::Register(config);
    return new TDistributor(config, conveyorSignals);
}

}   // namespace NKikimr::NConveyorComposite
