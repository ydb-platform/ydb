#include "context.h"

#include <ydb/core/tx/conveyor_composite/usage/service.h>

namespace NKikimr::NOlap {

void TWritingContext::StartInsertProcess(ui64 schedulerQueryId) {
    YDB_LOG_VERIFY(IsBulk && NoTxWrite && LockId && schedulerQueryId);
    ProcessGuard = std::make_shared<NConveyorComposite::TProcessGuard>(
        NConveyorComposite::TInsertServiceOperator::StartProcess(LockId, schedulerQueryId, *SchedulerPool));
}

void TWritingContext::SendTaskToExecute(const std::shared_ptr<NConveyor::ITask>& task) const {
    if (ProcessGuard) {
        ProcessGuard->SendTaskToExecute(task);
    } else {
        NConveyorComposite::TInsertServiceOperator::SendTaskToExecute(task);
    }
}

}   // namespace NKikimr::NOlap
