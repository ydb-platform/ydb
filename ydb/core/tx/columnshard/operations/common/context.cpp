#include "context.h"

#include <ydb/core/tx/conveyor_composite/usage/service.h>

namespace NKikimr::NOlap {

TString TWritingContext::GetScopeId() const {
    // Conveyor already isolates scopes by task category. Separate resource pools within the category.
    return SchedulerPool->DatabaseId + "/" + SchedulerPool->PoolId;
}

NConveyorComposite::TCPULimitsConfig TWritingContext::GetCpuLimit() const {
    // The CPU scheduler handles throttling. Match the DEFAULT scope's high in-flight limit
    // to avoid additional throttling in Conveyor.
    return NConveyorComposite::TCPULimitsConfig(1000);
}

void TWritingContext::CreateProcessGuard(const TOperationWriteId writeId) {
    YDB_LOG_ENSURE(SchedulerPool);
    // WriteId identifies a single write operation within this ColumnShard.
    ProcessGuard.emplace(
        NConveyorComposite::TInsertServiceOperator::StartProcess(static_cast<ui64>(writeId), GetScopeId(), GetCpuLimit(), *SchedulerPool));
}

void TWritingContext::SendTaskToExecute(const std::shared_ptr<NConveyor::ITask>& task) const {
    if (ProcessGuard) {
        ProcessGuard->SendTaskToExecute(task);
    } else {
        NConveyorComposite::TInsertServiceOperator::SendTaskToExecute(task);
    }
}

}   // namespace NKikimr::NOlap
