#include "abstract.h"

namespace NKikimr::NColumnShard {

bool TBaseEvWriteTransactionOperator::IsForTable(const TColumnShard& owner, const TSchemeShardLocalPathId pathId) const {
    const auto* lock = owner.GetOperationsManager().GetLockOptional(LockId);
    if (!lock) {
        return false;
    }
    for (const auto& operation : lock->GetWriteOperations()) {
        if (operation->GetPathId().GetSchemeShardLocalPathId() == pathId) {
            return true;
        }
    }
    for (const auto& event : lock->GetEvents()) {
        if (event.GetObjectVerified().GetPathId().GetSchemeShardLocalPathId() == pathId) {
            return true;
        }
    }
    return false;
}

}   // namespace NKikimr::NColumnShard
