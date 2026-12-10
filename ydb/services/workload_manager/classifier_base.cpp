#include "classifier_base.h"

#include <ydb/services/workload_manager/common/helpers.h>

#include <util/generic/is_in.h>
#include <util/generic/mapfindptr.h>

namespace NKikimr::NWorkloadManager {

TClassifierBase::TClassifierBase(TResourcePoolMapPtr resourcePoolMap, TString databaseId, TClassifyContext context)
    : Context(std::move(context))
    , ResourcePoolMap(std::move(resourcePoolMap))
    , DatabaseId(std::move(databaseId))
{
}

const TResourcePoolEntry* TClassifierBase::FindPool(const TString& poolId) const {
    if (!ResourcePoolMap) {
        return nullptr;
    }

    return MapFindPtr(*ResourcePoolMap, GetPoolKey(DatabaseId, poolId));
}

bool TClassifierBase::UserHasAccess(const TResourcePoolEntry& poolEntry, ui32 access) const {
    if (!Context.UserToken || Context.UserToken->GetSerializedToken().empty()) {
        return true;
    }

    if (!poolEntry.SecurityObject) {
        return true;
    }

    return poolEntry.SecurityObject->CheckAccess(access, *Context.UserToken);
}

bool TClassifierBase::MatchesMemberName(const std::optional<TString>& target) const {
    if (!target) {
        return true;
    }

    // Check anonymous user
    if (!Context.UserToken) {
        return *target == NACLib::TSID();
    }

    auto [it, inserted] = MemberNameCache.emplace(*target, false);

    if (!inserted) {
        return it->second;
    }

    bool found = false;

    // Check UserSID only for non-system users.
    if (!Context.UserToken->IsSystemUser()) {
        found = *target == Context.UserToken->GetUserSID();
    }

    // Check GroupSID for all users
    if (!found) {
        found = IsIn(Context.UserToken->GetGroupSIDs(), *target);
    }

    return it->second = found;
}

}   // namespace NKikimr::NWorkloadManager
