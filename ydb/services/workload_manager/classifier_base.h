#pragma once

#include "classifier.h"

#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/object.h>

#include <util/string/builder.h>

#include <utility>

namespace NKikimr::NWorkloadManager {

class TClassifierBase {
protected:
    TClassifierBase(TResourcePoolMapPtr resourcePoolMap, TString databaseId, TClassifyContext context);

    bool MatchesMemberName(const std::optional<TString>& target) const;

    template <typename TStore>
    bool TryResolve(const TResourcePoolClassifierConfig& config, TStore& store) const {
        const auto& classifier = config.GetClassifierSettings();
        Y_ABORT_UNLESS(classifier.ResourcePool.has_value(), "ResourcePool must be set for non-Reject classifiers");
        return TryResolve(*classifier.ResourcePool, store, TResolver::Classifier(config.GetName()));
    }

    ///
    /// Resolves pool by id. Always populates `store`.
    /// Returns true if the resolved result is final (stop searching).
    /// Returns false if the caller should try the next rule.
    ///
    /// `mandatoryPool` marks the pool as required (used for shared-reading
    /// queries, which must run in their configured pool or be rejected):
    ///   - a missing pool becomes a NOT_FOUND TReject instead of a soft-resolved
    ///     TResolvedPoolId{PoolId} (which would let the query run elsewhere);
    ///   - an unconstrained pool (no workload service enforcement) is resolved to
    ///     TResolvedPoolId with SkipAdmission instead of TBypass, so the pool id is
    ///     preserved for accounting/observability.
    ///
    template <typename TStore>
    bool TryResolve(const TString& poolId, TStore& store, TResolver resolver, bool mandatoryPool = false) const {
        const auto* poolInfo = FindPool(poolId);

        if (!poolInfo) {
            if (mandatoryPool) {
                store = TReject{
                    .Code = Ydb::StatusIds::NOT_FOUND,
                    .Message = TStringBuilder() << "Resource pool: " << poolId << " not found"
                                                << ", resolved by: " << resolver.ToLogString(),
                    .Resolver = resolver.ToLogString(),
                };
                return true;
            }
            store = TResolvedPoolId{ .PoolId = poolId, .Resolver = std::move(resolver) };
            return false;
        }

        if (!UserHasAccess(*poolInfo, NACLib::DescribeSchema)) {
            store = TReject{ .Code = Ydb::StatusIds::NOT_FOUND,
                .Message = TStringBuilder() << "Resource pool: " << poolId << " not found or you don't have describe permissions"
                                            << ", resolved by: " << resolver.ToLogString(),
                .Resolver = resolver.ToLogString() };
            return false;
        }

        if (!UserHasAccess(*poolInfo, NACLib::SelectRow)) {
            store = TReject{ .Code = Ydb::StatusIds::UNAUTHORIZED,
                .Message = TStringBuilder() << "No access permissions for resource pool: " << poolId
                                            << ", resolved by: " << resolver.ToLogString(),
                .Resolver = resolver.ToLogString() };
            return false;
        }

        if (!poolInfo->Config.IsWorkloadServiceRequired() && !mandatoryPool) {
            store = TBypass{ .Resolver = resolver.ToLogString() };
        } else if (!poolInfo->Config.IsAdmissionRequired()) {
            store = TResolvedPoolId{
                .PoolId = poolId,
                .Resolver = std::move(resolver),
                .SkipAdmission = true,
                .PoolConfig = poolInfo->Config,
            };
        } else {
            store = TResolvedPoolId{ .PoolId = poolId, .Resolver = std::move(resolver) };
        }

        return true;
    }

    const TClassifyContext Context;

private:
    const TResourcePoolEntry* FindPool(const TString& poolId) const;
    bool UserHasAccess(const TResourcePoolEntry& poolEntry, ui32 access) const;

    const TResourcePoolMapPtr ResourcePoolMap;
    const TString DatabaseId;
    mutable std::unordered_map<TString, bool> MemberNameCache;
};

}   // namespace NKikimr::NWorkloadManager
