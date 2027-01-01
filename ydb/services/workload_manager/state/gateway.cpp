#include "gateway_internal.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/events.h>

namespace NKikimr::NWorkloadManager::NPrivate {

bool TSnapshot::IsResourcePoolsEnabled(const TString& databaseId) const {
    return EnableResourcePools && !databaseId.empty() && (EnableResourcePoolsOnServerless || !IsServerlessDatabaseId(databaseId));
}

void TWorkloadManagerGateway::TrackDatabase(const TString& databaseId) {
    if (databaseId) {
        const auto sender = NActors::TActivationContext::AsActorContext().SelfID;
        NActors::TActivationContext::Send(
            new NActors::IEventHandle(MakeResourcePoolRegistryId(sender.NodeId()), sender, new TEvTrackDatabase(databaseId)));
    }
}

EPoolStatus TWorkloadManagerGateway::CheckPoolExists(
    const TString& databaseId, const TString& poolId, NActors::TActorId replyTo, ui64 cookie, TDuration timeout)
{
    if (!databaseId || !poolId || !replyTo || timeout == TDuration::Zero()) {
        return EPoolStatus::Unavailable;
    }
    const auto deadline = NActors::TActivationContext::Monotonic() + timeout;
    TSnapshotPtr snapshot = Snapshot_;
    if (snapshot) {
        if (!snapshot->IsResourcePoolsEnabled(databaseId)) {
            return EPoolStatus::Unavailable;
        }
        // WLM State only caches previously requested pools. A miss requires a directory lookup.
        if (snapshot->Pools && snapshot->Pools->contains(GetPoolKey(databaseId, poolId))) {
            return EPoolStatus::Ready;
        }
    }

    const auto nodeId = NActors::TActivationContext::AsActorContext().SelfID.NodeId();
    const bool sent = NActors::TActivationContext::Send(
        new NActors::IEventHandle(MakeResourcePoolRegistryId(nodeId), replyTo, new TEvCheckPoolExists(databaseId, poolId, deadline), 0, cookie));
    return sent ? EPoolStatus::Pending : EPoolStatus::Unavailable;
}

TSnapshotPtr TWorkloadManagerGateway::GetSnapshotForClassifier(const TString& databaseId, const TString& poolId) const {
    TSnapshotPtr snapshot = Snapshot_;
    if (!snapshot || !snapshot->IsResourcePoolsEnabled(databaseId)) {
        return {};
    }

    if (poolId && (!snapshot->Pools || !snapshot->Pools->contains(GetPoolKey(databaseId, poolId)))) {
        NActors::TActivationContext::Send(
            NActors::IEventHandle::Create(snapshot->StateActorId, {}, NActors::NewEvent<TEvEnsurePoolSubscribed>(databaseId, poolId)));
    }
    return snapshot;
}

IQueryClassifierPtr TWorkloadManagerGateway::TryCreateQueryClassifier(const TString& databaseId, TClassifyContext context)
{
    auto snapshot = GetSnapshotForClassifier(databaseId, context.PoolId ? context.PoolId : NResourcePool::DEFAULT_POOL_ID);
    if (!snapshot) {
        return nullptr;
    }
    return CreateQueryClassifier(
        snapshot->Pools, TClassifierConfigsView(snapshot->Classifiers, databaseId), databaseId, std::move(context), *AppData());
}

IClassifierPtr TWorkloadManagerGateway::TryCreateBulkUpsertClassifier(const TString& databaseId, TBulkUpsertContext context)
{
    auto snapshot = GetSnapshotForClassifier(databaseId, context.PoolId);
    if (!snapshot) {
        return nullptr;
    }
    return CreateBulkUpsertClassifier(snapshot->Pools, databaseId, std::move(context));
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
