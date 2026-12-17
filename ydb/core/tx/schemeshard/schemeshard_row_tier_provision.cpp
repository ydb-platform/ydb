#include "schemeshard_row_tier_provision.h"
#include "schemeshard.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NSchemeShard {
namespace {

using TRequest = NKikimrBlobStorage::TConfigRequest;
using TResponse = NKikimrBlobStorage::TConfigResponse;
using TGroupState = NKikimrBlobStorage::EVirtualGroupState;

void AddStorage(TRequest& request, const TRowTierStorage& route, ui64 boxId) {
    // Hive selects by pool name. No physical groups or other destinations may
    // share this pool. Define the pool and allocate its group atomically.
    auto* pool = request.AddCommand()->MutableDefineStoragePool();
    pool->SetBoxId(boxId);
    pool->SetName(route.PoolName);
    pool->SetKind(route.PoolName);
    pool->SetErasureSpecies("none");
    pool->SetVDiskKind("Default");

    auto* group = request.AddCommand()->MutableAllocateVirtualGroup();
    group->SetName(route.GroupName);
    group->SetStoragePoolName(route.PoolName);
    // Let the controller validate the pools and resolve the tablet's object
    // domain and Hive for both the root database and tenants.
    group->SetDatabase(route.Database);
    for (auto kind : {NKikimrBlobDepot::TChannelKind::System, NKikimrBlobDepot::TChannelKind::Data}) {
        auto* profile = group->AddChannelProfiles();
        profile->SetStoragePoolName(route.HotPoolName);
        profile->SetChannelKind(kind);
        profile->SetCount(2);
    }
    auto* s3 = group->MutableS3BackendSettings();
    s3->MutableSettings()->CopyFrom(route.Settings);
    s3->MutableSyncMode();
}

class TRowTierProvisioner final : public TActorBootstrapped<TRowTierProvisioner> {
    const TVector<TRowTierStorage> Routes;
    std::unique_ptr<IEventHandle> Request;
    const TActorId SchemeShard;
    TActorId Pipe;
    ui64 Cookie = 0;
    bool Creating = false;

    void Finish(const TString& error) {
        NTabletPipe::CloseAndForgetClient(SelfId(), Pipe);
        Request->Get<TEvSchemeShard::TEvModifySchemeTransaction>()->RowTierProvisioningError = error;
        TActivationContext::Send(IEventHandle::Forward(std::move(Request), SchemeShard));
        PassAway();
    }

    void SendRequest(THolder<TEvBlobStorage::TEvControllerConfigRequest> request, bool creating) {
        if (!Pipe) {
            Pipe = Register(NTabletPipe::CreateClient(SelfId(), MakeBSControllerID()));
        }
        Creating = creating;
        NTabletPipe::SendData(SelfId(), Pipe, request.Release(), ++Cookie);
        // A missing reply may mean the controller committed a change. Always
        // read its state before attempting another allocation.
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup(Cookie));
    }

    void Inspect() {
        auto request = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
        auto& config = *request->Record.MutableRequest();
        auto* pools = config.AddCommand()->MutableReadStoragePool();
        pools->SetBoxId(Max<ui64>());
        for (const auto& route : Routes) {
            pools->AddName(route.HotPoolName);
            pools->AddName(route.PoolName);
        }
        auto* query = config.AddCommand()->MutableQueryBaseConfig();
        query->SetVirtualGroupsOnly(true);
        query->SetSuppressPDisks(true);
        query->SetSuppressVSlots(true);
        query->SetSuppressNodes(true);
        SendRequest(std::move(request), false);
    }

    void Retry() {
        Schedule(TDuration::MilliSeconds(500), new TEvents::TEvWakeup(++Cookie));
    }

    void Reconcile(const TResponse& response) {
        if (response.StatusSize() != 2 || !response.GetStatus(1).HasBaseConfig()) {
            return Finish("Incomplete storage configuration from BlobStorage Controller");
        }
        THashMap<TString, const NKikimrBlobStorage::TDefineStoragePool*> pools;
        for (const auto& pool : response.GetStatus(0).GetStoragePool()) {
            if (!pools.emplace(pool.GetName(), &pool).second) {
                return Finish(TStringBuilder() << "Ambiguous storage pool name " << pool.GetName());
            }
        }
        THashMap<TString, const NKikimrBlobStorage::TBaseConfig::TGroup*> groups;
        for (const auto& group : response.GetStatus(1).GetBaseConfig().GetGroup()) {
            const auto& name = group.GetVirtualGroupInfo().GetName();
            if (!name.empty() && !groups.emplace(name, &group).second) {
                return Finish(TStringBuilder() << "Ambiguous virtual group name " << name);
            }
        }

        bool pending = false;
        auto create = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
        for (const auto& route : Routes) {
            const auto hot = pools.find(route.HotPoolName);
            if (hot == pools.end() || !hot->second->GetNumGroups()) {
                return Finish(TStringBuilder() << "BlobDepot requires an existing hot pool " << route.HotPoolName);
            }
            const auto pool = pools.find(route.PoolName);
            const auto group = groups.find(route.GroupName);
            if (pool == pools.end() && group == groups.end()) {
                AddStorage(*create->Record.MutableRequest(), route, hot->second->GetBoxId());
                continue;
            }

            // AllocateVirtualGroup deduplicates by name alone. Check both sides
            // of the binding even after our own successful allocation.
            if (pool == pools.end() || group == groups.end()
                    || pool->second->GetKind() != route.PoolName || pool->second->GetNumGroups() != 1
                    || group->second->GetStoragePoolName() != route.PoolName
                    || group->second->GetBoxId() != pool->second->GetBoxId()
                    || group->second->GetStoragePoolId() != pool->second->GetStoragePoolId()) {
                return Finish(TStringBuilder() << "Conflicting storage pool or virtual group for " << route.PoolName);
            }
            const auto& info = group->second->GetVirtualGroupInfo();
            if (info.GetState() == TGroupState::NEW) {
                pending = true;
            } else if (info.GetState() != TGroupState::WORKING || !info.GetBlobDepotId()) {
                return Finish(TStringBuilder() << "BlobDepot group " << route.GroupName << " is unavailable: " << info.GetErrorReason());
            }
        }
        if (create->Record.GetRequest().CommandSize()) {
            return SendRequest(std::move(create), true);
        }
        if (pending) {
            return Retry();
        }
        Finish({});
    }

    void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr& ev) {
        if (ev->Cookie != Cookie) {
            return;
        }
        const auto& response = ev->Get()->Record.GetResponse();
        if (!response.GetSuccess()) {
            // A concurrent CREATE/ALTER can provision the same destination
            // between inspection and DefineStoragePool (generation zero).
            if (Creating) {
                for (const auto& status : response.GetStatus()) {
                    if (status.GetFailReason() == TResponse::TStatus::kItemConfigGenerationMismatch) {
                        return Retry();
                    }
                }
            }
            return Finish(TStringBuilder() << "Cannot provision row tier storage: " << response.GetErrorDescription());
        }
        if (Creating) {
            return Inspect();
        }
        Reconcile(response);
    }

    void Disconnected(const TActorId& clientId) {
        if (clientId == Pipe) {
            Pipe = {};
            Retry();
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            Disconnected(ev->Get()->ClientId);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        Disconnected(ev->Get()->ClientId);
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (!ev->Get()->Tag) {
            return Finish("Timed out provisioning row tier storage");
        }
        if (ev->Get()->Tag == Cookie) {
            Inspect();
        }
    }

public:
    TRowTierProvisioner(TVector<TRowTierStorage> routes, std::unique_ptr<IEventHandle> request, TActorId schemeShard)
        : Routes(std::move(routes))
        , Request(std::move(request))
        , SchemeShard(schemeShard)
    {}

    void Bootstrap() {
        if (Routes.empty()) {
            return Finish({});
        }
        THashSet<TString> pools, groups;
        for (const auto& route : Routes) {
            if (!route.Database || !route.HotPoolName || !route.PoolName || !route.GroupName
                    || route.HotPoolName == route.PoolName || route.Settings.GetBucket().empty() || route.Settings.GetEndpoint().empty()
                    || !pools.insert(route.PoolName).second || !groups.insert(route.GroupName).second) {
                return Finish("Invalid or duplicate row tier storage destination");
            }
        }
        Become(&TThis::StateWork);
        Schedule(TDuration::Minutes(2), new TEvents::TEvWakeup);
        Inspect();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            case TEvents::TEvPoison::EventType:
                return Finish("Row tier storage provisioning cancelled");
        }
    }
};

} // namespace

IActor* CreateRowTierProvisioner(TVector<TRowTierStorage> routes, std::unique_ptr<IEventHandle> request, TActorId schemeShard) {
    return new TRowTierProvisioner(std::move(routes), std::move(request), schemeShard);
}

} // namespace NKikimr::NSchemeShard
