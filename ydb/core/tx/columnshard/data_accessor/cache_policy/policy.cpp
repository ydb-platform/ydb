#include "policy.h"

#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/general_cache/source/events.h>
#include <ydb/core/tx/general_cache/usage/service.h>

namespace NKikimr::NOlap::NGeneralCache {

std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>>
TPortionsMetadataCachePolicy::BuildObjectsProcessor(const NActors::TActorId& serviceActorId) {
    class TAccessorsCallback: public NDataAccessorControl::IAccessorCallback {
    private:
        const NActors::TActorId OwnerActorId;
        const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>> Callback;
        THashSet<TAddress> RequestedAddresses;

        virtual void OnAccessorsFetched(
            std::vector<std::shared_ptr<TPortionDataAccessor>>&& accessors, THashMap<TPortionAddress, TString>&& errors) override {
            THashMap<TAddress, TObject> objects;
            for (auto&& i : accessors) {
                const TAddress address(OwnerActorId, i->GetPortionInfo().GetAddress());
                YDB_LOG_ENSURE(RequestedAddresses.erase(address));
                objects.emplace(address, std::move(i));
            }
            THashMap<TAddress, TString> errorAddresses;
            for (auto& [portion, error] : errors) {
                const TAddress address(OwnerActorId, portion);
                YDB_LOG_ENSURE(RequestedAddresses.erase(address));
                errorAddresses.emplace(address, std::move(error));
            }
            Callback->OnReceiveData(OwnerActorId, std::move(objects), std::move(RequestedAddresses), std::move(errorAddresses));
        }

    public:
        TAccessorsCallback(const NActors::TActorId& ownerActorId,
            const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>>& callback,
            THashSet<TAddress>&& requestedAddresses)
            : OwnerActorId(ownerActorId)
            , Callback(callback)
            , RequestedAddresses(std::move(requestedAddresses))
        {
        }

        ~TAccessorsCallback() override {
            if (RequestedAddresses) {
                THashMap<TAddress, TString> errorAddresses;
                for (const auto& addr : RequestedAddresses) {
                    errorAddresses[addr] = TStringBuilder{} << "Unprocessed address " << addr.Debug()
                                                            << ". The main reason is the relocation of the tablet.";
                }
                Callback->OnReceiveData(OwnerActorId, {}, {}, std::move(errorAddresses));
            }
        }
    };

    class TObjectsProcessor: public NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy> {
    private:
        using TAddress = TGlobalPortionAddress;
        using TObject = std::shared_ptr<TPortionDataAccessor>;
        using TSourceId = NActors::TActorId;
        using EConsumer = TPortionsMetadataCachePolicy::EConsumer;
        using TSelf = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>;

        const NActors::TActorId ServiceActorId;

        class TActorRequestData {
        private:
            THashMap<TInternalPathId, NDataAccessorControl::TPortionsByConsumer> Data;
            THashSet<TAddress> Requested;

        public:
            void Add(const EConsumer consumer, const TAddress& addr) {
                Data[addr.GetPathId()].UpsertConsumer(consumer).AddPortion(addr.GetPortionId());
                YDB_LOG_ENSURE(Requested.emplace(addr).second);
            }

            THashMap<TInternalPathId, NDataAccessorControl::TPortionsByConsumer> ExtractRequest() {
                return std::move(Data);
            }

            THashSet<TAddress> ExtractRequestedAddresses() {
                return std::move(Requested);
            }
        };

        virtual void DoAskData(const THashMap<EConsumer, THashSet<TAddress>>& objectAddressesByConsumer, const std::shared_ptr<TSelf>& selfPtr,
            const ui64 cookie) const override {
            THashMap<NActors::TActorId, TActorRequestData> requests;
            for (auto&& [c, addresses] : objectAddressesByConsumer) {
                for (auto&& a : addresses) {
                    requests[a.GetTabletActorId()].Add(c, a);
                }
            }
            for (auto&& i : requests) {
                NActors::TActivationContext::Send(
                    i.first, std::make_unique<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(i.second.ExtractRequest(),
                                 std::make_shared<TAccessorsCallback>(i.first, selfPtr, i.second.ExtractRequestedAddresses())), 0, cookie);
            }
        }

        virtual void DoOnReceiveData(const TSourceId sourceId, THashMap<TAddress, TObject>&& objectAddresses,
            THashSet<TAddress>&& removedAddresses, THashMap<TAddress, TString>&& errors) const override {
            if (NActors::TActorSystem::IsStopped()) {
                return;
            }
            NActors::TActivationContext::Send(
                ServiceActorId, std::make_unique<NKikimr::NGeneralCache::NSource::TEvents<TPortionsMetadataCachePolicy>::TEvObjectsInfo>(
                                    sourceId, std::move(objectAddresses), std::move(removedAddresses), std::move(errors)));
        }

    public:
        TObjectsProcessor(const NActors::TActorId& serviceActorId)
            : ServiceActorId(serviceActorId)
        {
        }
    };

    return std::make_shared<TObjectsProcessor>(serviceActorId);
}

const TPortionAddress& TGlobalPortionAddress::GetInternalPortionAddress() const {
    return InternalPortionAddress;
}

ui64 TGlobalPortionAddress::GetPortionId() const {
    return InternalPortionAddress.GetPortionId();
}

TInternalPathId TGlobalPortionAddress::GetPathId() const {
    return InternalPortionAddress.GetPathId();
}

TGlobalPortionAddress::TGlobalPortionAddress(const NActors::TActorId& actorId, const TPortionAddress& internalAddress)
    : TabletActorId(actorId)
    , InternalPortionAddress(internalAddress)
{
}

bool TGlobalPortionAddress::operator==(const TGlobalPortionAddress& item) const {
    return TabletActorId == item.TabletActorId && InternalPortionAddress == item.InternalPortionAddress;
}

TGlobalPortionAddress::operator size_t() const {
    return TabletActorId.Hash() ^ THash<NKikimr::NOlap::TPortionAddress>()(InternalPortionAddress);
}

const TString TGlobalPortionAddress::Debug() const {
    return TStringBuilder{} << "TabletActorId: " << TabletActorId << ", InternalPortionAddress: {" << InternalPortionAddress.Debug() << "}";
}

TPortionsMetadataCachePolicy::TSourceId TPortionsMetadataCachePolicy::GetSourceId(const TAddress& address) {
    return address.GetTabletActorId();
}

TPortionsMetadataCachePolicy::EConsumer TPortionsMetadataCachePolicy::DefaultConsumer() {
    return EConsumer::UNDEFINED;
}

size_t TPortionsMetadataCachePolicy::TSizeCalcer::operator()(const TObject& data) {
    YDB_LOG_ENSURE(data);
    size_t size = sizeof(TAddress) + data->GetMetadataSize();
    for (const auto& record : data->GetRecordsVerified()) {
        const auto metadata =
            std::dynamic_pointer_cast<NArrow::NAccessor::TSubColumnsAccessorData>(record.GetMeta().GetAdditionalAccessorData());
        if (!metadata) {
            continue;
        }
        YDB_LOG_ENSURE(metadata->GetPathNames());
        size += sizeof(*metadata) + metadata->GetProto().ByteSizeLong();
        for (const auto* paths : { &metadata->GetPathNames()->KeyPaths, &metadata->GetPathNames()->OtherPaths }) {
            size += paths->capacity() * sizeof(std::shared_ptr<const TString>);
            for (const auto& path : *paths) {
                size += sizeof(TString) + path->capacity();
            }
        }
    }
    return size;
}

TString TPortionsMetadataCachePolicy::GetCacheName() {
    return "portions_metadata";
}

TString TPortionsMetadataCachePolicy::GetServiceCode() {
    return "PRMT";
}

NMemory::EMemoryConsumerKind TPortionsMetadataCachePolicy::GetConsumerKind() {
    return NMemory::EMemoryConsumerKind::ColumnTablesDataAccessorCache;
}

}   // namespace NKikimr::NOlap::NGeneralCache
