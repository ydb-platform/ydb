#include "policy.h"

#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/general_cache/source/events.h>
#include <ydb/core/tx/general_cache/usage/service.h>

namespace NKikimr::NOlap::NGeneralCache {

TDictionaryStringInterner::TDictionaryStringInterner(const NActors::TActorId& ownerActorId)
    : OwnerActorId(ownerActorId)
{
    YDB_LOG_ENSURE(!!OwnerActorId);
}

void TDictionaryStringInterner::VerifyActorContext() const {
    YDB_LOG_ENSURE(NActors::TlsActivationContext);
    YDB_LOG_ENSURE(NActors::TActorContext::AsActorContext().SelfID == OwnerActorId);
}

std::shared_ptr<const TString> TDictionaryStringInterner::Intern(const TString& value) {
    VerifyActorContext();
    return Pool.Intern(value);
}

std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>>
TPortionsMetadataCachePolicy::BuildObjectsProcessor(const NActors::TActorId& serviceActorId) {
    class TAccessorsCallback: public NDataAccessorControl::IAccessorCallback {
    private:
        const NActors::TActorId OwnerActorId;
        const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>> Callback;
        const std::shared_ptr<TDictionaryStringInterner> Interner;
        THashSet<TAddress> RequestedAddresses;

        void OnAccessorsFetched(
            std::vector<std::shared_ptr<TPortionDataAccessor>>&& accessors, THashMap<TPortionAddress, TString>&& errors) override {
            THashMap<TAddress, TObject> objects;
            for (auto& accessor : accessors) {
                const TAddress address(OwnerActorId, accessor->GetPortionInfo().GetAddress());
                YDB_LOG_ENSURE(RequestedAddresses.erase(address));
                objects.emplace(address, TObject(std::move(accessor), Interner));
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
            const std::shared_ptr<TDictionaryStringInterner>& interner, THashSet<TAddress>&& requestedAddresses)
            : OwnerActorId(ownerActorId)
            , Callback(callback)
            , Interner(interner)
            , RequestedAddresses(std::move(requestedAddresses))
        {
        }

        ~TAccessorsCallback() override {
            if (RequestedAddresses) {
                THashMap<TAddress, TString> errors;
                for (const auto& address : RequestedAddresses) {
                    errors.emplace(address,
                        TStringBuilder() << "Unprocessed address " << address.Debug() << ". The main reason is the relocation of the tablet.");
                }
                Callback->OnReceiveData(OwnerActorId, {}, {}, std::move(errors));
            }
        }
    };

    class TObjectsProcessor: public NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy> {
    private:
        using TAddress = TPortionsMetadataCachePolicy::TAddress;
        using TObject = TPortionsMetadataCachePolicy::TObject;
        using TSourceId = TPortionsMetadataCachePolicy::TSourceId;
        using EConsumer = TPortionsMetadataCachePolicy::EConsumer;
        using TSelf = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>;
        const NActors::TActorId ServiceActorId;
        const std::shared_ptr<TDictionaryStringInterner> Interner;

        void DoAskData(const THashMap<EConsumer, THashSet<TAddress>>& objectAddressesByConsumer, const std::shared_ptr<TSelf>& selfPtr,
            const ui64 cookie) const override {
            struct TRequest {
                THashMap<TInternalPathId, NDataAccessorControl::TPortionsByConsumer> Portions;
                THashSet<TAddress> Addresses;
            };

            THashMap<TSourceId, TRequest> requests;
            for (const auto& [consumer, addresses] : objectAddressesByConsumer) {
                for (const auto& address : addresses) {
                    auto& request = requests[address.GetTabletActorId()];
                    request.Portions[address.GetPathId()].UpsertConsumer(consumer).AddPortion(address.GetPortionId());
                    YDB_LOG_ENSURE(request.Addresses.emplace(address).second);
                }
            }
            for (auto& [owner, request] : requests) {
                auto callback = std::make_shared<TAccessorsCallback>(owner, selfPtr, Interner, std::move(request.Addresses));
                NActors::TActivationContext::Send(owner,
                    std::make_unique<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(std::move(request.Portions), std::move(callback)), 0,
                    cookie);
            }
        }

        void DoOnReceiveData(const TSourceId sourceId, THashMap<TAddress, TObject>&& objects, THashSet<TAddress>&& removed,
            THashMap<TAddress, TString>&& errors) const override {
            if (NActors::TActorSystem::IsStopped()) {
                return;
            }
            NActors::TActivationContext::Send(
                ServiceActorId, std::make_unique<NKikimr::NGeneralCache::NSource::TEvents<TPortionsMetadataCachePolicy>::TEvObjectsInfo>(
                                    sourceId, std::move(objects), std::move(removed), std::move(errors)));
        }

    public:
        explicit TObjectsProcessor(const NActors::TActorId& serviceActorId)
            : ServiceActorId(serviceActorId)
            , Interner(std::make_shared<TDictionaryStringInterner>(serviceActorId))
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

class TAccessorCacheObject::TData {
public:
    std::shared_ptr<TPortionDataAccessor> Accessor;
    std::shared_ptr<TDictionaryStringInterner> Interner;
    ui64 MemorySize;

    TData(std::shared_ptr<TPortionDataAccessor> accessor, std::shared_ptr<TDictionaryStringInterner> interner)
        : Accessor(std::move(accessor))
        , Interner(std::move(interner))
        , MemorySize(sizeof(TGlobalPortionAddress) + sizeof(TAccessorCacheObject) + sizeof(TData))
    {
        YDB_LOG_ENSURE(Accessor);
        MemorySize += Accessor->GetMetadataSize();
        for (const auto& record : Accessor->GetRecordsVerified()) {
            const auto data =
                std::dynamic_pointer_cast<NArrow::NAccessor::TSubColumnsAccessorData>(record.GetMeta().GetAdditionalAccessorData());
            if (!data) {
                continue;
            }
            YDB_LOG_ENSURE(data->GetPathNames());
            MemorySize += sizeof(*data) + data->GetProto().ByteSizeLong();
            for (const auto* paths : { &data->GetPathNames()->KeyPaths, &data->GetPathNames()->OtherPaths }) {
                MemorySize += paths->capacity() * sizeof(std::shared_ptr<const TString>);
                for (const auto& path : *paths) {
                    MemorySize += sizeof(TString) + path->capacity();
                }
            }
        }
    }
};

TAccessorCacheObject::TAccessorCacheObject(std::shared_ptr<TPortionDataAccessor> accessor, std::shared_ptr<TDictionaryStringInterner> interner)
    : Data(std::make_shared<TData>(std::move(accessor), std::move(interner)))
{
}

const std::shared_ptr<TPortionDataAccessor>& TAccessorCacheObject::GetPortionAccessorVerified() const {
    if (Data->Interner) {
        Data->Interner->VerifyActorContext();
        THashMap<TChunkAddress, std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData>> additionalData;
        for (const auto& record : Data->Accessor->GetRecordsVerified()) {
            const auto data =
                std::dynamic_pointer_cast<NArrow::NAccessor::TSubColumnsAccessorData>(record.GetMeta().GetAdditionalAccessorData());
            if (!data) {
                continue;
            }
            YDB_LOG_ENSURE(data->GetPathNames());
            auto names = *data->GetPathNames();
            for (auto* paths : { &names.KeyPaths, &names.OtherPaths }) {
                for (auto& path : *paths) {
                    path = Data->Interner->Intern(*path);
                }
            }
            additionalData.emplace(record.GetAddress(), data->WithPathNames(std::move(names)));
        }
        if (!additionalData.empty()) {
            Data->Accessor = std::make_shared<TPortionDataAccessor>(Data->Accessor->WithAdditionalAccessorData(std::move(additionalData)));
        }
        Data->Interner.reset();
    }
    return Data->Accessor;
}

ui64 TAccessorCacheObject::GetMemorySize() const {
    return Data->MemorySize;
}

TPortionsMetadataCachePolicy::TSourceId TPortionsMetadataCachePolicy::GetSourceId(const TAddress& address) {
    return address.GetTabletActorId();
}

TPortionsMetadataCachePolicy::EConsumer TPortionsMetadataCachePolicy::DefaultConsumer() {
    return EConsumer::UNDEFINED;
}

size_t TPortionsMetadataCachePolicy::TSizeCalcer::operator()(const TObject& data) {
    return data.GetMemorySize();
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
