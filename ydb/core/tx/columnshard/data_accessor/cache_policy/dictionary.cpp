#include "dictionary.h"
#include "dictionary_events.h"

#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>

namespace NKikimr::NOlap::NGeneralCache {
namespace {

void SendDictionaryEntries(const NActors::TActorId& serviceActorId, const NActors::TActorId& sourceId, TDictionaryCacheEvents::TValues&& values,
    THashSet<TGlobalDictionaryEntryAddress>&& removed, TDictionaryCacheEvents::TValues&& errors) {
    if (NActors::TActorSystem::IsStopped()) {
        return;
    }
    NActors::TActivationContext::Send(serviceActorId,
        std::make_unique<TDictionaryCacheEvents::TEvEntriesFetched>(sourceId, std::move(values), std::move(removed), std::move(errors)));
}

}   // namespace

std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TDictionaryEntriesCachePolicy>>
TDictionaryEntriesCachePolicy::BuildObjectsProcessor(const NActors::TActorId& serviceActorId) {
    class TDictionaryEntriesCallback: public NDataAccessorControl::IDictionaryEntriesCallback {
    private:
        const NActors::TActorId OwnerActorId;
        const NActors::TActorId ServiceActorId;
        THashSet<TAddress> RequestedAddresses;

        void OnFetched(THashMap<TAddress, TString>&& values, THashMap<TAddress, TString>&& errors) override {
            for (const auto& [address, value] : values) {
                Y_UNUSED(value);
                YDB_LOG_VERIFY(RequestedAddresses.erase(address));
            }
            for (const auto& [address, error] : errors) {
                Y_UNUSED(error);
                YDB_LOG_VERIFY(RequestedAddresses.erase(address));
            }
            SendDictionaryEntries(ServiceActorId, OwnerActorId, std::move(values), {}, std::move(errors));
        }

    public:
        TDictionaryEntriesCallback(
            const NActors::TActorId& ownerActorId, const NActors::TActorId& serviceActorId, THashSet<TAddress> requestedAddresses)
            : OwnerActorId(ownerActorId)
            , ServiceActorId(serviceActorId)
            , RequestedAddresses(std::move(requestedAddresses))
        {
        }

        ~TDictionaryEntriesCallback() override {
            if (RequestedAddresses) {
                THashMap<TAddress, TString> errors;
                for (const auto& address : RequestedAddresses) {
                    errors.emplace(address,
                        TStringBuilder() << "Unprocessed address " << address.Debug() << ". The main reason is the relocation of the tablet.");
                }
                SendDictionaryEntries(ServiceActorId, OwnerActorId, {}, {}, std::move(errors));
            }
        }
    };

    class TObjectsProcessor: public NKikimr::NGeneralCache::NSource::IObjectsProcessor<TDictionaryEntriesCachePolicy> {
    private:
        using TAddress = TDictionaryEntriesCachePolicy::TAddress;
        using TObject = TDictionaryEntriesCachePolicy::TObject;
        using TSourceId = TDictionaryEntriesCachePolicy::TSourceId;
        using EConsumer = TDictionaryEntriesCachePolicy::EConsumer;
        using TSelf = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TDictionaryEntriesCachePolicy>;

        const NActors::TActorId ServiceActorId;

        void DoAskData(const THashMap<EConsumer, THashSet<TAddress>>& objectAddressesByConsumer, const std::shared_ptr<TSelf>&,
            const ui64 cookie) const override {
            THashMap<TSourceId, THashSet<TAddress>> requests;
            for (const auto& [consumer, addresses] : objectAddressesByConsumer) {
                Y_UNUSED(consumer);
                for (const auto& address : addresses) {
                    requests[address.GetTabletActorId()].emplace(address);
                }
            }
            for (auto& [owner, addresses] : requests) {
                auto callback = std::make_shared<TDictionaryEntriesCallback>(owner, ServiceActorId, addresses);
                NActors::TActivationContext::Send(owner,
                    std::make_unique<NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries>(std::move(addresses), std::move(callback)),
                    NActors::IEventHandle::FlagTrackDelivery, cookie);
            }
        }

        void DoOnReceiveData(const TSourceId sourceId, THashMap<TAddress, TObject>&& objects, THashSet<TAddress>&& removed,
            THashMap<TAddress, TString>&& errors) const override {
            TDictionaryCacheEvents::TValues values;
            for (const auto& [address, value] : objects) {
                YDB_LOG_VERIFY(value);
                values.emplace(address, *value);
            }
            SendDictionaryEntries(ServiceActorId, sourceId, std::move(values), std::move(removed), std::move(errors));
        }

    public:
        explicit TObjectsProcessor(const NActors::TActorId& serviceActorId)
            : ServiceActorId(serviceActorId)
        {
        }
    };

    return std::make_shared<TObjectsProcessor>(serviceActorId);
}

TDictionaryEntriesCachePolicy::TSourceId TDictionaryEntriesCachePolicy::GetSourceId(const TAddress& address) {
    return address.GetTabletActorId();
}

TDictionaryEntriesCachePolicy::EConsumer TDictionaryEntriesCachePolicy::DefaultConsumer() {
    return TPortionsMetadataCachePolicy::DefaultConsumer();
}

size_t TDictionaryEntriesCachePolicy::TSizeCalcer::operator()(const TObject& data) {
    YDB_LOG_VERIFY(data);
    return sizeof(TAddress) + sizeof(TObject) + sizeof(TString) + data->capacity();
}

TString TDictionaryEntriesCachePolicy::GetCacheName() {
    return "dictionary_entries";
}

TString TDictionaryEntriesCachePolicy::GetServiceCode() {
    return TPortionsMetadataCachePolicy::GetServiceCode();
}

NMemory::EMemoryConsumerKind TDictionaryEntriesCachePolicy::GetConsumerKind() {
    return TPortionsMetadataCachePolicy::GetConsumerKind();
}

}   // namespace NKikimr::NOlap::NGeneralCache

namespace NKikimr::NOlap::NDataAccessorControl {

void TDictionaryCache::AskObjects(const EConsumer consumer, THashSet<TAddress>&& addresses, std::shared_ptr<ICallback>&& callback) {
    YDB_LOG_VERIFY(NActors::TlsActivationContext);
    NActors::TActivationContext::Send(TGeneralCache::GetCurrentNodeServiceId(),
        std::make_unique<NGeneralCache::TDictionaryCacheEvents::TEvAskEntries>(consumer, std::move(addresses), std::move(callback)));
}

}   // namespace NKikimr::NOlap::NDataAccessorControl
