#include "dictionary.h"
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

        virtual void OnAccessorsFetched(std::vector<std::shared_ptr<TPortionDataAccessor>>&& accessors) override {
            THashMap<TAddress, TObject> objects;
            for (auto&& i : accessors) {
                const TAddress address(TGlobalPortionAddress(OwnerActorId, i->GetPortionInfo().GetAddress()));
                YDB_LOG_VERIFY(RequestedAddresses.erase(address));
                objects.emplace(address, TObject(std::move(i)));
            }
            Callback->OnReceiveData(OwnerActorId, std::move(objects), std::move(RequestedAddresses), {});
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

    class TDictionaryEntriesCallback: public NDataAccessorControl::IDictionaryEntriesCallback {
    private:
        const NActors::TActorId OwnerActorId;
        const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>> Callback;
        const std::shared_ptr<TDictionaryStringInterner> Interner;
        THashSet<TGlobalDictionaryEntryAddress> RequestedAddresses;

        void OnFetched(
            THashMap<TGlobalDictionaryEntryAddress, TString>&& values, THashMap<TGlobalDictionaryEntryAddress, TString>&& errors) override {
            THashMap<TAddress, TObject> objects;
            for (auto& [address, value] : values) {
                YDB_LOG_VERIFY(RequestedAddresses.erase(address));
                objects.emplace(TAddress(address), TObject(std::move(value), Interner));
            }
            THashMap<TAddress, TString> errorAddresses;
            for (auto& [address, error] : errors) {
                YDB_LOG_VERIFY(RequestedAddresses.erase(address));
                errorAddresses.emplace(TAddress(address), std::move(error));
            }
            Callback->OnReceiveData(OwnerActorId, std::move(objects), {}, std::move(errorAddresses));
        }

    public:
        TDictionaryEntriesCallback(const NActors::TActorId& ownerActorId,
            const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>>& callback,
            const std::shared_ptr<TDictionaryStringInterner>& interner, THashSet<TGlobalDictionaryEntryAddress> requestedAddresses)
            : OwnerActorId(ownerActorId)
            , Callback(callback)
            , Interner(interner)
            , RequestedAddresses(std::move(requestedAddresses))
        {
        }

        ~TDictionaryEntriesCallback() override {
            if (RequestedAddresses) {
                THashMap<TAddress, TString> errors;
                for (const auto& address : RequestedAddresses) {
                    errors.emplace(TAddress(address),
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
        using TSourceId = NActors::TActorId;
        using EConsumer = TPortionsMetadataCachePolicy::EConsumer;
        using TSelf = NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>;

        const NActors::TActorId ServiceActorId;
        const std::shared_ptr<TDictionaryStringInterner> DictionaryInterner;

        class TActorRequestData {
        private:
            THashMap<TInternalPathId, NDataAccessorControl::TPortionsByConsumer> Data;
            THashSet<TAddress> Requested;

        public:
            void Add(const EConsumer consumer, const TAddress& addr) {
                const auto& portionAddress = addr.GetPortionAddressVerified();
                Data[portionAddress.GetPathId()].UpsertConsumer(consumer).AddPortion(portionAddress.GetPortionId());
                YDB_LOG_VERIFY(Requested.emplace(addr).second);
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
            THashMap<TSourceId, THashSet<TGlobalDictionaryEntryAddress>> dictionaryRequests;
            for (auto&& [c, addresses] : objectAddressesByConsumer) {
                for (auto&& a : addresses) {
                    if (a.IsPortion()) {
                        requests[a.GetTabletActorId()].Add(c, a);
                    } else {
                        const auto& address = a.GetDictionaryEntryAddressVerified();
                        dictionaryRequests[address.GetTabletActorId()].emplace(address);
                    }
                }
            }
            for (auto&& i : requests) {
                NActors::TActivationContext::Send(
                    i.first, std::make_unique<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>(i.second.ExtractRequest(),
                                 std::make_shared<TAccessorsCallback>(i.first, selfPtr, i.second.ExtractRequestedAddresses())), 0, cookie);
            }
            for (auto& [owner, addresses] : dictionaryRequests) {
                auto callback = std::make_shared<TDictionaryEntriesCallback>(owner, selfPtr, DictionaryInterner, addresses);
                NActors::TActivationContext::Send(owner,
                    std::make_unique<NColumnShard::TEvPrivate::TEvAskTabletDictionaryEntries>(std::move(addresses), std::move(callback)), 0,
                    cookie);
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
            , DictionaryInterner(std::make_shared<TDictionaryStringInterner>(serviceActorId))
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

TGlobalDictionaryEntryAddress::TGlobalDictionaryEntryAddress(
    const NActors::TActorId& actorId, const NGlobalDictionary::TDictionaryAddress& dictionaryAddress, const ui64 entityId)
    : TabletActorId(actorId)
    , DictionaryAddress(dictionaryAddress)
    , EntityId(entityId)
{
}

const NGlobalDictionary::TDictionaryAddress& TGlobalDictionaryEntryAddress::GetDictionaryAddress() const {
    return DictionaryAddress;
}

ui64 TGlobalDictionaryEntryAddress::GetEntityId() const {
    return EntityId;
}

bool TGlobalDictionaryEntryAddress::operator==(const TGlobalDictionaryEntryAddress& item) const {
    return TabletActorId == item.TabletActorId && DictionaryAddress.InternalPathId == item.DictionaryAddress.InternalPathId &&
           DictionaryAddress.ColumnId == item.DictionaryAddress.ColumnId &&
           DictionaryAddress.DictionaryId == item.DictionaryAddress.DictionaryId && EntityId == item.EntityId;
}

TGlobalDictionaryEntryAddress::operator size_t() const {
    ui64 hash = CombineHashes(ui64(TabletActorId.Hash()), DictionaryAddress.InternalPathId.GetRawValue());
    hash = CombineHashes(hash, ui64(DictionaryAddress.ColumnId));
    hash = CombineHashes(hash, DictionaryAddress.DictionaryId);
    return CombineHashes(hash, EntityId);
}

const TString TGlobalDictionaryEntryAddress::Debug() const {
    return TStringBuilder() << "TabletActorId: " << TabletActorId << ", DictionaryEntry: {path: " << DictionaryAddress.InternalPathId
                            << ", column: " << DictionaryAddress.ColumnId << ", dictionary: " << DictionaryAddress.DictionaryId
                            << ", entity: " << EntityId << "}";
}

TAccessorCacheAddress::TAccessorCacheAddress(TGlobalPortionAddress address)
    : Address(std::move(address))
{
}

TAccessorCacheAddress::TAccessorCacheAddress(TGlobalDictionaryEntryAddress address)
    : Address(std::move(address))
{
}

bool TAccessorCacheAddress::IsPortion() const {
    return std::holds_alternative<TGlobalPortionAddress>(Address);
}

bool TAccessorCacheAddress::IsDictionaryEntry() const {
    return std::holds_alternative<TGlobalDictionaryEntryAddress>(Address);
}

const TGlobalPortionAddress& TAccessorCacheAddress::GetPortionAddressVerified() const {
    const auto* address = std::get_if<TGlobalPortionAddress>(&Address);
    YDB_LOG_VERIFY(address);
    return *address;
}

const TGlobalDictionaryEntryAddress& TAccessorCacheAddress::GetDictionaryEntryAddressVerified() const {
    const auto* address = std::get_if<TGlobalDictionaryEntryAddress>(&Address);
    YDB_LOG_VERIFY(address);
    return *address;
}

const NActors::TActorId& TAccessorCacheAddress::GetTabletActorId() const {
    return std::visit([](const auto& address) -> const NActors::TActorId& {
        return address.GetTabletActorId();
    }, Address);
}

bool TAccessorCacheAddress::operator==(const TAccessorCacheAddress& other) const {
    return Address == other.Address;
}

TAccessorCacheAddress::operator size_t() const {
    const ui64 hash = std::visit([](const auto& address) {
        return ui64(static_cast<size_t>(address));
    }, Address);
    return CombineHashes(ui64(Address.index()), hash);
}

TString TAccessorCacheAddress::Debug() const {
    return std::visit([](const auto& address) -> TString {
        return address.Debug();
    }, Address);
}

class TAccessorCacheObject::TDictionaryEntry {
private:
    const std::shared_ptr<TDictionaryStringInterner> Interner;
    const ui64 MemorySize;
    std::variant<TString, std::shared_ptr<const TString>> Value;

public:
    TDictionaryEntry(TString value, std::shared_ptr<TDictionaryStringInterner> interner)
        : Interner(std::move(interner))
        , MemorySize(sizeof(TDictionaryEntry) + sizeof(TString) + value.capacity())
        , Value(std::move(value))
    {
        YDB_LOG_VERIFY(Interner);
    }

    std::shared_ptr<const TString> Intern() {
        Interner->VerifyActorContext();
        if (const auto* raw = std::get_if<TString>(&Value)) {
            Value = Interner->Intern(*raw);
        }
        return std::get<std::shared_ptr<const TString>>(Value);
    }

    ui64 GetMemorySize() const {
        return MemorySize;
    }
};

TAccessorCacheObject::TAccessorCacheObject(std::shared_ptr<TPortionDataAccessor> accessor)
    : Data(std::move(accessor))
{
    YDB_LOG_VERIFY(GetPortionAccessorVerified());
}

TAccessorCacheObject::TAccessorCacheObject(TString value, std::shared_ptr<TDictionaryStringInterner> interner)
    : Data(std::make_shared<TDictionaryEntry>(std::move(value), std::move(interner)))
{
}

bool TAccessorCacheObject::IsPortion() const {
    return std::holds_alternative<std::shared_ptr<TPortionDataAccessor>>(Data);
}

bool TAccessorCacheObject::IsDictionaryEntry() const {
    return std::holds_alternative<std::shared_ptr<TDictionaryEntry>>(Data);
}

const std::shared_ptr<TPortionDataAccessor>& TAccessorCacheObject::GetPortionAccessorVerified() const {
    const auto* accessor = std::get_if<std::shared_ptr<TPortionDataAccessor>>(&Data);
    YDB_LOG_VERIFY(accessor);
    return *accessor;
}

std::shared_ptr<const TString> TAccessorCacheObject::InternDictionaryValue() const {
    const auto* value = std::get_if<std::shared_ptr<TDictionaryEntry>>(&Data);
    YDB_LOG_VERIFY(value);
    return (*value)->Intern();
}

ui64 TAccessorCacheObject::GetMemorySize() const {
    const ui64 entrySize = sizeof(TAccessorCacheAddress) + sizeof(TAccessorCacheObject);
    if (IsPortion()) {
        return entrySize + GetPortionAccessorVerified()->GetMetadataSize();
    }
    return entrySize + std::get<std::shared_ptr<TDictionaryEntry>>(Data)->GetMemorySize();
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
