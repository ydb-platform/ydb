#pragma once

#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/tx/columnshard/common/dictionary_address.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/portions/meta.h>
#include <ydb/core/tx/general_cache/source/abstract.h>
#include <ydb/core/tx/general_cache/usage/service.h>

#include <ydb/library/actors/core/actorid.h>

#include <variant>

namespace NKikimr::NOlap::NGeneralCache {

class TGlobalPortionAddress {
private:
    YDB_READONLY_DEF(NActors::TActorId, TabletActorId);
    TPortionAddress InternalPortionAddress;

public:
    const TPortionAddress& GetInternalPortionAddress() const;

    ui64 GetPortionId() const;

    TInternalPathId GetPathId() const;

    TGlobalPortionAddress(const NActors::TActorId& actorId, const TPortionAddress& internalAddress);

    bool operator==(const TGlobalPortionAddress& item) const;

    explicit operator size_t() const;

    const TString Debug() const;
};

class TGlobalDictionaryEntryAddress {
private:
    YDB_READONLY_DEF(NActors::TActorId, TabletActorId);
    NGlobalDictionary::TDictionaryAddress DictionaryAddress;
    ui64 EntityId;

public:
    TGlobalDictionaryEntryAddress(
        const NActors::TActorId& actorId, const NGlobalDictionary::TDictionaryAddress& dictionaryAddress, ui64 entityId);

    const NGlobalDictionary::TDictionaryAddress& GetDictionaryAddress() const;

    ui64 GetEntityId() const;

    bool operator==(const TGlobalDictionaryEntryAddress& item) const;

    explicit operator size_t() const;

    const TString Debug() const;
};

class TAccessorCacheAddress {
private:
    std::variant<TGlobalPortionAddress, TGlobalDictionaryEntryAddress> Address;

public:
    explicit TAccessorCacheAddress(TGlobalPortionAddress address);
    explicit TAccessorCacheAddress(TGlobalDictionaryEntryAddress address);

    bool IsPortion() const;
    bool IsDictionaryEntry() const;

    const TGlobalPortionAddress& GetPortionAddressVerified() const;
    const TGlobalDictionaryEntryAddress& GetDictionaryEntryAddressVerified() const;
    const NActors::TActorId& GetTabletActorId() const;

    bool operator==(const TAccessorCacheAddress& other) const;
    explicit operator size_t() const;
    TString Debug() const;
};

class TDictionaryStringInterner;

class TAccessorCacheObject {
private:
    class TDictionaryEntry;
    std::variant<std::shared_ptr<TPortionDataAccessor>, std::shared_ptr<TDictionaryEntry>> Data;

public:
    explicit TAccessorCacheObject(std::shared_ptr<TPortionDataAccessor> accessor);
    TAccessorCacheObject(TString value, std::shared_ptr<TDictionaryStringInterner> interner);

    bool IsPortion() const;
    bool IsDictionaryEntry() const;

    const std::shared_ptr<TPortionDataAccessor>& GetPortionAccessorVerified() const;
    std::shared_ptr<const TString> InternDictionaryValue() const;
    ui64 GetMemorySize() const;
};

class TPortionsMetadataCachePolicy {
public:
    using TAddress = TAccessorCacheAddress;
    using TObject = TAccessorCacheObject;
    using TSourceId = NActors::TActorId;
    using EConsumer = NOlap::NBlobOperations::EConsumer;

    static TSourceId GetSourceId(const TAddress& address);

    static EConsumer DefaultConsumer();

    class TSizeCalcer {
    public:
        size_t operator()(const TObject& data);
    };

    static TString GetCacheName();

    static TString GetServiceCode();

    static std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TPortionsMetadataCachePolicy>> BuildObjectsProcessor(
        const NActors::TActorId& serviceActorId);

    static NMemory::EMemoryConsumerKind GetConsumerKind();
};

}   // namespace NKikimr::NOlap::NGeneralCache

namespace NKikimr::NOlap::NDataAccessorControl {
using TGeneralCache = NKikimr::NGeneralCache::TServiceOperator<NKikimr::NOlap::NGeneralCache::TPortionsMetadataCachePolicy>;
}
