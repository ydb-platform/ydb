#pragma once

#include "policy.h"

namespace NKikimr::NOlap::NGeneralCache {

class TDictionaryEntriesCachePolicy {
public:
    using TAddress = TGlobalDictionaryEntryAddress;
    using TObject = std::shared_ptr<const TString>;
    using TSourceId = NActors::TActorId;
    using EConsumer = TPortionsMetadataCachePolicy::EConsumer;

    static TSourceId GetSourceId(const TAddress& address);

    static EConsumer DefaultConsumer();

    class TSizeCalcer {
    public:
        size_t operator()(const TObject& data);
    };

    static TString GetCacheName();

    static TString GetServiceCode();

    static std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<TDictionaryEntriesCachePolicy>> BuildObjectsProcessor(
        const NActors::TActorId& serviceActorId);

    static NMemory::EMemoryConsumerKind GetConsumerKind();
};

}   // namespace NKikimr::NOlap::NGeneralCache

namespace NKikimr::NOlap::NDataAccessorControl {

class TDictionaryCache {
public:
    using TPolicy = NGeneralCache::TDictionaryEntriesCachePolicy;
    using TAddress = TPolicy::TAddress;
    using TObject = TPolicy::TObject;
    using TSourceId = TPolicy::TSourceId;
    using EConsumer = TPolicy::EConsumer;
    using ICallback = NKikimr::NGeneralCache::NPublic::ICallback<TPolicy>;

    static void AskObjects(EConsumer consumer, THashSet<TAddress>&& addresses, std::shared_ptr<ICallback>&& callback);
};

}   // namespace NKikimr::NOlap::NDataAccessorControl
