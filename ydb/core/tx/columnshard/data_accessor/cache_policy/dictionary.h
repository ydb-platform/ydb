#pragma once

#include "policy.h"

namespace NKikimr::NOlap::NGeneralCache {

class TDictionaryEntriesCachePolicy {
public:
    using TAddress = TGlobalDictionaryEntryAddress;
    using TObject = std::shared_ptr<const TString>;
    using TSourceId = NActors::TActorId;
    using EConsumer = TPortionsMetadataCachePolicy::EConsumer;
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
