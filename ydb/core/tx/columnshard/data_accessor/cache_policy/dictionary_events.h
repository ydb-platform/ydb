#pragma once

#include "dictionary.h"

#include <ydb/core/tx/general_cache/source/events.h>
#include <ydb/core/tx/general_cache/usage/events.h>

namespace NKikimr::NOlap::NGeneralCache {

struct TDictionaryCacheEvents {
    using TAddress = TDictionaryEntriesCachePolicy::TAddress;
    using TSourceId = TDictionaryEntriesCachePolicy::TSourceId;
    using EConsumer = TDictionaryEntriesCachePolicy::EConsumer;
    using ICallback = NKikimr::NGeneralCache::NPublic::ICallback<TDictionaryEntriesCachePolicy>;
    using TValues = THashMap<TAddress, TString>;

    enum EEv {
        EvAskEntries = NKikimr::NGeneralCache::NPublic::TEvents<TPortionsMetadataCachePolicy>::EvEnd,
        EvEntriesFetched = NKikimr::NGeneralCache::NSource::TEvents<TPortionsMetadataCachePolicy>::EvEnd
    };

    static_assert(EvAskEntries < EventSpaceEnd(TKikimrEvents::ES_GENERAL_CACHE_PUBLIC));
    static_assert(EvEntriesFetched < EventSpaceEnd(TKikimrEvents::ES_GENERAL_CACHE_SOURCE));

    class TEvAskEntries: public NActors::TEventLocal<TEvAskEntries, EvAskEntries> {
    private:
        YDB_READONLY(EConsumer, Consumer, EConsumer::UNDEFINED);
        YDB_READONLY(TMonotonic, StartRequestInstant, TMonotonic::Now());
        THashSet<TAddress> Addresses;
        std::shared_ptr<ICallback> Callback;

    public:
        TEvAskEntries(const EConsumer consumer, THashSet<TAddress>&& addresses, std::shared_ptr<ICallback>&& callback)
            : Consumer(consumer)
            , Addresses(std::move(addresses))
            , Callback(std::move(callback))
        {
            YDB_LOG_VERIFY(Addresses.size());
            YDB_LOG_VERIFY(Callback);
        }

        THashSet<TAddress> ExtractAddresses() {
            return std::move(Addresses);
        }

        std::shared_ptr<ICallback> ExtractCallback() {
            return std::move(Callback);
        }
    };

    class TEvEntriesFetched: public NActors::TEventLocal<TEvEntriesFetched, EvEntriesFetched> {
    private:
        const TSourceId SourceId;
        TValues Objects;
        THashSet<TAddress> Removed;
        TValues Errors;

    public:
        TEvEntriesFetched(const TSourceId sourceId, TValues&& objects, THashSet<TAddress>&& removed, TValues&& errors)
            : SourceId(sourceId)
            , Objects(std::move(objects))
            , Removed(std::move(removed))
            , Errors(std::move(errors))
        {
        }

        TSourceId GetSourceId() const {
            return SourceId;
        }

        TValues ExtractObjects() {
            return std::move(Objects);
        }

        THashSet<TAddress> ExtractRemoved() {
            return std::move(Removed);
        }

        TValues ExtractErrors() {
            return std::move(Errors);
        }
    };
};

}   // namespace NKikimr::NOlap::NGeneralCache
