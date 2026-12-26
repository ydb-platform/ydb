#include "manager.h"

#include "cache_policy/dictionary.h"

#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <ydb/library/accessor/positive_integer.h>

namespace NKikimr::NOlap::NDataAccessorControl {
namespace {

using TSubColumnsData = NArrow::NAccessor::TSubColumnsAccessorData;
using TPortions = THashMap<NGeneralCache::TGlobalPortionAddress, std::shared_ptr<TPortionDataAccessor>>;

TDictionaryCache::TAddress MakeDictionaryEntryAddress(
    const NGeneralCache::TGlobalPortionAddress& portion, const TColumnRecord& record, const TSubColumnsData& data, const ui64 pathId) {
    return TDictionaryCache::TAddress(
        portion.GetTabletActorId(), { portion.GetPathId(), record.GetColumnId(), data.GetProto().GetDictionaryId() }, pathId);
}

class TDictionaryCallback: public TDictionaryCache::ICallback {
private:
    const std::shared_ptr<IDataAccessorRequestsSubscriber> Subscriber;
    const ui64 RequestId;
    TPortions Portions;
    TDataAccessorsResult Result;

    bool DoIsAborted() const override {
        const auto& flag = Subscriber->GetAbortionFlag();
        return flag && flag->Val();
    }

    void DoOnResultReady(THashMap<TDictionaryCache::TAddress, TDictionaryCache::TObject>&& objects,
        THashSet<TDictionaryCache::TAddress>&& removed,
        NKikimr::NGeneralCache::NPublic::TErrorAddresses<TDictionaryCache::TPolicy>&& errors) override {
        const auto errorMessages = errors.GetErrors();
        THashMap<ui64, std::shared_ptr<TPortionDataAccessor>> resolved;
        for (const auto& [portionAddress, accessor] : Portions) {
            THashMap<TChunkAddress, std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData>> additionalData;
            bool complete = true;
            for (const auto& record : accessor->GetRecordsVerified()) {
                const auto data = std::dynamic_pointer_cast<TSubColumnsData>(record.GetMeta().GetAdditionalAccessorData());
                if (!data || data->GetPathNames()) {
                    continue;
                }
                TSubColumnsData::TPathNames names;
                const auto resolvePaths = [&](const auto& columns, auto& paths) {
                    paths.reserve(columns.size());
                    for (const auto& column : columns) {
                        const auto address = MakeDictionaryEntryAddress(portionAddress, record, *data, column.GetGlobalPathId());
                        const auto it = objects.find(address);
                        if (it == objects.end() || !it->second) {
                            const auto error = errorMessages.find(address);
                            TString message = removed.contains(address) ? "dictionary entry removed" : "dictionary entry missing";
                            if (error != errorMessages.end()) {
                                message = error->second;
                            }
                            Result.AddError(portionAddress.GetPathId(),
                                TStringBuilder() << "Cannot load SubColumns V2 path " << address.Debug() << ": " << message);
                            return false;
                        }
                        paths.emplace_back(it->second);
                    }
                    return true;
                };
                if (!resolvePaths(data->GetProto().GetKeySubColumns(), names.KeyPaths) ||
                    !resolvePaths(data->GetProto().GetOtherSubColumns(), names.OtherPaths)) {
                    complete = false;
                    break;
                }
                additionalData.emplace(record.GetAddress(), data->WithPathNames(std::move(names)));
            }
            if (complete) {
                resolved.emplace(portionAddress.GetPortionId(),
                    additionalData.empty()
                        ? accessor
                        : std::make_shared<TPortionDataAccessor>(accessor->WithAdditionalAccessorData(std::move(additionalData))));
            }
        }
        Result.AddData(std::move(resolved));
        Subscriber->OnResult(RequestId, std::move(Result));
    }

public:
    TDictionaryCallback(
        std::shared_ptr<IDataAccessorRequestsSubscriber> subscriber, const ui64 requestId, TPortions portions, TDataAccessorsResult result)
        : Subscriber(std::move(subscriber))
        , RequestId(requestId)
        , Portions(std::move(portions))
        , Result(std::move(result))
    {
    }

    THashSet<TDictionaryCache::TAddress> BuildAddresses() {
        THashSet<TDictionaryCache::TAddress> addresses;
        for (auto it = Portions.begin(); it != Portions.end();) {
            const auto& [portionAddress, accessor] = *it;
            THashSet<TDictionaryCache::TAddress> portionAddresses;
            bool valid = true;
            for (const auto& record : accessor->GetRecordsVerified()) {
                const auto data = std::dynamic_pointer_cast<TSubColumnsData>(record.GetMeta().GetAdditionalAccessorData());
                if (!data || data->GetPathNames()) {
                    continue;
                }
                const auto collectPaths = [&](const auto& columns) {
                    for (const auto& column : columns) {
                        if (!data->GetProto().GetDictionaryId() || !column.GetGlobalPathId()) {
                            Result.AddError(portionAddress.GetPathId(),
                                TStringBuilder() << "Invalid SubColumns V2 dictionary reference: "
                                                 << MakeDictionaryEntryAddress(portionAddress, record, *data, column.GetGlobalPathId()).Debug());
                            return false;
                        }
                        portionAddresses.emplace(MakeDictionaryEntryAddress(portionAddress, record, *data, column.GetGlobalPathId()));
                    }
                    return true;
                };
                if (!collectPaths(data->GetProto().GetKeySubColumns()) || !collectPaths(data->GetProto().GetOtherSubColumns())) {
                    valid = false;
                    break;
                }
            }
            if (valid) {
                addresses.insert(portionAddresses.begin(), portionAddresses.end());
                ++it;
            } else {
                Portions.erase(it++);
            }
        }
        return addresses;
    }
};

}   // namespace

void TActorAccessorsManager::DoAskData(const std::shared_ptr<TDataAccessorsRequest>& request) {
    class TAdapterCallback: public TGeneralCache::ICallback {
    private:
        const std::shared_ptr<IDataAccessorRequestsSubscriber> AccessorsCallback;
        const ui64 RequestId;
        const NGeneralCache::TPortionsMetadataCachePolicy::EConsumer Consumer;

        bool DoIsAborted() const override {
            const auto& flag = AccessorsCallback->GetAbortionFlag();
            return flag && flag->Val();
        }

        void DoOnResultReady(THashMap<NGeneralCache::TAccessorCacheAddress, NGeneralCache::TAccessorCacheObject>&& objectAddresses,
            THashSet<NGeneralCache::TAccessorCacheAddress>&& removedAddresses,
            NKikimr::NGeneralCache::NPublic::TErrorAddresses<NGeneralCache::TPortionsMetadataCachePolicy>&& errorAddresses) override {
            TPortions portions;
            for (auto&& [address, object] : objectAddresses) {
                portions.emplace(address.GetPortionAddressVerified(), object.GetPortionAccessorVerified());
            }
            THashSet<NGeneralCache::TGlobalPortionAddress> removedPortions;
            for (const auto& address : removedAddresses) {
                removedPortions.emplace(address.GetPortionAddressVerified());
            }
            TDataAccessorsResult result;
            result.AddRemovedData(std::move(removedPortions));
            for (const auto& [address, error] : errorAddresses.GetErrors()) {
                result.AddError(address.GetPortionAddressVerified().GetPathId(), error);
            }
            auto callback = std::make_shared<TDictionaryCallback>(AccessorsCallback, RequestId, std::move(portions), std::move(result));
            auto dictionaryAddresses = callback->BuildAddresses();
            if (dictionaryAddresses.empty()) {
                callback->OnResultReady({}, {}, THashMap<TDictionaryCache::TAddress, TString>{});
            } else {
                TDictionaryCache::AskObjects(Consumer, std::move(dictionaryAddresses), std::move(callback));
            }
        }

    public:
        TAdapterCallback(const std::shared_ptr<IDataAccessorRequestsSubscriber>& callback, const ui64 requestId,
            const NGeneralCache::TPortionsMetadataCachePolicy::EConsumer consumer)
            : AccessorsCallback(callback)
            , RequestId(requestId)
            , Consumer(consumer)
        {
        }
    };

    THashSet<NGeneralCache::TAccessorCacheAddress> addresses;
    for (const auto& address : request->BuildAddresses(GetTabletActorId())) {
        addresses.emplace(NGeneralCache::TAccessorCacheAddress(address));
    }
    TGeneralCache::AskObjects(request->GetConsumer(), std::move(addresses),
        std::make_shared<TAdapterCallback>(request->ExtractSubscriber(), request->GetRequestId(), request->GetConsumer()));
}

}   // namespace NKikimr::NOlap::NDataAccessorControl
