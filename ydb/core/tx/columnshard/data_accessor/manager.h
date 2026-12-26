#pragma once
#include "request.h"

#include "abstract/collector.h"

#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/general_cache/usage/abstract.h>
#include <ydb/core/tx/general_cache/usage/service.h>

#include <ydb/services/bg_tasks/abstract/interface.h>

namespace NKikimr::NOlap::NDataAccessorControl {

class IDataAccessorsManager {
private:
    virtual void DoAskData(const std::shared_ptr<TDataAccessorsRequest>& request) = 0;
    virtual void DoAddPortion(const std::shared_ptr<TPortionDataAccessor>& accessor) = 0;
    virtual void DoRemovePortion(const TPortionInfo::TConstPtr& portion) = 0;
    const NActors::TActorId TabletActorId;

public:
    const NActors::TActorId& GetTabletActorId() const {
        return TabletActorId;
    }

    IDataAccessorsManager(const NActors::TActorId& tabletActorId)
        : TabletActorId(tabletActorId)
    {
    }

    virtual ~IDataAccessorsManager() = default;

    void AddPortion(const std::shared_ptr<TPortionDataAccessor>& accessor) {
        DoAddPortion(accessor);
    }

    void RemovePortion(const TPortionInfo::TConstPtr& portion) {
        DoRemovePortion(portion);
    }

    void AskData(const std::shared_ptr<TDataAccessorsRequest>& request) {
        YDB_LOG_VERIFY(request);
        YDB_LOG_VERIFY(request->HasSubscriber());
        return DoAskData(request);
    }
};

class TDataAccessorsManagerContainer: public NBackgroundTasks::TControlInterfaceContainer<IDataAccessorsManager> {
private:
    using TBase = NBackgroundTasks::TControlInterfaceContainer<IDataAccessorsManager>;

public:
    using TBase::TBase;
};

class TActorAccessorsManager: public IDataAccessorsManager {
private:
    using TBase = IDataAccessorsManager;

    virtual void DoAskData(const std::shared_ptr<TDataAccessorsRequest>& request) override {
        class TAdapterCallback: public TGeneralCache::ICallback {
        private:
            std::shared_ptr<IDataAccessorRequestsSubscriber> AccessorsCallback;
            const ui64 RequestId;

            virtual bool DoIsAborted() const override {
                return AccessorsCallback->GetAbortionFlag() && AccessorsCallback->GetAbortionFlag()->Val();
            }

            virtual void DoOnResultReady(THashMap<NGeneralCache::TAccessorCacheAddress, NGeneralCache::TAccessorCacheObject>&& objectAddresses,
                THashSet<NGeneralCache::TAccessorCacheAddress>&& removedAddresses,
                ::NKikimr::NGeneralCache::NPublic::TErrorAddresses<NGeneralCache::TPortionsMetadataCachePolicy>&& errorAddresses) override {
                THashMap<ui64, std::shared_ptr<TPortionDataAccessor>> objects;
                for (auto&& i : objectAddresses) {
                    objects.emplace(i.first.GetPortionAddressVerified().GetPortionId(), i.second.GetPortionAccessorVerified());
                }
                THashSet<NGeneralCache::TGlobalPortionAddress> removedPortions;
                for (const auto& address : removedAddresses) {
                    removedPortions.emplace(address.GetPortionAddressVerified());
                }
                TDataAccessorsResult result;
                result.AddData(std::move(objects));
                result.AddRemovedData(std::move(removedPortions));
                for (auto&& i : errorAddresses.GetErrors()) {
                    result.AddError(i.first.GetPortionAddressVerified().GetPathId(), i.second);
                }
                AccessorsCallback->OnResult(RequestId, std::move(result));
            }

        public:
            TAdapterCallback(const std::shared_ptr<IDataAccessorRequestsSubscriber>& accCallback, const ui64 requestId)
                : AccessorsCallback(accCallback)
                , RequestId(requestId)
            {
            }
        };

        THashSet<NGeneralCache::TAccessorCacheAddress> addresses;
        for (auto&& address : request->BuildAddresses(GetTabletActorId())) {
            addresses.emplace(NGeneralCache::TAccessorCacheAddress(address));
        }
        NKikimr::NGeneralCache::TServiceOperator<NGeneralCache::TPortionsMetadataCachePolicy>::AskObjects(request->GetConsumer(),
            std::move(addresses), std::make_shared<TAdapterCallback>(request->ExtractSubscriber(), request->GetRequestId()));
    }

    virtual void DoAddPortion(const std::shared_ptr<TPortionDataAccessor>& accessor) override {
        THashMap<NGeneralCache::TAccessorCacheAddress, NGeneralCache::TAccessorCacheObject> add;
        THashSet<NGeneralCache::TAccessorCacheAddress> remove;
        NGeneralCache::TAccessorCacheAddress address(
            NGeneralCache::TGlobalPortionAddress(GetTabletActorId(), accessor->GetPortionInfo().GetAddress()));
        add.emplace(std::move(address), NGeneralCache::TAccessorCacheObject(accessor));
        NKikimr::NGeneralCache::TServiceOperator<NGeneralCache::TPortionsMetadataCachePolicy>::ModifyObjects(
            GetTabletActorId(), std::move(add), std::move(remove));
    }

    virtual void DoRemovePortion(const TPortionInfo::TConstPtr& portion) override {
        THashMap<NGeneralCache::TAccessorCacheAddress, NGeneralCache::TAccessorCacheObject> add;
        THashSet<NGeneralCache::TAccessorCacheAddress> remove;
        remove.emplace(NGeneralCache::TAccessorCacheAddress(NGeneralCache::TGlobalPortionAddress(GetTabletActorId(), portion->GetAddress())));
        NKikimr::NGeneralCache::TServiceOperator<NGeneralCache::TPortionsMetadataCachePolicy>::ModifyObjects(
            GetTabletActorId(), std::move(add), std::move(remove));
    }

public:
    TActorAccessorsManager(const NActors::TActorId& tabletActorId)
        : TBase(tabletActorId)
    {
        YDB_LOG_VERIFY(!!tabletActorId);
    }
};

}   // namespace NKikimr::NOlap::NDataAccessorControl
