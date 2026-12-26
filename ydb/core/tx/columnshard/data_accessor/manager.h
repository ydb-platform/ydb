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

    void DoAskData(const std::shared_ptr<TDataAccessorsRequest>& request) override;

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
