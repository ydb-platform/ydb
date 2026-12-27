#include "manager.h"

namespace NKikimr::NOlap::NDataAccessorControl {

TActorAccessorsManager::TActorAccessorsManager(const NActors::TActorId& tabletActorId)
    : TBase(tabletActorId)
{
    YDB_LOG_ENSURE(!!tabletActorId);
}

void TActorAccessorsManager::DoAddPortion(const std::shared_ptr<TPortionDataAccessor>& accessor) {
    for (const auto& record : accessor->GetRecordsVerified()) {
        if (std::dynamic_pointer_cast<NArrow::NAccessor::TSubColumnsAccessorData>(record.GetMeta().GetAdditionalAccessorData())) {
            return;
        }
    }
    THashMap<TGeneralCache::TAddress, TGeneralCache::TObject> add;
    add.emplace(TGeneralCache::TAddress(GetTabletActorId(), accessor->GetPortionInfo().GetAddress()), TGeneralCache::TObject(accessor));
    TGeneralCache::ModifyObjects(GetTabletActorId(), std::move(add), {});
}

void TActorAccessorsManager::DoRemovePortion(const TPortionInfo::TConstPtr& portion) {
    THashSet<TGeneralCache::TAddress> remove;
    remove.emplace(GetTabletActorId(), portion->GetAddress());
    TGeneralCache::ModifyObjects(GetTabletActorId(), {}, std::move(remove));
}

void TActorAccessorsManager::DoAskData(const std::shared_ptr<TDataAccessorsRequest>& request) {
    class TAdapterCallback: public TGeneralCache::ICallback {
    private:
        const std::shared_ptr<IDataAccessorRequestsSubscriber> Subscriber;
        const ui64 RequestId;

        bool DoIsAborted() const override {
            const auto& flag = Subscriber->GetAbortionFlag();
            return flag && flag->Val();
        }

        void DoOnResultReady(THashMap<TGeneralCache::TAddress, TGeneralCache::TObject>&& objects, THashSet<TGeneralCache::TAddress>&& removed,
            NKikimr::NGeneralCache::NPublic::TErrorAddresses<NGeneralCache::TPortionsMetadataCachePolicy>&& errors) override {
            THashMap<ui64, std::shared_ptr<TPortionDataAccessor>> portions;
            for (const auto& [address, object] : objects) {
                portions.emplace(address.GetPortionId(), object.GetPortionAccessorVerified());
            }
            TDataAccessorsResult result;
            result.AddData(std::move(portions));
            result.AddRemovedData(std::move(removed));
            for (const auto& [address, error] : errors.GetErrors()) {
                result.AddError(address.GetPathId(), error);
            }
            Subscriber->OnResult(RequestId, std::move(result));
        }

    public:
        TAdapterCallback(std::shared_ptr<IDataAccessorRequestsSubscriber> subscriber, const ui64 requestId)
            : Subscriber(std::move(subscriber))
            , RequestId(requestId)
        {
        }
    };

    TGeneralCache::AskObjects(request->GetConsumer(), request->BuildAddresses(GetTabletActorId()),
        std::make_shared<TAdapterCallback>(request->ExtractSubscriber(), request->GetRequestId()));
}

}   // namespace NKikimr::NOlap::NDataAccessorControl
