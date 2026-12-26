#pragma once

#include <ydb/core/tablet_flat/tablet_flat_executed.h>

#include <ydb/library/actors/core/actor.h>

namespace NKikimr {
class TTabletStorageInfo;
}   // namespace NKikimr

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

// Idle BlockStorePartitionDirect tablet. SchemeShard still creates this shard,
// but the volume tablet does the work. The stub boots, reports itself active
// and handles only default tablet events.
class TPartitionStubActor final
    : public NKikimr::NTabletFlatExecutor::TTabletActor<
          NActors::TActor<TPartitionStubActor>>
    , public NKikimr::NTabletFlatExecutor::TTabletExecutedFlat
{
public:
    TPartitionStubActor(
        const NActors::TActorId& tablet,
        NKikimr::TTabletStorageInfo* info);

private:
    void StateInit(TAutoPtr<NActors::IEventHandle>& ev);
    STFUNC(StateWork);

    void DefaultSignalTabletActive(const NActors::TActorContext& ctx) override;
    void OnActivateExecutor(const NActors::TActorContext& ctx) override;
    void OnDetach(const NActors::TActorContext& ctx) override;
    void OnTabletDead(
        NKikimr::TEvTablet::TEvTabletDead::TPtr& ev,
        const NActors::TActorContext& ctx) override;
};

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
