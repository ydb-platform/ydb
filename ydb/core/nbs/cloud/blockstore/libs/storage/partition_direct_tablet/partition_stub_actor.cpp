#include "partition_stub_actor.h"

#include <ydb/core/engine/minikql/flat_local_tx_factory.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;

TPartitionStubActor::TPartitionStubActor(
    const TActorId& tablet,
    TTabletStorageInfo* info)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
{}

void TPartitionStubActor::StateInit(TAutoPtr<IEventHandle>& ev)
{
    StateInitImpl(ev, SelfId());
}

void TPartitionStubActor::DefaultSignalTabletActive(const TActorContext&)
{
    // SignalTabletActive is sent from OnActivateExecutor.
}

void TPartitionStubActor::OnActivateExecutor(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    SignalTabletActive(ctx);
}

void TPartitionStubActor::OnDetach(const TActorContext& ctx)
{
    Die(ctx);
}

void TPartitionStubActor::OnTabletDead(
    TEvTablet::TEvTabletDead::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Die(ctx);
}

STFUNC(TPartitionStubActor::StateWork)
{
    HandleDefaultEvents(ev, SelfId());
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
