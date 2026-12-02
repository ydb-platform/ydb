#include "restore_request.h"

#include "direct_block_group.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/datetime/base.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration MinListRetryDelay = TDuration::MilliSeconds(100);
constexpr TDuration MaxListRetryDelay = TDuration::Seconds(10);

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TRestoreRequestExecutor::TRestoreRequestExecutor(
    NActors::TActorSystem* actorSystem,
    IDirectBlockGroupPtr directBlockGroup,
    THostMask hostsToList)
    : ActorSystem(actorSystem)
    , DirectBlockGroup(std::move(directBlockGroup))
    , HostsToList(hostsToList)
    , Response(std::make_unique<TAggregatedListPBufferResponse>())
    , ListRetryDelays(
          MaxHostCount,
          TBackoffDelayProvider(MinListRetryDelay, MaxListRetryDelay))
{}

TRestoreRequestExecutor::~TRestoreRequestExecutor()
{
    if (!Promise.IsReady()) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "TRestoreRequestExecutor. Reply not sent");

        Y_ABORT_UNLESS(false);
    }
}

void TRestoreRequestExecutor::Run()
{
    Y_ABORT_UNLESS(!HostsToList.Empty());

    for (const auto host: HostsToList) {
        DoListPBuffers(host);
    }
}

NThreading::TFuture<TAggregatedListPBufferResponse>
TRestoreRequestExecutor::GetFuture() const
{
    return Promise.GetFuture();
}

void TRestoreRequestExecutor::DoListPBuffers(THostIndex hostIndex)
{
    auto future = DirectBlockGroup->ListPBuffers(hostIndex);
    future.Subscribe(
        [self = shared_from_this(), hostIndex]   //
        (const NThreading::TFuture<TListPBufferResponse>& f)
        {
            //
            self->OnResponse(hostIndex, UnsafeExtractValue(f));
        });
}

void TRestoreRequestExecutor::OnResponse(
    THostIndex hostIndex,
    TListPBufferResponse response)
{
    if (HasError(response.Error)) {
        LOG_WARN(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "TRestoreRequestExecutor. List of host %u failed: %s",
            static_cast<ui32>(hostIndex),
            FormatError(response.Error).Quote().c_str());

        // A failed list may hide a copy, so the host is asked again.
        const TDuration delay =
            ListRetryDelays[hostIndex].GetDelayAndIncrease();
        DirectBlockGroup->Schedule(
            delay,
            [self = shared_from_this(), hostIndex]()
            {
                self->DoListPBuffers(hostIndex);   //
            });
        return;
    }

    Response->Meta[hostIndex] = std::move(response.Meta);
    if (Response->Meta.size() == HostsToList.Count()) {
        Reply(MakeError(S_OK));
    }
}

void TRestoreRequestExecutor::Reply(NProto::TError error)
{
    Response->Error = std::move(error);
    Promise.TrySetValue(std::move(*Response));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
