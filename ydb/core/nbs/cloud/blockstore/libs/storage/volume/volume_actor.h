#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet/partition_direct_actor.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/volume.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;

// NBS2 volume tablet. Serves nbsd control events and, through TPartitionActor,
// the disk datapath, monitoring page, vhost endpoint and delete.
class TVolumeActor final
    : public NBlockStore::NStorage::NPartitionDirect::TPartitionActor
{
public:
    TVolumeActor(const TActorId& tablet, NKikimr::TTabletStorageInfo* info);

protected:
    // Handles nbsd events. Pipe disconnects update ClientPipes and still
    // reach the partition handler.
    bool HandleVolumeEvent(TAutoPtr<IEventHandle>& ev) override;

private:
    // The MVP tracks one client in memory. A remount through another NBS1
    // service can register a new pipe before the previous one closes.
    TString RegisteredClientId;
    ui64 RegisteredMountSeqNumber = 0;
    THashSet<TActorId> ClientPipes;

    // Returns true if the pipe was registered. Removing the last pipe
    // releases the client registration.
    bool RemoveClientPipe(const TActorId& pipe);

    // The volume must have a loaded config for the requested disk, and must
    // not be tearing down.
    NProto::TError CheckVolume(const TString& diskId) const;

    // MVP exposes configured disk metadata; partition statistics and active
    // sessions are not reported.
    void HandleStatVolume(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    // Only configured metadata is checked; partition readiness is not awaited.
    void HandleWaitReady(
        const NNbs1CompatApi::NBlockStore::TEvVolume::TEvWaitReadyRequest::TPtr&
            ev,
        const NActors::TActorContext& ctx);

    // Registers the client pipe after validating the mount parameters.
    void HandleAddClient(
        const NNbs1CompatApi::NBlockStore::TEvVolume::TEvAddClientRequest::TPtr&
            ev,
        const NActors::TActorContext& ctx);

    // Removes only this connection's registration, preserving a remount on B.
    void HandleRemoveClient(
        const NNbs1CompatApi::NBlockStore::TEvVolume::TEvRemoveClientRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    // NBS2 volume tablet I/O events handling is not implemented.
    void HandleReadBlocks(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvReadBlocksRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    // Returns E_NOT_IMPLEMENTED until the tablet I/O events handling is
    // implemented.
    void HandleWriteBlocks(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvWriteBlocksRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    // Returns E_NOT_IMPLEMENTED until the tablet I/O events handling is
    // implemented.
    void HandleZeroBlocks(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvZeroBlocksRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);
};

}   // namespace NYdb::NBS::NStorage
