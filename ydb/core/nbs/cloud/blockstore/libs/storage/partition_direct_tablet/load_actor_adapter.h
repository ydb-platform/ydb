#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_checksums.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/fast_path_service.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TLoadActorAdapter: public NActors::TActorBootstrapped<TLoadActorAdapter>
{
private:
    std::shared_ptr<TFastPathService> FastPathService;
    // With Enabled, every write request carries the DDisk-format checksums
    // of its sglist.
    const EChecksumMode ChecksumMode;

public:
    TLoadActorAdapter(
        std::shared_ptr<TFastPathService> fastPathService,
        EChecksumMode checksumMode);

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    STFUNC(StateWork);

    void HandleWriteBlocksRequest(
        const TEvService::TEvWriteBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReadBlocksRequest(
        const TEvService::TEvReadBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx);
};

NActors::TActorId CreateLoadActorAdapter(
    const NActors::TActorId& owner,
    std::shared_ptr<TFastPathService> fastPathService,
    EChecksumMode checksumMode);

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
