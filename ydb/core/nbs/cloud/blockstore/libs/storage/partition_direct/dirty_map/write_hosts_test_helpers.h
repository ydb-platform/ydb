#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// Makes hosts whose writes have all answered: with a copy or with an error.
inline TWriteHostsState MakeAnsweredHosts(
    THostMask requested,
    THostMask withCopy)
{
    return {
        .Requested = requested,
        .WithCopy = withCopy,
        .Confirmed = withCopy,
        .Uncertain = requested.Exclude(withCopy)};
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
