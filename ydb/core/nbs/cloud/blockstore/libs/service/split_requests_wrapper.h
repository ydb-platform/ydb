#pragma once

#include "public.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_checksums.h>

namespace NYdb::NBS::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Splits requests that cross a stripe boundary into one sub-request per
// stripe. With EChecksumMode::Enabled, every WriteBlocksLocal forwarded
// downstream carries Checksums for exactly its range. Reads and zeroes are
// unchanged.
IStoragePtr CreateSplitRequestsStorageWrapper(
    IStoragePtr storage,
    EChecksumMode checksumMode);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore
