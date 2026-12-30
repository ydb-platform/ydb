#pragma once

#include "mon_model.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/public.h>

#include <util/generic/string.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

// Renders one App page. When RuntimeError is set, writes the banner and, on
// the Overview page only, still renders Overview after it.
TString RenderMonPage(
    const TMonPageData& data,
    const TVChunkConfigs& vChunkConfigs,
    const ITouchedProvider& touchedProvider);

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
