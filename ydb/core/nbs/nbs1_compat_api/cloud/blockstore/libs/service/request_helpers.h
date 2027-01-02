#pragma once

#include "request.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/sglist.h>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

template <typename T>
    requires requires(const T& t) { t.BlocksCount; }
ui32 GetBlocksCount(const T& request)
{
    return request.BlocksCount;
}

template <typename T>
    requires requires(const T& t) { t.GetBlocksCount(); }
ui32 GetBlocksCount(const T& request)
{
    return request.GetBlocksCount();
}

ui64 CalculateBytesCount(
    const NProto::TWriteBlocksRequest& request,
    const ui32 blockSize);

template <typename T>
    requires requires(const T& t) { GetBlocksCount(t); }
ui64 CalculateBytesCount(const T& request, const ui32 blockSize)
{
    return GetBlocksCount(request) * static_cast<ui64>(blockSize);
}

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore
