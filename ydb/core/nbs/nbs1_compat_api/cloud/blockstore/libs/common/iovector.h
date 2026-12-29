#pragma once

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/sglist.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/io.pb.h>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TCopyStats
{
    ui32 TotalBlockCount = 0;
    ui32 VoidBlockCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

TSgList ResizeIOVector(NProto::TIOVector& iov, ui32 blockCount, ui32 blockSize);

TSgList GetSgList(const NProto::TIOVector& iov);
TSgList GetSgList(const NProto::TWriteBlocksRequest& request);

TResultOrError<TSgList> GetSgList(
    const NProto::TReadBlocksResponse& response,
    ui32 expectedBlockSize);

TCopyStats CopyToSgList(
    const NProto::TIOVector& src,
    const TSgList& dst,
    ui64 offsetInBlocks,
    ui32 blockSize);

size_t CopyToSgList(
    const NProto::TIOVector& srcData,
    const ui32 srcBlockSize,
    const TSgList& dstData,
    const ui32 dstBlockSize);

void TrimVoidBuffers(NProto::TIOVector& iov);

size_t CopyAndTrimVoidBuffers(
    TBlockDataRef src,
    ui32 blockCount,
    ui32 blockSize,
    NProto::TIOVector* dst);

[[nodiscard]] size_t CountVoidBuffers(const NProto::TIOVector& iov);

[[nodiscard]] bool IsAllZeroes(const char* src, size_t size);
[[nodiscard]] bool IsAllZeroes(TBlockDataRef dataRef);
[[nodiscard]] bool IsAllZeroes(const NProto::TIOVector& iov);
[[nodiscard]] bool IsAllZeroes(const TSgList& sglist);

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore
