#pragma once

#include <ydb/core/nbs/cloud/storage/core/libs/common/guarded_sglist.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/io.pb.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/mount.pb.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/ping.pb.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/volume.pb.h>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Classic NBS methods used by the NBS2 frontend. Local methods and ZeroBlocks
// are internal: ICv2 uses them, the gRPC method list does not.
// DescribeVolume is on gRPC because nbsd cells look up a disk before mount.
#define NBS1_COMPAT_SERVICE(xxx, ...)                                          \
    xxx(Ping, __VA_ARGS__)                                                     \
    xxx(DescribeVolume, __VA_ARGS__)                                           \
    xxx(MountVolume, __VA_ARGS__)                                              \
    xxx(UnmountVolume, __VA_ARGS__)                                            \
    xxx(ReadBlocks, __VA_ARGS__)                                               \
    xxx(WriteBlocks, __VA_ARGS__)                                              \
    xxx(ZeroBlocks, __VA_ARGS__)                                               \
    xxx(ReadBlocksLocal, __VA_ARGS__)                                          \
    xxx(WriteBlocksLocal, __VA_ARGS__)                                         \
    // NBS1_COMPAT_SERVICE

#define NBS1_COMPAT_BLOCKSTORE_GRPC_SERVICE(xxx, ...)                          \
    xxx(Ping, __VA_ARGS__)                                                     \
    xxx(DescribeVolume, __VA_ARGS__)                                           \
    xxx(MountVolume, __VA_ARGS__)                                              \
    xxx(UnmountVolume, __VA_ARGS__)                                            \
    xxx(ReadBlocks, __VA_ARGS__)                                               \
    xxx(WriteBlocks, __VA_ARGS__)

// NBS1_COMPAT_BLOCKSTORE_GRPC_SERVICE

namespace NProto {

struct TReadBlocksLocalRequest: public TReadBlocksRequest
{
    TGuardedSgList Sglist;
};

struct TReadBlocksLocalResponse: public TReadBlocksResponse
{
    TReadBlocksLocalResponse() = default;

    explicit TReadBlocksLocalResponse(TReadBlocksResponse&& base)
        : TReadBlocksResponse(std::move(base))
    {}
};

struct TWriteBlocksLocalRequest: public TWriteBlocksRequest
{
    struct TDependentTag
    {
    };

    TGuardedSgList Sglist;
    ui32 BlocksCount = 0;

    TWriteBlocksLocalRequest() = default;
    TWriteBlocksLocalRequest(const TWriteBlocksLocalRequest& request) = delete;
    TWriteBlocksLocalRequest(TWriteBlocksLocalRequest&& other) noexcept;
    TWriteBlocksLocalRequest(
        const TWriteBlocksLocalRequest& source,
        TDependentTag);
    TWriteBlocksLocalRequest& operator=(
        const TWriteBlocksLocalRequest& request) = delete;
    TWriteBlocksLocalRequest& operator=(
        TWriteBlocksLocalRequest&& other) noexcept;
    ~TWriteBlocksLocalRequest();

    void TakeDataOwnership();

    bool IsOwner() const
    {
        return OwnsSglist;
    }

private:
    bool OwnsSglist = false;

    void CloseOwnedSglist();
};

using TWriteBlocksLocalResponse = TWriteBlocksResponse;

void CopyWriteRequestMetadata(
    const TWriteBlocksRequest& source,
    TWriteBlocksRequest& destination);

TWriteBlocksLocalRequest CopyRequest(const TWriteBlocksLocalRequest& request);
TWriteBlocksRequest CopyRequest(const TWriteBlocksRequest& request);
TZeroBlocksRequest CopyRequest(const TZeroBlocksRequest& request);

}   // namespace NProto

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore
