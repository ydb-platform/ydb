#include "request.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/sglist.h>

#include <util/generic/algorithm.h>

#include <cstring>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore::NProto {

////////////////////////////////////////////////////////////////////////////////

TWriteBlocksLocalRequest::TWriteBlocksLocalRequest(
    TWriteBlocksLocalRequest&& other) noexcept
    : TWriteBlocksRequest(std::move(other))
    , Sglist(std::move(other.Sglist))
    , BlocksCount(std::exchange(other.BlocksCount, 0))
    , OwnsSglist(std::exchange(other.OwnsSglist, false))
{}

TWriteBlocksLocalRequest::TWriteBlocksLocalRequest(
    const TWriteBlocksLocalRequest& source,
    TDependentTag)
{
    CopyWriteRequestMetadata(source, *this);
    Sglist = source.Sglist;
    BlocksCount = source.BlocksCount;
}

TWriteBlocksLocalRequest& TWriteBlocksLocalRequest::operator=(
    TWriteBlocksLocalRequest&& other) noexcept
{
    CloseOwnedSglist();

    Sglist = std::move(other.Sglist);
    BlocksCount = std::exchange(other.BlocksCount, 0);
    OwnsSglist = std::exchange(other.OwnsSglist, false);
    TWriteBlocksRequest::operator=(std::move(other));
    return *this;
}

TWriteBlocksLocalRequest::~TWriteBlocksLocalRequest()
{
    CloseOwnedSglist();
}

void TWriteBlocksLocalRequest::TakeDataOwnership()
{
    if (OwnsSglist || Sglist.Empty()) {
        return;
    }

    auto g = Sglist.Acquire();
    if (!g) {
        return;
    }

    MutableBlocks()->Clear();
    const auto& sgList = g.Get();
    TSgList newSgList;
    newSgList.reserve(sgList.size());
    for (const auto& block: sgList) {
        auto& buffer = *MutableBlocks()->AddBuffers();
        buffer.ReserveAndResize(block.Size());
        memcpy(buffer.begin(), block.Data(), block.Size());
        newSgList.emplace_back(buffer.data(), buffer.size());
    }
    Sglist = TGuardedSgList(std::move(newSgList));
    OwnsSglist = true;
}

void TWriteBlocksLocalRequest::CloseOwnedSglist()
{
    if (OwnsSglist) {
        Sglist.Close();
        OwnsSglist = false;
    }
}

void CopyWriteRequestMetadata(
    const TWriteBlocksRequest& source,
    TWriteBlocksRequest& destination)
{
    destination.MutableHeaders()->CopyFrom(source.GetHeaders());
    destination.SetDiskId(source.GetDiskId());
    destination.SetStartIndex(source.GetStartIndex());
    destination.SetFlags(source.GetFlags());
    destination.SetSessionId(source.GetSessionId());
    destination.SetBlockSize(source.GetBlockSize());
    destination.MutableChecksums()->CopyFrom(source.GetChecksums());
}

TWriteBlocksLocalRequest CopyRequest(const TWriteBlocksLocalRequest& request)
{
    return TWriteBlocksLocalRequest(
        request,
        TWriteBlocksLocalRequest::TDependentTag{});
}

TWriteBlocksRequest CopyRequest(const TWriteBlocksRequest& request)
{
    return request;
}

TZeroBlocksRequest CopyRequest(const TZeroBlocksRequest& request)
{
    return request;
}

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore::NProto
