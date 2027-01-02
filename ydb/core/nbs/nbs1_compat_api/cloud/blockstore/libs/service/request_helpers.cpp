#include "request_helpers.h"

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

ui64 CalculateBytesCount(
    const NProto::TWriteBlocksRequest& request,
    const ui32 blockSize)
{
    Y_UNUSED(blockSize);

    ui64 bytesInBuffers = 0;
    for (const auto& buffer: request.GetBlocks().GetBuffers()) {
        bytesInBuffers += buffer.size();
    }
    return bytesInBuffers;
}

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore
