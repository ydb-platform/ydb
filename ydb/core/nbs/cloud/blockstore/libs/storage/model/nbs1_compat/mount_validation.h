#pragma once

#include <ydb/core/nbs/cloud/storage/core/protos/error.pb.h>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore::NProto {
class TMountVolumeRequest;
class TAddClientRequest;
}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore::NProto

namespace NYdb::NBS::NBlockStore {

// Checks the supported classic gRPC mount contract without changing state.
NProto::TError ValidateMountParameters(
    const NNbs1CompatApi::NBlockStore::NProto::TMountVolumeRequest& request);

// Checks shared mount options before a tablet-pipe client is registered.
NProto::TError ValidateMountParameters(
    const NNbs1CompatApi::NBlockStore::NProto::TAddClientRequest& request);

}   // namespace NYdb::NBS::NBlockStore
