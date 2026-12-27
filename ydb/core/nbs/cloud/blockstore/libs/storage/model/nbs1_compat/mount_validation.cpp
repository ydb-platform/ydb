#include "mount_validation.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/protos/volume.pb.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos/mount.pb.h>

namespace NYdb::NBS::NBlockStore {

namespace NCompatProto = NNbs1CompatApi::NBlockStore::NProto;

namespace {

template <typename TRequest>
NProto::TError ValidateCommonMountParameters(const TRequest& request)
{
    if (request.GetVolumeAccessMode() !=
            NCompatProto::VOLUME_ACCESS_READ_WRITE ||
        (request.GetVolumeMountMode() != NCompatProto::VOLUME_MOUNT_LOCAL &&
         request.GetVolumeMountMode() != NCompatProto::VOLUME_MOUNT_REMOTE))
    {
        return MakeError(E_NOT_IMPLEMENTED, "Unsupported NBS2 mount mode");
    }

    // TODO: Implement mount/writer generation and fencing, as well as disk fill
    // sequence/generation checks, before accepting nonzero generation values.
    if (request.GetMountSeqNumber() || request.GetFillSeqNumber() ||
        request.GetFillGeneration())
    {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "NBS2 mount generations are not implemented");
    }

    if (request.GetMountFlags() || request.GetThrottlingDisabled()) {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "Unsupported NBS2 mount parameters");
    }

    return {};
}

}   // namespace

NProto::TError ValidateMountParameters(
    const NCompatProto::TAddClientRequest& request)
{
    return ValidateCommonMountParameters(request);
}

NProto::TError ValidateMountParameters(
    const NCompatProto::TMountVolumeRequest& request)
{
    if (const auto error = ValidateCommonMountParameters(request);
        HasError(error))
    {
        return error;
    }

    // Cells clients handle encryption before forwarding and disable it on the
    // backend. Either ForceDisableEncryption value is valid without encryption.
    const auto& encryption = request.GetEncryptionSpec();
    if (!request.GetToken().empty() ||
        encryption.GetMode() != NCompatProto::NO_ENCRYPTION ||
        encryption.HasKeyPath() || encryption.HasKeyHash())
    {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "Unsupported NBS2 mount parameters");
    }

    // MVP simplification: for a given disk, only ClientId identifies the
    // session owner. InstanceId, IPC/version information and ForceRemoteBinding
    // are ignored; revisit their role with the full session/access contract.
    // RequestId and tracing headers describe individual requests, not sessions.
    return {};
}

}   // namespace NYdb::NBS::NBlockStore
