#include "topic_identity.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/digest/city.h>
#include <util/generic/guid.h>
#include <util/stream/output.h>
#include <util/string/cast.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NPQ::NMLP {

    TTopicIdentity TTopicIdentity::FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry) {
        return TTopicIdentity(entry.GetSchemeshardId(), entry.GetPathId());
    }

    TString TTopicIdentity::GuidString(ui32 partitionId, ui64 offset) const {
        // SchemeshardId, PathId, PartitionId and Offset are 224 bits, so they are hashed into the 128-bit TGUID.
        char key[28];
        WriteUnaligned<ui64>(key + 0, HostToLittle(SchemeshardId));
        WriteUnaligned<ui64>(key + 8, HostToLittle(PathId));
        WriteUnaligned<ui32>(key + 16, HostToLittle(partitionId));
        WriteUnaligned<ui64>(key + 20, HostToLittle(offset));
        const uint128 hash = CityHash128(key, sizeof(key));
        TGUID guid;
        const ui64 low = Uint128Low64(hash);
        const ui64 high = Uint128High64(hash);
        guid.dw[0] = static_cast<ui32>(low);
        guid.dw[1] = static_cast<ui32>(low >> 32);
        guid.dw[2] = static_cast<ui32>(high);
        guid.dw[3] = static_cast<ui32>(high >> 32);
        return guid.AsGuidString();
    }

    void Out(IOutputStream& o, const TTopicIdentity& value) {
        o << IntToString<16>(value.SchemeshardId) << '-' << IntToString<16>(value.PathId);
    }

} // namespace NKikimr::NPQ::NMLP

template <>
void Out<NKikimr::NPQ::NMLP::TTopicIdentity>(IOutputStream& o, const NKikimr::NPQ::NMLP::TTopicIdentity& value) {
    NKikimr::NPQ::NMLP::Out(o, value);
}
