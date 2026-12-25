#include "topic_identity.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/digest/city.h>
#include <util/generic/guid.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NPQ::NMLP {

    TTopicIdentity TTopicIdentity::FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry) {
        return TTopicIdentity(entry.GetSchemeshardId(), entry.GetPathId());
    }

    TString TTopicIdentity::GuidString(ui32 partitionId, ui64 offset) const {
        char key[20];
        WriteUnaligned<ui64>(key + 0, HostToLittle(SchemeshardId));
        WriteUnaligned<ui64>(key + 8, HostToLittle(PathId));
        WriteUnaligned<ui16>(key + 16, HostToLittle(static_cast<ui16>(partitionId >> 16)));
        WriteUnaligned<ui16>(key + 18, HostToLittle(static_cast<ui16>(offset >> 48)));
        const ui64 hash = CityHash64(key, sizeof(key));
        const ui64 visible = (ui64(partitionId & 0xffff) << 48) | (offset & 0xffffffffffffULL); // dw[2] high 16 = PartitionId, the rest of dw[2] and dw[3] = low 48 bits of Offset
        TGUID guid;
        guid.dw[0] = static_cast<ui32>(hash >> 32);
        guid.dw[1] = static_cast<ui32>(hash);
        guid.dw[2] = static_cast<ui32>(visible >> 32);
        guid.dw[3] = static_cast<ui32>(visible);
        return guid.AsGuidString();
    }

} // namespace NKikimr::NPQ::NMLP
