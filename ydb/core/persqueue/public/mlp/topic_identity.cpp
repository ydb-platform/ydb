#include "topic_identity.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/stream/output.h>
#include <util/string/cast.h>

namespace NKikimr::NPQ::NMLP {

    TTopicIdentity TTopicIdentity::FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry) {
        return TTopicIdentity(entry.GetSchemeshardId(), entry.GetPathId());
    }

    void Out(IOutputStream& o, const TTopicIdentity& value) {
        o << IntToString<16>(value.SchemeshardId) << '-' << IntToString<16>(value.PathId);
    }

} // namespace NKikimr::NPQ::NMLP

template <>
void Out<NKikimr::NPQ::NMLP::TTopicIdentity>(IOutputStream& o, const NKikimr::NPQ::NMLP::TTopicIdentity& value) {
    NKikimr::NPQ::NMLP::Out(o, value);
}
