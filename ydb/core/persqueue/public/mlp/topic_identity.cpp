#include "topic_identity.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr::NPQ::NMLP {

    TTopicIdentity TTopicIdentity::FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry) {
        return TTopicIdentity(entry.GetSchemeshardId(), entry.GetPathId());
    }

} // namespace NKikimr::NPQ::NMLP

Y_DECLARE_OUT_SPEC(, NKikimr::NPQ::NMLP::TTopicIdentity, stream, value) {
    stream << value.SchemeshardId << '-' << value.PathId;
}
