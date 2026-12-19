#pragma once

#include <util/stream/fwd.h>
#include <util/system/types.h>

namespace NKikimrSchemeOp {
    class TDirEntry;
} // namespace NKikimrSchemeOp

namespace NKikimr::NPQ::NMLP {

    class TTopicIdentity {
    public:
        TTopicIdentity() = default;

        static TTopicIdentity FromDirEntry(const NKikimrSchemeOp::TDirEntry& entry);

    private:
        TTopicIdentity(ui64 schemeshardId, ui64 pathId)
            : SchemeshardId(schemeshardId)
            , PathId(pathId)
        {
        }

        friend void Out(IOutputStream& o, const TTopicIdentity& value);

        ui64 SchemeshardId = 0; // scheme owner of the topic
        ui64 PathId = 0;        // LocalPathId of the topic
    };

} // namespace NKikimr::NPQ::NMLP
