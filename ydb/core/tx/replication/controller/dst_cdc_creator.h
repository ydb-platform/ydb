#pragma once

#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <util/generic/fwd.h>
#include <util/system/types.h>

namespace Ydb::Table {
    class ChangefeedDescription;
}

namespace NKikimr {
    struct TPathId;
}

namespace NKikimr::NReplication::NController {

NActors::IActor* CreateDstCdcCreator(const NActors::TActorId& parent, ui64 schemeShardId, const NActors::TActorId& proxy,
    const TString& database, const TPathId& replicationPathId, ui64 rid, ui64 tid, const TString& srcPath,
    const TPathId& tablePathId, const Ydb::Table::ChangefeedDescription& sourceStream, const TString& consumer,
    bool fromBackup = false);

}
