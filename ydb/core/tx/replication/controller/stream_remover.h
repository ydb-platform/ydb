#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

IActor* CreateStreamRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx);
struct TStreamRemoverSettings {
    TActorId Parent;
    TActorId Proxy;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    TString SrcPath;
    TString StreamName;
    TString SrcIdentity; // topics followed by schema sync: the creation the consumer was added to
};

IActor* CreateStreamRemover(TStreamRemoverSettings settings);

}
