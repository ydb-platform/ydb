#pragma once

#include "replication.h"
#include "required.h"

namespace NKikimr::NReplication::NController {

struct TStreamRemoverSettings {
    TRequired<TActorId> Parent;
    TRequired<TActorId> Proxy;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ETargetKind> Kind;
    TRequired<TString> SrcPath;
    TRequired<TString> StreamName;
    TString SrcIdentity; // topics followed by schema sync: the creation the consumer was added to
    TString ConsumerReplicationId;
};

IActor* CreateStreamRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx);
IActor* CreateStreamRemover(TStreamRemoverSettings settings);

}
