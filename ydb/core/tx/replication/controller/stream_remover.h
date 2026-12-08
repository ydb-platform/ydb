#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

<<<<<<< HEAD
=======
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

>>>>>>> da89d58d62c (add replication id to consumer)
IActor* CreateStreamRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx);
IActor* CreateStreamRemover(const TActorId& parent, const TActorId& proxy, ui64 rid, ui64 tid,
    TReplication::ETargetKind kind, const TString& srcPath, const TString& streamName);

}
