#pragma once

#include "replication.h"
#include "required.h"

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

struct TTopicMirrorSettings;

enum class ECdcOperation {
    None,
    WaitForDelivery,
    CompleteSetup,
    Detach,
};

struct TCdcDetachStream {
    TPathId PathId;
    bool Activate;
};

struct TDstAltererSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ETargetKind> Kind;
    TRequired<TPathId> DstPathId;
    TRequired<TReplication::EState> DesiredState;
    TPathId ReplicationPathId;
    TVector<TCdcDetachStream> CdcStreams;
    ECdcOperation CdcOperation = ECdcOperation::None;
    TPathId CdcTableId;
};

struct TDstTopicAltererSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TPathId> DstPathId;
    TRequired<TReplication::EState> DesiredState;
    bool Switchover = false;
    TPathId ReplicationPathId;
    ui32 PartitionCount = 0;
};

IActor* CreateDstAlterer(TReplication* replication, ui64 targetId, const TActorContext& ctx);
IActor* CreateDstAlterer(TDstAltererSettings settings);
IActor* CreateDstTopicAlterer(TDstTopicAltererSettings settings, TTopicMirrorSettings&& topicMirror);

}
