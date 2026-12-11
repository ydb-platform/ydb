#pragma once

#include "replication.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

namespace NKikimrReplication {
    class TConsistencySettings;
}

namespace NKikimrScheme {
    enum EStatus : int;
}

namespace NKikimrSchemeOp {
    class TTableReplicationConfig;
}

namespace NKikimr::NReplication::NController {

struct TTopicMirrorSettings;

enum class EReplicationMode {
    ReadOnly,
};

enum class EConsistencyLevel {
    Row,
    Global,
};

NKikimrScheme::EStatus ConvertDstCreateStatus(NYdb::EStatus status);

EConsistencyLevel ConvertConsistencyLevel(const NKikimrReplication::TConsistencySettings& settings);

void FillReplicationConfig(
    NKikimrSchemeOp::TTableReplicationConfig& out,
    EReplicationMode mode,
    EConsistencyLevel consistency);
bool CheckReplicationConfig(
    const NKikimrSchemeOp::TTableReplicationConfig& in,
    EReplicationMode mode,
    EConsistencyLevel consistency,
    TString& error);

IActor* CreateDstCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
    const TString& database, const TPathId& pathId,
    ui64 rid, ui64 tid, TReplication::ETargetKind kind, const TString& srcPath, const TString& dstPath,
    EReplicationMode mode = EReplicationMode::ReadOnly,
    EConsistencyLevel consistency = EConsistencyLevel::Row, bool initialScan = true,
    TReplication::EState desiredState = TReplication::EState::Ready,
    bool switchover = false,
    const TString& streamName = {}, const TString& streamPath = {},
    bool strictOwnership = false, bool probeOnly = false); // probeOnly: report only whether the destination is ours
IActor* CreateDstTopicCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
    const TString& database, const TPathId& pathId,
    ui64 rid, ui64 tid, const TString& srcPath, const TString& dstPath,
    TTopicMirrorSettings&& topicMirror, bool switchover = false);

}
