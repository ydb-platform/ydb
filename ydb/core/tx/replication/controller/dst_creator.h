#pragma once

#include "replication.h"
#include "required.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/generic/hash_set.h>

#include <optional>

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

struct TDstCreatorSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<TActorId> Proxy;
    TRequired<TString> Database;
    TRequired<TPathId> PathId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ETargetKind> Kind;
    TRequired<TString> SrcPath;
    TRequired<TString> DstPath;
    EReplicationMode Mode = EReplicationMode::ReadOnly;
    EConsistencyLevel Consistency = EConsistencyLevel::Row;
    bool InitialScan = true;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    bool Switchover = false;
    TString StreamName;
    TString StreamPath;
    bool StrictOwnership = false;
    bool ProbeOnly = false; // report only whether the destination is ours
    std::optional<THashSet<TString>> IndexTargets; // src paths of the table's index targets relative to it; unset skips the check
};

enum class ETopicBootstrap {
    Create,
    Import,
    Switchover,
};

struct TDstTopicCreatorSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<TActorId> Proxy;
    TRequired<TString> Database;
    TRequired<TPathId> PathId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TString> SrcPath;
    TRequired<TString> DstPath;
    ETopicBootstrap Bootstrap = ETopicBootstrap::Create;
};

IActor* CreateDstCreator(TDstCreatorSettings settings);
IActor* CreateDstTopicCreator(TDstTopicCreatorSettings settings, TTopicMirrorSettings&& topicMirror);

}
