#pragma once

#include "replication.h"

#include <optional>

namespace NKikimr::NReplication::NController {

IActor* CreateStreamCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool describeOnly = false);
struct TStreamCreatorSettings {
    TActorId Parent;
    TActorId Proxy;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ITarget::IConfig::TPtr Config;
    TString StreamName;
    TString StreamPath;
    TString ConsumerName;
    TDuration RetentionPeriod;
    std::optional<TDuration> ResolvedTimestamps;
    bool SupportsTopicAutopartitioning = false;
    bool NeedCreate = true;
    bool SchemaChanges = false;
    bool InitialScan = true;
    bool DescribeOnly = false;
    TDuration StreamRetentionPeriod = TDuration::Seconds(1);
    TDuration ConsumerAvailabilityPeriod = TDuration::Days(1);
    bool ConsumerImportant = false;
    bool EnableOmitBackupAttribute = false;
    bool SupportsKeyRangeAutopartitioning = false;
};

IActor* CreateStreamCreator(TStreamCreatorSettings settings);

}
