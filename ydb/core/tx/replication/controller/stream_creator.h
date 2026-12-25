#pragma once

#include "replication.h"
#include "required.h"

#include <optional>

namespace NKikimr::NReplication::NController {

struct TStreamCreatorSettings {
    TRequired<TActorId> Parent;
    TRequired<TActorId> Proxy;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ITarget::IConfig::TPtr> Config;
    TRequired<TString> StreamName;
    TRequired<TString> StreamPath;
    TRequired<TString> ConsumerName;
    TRequired<TDuration> RetentionPeriod;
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
    bool BinaryCdc = false;
    bool CompressCdc = false;
};

// Topic autopartitioning is used only for streams without resolved timestamps.
std::optional<TDuration> GetStreamResolvedTimestamps(const TReplication& replication, const TReplication::ITarget& target);
IActor* CreateStreamCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool describeOnly = false);
IActor* CreateStreamCreator(TStreamCreatorSettings settings);

}
