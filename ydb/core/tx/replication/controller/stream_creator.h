#pragma once

#include "replication.h"

#include <optional>

namespace NKikimr::NReplication::NController {

<<<<<<< HEAD
=======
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
    TString ConsumerReplicationId;
};

// Topic autopartitioning is used only for streams without resolved timestamps.
std::optional<TDuration> GetStreamResolvedTimestamps(const TReplication& replication, const TReplication::ITarget& target);
>>>>>>> da89d58d62c (add replication id to consumer)
IActor* CreateStreamCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool describeOnly = false);
IActor* CreateStreamCreator(const TActorId& parent, const TActorId& proxy, ui64 rid, ui64 tid,
    const TReplication::ITarget::IConfig::TPtr& config,
    const TString& streamName, const TString& streamPath, const TString& consumerName, const TDuration& bootstrapRetentionPeriod,
    const std::optional<TDuration>& resolvedTimestamps = std::nullopt,
    bool supportsTopicAutopartitioning = false, bool needCreate = true, bool schemaChanges = false,
    bool initialScan = true, bool describeOnly = false,
    TDuration streamRetentionPeriod = TDuration::Seconds(1),
    TDuration consumerAvailabilityPeriod = TDuration::Days(1),
    bool consumerImportant = false, bool enableOmitBackupAttribute = false,
    bool supportsKeyRangeAutopartitioning = false);

}
