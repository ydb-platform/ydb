#pragma once

#include "replication.h"

#include <optional>

namespace NKikimr::NReplication::NController {

// Topic autopartitioning is used only for streams without resolved timestamps.
std::optional<TDuration> GetStreamResolvedTimestamps(const TReplication& replication, const TReplication::ITarget& target);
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
