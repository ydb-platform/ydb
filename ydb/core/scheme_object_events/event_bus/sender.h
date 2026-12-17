#pragma once

#include <ydb/core/persqueue/writer/writer.h>

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

#include <functional>

namespace NKikimr::NSchemeObjectEvents {

using TPartitionWriterFactory = std::function<NActors::IActor*(
    const NActors::TActorId& client,
    ui64 tabletId,
    ui32 partitionId,
    const NPQ::TPartitionWriterOpts& opts)>;

struct TEventSenderConfig {
    TString TopicPath;
    TString SourceId;
    NActors::TActorId OwnerId;
    ui32 PartitionId = 0;
    TDuration InitialRetryDelay = TDuration::MilliSeconds(100);
    TDuration MaxRetryDelay = TDuration::Seconds(10);
    TPartitionWriterFactory WriterFactory;
};

NActors::IActor* CreateEventSender(TEventSenderConfig config);

}
