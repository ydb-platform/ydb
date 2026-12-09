#pragma once

#include <util/generic/ptr.h>
#include <util/datetime/base.h>
#include <util/generic/size_literals.h>

namespace NKikimr {
namespace NKqp {

struct TWriteActorSettings : TAtomicRefCount<TWriteActorSettings> {
    i64 InFlightMemoryLimitPerActorBytes = 64_MB;
    i64 ColumnShardMaxOperationBytes = 64_MB;
    i64 MaxForwardedSize = 64_MB;
    ui64 DataShardMaxWritePayloadBytes = 0;
    bool EnableDataShardWritePayloadLimit = false;

    TDuration StartRetryDelay = TDuration::Seconds(1);
    TDuration MaxRetryDelay = TDuration::Seconds(10);
    double UnsertaintyRatio = 0.5;
    double Multiplier = 2.0;

    ui64 MaxWriteAttempts = 5;
    ui64 MaxResolveAttempts = 5;
    ui64 MaxRetryResolvesPerShard = 5; // consecutive re-resolves caused by one shard before UNAVAILABLE
};

TWriteActorSettings GetWriteActorSettings();
void SetWriteActorSettings(TIntrusivePtr<TWriteActorSettings> ptr);

}
}
