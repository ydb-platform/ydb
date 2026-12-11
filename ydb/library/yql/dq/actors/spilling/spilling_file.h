#pragma once

#include <ydb/library/yql/dq/actors/spilling/counters/spilling_counters.h>

#include <ydb/library/yql/dq/common/dq_common.h>
#include <ydb/library/actors/core/actor.h>

#include <util/system/types.h>
#include <util/generic/strbuf.h>
#include <util/folder/path.h>
#include <util/generic/guid.h>
#include <util/string/builder.h>
#include <util/thread/pool.h>

#include <limits>

namespace NYql::NDq {

struct TFileSpillingServiceConfig {
    TString Root;
    TString SpillingSessionId = CreateGuidAsString();
    ui64 MaxTotalSize = 0;
    ui64 MaxFileSize = std::numeric_limits<ui64>::max();
    ui64 MaxFilePartSize = std::numeric_limits<ui64>::max();

    ui32 IoThreadPoolWorkersCount = 2;
    ui32 IoThreadPoolQueueSize = 1000;
    bool CleanupOnShutdown = false;
    // Root must already exist, only the session directory is created inside it
    bool RequireExistingRoot = false;
};

inline NActors::TActorId MakeDqLocalFileSpillingServiceID(ui32 nodeId) {
    const char name[12] = "dq_lfspill";
    return NActors::TActorId(nodeId, TStringBuf(name, 12));
}

TFsPath GetDefaultSpillingRoot();

constexpr TStringBuf SpillingDirPrefix = "spilling-tmp-";

inline TString MakeSpillingNodeDirName(ui32 nodeId, TStringBuf username, TStringBuf sessionId) {
    return TStringBuilder() << SpillingDirPrefix << nodeId << "-" << sessionId << "-" << username;
}

NActors::IActor* CreateDqLocalFileSpillingActor(TTxId txId, const TString& details, const NActors::TActorId& client, bool removeBlobsAfterRead, ESpillingType spillingType);

NActors::IActor* CreateDqLocalFileSpillingService(const TFileSpillingServiceConfig& config, TIntrusivePtr<TSpillingCounters> counters,
    THolder<IThreadPool> ioThreadPool = {});

} // namespace NYql::NDq
