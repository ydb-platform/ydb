#pragma once

#include "events.h"
#include "shards_splitter.h"
#include "workload_manager_context.h"

#include "common/modification_type.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/signals/owner.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/long_tx_service/public/events.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_profile_span.h>

namespace NKikimr::NEvWrite {

class TWriteIdForShard {
private:
    YDB_READONLY(ui64, ShardId, 0);
    YDB_READONLY(ui64, WriteId, 0);
    YDB_READONLY(ui64, WritePartId, 0);

public:
    TWriteIdForShard() = default;
    TWriteIdForShard(const ui64 shardId, const ui64 writeId, const ui32 writePartId)
        : ShardId(shardId)
        , WriteId(writeId)
        , WritePartId(writePartId) {
    }
};

class TCSUploadCounters: public NColumnShard::TCommonCountersOwner {
private:
    using TBase = NColumnShard::TCommonCountersOwner;
    NMonitoring::TDynamicCounters::TCounterPtr RequestsCount;
    NMonitoring::THistogramPtr CSReplyDuration;
    NMonitoring::THistogramPtr SucceedFullReplyDuration;
    NMonitoring::THistogramPtr FailedFullReplyDuration;
    NMonitoring::THistogramPtr BytesDistribution;
    NMonitoring::THistogramPtr RowsDistribution;
    NMonitoring::THistogramPtr ShardsCountDistribution;
    NMonitoring::TDynamicCounters::TCounterPtr RowsCount;
    NMonitoring::TDynamicCounters::TCounterPtr BytesCount;
    NMonitoring::TDynamicCounters::TCounterPtr FailsCount;
    NMonitoring::TDynamicCounters::TCounterPtr GlobalTimeoutCount;
    NMonitoring::TDynamicCounters::TCounterPtr RetryTimeoutCount;
    NMonitoring::TDynamicCounters::TCounterPtr RetryBySubscribeOnOverloadCount;
    NMonitoring::TDynamicCounters::TCounterPtr RetryBySubscribeOnOverloadLimitExceededCount;
    NMonitoring::TDynamicCounters::TCounterPtr MemoryInflightBytes;
    NMonitoring::TDynamicCounters::TCounterPtr MemoryInflightLimit;

public:
    TCSUploadCounters()
        : TBase("CSUpload")
        , RequestsCount(TBase::GetDeriviative("Requests"))
        , CSReplyDuration(TBase::GetHistogram("Replies/Shard/DurationMs", NMonitoring::ExponentialHistogram(15, 2, 10)))
        , SucceedFullReplyDuration(TBase::GetHistogram("Replies/Success/Full/DurationMs", NMonitoring::ExponentialHistogram(15, 2, 10)))
        , FailedFullReplyDuration(TBase::GetHistogram("Replies/Failed/Full/DurationMs", NMonitoring::ExponentialHistogram(15, 2, 10)))
        , BytesDistribution(TBase::GetHistogram("Requests/Bytes", NMonitoring::ExponentialHistogram(15, 2, 1024)))
        , RowsDistribution(TBase::GetHistogram("Requests/Rows", NMonitoring::ExponentialHistogram(15, 2, 16)))
        , ShardsCountDistribution(TBase::GetHistogram("Requests/ShardSplits", NMonitoring::LinearHistogram(50, 1, 1)))
        , RowsCount(TBase::GetDeriviative("Rows"))
        , BytesCount(TBase::GetDeriviative("Bytes"))
        , FailsCount(TBase::GetDeriviative("Fails"))
        , GlobalTimeoutCount(TBase::GetDeriviative("GlobalTimeouts"))
        , RetryTimeoutCount(TBase::GetDeriviative("RetryTimeouts"))
        , RetryBySubscribeOnOverloadCount(TBase::GetDeriviative("RetryBySubscribeOnOverload"))
        , RetryBySubscribeOnOverloadLimitExceededCount(TBase::GetDeriviative("RetryBySubscribeOnOverloadLimitExceeded"))
        , MemoryInflightBytes(TBase::GetValue("MemoryInflightBytes"))
        , MemoryInflightLimit(TBase::GetValue("MemoryInflightLimit"))
    {
    }

    void OnGlobalTimeout() const {
        GlobalTimeoutCount->Inc();
    }

    void OnRetryTimeout() const {
        RetryTimeoutCount->Inc();
    }

    void OnRetryBySubscribeOnOverload() const {
        RetryBySubscribeOnOverloadCount->Inc();
    }

    void OnRetryBySubscribeOnOverloadLimitExceeded() const {
        RetryBySubscribeOnOverloadLimitExceededCount->Inc();
    }

    void OnRequest(const ui64 rows, const ui64 bytes) const {
        BytesDistribution->Collect(bytes);
        RowsDistribution->Collect(rows);
        BytesCount->Add(bytes);
        RowsCount->Add(rows);
    }

    void OnCSFailed(const Ydb::StatusIds::StatusCode /*code*/) {
        FailsCount->Add(1);
    }

    void OnSplitByShards(const ui64 shardsCount) const {
        RequestsCount->Inc();
        ShardsCountDistribution->Collect(shardsCount);
    }

    void OnCSReply(const TDuration d) const {
        CSReplyDuration->Collect(d.MilliSeconds());
    }

    void OnSucceedFullReply(const TDuration d) const {
        SucceedFullReplyDuration->Collect(d.MilliSeconds());
    }

    void OnFailedFullReply(const TDuration d) const {
        FailedFullReplyDuration->Collect(d.MilliSeconds());
    }

    void OnMemoryInflight(const ui64 bytes, const ui64 limit) const {
        MemoryInflightBytes->Set(bytes);
        MemoryInflightLimit->Set(limit);
    }
};
// External transaction controller class
class TWritersController {
private:
    TAtomicCounter WritesCount = 0;
    TAtomicCounter WritesIndex = 0;
    TAtomicCounter FailsCount = 0;

    TAtomic HasCodeFail = 0;
    NYql::TIssues Issues;
    std::optional<Ydb::StatusIds::StatusCode> Code;

    NActors::TActorIdentity LongTxActorId;
    std::vector<TWriteIdForShard> WriteIds;
    const TMonotonic StartInstant = TMonotonic::Now();
    YDB_READONLY_DEF(NLongTxService::TLongTxId, LongTxId);
    YDB_READONLY_DEF(std::shared_ptr<TCSUploadCounters>, Counters);
    void SendReply() {
        if (FailsCount.Val()) {
            Counters->OnFailedFullReply(TMonotonic::Now() - StartInstant);
            YDB_LOG_VERIFY(Code);
            LongTxActorId.Send(LongTxActorId, new TEvPrivate::TEvShardsWriteResult(*Code, Issues));
        } else {
            Counters->OnSucceedFullReply(TMonotonic::Now() - StartInstant);
            LongTxActorId.Send(LongTxActorId, new TEvPrivate::TEvShardsWriteResult(Ydb::StatusIds::SUCCESS));
        }
    }

public:
    using TPtr = std::shared_ptr<TWritersController>;

    struct TEvPrivate {
        enum EEv {
            EvShardsWriteResult = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvEnd
        };

        static_assert(EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE), "expected EvEnd < EventSpaceEnd");

        struct TEvShardsWriteResult: TEventLocal<TEvShardsWriteResult, EvShardsWriteResult> {
            TEvShardsWriteResult() = default;
            Ydb::StatusIds::StatusCode Status;
            const NYql::TIssues Issues;

            explicit TEvShardsWriteResult(Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, const NYql::TIssues& issues = {})
                : Status(status)
                , Issues(issues) {
            }
        };
    };

    TWritersController(const ui32 writesCount, const NActors::TActorIdentity& longTxActorId, const NLongTxService::TLongTxId& longTxId,
                      std::shared_ptr<TCSUploadCounters> counters);
    void OnSuccess(const ui64 shardId, const ui64 writeId, const ui32 writePartId);
    void OnFail(const Ydb::StatusIds::StatusCode code, const TString& message);
    void OnFail(const Ydb::StatusIds::StatusCode code, NYql::TIssue issue);
};

class TShardWriter: public NActors::TActorBootstrapped<TShardWriter> {
private:
    using TBase = NActors::TActorBootstrapped<TShardWriter>;
    using IShardInfo = IShardsSplitter::IShardInfo;
    static const constexpr ui32 MaxRetriesPerShard = 10;
    static const constexpr ui32 OverloadedDelayMs = 200;

    const ui64 ShardId;
    const ui64 WritePartIdx;
    const ui64 TableId;
    const ui64 SchemaVersion;
    const TString DedupId;
    const IShardInfo::TPtr DataForShard;
    ui32 NumRetries = 0;
    TWritersController::TPtr ExternalController;
    const TActorId LeaderPipeCache;
    NWilson::TProfileSpan ActorSpan;
    const std::optional<TDuration> Timeout;
    const TMonotonic StartInstant = TMonotonic::Now();
    const bool RetryBySubscription;
    ui64 LastOverloadSeqNo = 0;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;
    const TWorkloadManagerContext WorkloadManagerContext;
    // Sticky: set when the shard ever answered STATUS_OVERLOADED, even if a later retry
    // succeeded. Reported to FCM so retry-by-subscription cannot launder overload into
    // success (which would grow the drain rate exactly when it must not).
    bool WasEverOverloaded = false;
    // Node that served the last write reply (0 until the first reply arrives).
    ui32 LastResultNodeId = 0;
    bool WriteOutcomeReported = false;

    void SendWriteRequest();
    static TDuration OverloadTimeout() noexcept;
    void SendToTablet(THolder<IEventBase> event) {
        Send(LeaderPipeCache, new TEvPipeCache::TEvForward(event.Release(), ShardId, true), IEventHandle::FlagTrackDelivery, 0,
            ActorSpan.GetTraceId());
    }

    void ReportTabletLocationToFlowControl(ui64 tabletId, ui32 nodeId);
    void ReportTabletLocationInvalidatedToFlowControl(ui64 tabletId);
    // Terminal, exactly-once per shard write. Drives FCM cohort/outcome rate control.
    void ReportWriteOutcomeToFlowControl();

public:
    TShardWriter(const ui64 shardId, const ui64 tableId, const ui64 schemaVersion, const TString& dedupId, const IShardInfo::TPtr& data,
        const NWilson::TProfileSpan& parentSpan, TWritersController::TPtr externalController, const ui32 writePartIdx,
        const std::optional<TDuration> timeout = std::nullopt,
        TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr, const TWorkloadManagerContext& workloadManagerContext = {});

    STFUNC(StateMain) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(NEvents::TDataEvents::TEvWriteResult, Handle);
            hFunc(TEvColumnShard::TEvOverloadReady, Handle);
            hFunc(NActors::TEvents::TEvWakeup, Handle);
        }
    }

    void Bootstrap();

    void Handle(NActors::TEvents::TEvWakeup::TPtr& ev);
    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev);
    void Handle(NEvents::TDataEvents::TEvWriteResult::TPtr& ev);
    void Handle(TEvColumnShard::TEvOverloadReady::TPtr& ev);

protected:
    void PassAway() override;

private:
    bool RetryWriteRequest(const bool delayed = true);
    bool IsMaxRetriesReached() const;
    ui32 GetMaxRetriesPerShard() const;
};
}   // namespace NKikimr::NEvWrite
