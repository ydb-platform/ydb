#include "long_tx_write_flow_control.h"

#include <ydb/core/formats/arrow/size_calcer.h>
#include <ydb/core/kqp/predictor/kqp_predictor.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_service.h>
#include <ydb/core/tx/data_events/shard_writer.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/aclib/user_context.h>
#include <ydb/library/actors/prof/tag.h>
#include <ydb/library/actors/wilson/wilson_profile_span.h>
#include <ydb/library/signals/object_counter.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::LONG_TX_SERVICE

namespace NKikimr {

namespace {

ui64 GetMemoryInFlightLimit() {
    static std::atomic_uint64_t DEFAULT_MEMORY_IN_FLIGHT_LIMIT{0};

    if (HasAppData() && AppDataVerified().ColumnShardConfig.GetProxyMemoryInFlightLimit()) {
        return AppDataVerified().ColumnShardConfig.GetProxyMemoryInFlightLimit();
    }

    if (DEFAULT_MEMORY_IN_FLIGHT_LIMIT.load() == 0) {
        uint64_t oldValue = 0;
        const uint64_t newValue = NKqp::TStagePredictor::GetPossibleMaxLimitThreads() * 10_MB;
        DEFAULT_MEMORY_IN_FLIGHT_LIMIT.compare_exchange_strong(oldValue, newValue);
    }
    return DEFAULT_MEMORY_IN_FLIGHT_LIMIT.load();
}

}

namespace NTxProxy {
using namespace NActors;
using namespace NLongTxService;

// Common logic of LongTx Write that takes care of splitting the data according to the sharding scheme,
// sending it to shards and collecting their responses
template <class TLongTxWriteImpl>
class TLongTxWriteBase: public TActorBootstrapped<TLongTxWriteImpl>,
                        NColumnShard::TMonitoringObjectsCounter<TLongTxWriteBase<TLongTxWriteImpl>> {
    using TBase = TActorBootstrapped<TLongTxWriteImpl>;
    static inline TAtomicCounter MemoryInFlight = 0;

protected:
    using TThis = typename TBase::TThis;

public:
    TLongTxWriteBase(
        const TString& databaseName,
        const TString& path,
        const TString& token,
        const TLongTxId& longTxId,
        const TString& dedupId,
        TIntrusivePtr<NACLib::TUserContext> userCtx,
        TDuration writeTimeout,
        const TWorkloadManagerContext& workloadManagerContext)
        : DatabaseName(databaseName)
        , Path(path)
        , DedupId(dedupId)
        , LongTxId(longTxId)
        , ActorSpan(0, NWilson::TTraceId::NewTraceId(0, Max<ui32>()), "TLongTxWriteBase")
        , UserCtx(userCtx)
        , WriteTimeout(writeTimeout)
        , WorkloadManagerContext(workloadManagerContext)
        , Counters(std::make_shared<NEvWrite::TCSUploadCounters>())  {
        if (token) {
            UserToken.emplace(token);
        }
    }

    virtual ~TLongTxWriteBase() {
        YDB_LOG_VERIFY(MemoryInFlight.Sub(InFlightSize) >= 0);
        Counters->OnMemoryInflight(MemoryInFlight.Val(), GetMemoryInFlightLimit());
    }

protected:
    void ProceedWithSchema(const NSchemeCache::TSchemeCacheNavigate& resp) {
        NWilson::TProfileSpan pSpan = ActorSpan.BuildChildrenSpan("ProceedWithSchema");
        if (resp.ErrorCount > 0) {
            // TODO: map to a correct error
            return ReplyError(Ydb::StatusIds::SCHEME_ERROR, "There was an error during table query");
        }

        if (WriteTimeout == TDuration::Zero()) {
            return ReplyError(Ydb::StatusIds::TIMEOUT, "operation timeout exhausted before shard writes started");
        }

        auto& entry = resp.ResultSet[0];

        if (UserToken && entry.SecurityObject) {
            const ui32 access = NACLib::UpdateRow;
            if (!entry.SecurityObject->CheckAccess(access, *UserToken)) {
                RaiseIssue(MakeIssue(
                    NKikimrIssues::TIssuesIds::ACCESS_DENIED, TStringBuilder() << "User has no permission to perform writes to this table"
                                                                               << " user: " << UserToken->GetUserSID() << " path: " << Path));
                return ReplyError(Ydb::StatusIds::UNAUTHORIZED);
            }
        }

        auto accessor = ExtractDataAccessor();
        YDB_LOG_VERIFY(!InFlightSize);
        InFlightSize = accessor->GetSize();
        const i64 sizeInFlight = MemoryInFlight.Add(InFlightSize);

        Counters->OnMemoryInflight(sizeInFlight, GetMemoryInFlightLimit());
        if (GetMemoryInFlightLimit() < (ui64)sizeInFlight && sizeInFlight != InFlightSize) {
            return ReplyError(Ydb::StatusIds::OVERLOADED, "a lot of memory in flight");
        }

        auto shardsSplitter = NEvWrite::IShardsSplitter::BuildSplitter(entry);
        if (!shardsSplitter) {
            return ReplyError(Ydb::StatusIds::BAD_REQUEST, "Shard splitter not implemented for table kind");
        }

        auto initStatus = shardsSplitter->SplitData(entry, *accessor);
        if (!initStatus.Ok()) {
            return ReplyError(initStatus.GetStatus(), initStatus.GetErrorMessage());
        }
        accessor.reset();

        const auto& splittedData = shardsSplitter->GetSplitData();
        const auto& shardsInRequest = splittedData.GetShardRequestsCount();
        InternalController = std::make_shared<NEvWrite::TWritersController>(shardsInRequest, this->SelfId(), LongTxId, Counters);

        Counters->OnSplitByShards(shardsInRequest);
        ui32 sumBytes = 0;
        ui32 rowsCount = 0;
        ui32 writeIdx = 0;
        for (auto& [shard, infos] : splittedData.GetShardsInfo()) {
            for (auto&& shardInfo : infos) {
                Counters->OnRequest(shardInfo->GetRowsCount(), shardInfo->GetBytes());
                sumBytes += shardInfo->GetBytes();
                rowsCount += shardInfo->GetRowsCount();
                this->Register(new NEvWrite::TShardWriter(shard, shardsSplitter->GetTableId(), shardsSplitter->GetSchemaVersion(), DedupId,
                    shardInfo, ActorSpan, InternalController, ++writeIdx, WriteTimeout, UserCtx, WorkloadManagerContext));
            }
        }
        pSpan.Attribute("affected_shards_count", (long)splittedData.GetShardsInfo().size());
        pSpan.Attribute("bytes", (long)sumBytes);
        pSpan.Attribute("rows", (long)rowsCount);
        pSpan.Attribute("shards_count", (long)splittedData.GetShardsCount());
        YDB_LOG_DEBUG("Affected shards",
            {"affectedShardsCount", splittedData.GetShardsInfo().size()},
            {"shardsCount", splittedData.GetShardsCount()},
            {"path", Path},
            {"shardsInfo", splittedData.ShortLogString(32)});
        this->Become(&TThis::StateMain);
    }

private:
    STFUNC(StateMain) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NEvWrite::TWritersController::TEvPrivate::TEvShardsWriteResult, Handle);
            hFunc(TEvLongTxService::TEvAttachColumnShardWritesResult, Handle);
        }
    }

    void Handle(NEvWrite::TWritersController::TEvPrivate::TEvShardsWriteResult::TPtr& ev) {
        NWilson::TProfileSpan pSpan(0, ActorSpan.GetTraceId(), "ShardsWriteResult");
        const auto* msg = ev->Get();
        if (msg->Status == Ydb::StatusIds::SUCCESS) {
            ReplySuccess();
        } else {
            Y_ABORT_UNLESS(msg->Status != Ydb::StatusIds::SUCCESS);
            for (auto& issue : msg->Issues) {
                RaiseIssue(issue);
            }
            ReplyError(msg->Status);
        }
    }

    void Handle(TEvLongTxService::TEvAttachColumnShardWritesResult::TPtr& ev) {
        NWilson::TProfileSpan pSpan(0, ActorSpan.GetTraceId(), "AttachColumnShardWritesResult");
        const auto* msg = ev->Get();

        if (msg->Record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(msg->Record.GetIssues(), issues);
            for (auto& issue : issues) {
                RaiseIssue(issue);
            }
            return ReplyError(msg->Record.GetStatus());
        }
        ReplySuccess();
    }

protected:
    virtual std::unique_ptr<NEvWrite::IShardsSplitter::IEvWriteDataAccessor> ExtractDataAccessor() = 0;
    virtual void RaiseIssue(const NYql::TIssue& issue) = 0;
    virtual void ReplyError(Ydb::StatusIds::StatusCode status, const TString& message = TString()) = 0;
    virtual void ReplySuccess() = 0;

protected:
    const TString DatabaseName;
    const TString Path;
    const TString DedupId;
    TLongTxId LongTxId;

private:
    i64 InFlightSize = 0;
    std::optional<NACLib::TUserToken> UserToken;
    NWilson::TProfileSpan ActorSpan;
    NEvWrite::TWritersController::TPtr InternalController;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;
    // Per-shard write budget. Post-admit callers pass what remains of the client timeout so wait
    // time is not refunded as a fresh 20s; the legacy BulkUpsert path keeps the historical 20s cap.
    TDuration WriteTimeout;
    const TWorkloadManagerContext WorkloadManagerContext;
    std::shared_ptr<NEvWrite::TCSUploadCounters> Counters;
};

// LongTx Write implementation called from the inside of YDB (e.g. as a part of BulkUpsert call)
// NOTE: permission checks must have been done by the caller
class TLongTxWriteInternal: public TLongTxWriteBase<TLongTxWriteInternal> {
    using TBase = TLongTxWriteBase<TLongTxWriteInternal>;

    class TParsedBatchData: public NEvWrite::IShardsSplitter::IEvWriteDataAccessor {
    private:
        using TBase = NEvWrite::IShardsSplitter::IEvWriteDataAccessor;
        std::shared_ptr<arrow::RecordBatch> Batch;

    public:
        TParsedBatchData(std::shared_ptr<arrow::RecordBatch> batch)
            : TBase(NArrow::GetBatchMemorySize(batch))
            , Batch(batch) {
        }

        std::shared_ptr<arrow::RecordBatch> GetDeserializedBatch() const override {
            return Batch;
        }

        TString GetSerializedData() const override {
            return NArrow::SerializeBatchNoCompression(Batch);
        }
    };

    std::unique_ptr<NEvWrite::IShardsSplitter::IEvWriteDataAccessor> DataAccessor;

public:
    explicit TLongTxWriteInternal(const TActorId& replyTo, const TLongTxId& longTxId, const TString& dedupId, const TString& databaseName,
        const TString& path, std::shared_ptr<const NSchemeCache::TSchemeCacheNavigate> navigateResult, std::shared_ptr<arrow::RecordBatch> batch,
        std::shared_ptr<NYql::TIssues> issues, TIntrusivePtr<NACLib::TUserContext> userCtx,
        TDuration writeTimeout, const TWorkloadManagerContext& workloadManagerContext)
        : TBase(databaseName, path, TString(), longTxId, dedupId, userCtx, writeTimeout, workloadManagerContext)
        , ReplyTo(replyTo)
        , NavigateResult(navigateResult)
        , Batch(batch)
        , Issues(issues) {
        Y_ABORT_UNLESS(Issues);
        DataAccessor = std::make_unique<TParsedBatchData>(Batch);
    }

    void Bootstrap() {
        Y_ABORT_UNLESS(NavigateResult);
        ProceedWithSchema(*NavigateResult);
    }

protected:
    std::unique_ptr<NEvWrite::IShardsSplitter::IEvWriteDataAccessor> ExtractDataAccessor() override {
        YDB_LOG_VERIFY(DataAccessor);
        return std::move(DataAccessor);
    }

    void RaiseIssue(const NYql::TIssue& issue) override {
        Issues->AddIssue(issue);
    }

    void ReplyError(Ydb::StatusIds::StatusCode status, const TString& message = TString()) override {
        if (!message.empty()) {
            Issues->AddIssue(NYql::TIssue(message));
        }
        this->Send(ReplyTo, new TEvents::TEvCompleted(0, status));
        PassAway();
    }

    void ReplySuccess() override {
        this->Send(ReplyTo, new TEvents::TEvCompleted(0, Ydb::StatusIds::SUCCESS));
        PassAway();
    }

private:
    const TActorId ReplyTo;
    std::shared_ptr<const NSchemeCache::TSchemeCacheNavigate> NavigateResult;
    std::shared_ptr<arrow::RecordBatch> Batch;
    std::shared_ptr<NYql::TIssues> Issues;
};

void DoLongTxWriteSameMailbox(const TActorContext& ctx, const TActorId& replyTo, const NLongTxService::TLongTxId& longTxId,
    const TString& dedupId, const TString& databaseName, const TString& path,
    std::shared_ptr<const NSchemeCache::TSchemeCacheNavigate> navigateResult, std::shared_ptr<arrow::RecordBatch> batch,
    std::shared_ptr<NYql::TIssues> issues, TIntrusivePtr<NACLib::TUserContext> userCtx, bool forceNoFlowControl,
    TInstant deadline, TDuration operationTimeout, const TWorkloadManagerContext& workloadManagerContext) {

    if (!forceNoFlowControl && NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::IsEnabled()) {
        StartLongTxWriteFlowControlled(ctx,
            NColumnShard::NFlowControl::TLongTxWrite(replyTo, longTxId, dedupId, databaseName, path, std::move(navigateResult),
                std::move(batch), std::move(issues), std::move(userCtx), deadline, operationTimeout, workloadManagerContext));
    } else {
        // Honour the caller's remaining budget (post-admit path passes what is left after wait).
        // Cap at the historical 20s shard default so a full BulkUpsert timeout does not silently
        // stretch each shard write from 20s to minutes. Also clamp by the absolute deadline so a
        // caller that passed the original timeout (not pre-subtracted) cannot run past it.
        TDuration writeTimeout = Min(TDuration::Seconds(20), operationTimeout);
        if (deadline != TInstant::Max()) {
            const TInstant now = NActors::TActivationContext::Now();
            writeTimeout = deadline > now ? Min(writeTimeout, deadline - now) : TDuration::Zero();
        }
        ctx.RegisterWithSameMailbox(new TLongTxWriteInternal(
            replyTo, longTxId, dedupId, databaseName, path, std::move(navigateResult), std::move(batch), std::move(issues),
            std::move(userCtx), writeTimeout, workloadManagerContext));
    }
}

//

}   // namespace NTxProxy
}   // namespace NKikimr
