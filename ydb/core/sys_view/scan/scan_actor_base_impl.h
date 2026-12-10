#pragma once

#include <ydb/core/kqp/common/events/scan.h>
#include <ydb/core/kqp/runtime/common/kqp_compute_context.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/mind/tenant_node_enumeration.h>
#include <ydb/core/sys_view/common/common.h>
#include <ydb/core/sys_view/common/utils.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/base/appdata.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/actors/protos/dq_status_codes.pb.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/sys_view_types.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

namespace NKikimr {
namespace NSysView {

template <typename TDerived>
class TScanActorBase : public TActorBootstrapped<TDerived>, public TSystemViewScanMode {
public:
    using TBase = TActorBootstrapped<TDerived>;

    TScanActorBase(const NActors::TActorId& ownerId, ui32 scanId,
        const TString& database, const NKikimrSysView::TSysViewDescription& sysViewInfo,
        const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns)
        : OwnerActorId(ownerId)
        , ScanId(scanId)
        , DatabaseName(database)
        , SysViewInfo(sysViewInfo)
        , TableRange(tableRange)
        , Columns(columns.begin(), columns.end())
    {}

    void Bootstrap(const TActorContext& ctx) {
        YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::Bootstrap: scan started",
            {"actorId", TBase::SelfId()},
            {"ownerId", OwnerActorId},
            {"scanId", ScanId},
            {"sysViewInfo", SysViewInfo.ShortDebugString()});

        auto sysViewServiceId = MakeSysViewServiceID(TBase::SelfId().NodeId());
        TBase::Send(sysViewServiceId, new TEvSysView::TEvGetScanLimiter());

        TBase::Schedule(Timeout, new TEvents::TEvWakeup());
        TBase::Become(&TDerived::StateLimiter);
    }

protected:
    // Views with access or database checks must run them before reporting an empty result.
    virtual void OnEmptyScan() {
        ReplyEmptyAndDie();
    }

    bool FinishIfEmpty() {
        if (!IsEmptyScan()) {
            return false;
        }
        ReplyEmptyAndDie();
        return true;
    }

    void SendThroughPipeCache(IEventBase* ev, ui64 tabletId) {
        DoPipeCacheUnlink = true;
        TBase::Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(ev, tabletId, true),
            IEventHandle::FlagTrackDelivery);
    }

    void SendBatch(THolder<NKqp::TEvKqpCompute::TEvScanData> batch) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::SendBatch: sending scan batch",
            {"actorId", TBase::SelfId()},
            {"rowCount", batch->Rows.size()},
            {"isFinished", batch->Finished});

        bool finished = batch->Finished;
        TBase::Send(OwnerActorId, batch.Release());
        if (finished) {
            this->PassAway();
        }
    }

    void HandleTimeout() {
        ReplyErrorAndDie(Ydb::StatusIds::TIMEOUT, "System view: timeout");
    }

    void HandleAbortExecution(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) {
        YDB_LOG_ERROR_COMP(NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::HandleAbortExecution: scan aborted",
            {"actorId", TBase::SelfId()},
            {"ownerId", OwnerActorId},
            {"scanId", ScanId},
            {"sysViewInfo", SysViewInfo.ShortDebugString()},
            {"code", NYql::NDqProto::StatusIds::StatusCode_Name(ev->Get()->Record.GetStatusCode())},
            {"error", ev->Get()->GetIssues().ToOneLineString()});

        this->PassAway();
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, const TString& message) {
        ReplyErrorAndDie(status, {NYql::TIssue(message)});
    }

    void ReplyErrorAndDie(Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues) {
        YDB_LOG_ERROR_COMP(NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::ReplyErrorAndDie: scan failed",
            {"actorId", TBase::SelfId()},
            {"ownerId", OwnerActorId},
            {"scanId", ScanId},
            {"sysViewInfo", SysViewInfo.ShortDebugString()},
            {"issues", issues.ToOneLineString()});

        auto error = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>();
        error->Record.SetStatus(status);
        IssuesToMessage(issues, error->Record.MutableIssues());

        TBase::Send(OwnerActorId, error.Release());

        this->PassAway();
    }

    void ReplyEmptyAndDie() {
        auto batch = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId);
        batch->Finished = true;
        TBase::Send(OwnerActorId, batch.Release());

        this->PassAway();
    }

    void PassAway() override {
        YDB_LOG_INFO_COMP(NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::PassAway: scan finished",
            {"actorId", TBase::SelfId()},
            {"ownerId", OwnerActorId},
            {"scanId", ScanId},
            {"sysViewInfo", SysViewInfo.ShortDebugString()});

        if (AllowedByLimiter) {
            ScanLimiter->Dec();
        }

        if (std::exchange(DoPipeCacheUnlink, false)) {
            TBase::Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(0));
        }

        TBase::PassAway();
    }

    template <typename TResponse, typename TEntry, typename TExtractorsMap, bool BatchSupport = false>
    void ReplyBatch(typename TResponse::TPtr& ev) {
        static TExtractorsMap extractors;

        const auto& record = ev->Get()->Record;
        auto batch = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId);

        TVector<TCell> cells;
        for (const auto& entry : record.GetEntries()) {
            for (auto column : Columns) {
                auto extractor = extractors.find(column.Tag);
                if (extractor == extractors.end()) {
                    cells.push_back(TCell());
                } else {
                    cells.push_back(extractor->second(entry));
                }
            }

            TArrayRef<const TCell> ref(cells);
            batch->Rows.emplace_back(TOwnedCellVec::Make(ref));
            cells.clear();
        }

        if constexpr (BatchSupport) {
            batch->Finished = record.GetLastBatch();
        } else {
            batch->Finished = true;
        }

        SendBatch(std::move(batch));
    }

    bool StringKeyIsInTableRange(const TVector<TString>& key) const {
        {
            bool equalPrefixes = true;
            for (size_t index : xrange(Min(TableRange.From.GetCells().size(), key.size()))) {
                if (auto cellFrom = TableRange.From.GetCells()[index]; !cellFrom.IsNull()) {
                    int cmp = cellFrom.AsBuf().compare(key[index]);
                    if (cmp < 0) {
                        equalPrefixes = false;
                        break;
                    }
                    if (cmp > 0) {
                        return false;
                    }
                    // cmp == 0, prefixes are equal, go further
                } else {
                    equalPrefixes = false;
                    break;
                }
            }
            if (equalPrefixes && !TableRange.FromInclusive) {
                return false;
            }
        }

        if (TableRange.To.GetCells().size()) {
            bool equalPrefixes = true;
            for (size_t index : xrange(Min(TableRange.To.GetCells().size(), key.size()))) {
                if (auto cellTo = TableRange.To.GetCells()[index]; !cellTo.IsNull()) {
                    int cmp = cellTo.AsBuf().compare(key[index]);
                    if (cmp > 0) {
                        equalPrefixes = false;
                        break;
                    }
                    if (cmp < 0) {
                        return false;
                    }
                    // cmp == 0, prefixes are equal, go further
                } else {
                    break;
                }
            }
            if (equalPrefixes && !TableRange.ToInclusive) {
                return false;
            }
        }

        return true;
    }

    void ReplyLimiterFailedAndDie() {
        ReplyErrorAndDie(Ydb::StatusIds::OVERLOADED, "System view: concurrent scans limit exceeded");
    }

private:
    virtual void ProceedToScan() = 0;

    void ReplyNavigateFailedAndDie() {
        ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, "System view: navigate failed");
    }

    void ReplyLookupFailedAndDie() {
        ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, "System view: tenant nodes lookup failed");
    }

    void HandleScanAck(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr& ev) {
        switch (FailState) {
            case LIMITER_FAILED:
                ReplyLimiterFailedAndDie();
                break;
            case NAVIGATE_FAILED:
                ReplyNavigateFailedAndDie();
                break;
            default:
                AckReceived = true;
                FreeSpace = ev->Get()->FreeSpace;
                break;
        }
    }

    virtual void HandleLimiter(TEvSysView::TEvGetScanLimiterResult::TPtr& ev) {
        ScanLimiter = ev->Get()->ScanLimiter;

        if (!ScanLimiter->Inc()) {
            FailState = LIMITER_FAILED;
            if (AckReceived) {
                ReplyLimiterFailedAndDie();
            }
            return;
        }

        AllowedByLimiter = true;

        using TNavigate = NSchemeCache::TSchemeCacheNavigate;

        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = DatabaseName;
        request->ResultSet.push_back({});

        auto& entry = request->ResultSet.back();
        entry.TableId = TPathId::FromProto(SysViewInfo.GetSourceObject());
        entry.Operation = TNavigate::EOp::OpPath;
        entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;

        TBase::Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        TBase::Become(&TDerived::StateNavigate);
    }

    void HandleNavigate(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;

        THolder<NSchemeCache::TSchemeCacheNavigate> request(ev->Get()->Request.Release());
        Y_ABORT_UNLESS(request->ResultSet.size() == 1);

        auto& entry = request->ResultSet.back();
        if (entry.Status != TNavigate::EStatus::Ok) {
            FailState = NAVIGATE_FAILED;
            if (AckReceived) {
                ReplyNavigateFailedAndDie();
            }
            return;
        }

        SchemeShardId = entry.DomainInfo->ExtractSchemeShard();

        if (entry.DomainInfo->Params.HasSysViewProcessor()) {
            SysViewProcessorId = entry.DomainInfo->Params.GetSysViewProcessor();
        }

        if (entry.DomainInfo->Params.HasHive()) {
            HiveId = entry.DomainInfo->Params.GetHive();
        } else {
            HiveId = AppData()->DomainsInfo->GetHive();
        }

        TenantName = CanonizePath(entry.Path);
        DomainKey = entry.DomainInfo->DomainKey;
        IsServerlessDatabase = entry.DomainInfo->IsServerless();

        DatabaseOwner = entry.Self->Info.GetOwner();
        Y_ABORT_UNLESS(entry.Self->Info.GetOwner() == entry.SecurityObject->GetOwnerSID());

        if (IsEmptyScan()) {
            OnEmptyScan();
            return;
        }

        TBase::Register(CreateTenantNodeEnumerationLookup(TBase::SelfId(), TenantName));
        TBase::Become(&TDerived::StateLookup);
    }

    void HandleLookup(TEvTenantNodeEnumerator::TEvLookupResult::TPtr& ev) {
        if (ev->Get()->Success) {
            for (auto& node : ev->Get()->AssignedNodes) {
                TenantNodes.insert(node);
            }
        }

        YDB_LOG_INFO_COMP(NKikimrServices::SYSTEM_VIEWS, "TScanActorBase::HandleLookup: scan prepared",
            {"actorId", TBase::SelfId()},
            {"schemeShardId", SchemeShardId},
            {"hiveId", HiveId},
            {"database", TenantName},
            {"databaseOwner", DatabaseOwner},
            {"domainKey", DomainKey},
            {"databaseNodeCount", TenantNodes.size()});

        ProceedToScan();
    }

    STFUNC(StateLimiter) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, HandleScanAck);
            hFunc(TEvSysView::TEvGetScanLimiterResult, HandleLimiter);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, HandleAbortExecution);
            cFunc(TEvents::TEvWakeup::EventType, HandleTimeout);
            cFunc(TEvents::TEvPoison::EventType, this->PassAway);
            default:
                YDB_LOG_CRIT_CTX_COMP(*TlsActivationContext, NKikimrServices::SYSTEM_VIEWS, "NSysView::TScanActorBase: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

    STFUNC(StateNavigate) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, HandleScanAck);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleNavigate);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, HandleAbortExecution);
            cFunc(TEvents::TEvWakeup::EventType, HandleTimeout);
            cFunc(TEvents::TEvPoison::EventType, this->PassAway);
            default:
                YDB_LOG_CRIT_CTX_COMP(*TlsActivationContext, NKikimrServices::SYSTEM_VIEWS, "NSysView::TScanActorBase: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

    STFUNC(StateLookup) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, HandleScanAck);
            hFunc(TEvTenantNodeEnumerator::TEvLookupResult, HandleLookup);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, HandleAbortExecution);
            cFunc(TEvents::TEvWakeup::EventType, HandleTimeout);
            cFunc(TEvents::TEvPoison::EventType, this->PassAway);
            default:
                YDB_LOG_CRIT_CTX_COMP(*TlsActivationContext, NKikimrServices::SYSTEM_VIEWS, "NSysView::TScanActorBase: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

protected:
    static constexpr TDuration Timeout = TDuration::Seconds(60);

    const NActors::TActorId OwnerActorId;
    const ui32 ScanId;

    const TString DatabaseName;
    const NKikimrSysView::TSysViewDescription SysViewInfo;

    TSerializedTableRange TableRange;
    TSmallVec<NMiniKQL::TKqpComputeContextBase::TColumn> Columns;

    ui64 SchemeShardId = 0;
    TPathId DomainKey;
    TString TenantName;
    bool IsServerlessDatabase = false;
    NACLib::TSID DatabaseOwner;
    THashSet<ui32> TenantNodes;
    ui64 HiveId = 0;
    ui64 SysViewProcessorId = 0;

    bool AckReceived = false;
    ui64 FreeSpace = 0;

    bool BatchRequestInFlight = false;
    bool DoPipeCacheUnlink = false;

    TIntrusivePtr<TScanLimiter> ScanLimiter;
    bool AllowedByLimiter = false;

    enum EFailState {
        OK,
        LIMITER_FAILED,
        NAVIGATE_FAILED
    } FailState = OK;
};

template <typename TDerived>
class TScanActorWithoutBackPressure : public TScanActorBase<TDerived> {
    using TBase = TScanActorBase<TDerived>;

public:
    using TBase::TBase;

protected:
    // Should scan all data inside call
    virtual void StartScan() = 0;

    void HandleAck() {
        TBase::AckReceived = true;
        DoScan();
    }

    void ProceedToScan() final {
        TBase::Become(&TDerived::StateScan);
        if (TBase::AckReceived) {
            DoScan();
        }
    }

private:
    void DoScan() {
        if (!ScanStarted) {
            ScanStarted = true;
            StartScan();
        }
    }

private:
    bool ScanStarted = false;
};

} // NSysView
} // NKikimr
