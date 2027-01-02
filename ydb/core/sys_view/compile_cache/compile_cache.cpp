#include "compile_cache.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/protobuf/interop/cast.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/core/base/auth.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/core/sys_view/auth/auth_scan_base.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/sys_view/scan/scan_actor_base_impl.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/scheduler_cookie.h>

#include <util/generic/size_literals.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SYSTEM_VIEWS

namespace NKikimr::NSysView {

namespace {

struct TEvPrivate {
    enum EEv {
        EvNodeRequestTimeout = NActors::TEvents::ES_PRIVATE,
    };

    struct TEvNodeRequestTimeout : public NActors::TEventLocal<TEvNodeRequestTimeout, EvNodeRequestTimeout> {
        const ui64 RequestId;

        explicit TEvNodeRequestTimeout(ui64 requestId)
            : RequestId(requestId)
        {}
    };
};

} // anonymous namespace

using namespace NActors;
using namespace NNodeWhiteboard;

class TCompileCacheQueriesScan : public NKikimr::NSysView::TScanActorBase<TCompileCacheQueriesScan> {
public:
    using TBase = NKikimr::NSysView::TScanActorBase<TCompileCacheQueriesScan>;

    static constexpr auto ActorActivityType() {
        return NKikimrServices::TActivity::KQP_SYSTEM_VIEW_SCAN;
    }

    using TCompileCacheQuery = NKikimrKqp::TCompileCacheQueryInfo;
    using TExtractor = std::function<TCell(const TCompileCacheQuery&, ui32)>;
    using TSchema = Schema::CompileCacheQueries;

    struct TQueryIdBound {
        TString Value;
        bool Inclusive = false;
    };

    struct TExtractorsMap : public THashMap<NTable::TTag, TExtractor> {
        TExtractorsMap() {
            insert({TSchema::NodeId::ColumnId, [] (const TCompileCacheQuery&, ui32 nodeId) {  // 1
                return TCell::Make<ui32>(nodeId);
            }});

            insert({TSchema::QueryId::ColumnId, [] (const TCompileCacheQuery& info, ui32) { // 2
                return TCell(info.GetQueryId().data(), info.GetQueryId().size());
            }});

            insert({TSchema::Query::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 3
                return TCell(info.GetQuery().data(), info.GetQuery().size());
            }});

            insert({TSchema::AccessCount::ColumnId, [] (const TCompileCacheQuery& info, ui32) { // 4
                return TCell::Make<ui64>(info.GetAccessCount());
            }});

            insert({TSchema::CompiledAt::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 5
                return TCell::Make<ui64>(info.GetCompiledQueryAt());
            }});

            insert({TSchema::UserSID::ColumnId, [] (const TCompileCacheQuery& info, ui32) {   // 6
                return TCell(info.GetUserSID().data(), info.GetUserSID().size());
            }});

            insert({TSchema::LastAccessedAt::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 7
                return TCell::Make<ui64>(info.GetLastAccessedAt());
            }});

            insert({TSchema::CompilationDurationMs::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 8
                return TCell::Make<ui64>(NProtoInterop::CastFromProto(info.GetCompilationDuration()).MilliSeconds());
            }});

            insert({TSchema::Warnings::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 9
                return TCell(info.GetWarnings());
            }});

            insert({TSchema::Metadata::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 10
                return TCell(info.GetMetaInfo());
            }});

            insert({TSchema::IsTruncated::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 11
                return TCell::Make<bool>(info.GetIsTruncated());
            }});

            insert({TSchema::QueryType::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 12
                return TCell(info.GetQueryType());
            }});

            insert({TSchema::Syntax::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 13
                return TCell(info.GetSyntax());
            }});

            // NULL in rows from nodes that predate the field.
            insert({TSchema::Kind::ColumnId, [] (const TCompileCacheQuery& info, ui32) {  // 14
                if (!info.HasKind()) {
                    return TCell();
                }
                const auto& name = TCompileCacheQuery::EKind_Name(info.GetKind());
                return TCell(name.data(), name.size());
            }});
        }
    };

    TCompileCacheQueriesScan(const NActors::TActorId& ownerId, ui32 scanId,
        const TString& database, const NKikimrSysView::TSysViewDescription& sysViewInfo,
        const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken)
        : TBase(ownerId, scanId, database, sysViewInfo, tableRange, columns)
        , UserToken(std::move(userToken))
    {
        // The key is (NodeId, QueryId) and the borders are key prefixes: a border
        // that stops at NodeId covers the whole node, while a border that also
        // carries QueryId splits the boundary node and must not drop it entirely.
        const auto& cellsFrom = TableRange.From.GetCells();
        if (cellsFrom.size() > 0 && !cellsFrom[0].IsNull()) {
            NodeIdFrom = cellsFrom[0].AsValue<ui32>();
            HasNodeIdFrom = true;
            if (cellsFrom.size() > 1) {
                // (NodeId, QueryId): the node itself stays in the range, QueryId
                // is bounded on that node only. A NULL QueryId sorts before any
                // value, so the node is covered completely.
                NodeIdFromBoundaryIncluded = true;
                if (!cellsFrom[1].IsNull()) {
                    QueryIdFrom = TQueryIdBound{TString(cellsFrom[1].AsBuf()), TableRange.FromInclusive};
                }
            } else {
                // (NodeId) prefix: an exclusive border means "after the whole node".
                NodeIdFromBoundaryIncluded = TableRange.FromInclusive;
            }
        }

        const auto& cellsTo = TableRange.To.GetCells();
        // A NULL upper NodeId precedes every Uint32, equivalent to an exclusive upper bound of zero.
        HasNodeIdTo = !cellsTo.empty();
        if (HasNodeIdTo && !cellsTo[0].IsNull()) {
            NodeIdTo = cellsTo[0].AsValue<ui32>();
            if (cellsTo.size() > 1) {
                // Cache UIDs are nonempty. Resolve NULL and empty upper bounds here:
                // older compile services use the empty string to mean "unbounded".
                if (!cellsTo[1].IsNull() && !cellsTo[1].AsBuf().empty()) {
                    NodeIdToBoundaryIncluded = true;
                    QueryIdTo = TQueryIdBound{TString(cellsTo[1].AsBuf()), TableRange.ToInclusive};
                }
            } else {
                // (NodeId) prefix: an exclusive border means "before the whole node".
                NodeIdToBoundaryIncluded = TableRange.ToInclusive;
            }
        }

        static TExtractorsMap extractors;
        ColumnsExtractors.reserve(Columns.size());
        ColumnsToRead.reserve(Columns.size());
        for (const auto& column : Columns) {
            auto it = extractors.find(column.Tag);
            ColumnsToRead.push_back(column.Tag);
            if (it != extractors.end()) {
                ColumnsExtractors.push_back(it->second);
            } else {
                // A newer planner may request columns this node does not know yet.
                ColumnsExtractors.emplace_back([] (const TCompileCacheQuery&, ui32) { return TCell(); });
            }
        }
    }

    void Bootstrap(const TActorContext& ctx) {
        ScanDeadline = ctx.Monotonic() + Timeout;
        TBase::Bootstrap(ctx);
    }

    STFUNC(StateScan) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqpCompute::TEvScanDataAck, Handle);
            hFunc(TEvents::TEvUndelivered, Undelivered);
            hFunc(NActors::TEvInterconnect::TEvNodeConnected, Connected);
            hFunc(NActors::TEvInterconnect::TEvNodeDisconnected, Disconnected);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, HandleAbortExecution);
            cFunc(TEvents::TEvWakeup::EventType, HandleScanTimeout);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            hFunc(NKqp::TEvKqp::TEvListQueryCacheQueriesResponse, Handle);
            hFunc(NKqp::TEvKqp::TEvListProxyNodesResponse, Handle);
            hFunc(TEvPrivate::TEvNodeRequestTimeout, HandleNodeRequestTimeout);
            default:
                YDB_LOG_CRIT_CTX(*TlsActivationContext, "NSysView::TCompileCacheQueriesScan: unexpected event",
                    {"eventType", ev->GetTypeRewrite()});
        }
    }

private:
    void HandleScanTimeout() {
        if (WaitingForAckSince && *WaitingForAckSince < ScanDeadline) {
            // No timer is needed while the reader is paused. Resume it with the next page.
            RearmTimeoutOnAck = true;
            return;
        }
        const auto now = TActivationContext::Monotonic();
        if (now < ScanDeadline) {
            Schedule(ScanDeadline - now, new TEvents::TEvWakeup());
        } else {
            HandleTimeout();
        }
    }

    void OnEmptyScan() override {
        ProceedToScan();
    }

    void ProceedToScan() override {
        if (IsServerlessDatabase) {
            ReplyUnsupportedDatabase("serverless");
            return;
        }

        Become(&TCompileCacheQueriesScan::StateScan);

        if (UserToken) {
            bool isClusterAdmin = IsAdministrator(AppData(), UserToken.Get());
            bool isDatabaseAdmin = AppData()->FeatureFlags.GetEnableDatabaseAdmin()
                && IsDatabaseAdministrator(UserToken.Get(), DatabaseOwner);
            IsAdmin = isClusterAdmin || isDatabaseAdmin;
            IsMetadataUser = UserToken->GetUserSID() == NACLib::TSystemUsers::Metadata().GetUserSID();
        }

        // An empty scan only needs the local service's database eligibility check.
        if (IsEmptyScan() || !AppData()->FeatureFlags.GetEnableCompileCacheView()) {
            PendingNodesInitialized = true;
            ui32 selfNodeId = SelfId().NodeId();

            AddNodeIfInRange(selfNodeId);
            NodesTotal = PendingNodes.size();
        }

        if (AckReceived) {
            OnAck(FreeSpace);
        }
    }

    void CancelNodeRequestTimeout() {
        NodeRequestTimeoutCookieHolder.Detach();
    }

    void ScheduleNodeRequestTimeout() {
        CancelNodeRequestTimeout();
        NodeRequestTimeoutCookieHolder.Reset(NActors::ISchedulerCookie::Make2Way());
        Schedule(NodeRequestTimeout, new TEvPrivate::TEvNodeRequestTimeout(++NodeRequestId), NodeRequestTimeoutCookieHolder.Get());
    }

    void SkipCurrentNode(const char* reason, ui32 nodeId, const NYql::TIssues* peerIssues = nullptr) {
        YDB_LOG_WARN("TCompileCacheQueriesScan::SkipCurrentNode: skipping compile cache scan for peer",
            {"nodeId", nodeId},
            {"reason", reason},
            {"issues", (peerIssues && !peerIssues->Empty() ? peerIssues->ToOneLineString() : TString())});

        if (auto& counters = AppData()->Counters) {
            counters
                ->GetSubgroup("counters", "kqp")
                ->GetCounter("CompileCacheView/PeerScanWarnings", true)
                ->Inc();
        }

        // Preserve the peer-reported reason (tenant mismatch, auth, etc.) as sub-issues
        // so the final SendScanWarning summary stays actionable.
        NYql::TIssue skipIssue(
            TStringBuilder() << "compile cache scan skipped node_id=" << nodeId << ": " << reason);
        if (peerIssues) {
            for (const auto& issue : *peerIssues) {
                skipIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
            }
        }
        skipIssue.SetCode(skipIssue.GetCode(), NYql::TSeverityIds::S_WARNING);
        PartialIssues.AddIssue(std::move(skipIssue));

        CancelNodeRequestTimeout();
        PendingRequest = false;
        ContinuationToken.clear();
        if (!PendingNodes.empty()) {
            PendingNodes.pop_front();
        }
        ++NodesFailed;
        if (PendingNodes.empty()) {
            FinishScanOrReplyEmpty();
        } else {
            StartScan();
        }
    }

    void SendScanWarning(NYql::TIssues issues) {
        if (issues.Empty()) {
            return;
        }
        Send(OwnerActorId, new NKqp::TEvKqpCompute::TEvScanWarning(std::move(issues)));
    }

    void MaybeSendPartialScanWarning() {
        if (PartialWarningSent || NodesFailed == 0) {
            return;
        }
        PartialWarningSent = true;

        YDB_LOG_WARN("TCompileCacheQueriesScan::FinishScan: compile cache scan skipped on some nodes",
            {"nodesFailed", NodesFailed},
            {"nodesTotal", NodesTotal});

        NYql::TIssue summary(TStringBuilder()
            << "compile cache scan: skipped " << NodesFailed << " of " << NodesTotal << " nodes");
        for (const auto& issue : PartialIssues) {
            summary.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
        }
        summary.SetCode(summary.GetCode(), NYql::TSeverityIds::S_WARNING);
        NYql::TIssues toSend;
        toSend.AddIssue(std::move(summary));
        SendScanWarning(std::move(toSend));
    }

    void FinishScanOrReplyEmpty() {
        if (NodesSucceeded == 0 && NodesFailed > 0) {
            ReplyErrorAndDie(
                Ydb::StatusIds::UNAVAILABLE,
                "Failed to read compile cache from all nodes");
            return;
        }
        MaybeSendPartialScanWarning();
        ReplyEmptyAndDie();
    }

    const TQueryIdBound* GetNodeQueryIdFrom(ui32 nodeId) const {
        return HasNodeIdFrom && nodeId == NodeIdFrom && QueryIdFrom ? &*QueryIdFrom : nullptr;
    }

    const TQueryIdBound* GetNodeQueryIdTo(ui32 nodeId) const {
        return HasNodeIdTo && nodeId == NodeIdTo && QueryIdTo ? &*QueryIdTo : nullptr;
    }

    bool IsNodeInRange(ui32 nodeId) const {
        if (HasNodeIdFrom && (nodeId < NodeIdFrom || (nodeId == NodeIdFrom && !NodeIdFromBoundaryIncluded))) {
            return false;
        }
        if (HasNodeIdTo && (nodeId > NodeIdTo || (nodeId == NodeIdTo && !NodeIdToBoundaryIncluded))) {
            return false;
        }
        // Both borders may land on the same node with an empty QueryId interval.
        const auto* from = GetNodeQueryIdFrom(nodeId);
        const auto* to = GetNodeQueryIdTo(nodeId);
        if (from && to) {
            const int cmp = from->Value.compare(to->Value);
            if (cmp > 0 || (cmp == 0 && !(from->Inclusive && to->Inclusive))) {
                return false;
            }
        }
        return true;
    }

    void AddNodeIfInRange(ui32 nodeId) {
        if (IsNodeInRange(nodeId)) {
            PendingNodes.push_back(nodeId);
        }
    }

    void StartScan() {
        // Keep the node/tenant locality check separate from database type.
        if (TenantName != AppData()->TenantName) {
            ReplyErrorAndDie(Ydb::StatusIds::UNAVAILABLE, "Compile cache view is not available for this database");
            return;
        }

        if (!PendingNodesInitialized && !PendingRequest) {
            PendingRequest = true;
            Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), new NKikimr::NKqp::TEvKqp::TEvListProxyNodesRequest());
            return;
        }

        // If no pending nodes left after initialization/filtering, return empty result
        if (PendingNodesInitialized && PendingNodes.empty()) {
            FinishScanOrReplyEmpty();
            return;
        }

        if (!PendingNodes.empty() && !PendingRequest && FreeSpace > 0) {
            const auto& nodeId = PendingNodes.front();
            auto kqpProxyId = NKqp::MakeKqpCompileServiceID(nodeId);
            auto req = std::make_unique<NKikimr::NKqp::TEvKqp::TEvListQueryCacheQueriesRequest>();
            req->Record.SetTenantName(TenantName);
            if (IsEmptyScan()) {
                req->Record.SetLimit(0);
            }
            // QueryId borders belong to the boundary nodes only; every node strictly
            // inside the NodeId interval is listed completely.
            if (!ContinuationToken.empty()) {
                req->Record.SetQueryIdStart(ContinuationToken);
                req->Record.SetQueryIdStartInclusive(true);
            } else if (const auto* from = GetNodeQueryIdFrom(nodeId)) {
                req->Record.SetQueryIdStart(from->Value);
                req->Record.SetQueryIdStartInclusive(from->Inclusive);
            }
            if (const auto* to = GetNodeQueryIdTo(nodeId)) {
                req->Record.SetQueryIdEnd(to->Value);
                req->Record.SetQueryIdEndInclusive(to->Inclusive);
            }
            req->Record.MutableColumns()->Add(ColumnsToRead.begin(), ColumnsToRead.end());
            req->Record.SetFreeSpace(FreeSpace);

            YDB_LOG_DEBUG("TCompileCacheQueriesScan::StartScan: sending list query cache request",
                {"nodeId", nodeId},
                {"request", req->Record.ShortDebugString()});

            Send(kqpProxyId, req.release(), IEventHandle::FlagTrackDelivery, nodeId);
            PendingRequest = true;
            ScheduleNodeRequestTimeout();
        }
    }

    void Handle(NKqp::TEvKqp::TEvListProxyNodesResponse::TPtr& ev) {
        PendingRequest = false;
        if (AppData()->FeatureFlags.GetEnableCompileCacheView()) {
            auto& proxies = ev->Get()->ProxyNodes;
            std::sort(proxies.begin(), proxies.end());

            for (ui32 nodeId : proxies) {
                AddNodeIfInRange(nodeId);
            }
            if (PendingNodes.empty()) {
                // Pruning every node still requires checking the local database type.
                SetEmptyScan();
                PendingNodes.push_back(SelfId().NodeId());
            }
            NodesTotal = PendingNodes.size();
        }
        PendingNodesInitialized = true;
        StartScan();
    }

    void Handle(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr& ev) {
        OnAck(ev->Get()->FreeSpace);
    }

    void OnAck(ui64 bytes) {
        // ReadColumns sends ACK(0) for every page. Once a reader advertises
        // a byte budget, zero means its buffer is full.
        if (bytes) {
            UsesByteCredit = true;
        }
        FreeSpace = UsesByteCredit ? bytes : 1_KB;
        if (FreeSpace && WaitingForAckSince) {
            const auto now = TActivationContext::Monotonic();
            ScanDeadline += now - *WaitingForAckSince;
            WaitingForAckSince.reset();
            if (std::exchange(RearmTimeoutOnAck, false)) {
                Schedule(ScanDeadline - now, new TEvents::TEvWakeup());
            }
        }
        StartScan();
    }

    void Handle(NKqp::TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& ev) {
        auto& record = ev->Get()->Record;
        const ui32 responseNodeId = record.GetNodeId();

        // Stale: timeout/disconnect already advanced PendingNodes.
        if (!PendingRequest || PendingNodes.empty() || PendingNodes.front() != responseNodeId) {
            YDB_LOG_DEBUG("TCompileCacheQueriesScan::HandleListQueryCacheQueriesResponse: ignoring stale response",
                {"nodeId", responseNodeId});
            return;
        }

        if (record.HasStatus() && record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            NYql::TIssues peerIssues;
            NYql::IssuesFromMessage(record.GetIssues(), peerIssues);
            bool accessDenied = false;
            for (const auto& topIssue : peerIssues) {
                NYql::WalkThroughIssues(topIssue, false, [&](const NYql::TIssue& issue, ui16) {
                    accessDenied |= issue.GetCode() == NKikimrIssues::TIssuesIds::ACCESS_DENIED;
                });
            }
            if (record.GetStatus() == Ydb::StatusIds::UNSUPPORTED && accessDenied) {
                ReplyErrorAndDie(Ydb::StatusIds::UNSUPPORTED, peerIssues);
                return;
            }
            SkipCurrentNode("node returned error", responseNodeId, &peerIssues);
            return;
        }

        CancelNodeRequestTimeout();
        if (ContinuationToken.empty()) {
            ++NodesSucceeded;
        }

        ProcessRows(record);
    }

    void HandleNodeRequestTimeout(TEvPrivate::TEvNodeRequestTimeout::TPtr& ev) {
        if (PendingRequest && !PendingNodes.empty() && ev->Get()->RequestId == NodeRequestId) {
            SkipCurrentNode("node request timeout", PendingNodes.front());
        }
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType != NKqp::TKqpEvents::EvListCompileCacheQueriesRequest) {
            return;
        }
        const ui32 nodeId = ev->Cookie;
        if (!PendingRequest || PendingNodes.empty() || PendingNodes.front() != nodeId) {
            YDB_LOG_DEBUG("TCompileCacheQueriesScan::Undelivered: ignoring stale undelivered event",
                {"nodeId", nodeId});
            return;
        }
        SkipCurrentNode("undelivered", nodeId);
    }

    void Connected(TEvInterconnect::TEvNodeConnected::TPtr&) {
    }

    void Disconnected(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        const ui32 nodeId = ev->Get()->NodeId;
        if (PendingRequest && !PendingNodes.empty() && PendingNodes.front() == nodeId) {
            SkipCurrentNode("node disconnected", nodeId);
        }
    }

    bool CanAccessEntry(const TCompileCacheQuery& entry) const {
        if (!entry.HasDatabase() || entry.GetDatabase() != DatabaseName) {
            return false;
        }

        if (!UserToken || IsAdmin || IsMetadataUser) {
            return true;
        }

        // Filter by user SID: non-admin user can only see their own queries
        return entry.GetUserSID() == UserToken->GetUserSID();
    }

    void ReplyUnsupportedDatabase(TStringBuf databaseType) {
        NYql::TIssues issues;
        issues.AddIssue(MakeIssue(NKikimrIssues::TIssuesIds::ACCESS_DENIED,
            TStringBuilder() << "Compile cache view and warmup are not supported for " << databaseType << " databases"));
        ReplyErrorAndDie(Ydb::StatusIds::UNSUPPORTED, issues);
    }

    // The response lives only for this call: between pages the scanner keeps the
    // continuation token, not the protobuf page.
    void ProcessRows(NKikimrKqp::TEvListCompileCacheQueriesResponse& response) {
        auto batch = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId);
        auto nodeId = response.GetNodeId();

        for (auto& entry : *response.MutableCacheCacheQueries()) {
            if (!CanAccessEntry(entry)) {
                continue;
            }

            if (!IsMetadataUser && entry.HasMetaInfo()) {
                NJson::TJsonValue metadata;
                if (NJson::ReadJsonTree(entry.GetMetaInfo(), &metadata, false) && metadata.IsMap()) {
                    metadata.EraseValue("user_group_sids");
                    entry.SetMetaInfo(NJson::WriteJson(metadata, false));
                } else {
                    entry.ClearMetaInfo();
                }
            }

            TVector<TCell> cells;
            for (const auto& extractor : ColumnsExtractors) {
                cells.push_back(extractor(entry, nodeId));
            }

            TArrayRef<const TCell> ref(cells);
            batch->Rows.emplace_back(TOwnedCellVec::Make(ref));
            cells.clear();
        }

        if (response.GetFinished()) {
            PendingNodes.pop_front();
            ContinuationToken = TString();
            batch->Finished = PendingNodes.empty();
        } else {
            ContinuationToken = response.GetContinuationToken();
        }

        PendingRequest = false;
        FreeSpace = 0;
        if (batch->Finished) {
            MaybeSendPartialScanWarning();
        } else {
            WaitingForAckSince = TActivationContext::Monotonic();
        }
        SendBatch(std::move(batch));
    }

    void PassAway() override {
        TBase::PassAway();
    }

private:
    ui32 NodeIdFrom = 0;
    bool HasNodeIdFrom = false;
    bool NodeIdFromBoundaryIncluded = false;
    ui32 NodeIdTo = 0;
    bool HasNodeIdTo = false;
    bool NodeIdToBoundaryIncluded = false;

    std::optional<TQueryIdBound> QueryIdFrom;
    std::optional<TQueryIdBound> QueryIdTo;

    TString ContinuationToken;

    bool PendingRequest = false;
    std::deque<ui32> PendingNodes;
    bool PendingNodesInitialized = false;
    std::vector<TExtractor> ColumnsExtractors;
    std::vector<ui32> ColumnsToRead;

    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    bool IsAdmin = false;
    bool IsMetadataUser = false;

    static constexpr TDuration NodeRequestTimeout = TDuration::Seconds(10);

    TMonotonic ScanDeadline;
    std::optional<TMonotonic> WaitingForAckSince;
    bool UsesByteCredit = false;
    bool RearmTimeoutOnAck = false;
    ui32 NodesTotal = 0;
    ui32 NodesSucceeded = 0;
    ui32 NodesFailed = 0;
    ui64 NodeRequestId = 0;
    bool PartialWarningSent = false;
    NYql::TIssues PartialIssues;
    NActors::TSchedulerCookieHolder NodeRequestTimeoutCookieHolder;
    };
THolder<NActors::IActor> CreateCompileCacheQueriesScan(const NActors::TActorId& ownerId, ui32 scanId,
    const TString& database, const NKikimrSysView::TSysViewDescription& sysViewInfo,
    const TTableRange& tableRange, const TArrayRef<NMiniKQL::TKqpComputeContextBase::TColumn>& columns,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken)
{
    return MakeHolder<TCompileCacheQueriesScan>(ownerId, scanId, database, sysViewInfo, tableRange, columns, std::move(userToken));
}

} // NKikimr::NSysView
