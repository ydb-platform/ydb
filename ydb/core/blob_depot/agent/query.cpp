#include "agent_impl.h"
#include "blocks.h"
#include <ydb/core/blobstorage/groupinfo/group_blob_cipher.h>

#include <ydb/core/blob_depot/config.h>

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    namespace {
        bool RequiresEncryptionKey(IEventHandle& ev) {
            switch (ev.GetTypeRewrite()) {
                case TEvBlobStorage::EvPut: return !ev.Get<TEvBlobStorage::TEvPut>()->AlreadyEncrypted;
                case TEvBlobStorage::EvGet: return !ev.Get<TEvBlobStorage::TEvGet>()->IsIndexOnly &&
                    !ev.Get<TEvBlobStorage::TEvGet>()->PhantomCheck;
                case TEvBlobStorage::EvRange: return !ev.Get<TEvBlobStorage::TEvRange>()->IsIndexOnly;
                case TEvBlobStorage::EvDiscover: return ev.Get<TEvBlobStorage::TEvDiscover>()->ReadBody;
                case TEvBlobStorage::EvPatch: return true;
                default: return false;
            }
        }

        TInstant GetActiveQueryDeadline(IEventHandle& ev, bool includePut) {
            switch (ev.GetTypeRewrite()) {
                case TEvBlobStorage::EvPut: return includePut ? ev.Get<TEvBlobStorage::TEvPut>()->Deadline : TInstant::Max();
                case TEvBlobStorage::EvGet: return ev.Get<TEvBlobStorage::TEvGet>()->Deadline;
                case TEvBlobStorage::EvPatch: return ev.Get<TEvBlobStorage::TEvPatch>()->Deadline;
                case TEvBlobStorage::EvRange: return ev.Get<TEvBlobStorage::TEvRange>()->Deadline;
                case TEvBlobStorage::EvDiscover: return ev.Get<TEvBlobStorage::TEvDiscover>()->Deadline;
                case TEvBlobStorage::EvCheckIntegrity: return ev.Get<TEvBlobStorage::TEvCheckIntegrity>()->Deadline;
                default: return TInstant::Max();
            }
        }

        bool EventBudgetUsed(const THPTimer& timer, size_t processed) {
            return processed >= 256 || TDuration::Seconds(timer.Passed()) >= TDuration::MilliSeconds(1);
        }
    }

    TPendingEventExpiration TPendingEventExpiration::Calculate(TMonotonic queueLimit, TInstant requestDeadline,
            TInstant wallNow, TMonotonic monotonicNow) {
        const TMonotonic deadline = requestDeadline >= wallNow
            ? monotonicNow + (requestDeadline - wallNow)
            : monotonicNow - (wallNow - requestDeadline);
        return {Min(queueLimit, deadline), deadline <= queueLimit};
    }

    template<>
    TBlobDepotAgent::TQuery *TBlobDepotAgent::CreateQuery<0>(std::unique_ptr<IEventHandle> ev, TMonotonic received) {
        switch (ev->GetTypeRewrite()) {
#define XX(TYPE) case TEvBlobStorage::TYPE: return CreateQuery<TEvBlobStorage::TYPE>(std::move(ev), received);
            ENUMERATE_INCOMING_EVENTS(XX)
#undef XX
        }
        Y_ABORT();
    }

    bool TBlobDepotAgent::CanReadWhileDraining(IEventHandle& ev) const {
        // The worker reads logical blobs through this agent until the last batch is copied.
        return RecommissionAdmission == NKikimrBlobDepot::RECOMMISSION_DRAINING &&
            ev.GetTypeRewrite() == TEvBlobStorage::EvGet && !ev.Get<TEvBlobStorage::TEvGet>()->ForceBlockTabletData;
    }

    void TBlobDepotAgent::HandleStorageProxy(TAutoPtr<IEventHandle> ev) {
        bool doForward = false;
        bool restore = false;
        const ui32 type = ev->GetTypeRewrite();
        TMonotonic received = TActivationContext::Monotonic();

        switch (type) {
            case TEvBlobStorage::EvGet:
                // The BlobDepot has all the data when the group is being recommissioned or has no physical part, so its index
                // tells phantoms. A check of the physical part has a forced generation then and is forwarded below.
                doForward = ev->Get<TEvBlobStorage::TEvGet>()->Decommission
                    || (ev->Get<TEvBlobStorage::TEvGet>()->PhantomCheck && ProxyId && !IsRecommissioning());
                Y_ABORT_UNLESS(!doForward || !ev->Get<TEvBlobStorage::TEvGet>()->MustRestoreFirst);
                doForward |= ev->Get<TEvBlobStorage::TEvGet>()->ReplicationTarget.has_value();
                break;

            case TEvBlobStorage::EvRange:
                doForward = ev->Get<TEvBlobStorage::TEvRange>()->Decommission;
                Y_ABORT_UNLESS(!doForward || !ev->Get<TEvBlobStorage::TEvRange>()->MustRestoreFirst);
                break;

            case TEvBlobStorage::EvPut:
                restore = ev->Get<TEvBlobStorage::TEvPut>()->WriteSource == TWriteSource::BlobDepotRestore;
                break;

            case TEvBlobStorage::EvBlock:
                restore = ev->Get<TEvBlobStorage::TEvBlock>()->WriteSource == TWriteSource::BlobDepotRestore;
                break;

            case TEvBlobStorage::EvCollectGarbage: {
                auto& msg = *ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                restore = msg.WriteSource == TWriteSource::BlobDepotRestore;
                if (msg.Decommission) {
                    if (!GroupInfo || GroupInfo->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS ||
                            msg.DecommissionTabletId != TabletId) {
                        return CreateQuery<0>(std::unique_ptr<IEventHandle>(ev.Release()), received)
                            ->EndWithError(NKikimrProto::ERROR, "obsolete decommission cleanup");
                    }
                    // Bridge proxies assign their own generation fence to each pile.
                    if (!GroupInfo->IsBridged() && !msg.ForceGroupGeneration) {
                        msg.ForceGroupGeneration = GroupInfo->GroupGeneration;
                    }
                    doForward = true;
                }
                break;
            }
        }

        // A decommission overlay forwards fenced requests to its physical group.
        // A managed virtual child has no inner proxy and checks its fence at the tablet.
        if (const auto *common = dynamic_cast<const TEvBlobStorage::TEvRequestCommon*>(ev->GetBase());
                ProxyId && common && common->ForceGroupGeneration) {
            doForward = true;
        } else if (restore) {
            return CreateQuery<0>(std::unique_ptr<IEventHandle>(ev.Release()), received)
                ->EndWithError(NKikimrProto::ERROR, "restore requires a physical group generation");
        }

        if (type == TEvBlobStorage::EvAssimilate && ProxyId) {
            doForward = true;
        }
        if (doForward) {
            if (ProxyId) {
                TActivationContext::Forward(ev, ProxyId);
            } else {
                CreateQuery<0>(std::unique_ptr<IEventHandle>(ev.Release()), received)
                    ->EndWithError(NKikimrProto::ERROR, "proxy has vanished");
            }
            return;
        }

        if (const auto it = RequestsReceived.find(type); it != RequestsReceived.end()) {
            ++*it->second;
        } else {
            Y_DEBUG_ABORT();
        }

        std::unique_ptr<IEventHandle> p(ev.Release());

        size_t size = sizeof(IEventHandle) + sizeof(TQuery);
        TInstant deadline = TInstant::Max();
        const auto inspect = [&](const auto& request) {
            size += request.CalculateSize();
            if constexpr (requires { request.ExtraBlockChecks; }) {
                size += request.ExtraBlockChecks.size() * sizeof(request.ExtraBlockChecks.front());
            }
            if constexpr (requires { request.Diffs; }) {
                for (size_t i = 0; i < request.DiffCount; ++i) {
                    size += request.Diffs[i].Buffer.size();
                }
            }
            if constexpr (requires { request.Deadline; }) {
                deadline = request.Deadline;
            }
        };
        switch (type) {
#define XX(TYPE) case TEvBlobStorage::TYPE: inspect(*p->Get<TEvBlobStorage::T##TYPE>()); break;
            ENUMERATE_INCOMING_EVENTS(XX)
#undef XX
            default:
                Y_ABORT();
        }

        const bool defer = RecommissionAdmission == NKikimrBlobDepot::RECOMMISSION_OPEN
            ? !PendingEventQ.empty() : !CanReadWhileDraining(*p);
        if (Mode != EMode::Connected || defer) {
            // Reserve room for restore reads while mutations are queued.
            const size_t reserve = RecommissionAdmission == NKikimrBlobDepot::RECOMMISSION_DRAINING ? 1 << 20 : 0;
            if (size + reserve > MaxRequestBytes - RequestBytes) {
                ++*PendingEventQueueOverflows;
                CreateQuery<0>(std::move(p), received)->EndWithError(NKikimrProto::ERROR, "pending event queue overflow");
                return;
            }
            const TInstant wallNow = TActivationContext::Now();
            const TMonotonic monotonicNow = TActivationContext::Monotonic();
            const auto expiration = TPendingEventExpiration::Calculate(received + EventExpirationTime, deadline, wallNow, monotonicNow);
            auto item = PendingEventQ.insert(PendingEventQ.end(), TPendingEvent{
                std::move(p), size, received, expiration.AtRequestDeadline, {}});
            item->ExpirationIt = PendingEventExpirations.emplace(expiration.Time, item);
            RequestBytes += size;

            ++*PendingEventQueueItems;
            *PendingEventQueueBytes += size;
            SchedulePendingEventQueueWatchdog();
        } else {
            // The executor can send a GC batch larger than the budget. The agent splits it
            // only after admission, so allow one such batch to run alone.
            if (type == TEvBlobStorage::EvCollectGarbage) {
                size = Min(size, MaxRequestBytes);
            }
            ProcessStorageEvent(std::move(p), received, size);
        }
    }

    void TBlobDepotAgent::HandlePendingEvent() {
        size_t processed = 0;
        auto it = PendingEventQ.begin();
        for (THPTimer timer; it != PendingEventQ.end() && RecommissionAdmission != NKikimrBlobDepot::RECOMMISSION_SEALED; ) {
            if (RecommissionAdmission != NKikimrBlobDepot::RECOMMISSION_OPEN && !CanReadWhileDraining(*it->Event)) {
                ++it;
                continue;
            }
            if (it->ExpirationIt->first <= TActivationContext::Monotonic()) {
                ExpirePendingEvent(it++);
            } else {
                auto item = ExtractPendingEvent(it++);
                ProcessStorageEvent(std::move(item.Event), item.Received, item.Size);
            }
            if (it != PendingEventQ.end() && EventBudgetUsed(timer, ++processed)) {
                if (!ProcessPendingEventInFlight) {
                    TActivationContext::Send(new IEventHandle(TEvPrivate::EvProcessPendingEvent, 0, SelfId(), {}, nullptr, 0));
                    ProcessPendingEventInFlight = true;
                }
                break;
            }
        }
    }

    void TBlobDepotAgent::HandleProcessPendingEvent() {
        Y_ABORT_UNLESS(ProcessPendingEventInFlight);
        ProcessPendingEventInFlight = false;
        if (Mode == EMode::Connected) {
            HandlePendingEvent();
        }
    }

    TBlobDepotAgent::TPendingEvent TBlobDepotAgent::ExtractPendingEvent(TPendingEventQueue::iterator it) {
        TPendingEvent item = std::move(*it);
        PendingEventExpirations.erase(std::exchange(item.ExpirationIt, {}));
        PendingEventQ.erase(it);

        Y_ABORT_UNLESS(RequestBytes >= item.Size);
        RequestBytes -= item.Size;
        --*PendingEventQueueItems;
        *PendingEventQueueBytes -= item.Size;
        return item;
    }

    void TBlobDepotAgent::ExpirePendingEvent(TPendingEventQueue::iterator it) {
        auto item = ExtractPendingEvent(it);
        ++*PendingEventQueueTimeouts;
        auto *query = CreateQuery<0>(std::move(item.Event), item.Received);
        if (item.ExpiresAtRequestDeadline) {
            query->EndWithError(NKikimrProto::TIMEOUT, "request deadline exceeded");
        } else {
            query->EndWithError(NKikimrProto::ERROR, "pending event queue timeout");
        }
    }

    void TBlobDepotAgent::ForwardPendingEvents() {
        // Only unstarted requests still own their full payload and execution relay.
        while (!PendingEventQ.empty()) {
            if (PendingEventQ.front().ExpirationIt->first <= TActivationContext::Monotonic()) {
                ExpirePendingEvent(PendingEventQ.begin());
            } else {
                auto item = ExtractPendingEvent(PendingEventQ.begin());
                auto& ev = item.Event;
                SendToBSProxy(ev->Sender, VirtualGroupId, ev->ReleaseBase().Release(), ev->Cookie, std::move(ev->TraceId));
            }
        }
    }

    void TBlobDepotAgent::ClearPendingEventQueue(const TString& reason) {
        while (!PendingEventQ.empty()) {
            auto item = ExtractPendingEvent(PendingEventQ.begin());
            CreateQuery<0>(std::move(item.Event), item.Received)->EndWithError(NKikimrProto::ERROR, reason);
        }
    }

    void TBlobDepotAgent::ProcessStorageEvent(std::unique_ptr<IEventHandle> ev, TMonotonic received, size_t size) {
        TQuery *query = CreateQuery<0>(std::move(ev), received);
        YDB_LOG_DEBUG("New query",
            {"marker", "BDA13"},
            {"agentId", LogId},
            {"queryId", query->GetQueryId()},
            {"name", query->GetName()});
        if (!TabletId) {
            query->EndWithError(NKikimrProto::ERROR, "group is in error state");
        } else if (!query->CheckDeadline(TActivationContext::Monotonic())) {
            if (!query->TryCharge(size)) {
                return query->EndWithError(NKikimrProto::ERROR, "agent request size limit exceeded");
            }
            query->Start();
        }
    }

    std::optional<ui32> TBlobDepotAgent::TQuery::GetBridgeGroupGeneration() const {
        if (Agent.ManagedBridgeChild) {
            return dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(*Event->GetBase()).ForceGroupGeneration;
        }
        return std::nullopt;
    }

    TRope TBlobDepotAgent::TQuery::CryptPayload(const TRope& buffer, TLogoBlobID id, ui32 offset) const {
        if (!EncryptionInfo || !buffer.size()) {
            return buffer;
        }
        auto result = TRcBuf::Uninitialized(buffer.size());
        char *dst = result.UnsafeGetDataMut();
        for (auto it = buffer.Begin(); it.Valid(); it.AdvanceToNextContiguousBlock()) {
            const auto size = it.ContiguousSize();
            CryptGroupBlob(dst, it.ContiguousData(), offset, size, id, *EncryptionInfo);
            offset += size;
            dst += size;
        }
        return TRope(std::move(result));
    }

    bool TBlobDepotAgent::TQuery::CheckLocalBridgeGeneration() {
        const auto generation = GetBridgeGroupGeneration();
        if (generation && !Agent.GroupInfo) {
            EndWithError(NKikimrProto::ERROR, "virtual group configuration is unavailable");
            return false;
        }
        // The parent may already advertise a generation that this node has not seen.
        // The tablet checks it for equality against its durable generation.
        if (generation && Agent.GroupInfo->GetBridgeProxyGroupId() &&
                *generation < Agent.GroupInfo->GroupGeneration) {
            RacingGeneration = Agent.GroupInfo->GroupGeneration;
            EndWithError(NKikimrProto::RACE, "bridge group configuration changed at the node warden");
            return false;
        }
        return true;
    }

    void TBlobDepotAgent::TQuery::IssueGenerationCheck() {
        NKikimrBlobDepot::TEvBridgeScan check;
        check.SetCheckGenerationOnly(true);
        Agent.Issue(std::move(check), this, std::make_shared<TBridgeGenerationCheck>());
    }

    void TBlobDepotAgent::TQuery::Start() {
        const auto& common = dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(*Event->GetBase());
        if (!Agent.ManagedBridgeChild) {
            if (common.ForceGroupGeneration) {
                return EndWithError(NKikimrProto::ERROR, "no physical group for forced generation");
            }
        } else if (!common.ForceGroupGeneration) {
            return EndWithError(NKikimrProto::ERROR, "address the parent bridged group");
        } else if (!CheckLocalBridgeGeneration()) {
            return;
        } else if (Agent.GroupInfo->GetEncryptionMode() != TBlobStorageGroupInfo::EEM_NONE) {
            if (Agent.GroupInfo->GetCypherKey()->GetIsKeySet()) {
                EncryptionInfo = Agent.GroupInfo;
            } else if (RequiresEncryptionKey(*Event)) {
                return EndWithError(NKikimrProto::ERROR, "virtual group encryption key is unavailable");
            }
        }
        if (Agent.ManagedBridgeChild && Event->GetTypeRewrite() != TEvBlobStorage::EvAssimilate) {
            IssueGenerationCheck();
            return;
        }
        Initiate();
    }

    void TBlobDepotAgent::TQuery::HandleGenerationCheck(const NKikimrBlobDepot::TEvBridgeScanResult& result) {
        if (result.GetStatus() != NKikimrProto::OK) {
            EndWithError(result.GetStatus(), Agent.Recommissioning ? "group is switching to physical service" :
                "bridge group generation changed");
        } else if (CheckLocalBridgeGeneration() && !CheckDeadline(TActivationContext::Monotonic())) {
            if (PendingBridgeRead) {
                SendSuccess(std::move(PendingBridgeRead));
            } else {
                Initiate();
            }
        }
    }

    void TBlobDepotAgent::SchedulePendingEventQueueWatchdog() {
        if (!PendingEventExpirations.empty()) {
            PendingEventQueueTimer.Schedule(PendingEventExpirations.begin()->first, SelfId(), TEvPrivate::EvPendingEventQueueWatchdog);
        }
    }

    void TBlobDepotAgent::HandlePendingEventQueueWatchdog(const TAutoPtr<IEventHandle>& ev) {
        if (PendingEventQueueTimer.Consume(ev->Cookie)) {
            const TMonotonic now = TActivationContext::Monotonic();
            THPTimer timer;
            size_t processed = 0;
            while (!PendingEventExpirations.empty() && PendingEventExpirations.begin()->first <= now) {
                ExpirePendingEvent(PendingEventExpirations.begin()->second);
                if (EventBudgetUsed(timer, ++processed)) {
                    break;
                }
            }
            SchedulePendingEventQueueWatchdog();
        }
    }

    void TBlobDepotAgent::Handle(TEvBlobStorage::TEvBunchOfEvents::TPtr ev) {
        ev->Get()->Process(this);
    }

    void TBlobDepotAgent::ScheduleQueryWatchdog() {
        if (!QueryWatchdogMap.empty()) {
            QueryWatchdogTimer.Schedule(QueryWatchdogMap.begin()->first, SelfId(), TEvPrivate::EvQueryWatchdog);
        }
    }

    void TBlobDepotAgent::HandleQueryWatchdog(const TAutoPtr<IEventHandle>& ev) {
        if (!QueryWatchdogTimer.Consume(ev->Cookie)) {
            return;
        }
        const auto now = TActivationContext::Monotonic();
        THPTimer timer;
        size_t processed = 0;
        while (!QueryWatchdogMap.empty() && QueryWatchdogMap.begin()->first <= now) {
            QueryWatchdogMap.begin()->second->CheckQueryExecutionTime(now);
            if (EventBudgetUsed(timer, ++processed)) {
                break;
            }
        }
        ScheduleQueryWatchdog();
    }

    TBlobDepotAgent::TQuery::TQuery(TBlobDepotAgent& agent, std::unique_ptr<IEventHandle> event, TMonotonic received)
        : TRequestSender(agent)
        , Event(std::move(event))
        , Received(received)
        , QueryId(RandomNumber<ui64>())
        , StartTime(TActivationContext::Monotonic())
        , Deadline(GetActiveQueryDeadline(*Event, agent.HotWriteCreditEpoch != 0))
        , DeadlineMonotonic(Deadline == TInstant::Max() ? TMonotonic::Max()
            : StartTime + (Deadline - TActivationContext::Now()))
        , QueryWatchdogMapIter(agent.QueryWatchdogMap.emplace(Min(StartTime + WatchdogDuration, DeadlineMonotonic), this))
        , Span(TWilsonBlobDepot::AgentQuery, std::move(Event->TraceId), "BlobDepotAgent.Query",
                NWilson::EFlags::AUTO_END)
    {
        agent.ExecutingQueries.PushBack(this);
        agent.ScheduleQueryWatchdog();
        if (Span) {
            Span
                .Name(TStringBuilder() << "BlobDepotAgent." << GetName())
                .Attribute("agent_id", Agent.LogId)
                .Attribute("blob_depot_tablet_id", static_cast<i64>(Agent.TabletId));
        }
    }

    TBlobDepotAgent::TQuery::~TQuery() {
        ReleaseCharge(ChargedBytes);
        if (!Destroyed) {
            Agent.QueryWatchdogMap.erase(QueryWatchdogMapIter);
        }
    }

    bool TBlobDepotAgent::TQuery::TryCharge(size_t bytes) {
        if (bytes > MaxRequestBytes - Agent.RequestBytes) {
            ++*Agent.PendingEventQueueOverflows;
            return false;
        }
        Agent.RequestBytes += bytes;
        ChargedBytes += bytes;
        return true;
    }

    void TBlobDepotAgent::TQuery::ReleaseCharge(size_t bytes) {
        Y_DEBUG_ABORT_UNLESS(bytes <= ChargedBytes && ChargedBytes <= Agent.RequestBytes);
        ChargedBytes -= bytes;
        Agent.RequestBytes -= bytes;
    }

    void TBlobDepotAgent::TQuery::CheckQueryExecutionTime(TMonotonic now) {
        if (CheckDeadline(now)) {
            return;
        }
        const auto prio = std::exchange(WatchdogPriority, NLog::PRI_NOTICE);
        YDB_LOG(prio, "Query is still executing",
            {"marker", "BDA23"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"duration", now - StartTime});
        auto nh = Agent.QueryWatchdogMap.extract(QueryWatchdogMapIter);
        nh.key() = Min(now + WatchdogDuration, DeadlineMonotonic);
        QueryWatchdogMapIter = Agent.QueryWatchdogMap.insert(std::move(nh));
        for (const auto& cookie : SubrequestRelays) {
            Y_VERIFY_S(!cookie.expired(), "AgentId# " << Agent.LogId << " QueryId# " << GetQueryId()
                << " subrequest got stuck");
        }
    }

    bool TBlobDepotAgent::TQuery::CheckDeadline(TMonotonic now) {
        if (now < DeadlineMonotonic) {
            return false;
        }
        EndWithError(NKikimrProto::TIMEOUT, "request deadline exceeded");
        return true;
    }

    void TBlobDepotAgent::TQuery::LimitHotWriteCreditWait() {
        if (Deadline == TInstant::Max()) {
            // Allow cooling to retry after one stalled upload before giving up on admission.
            const auto timeout = 2 * GetS3PutTimeout(Agent.S3BackendSettings->GetSettings(), AppData()->AwsClientConfig);
            Deadline = TActivationContext::Now() + timeout;
            DeadlineMonotonic = TActivationContext::Monotonic() + timeout;
        }
    }

    void TBlobDepotAgent::TQuery::LimitDeadline(TMonotonic deadline) {
        DeadlineMonotonic = Min(DeadlineMonotonic, deadline);
        if (QueryWatchdogMapIter->first > DeadlineMonotonic) {
            auto entry = Agent.QueryWatchdogMap.extract(QueryWatchdogMapIter);
            entry.key() = DeadlineMonotonic;
            QueryWatchdogMapIter = Agent.QueryWatchdogMap.insert(std::move(entry));
            Agent.ScheduleQueryWatchdog();
        }
    }

    void TBlobDepotAgent::TQuery::LimitS3Deadline(TInstant callerDeadline) {
        if (!Agent.S3BackendSettings) {
            return;
        }
        const auto timeout = GetS3PutTimeout(Agent.S3BackendSettings->GetSettings(), AppData()->AwsClientConfig);
        const auto now = TActivationContext::Monotonic();
        const auto remaining = Min(timeout, callerDeadline - TActivationContext::Now());
        LimitDeadline(now + remaining);
    }

    void TBlobDepotAgent::TQuery::SetResolveParameters(NKikimrBlobDepot::TEvResolve& resolve,
            NKikimrBlobStorage::TDataKind::E dataKind) const {
        resolve.SetDataKind(dataKind);
        if (Deadline != TInstant::Max()) {
            resolve.SetDeadlineUs(Deadline.MicroSeconds());
        }
        if (SkipBridgeAccountingForSubrequests) {
            resolve.SetSkipBridgeAccountingForSubrequests(true);
        }
    }

    void TBlobDepotAgent::TQuery::EndWithError(NKikimrProto::EReplyStatus status, const TString& errorReason,
            bool isTabletStorageInfoVersionObsolete, ui32 actualGeneration) {
        SendErrorResponse(status, errorReason, isTabletStorageInfoVersionObsolete, actualGeneration);
        OnDestroy(false);
        DoDestroy();
    }

    void TBlobDepotAgent::TQuery::SendErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            bool isTabletStorageInfoVersionObsolete, ui32 actualGeneration) {
        YDB_LOG_INFO("Query ends with error",
            {"marker", "BDA14"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"status", status},
            {"errorReason", errorReason},
            {"duration", TActivationContext::Monotonic() - Received});

        if (const auto it = Agent.ErrorResponseTime.find(Event->GetTypeRewrite()); it != Agent.ErrorResponseTime.end()) {
            const TMonotonic now = TActivationContext::Monotonic();
            const TDuration passed = now - Received;
            it->second->Collect(passed.MillisecondsFloat(), 1);
        } else {
            Y_DEBUG_ABORT();
        }

        std::unique_ptr<IEventBase> response;
        switch (Event->GetTypeRewrite()) {
#define XX(TYPE) \
            case TEvBlobStorage::TYPE: \
                response = Event->Get<TEvBlobStorage::T##TYPE>()->MakeErrorResponse(status, errorReason, TGroupId::FromValue(Agent.VirtualGroupId)); \
                static_cast<TEvBlobStorage::T##TYPE##Result&>(*response).ExecutionRelay = std::move(ExecutionRelay); \
                break; \
            //

            ENUMERATE_INCOMING_EVENTS(XX)
#undef XX
        }
        Y_ABORT_UNLESS(response);
        if (status == NKikimrProto::RACE) {
            dynamic_cast<TEvBlobStorage::TEvResultCommon&>(*response).RacingGeneration = RacingGeneration;
        }
        if (isTabletStorageInfoVersionObsolete) {
            Y_ABORT_UNLESS(Event->GetTypeRewrite() == TEvBlobStorage::EvBlock);
            static_cast<TEvBlobStorage::TEvBlockResult&>(*response).IsTabletStorageInfoVersionObsolete = true;
        }
        if (actualGeneration) {
            Y_ABORT_UNLESS(Event->GetTypeRewrite() == TEvBlobStorage::EvBlock);
            static_cast<TEvBlobStorage::TEvBlockResult&>(*response).ActualGeneration = actualGeneration;
        }
        Agent.SelfId().Send(Event->Sender, response.release(), 0, Event->Cookie);
        if (Span) {
            Span.EndError(TStringBuilder() << NKikimrProto::EReplyStatus_Name(status) << ": " << errorReason);
        }
    }

    void TBlobDepotAgent::TQuery::EndWithSuccess(std::unique_ptr<IEventBase> response) {
        if (Agent.Recommissioning || GetBridgeGroupGeneration()) {
            switch (Event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGet:
                case TEvBlobStorage::EvRange:
                case TEvBlobStorage::EvDiscover:
                case TEvBlobStorage::EvCheckIntegrity:
                case TEvBlobStorage::EvGetBlock:
                case TEvBlobStorage::EvStatus:
                    // The data or block-lease read can outlive the tablet configuration in which it started.
                    Y_ABORT_UNLESS(!PendingBridgeRead);
                    PendingBridgeRead = std::move(response);
                    IssueGenerationCheck();
                    return;
            }
        }
        SendSuccess(std::move(response));
    }

    void TBlobDepotAgent::TQuery::SendSuccess(std::unique_ptr<IEventBase> response) {
        YDB_LOG_DEBUG("Query ends with success",
            {"marker", "BDA15"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"response", response->ToString()},
            {"duration", TActivationContext::Monotonic() - Received});

        if (const auto it = Agent.SuccessResponseTime.find(Event->GetTypeRewrite()); it != Agent.SuccessResponseTime.end()) {
            const TMonotonic now = TActivationContext::Monotonic();
            const TDuration passed = now - Received;
            it->second->Collect(passed.MillisecondsFloat(), 1);
        } else {
            Y_DEBUG_ABORT();
        }

        switch (response->Type()) {
#define XX(TYPE) \
            case TEvBlobStorage::TYPE##Result: \
                static_cast<TEvBlobStorage::T##TYPE##Result&>(*response).ExecutionRelay = std::move(ExecutionRelay); \
                break; \
            //

            ENUMERATE_INCOMING_EVENTS(XX)
#undef XX
        }
        Agent.SelfId().Send(Event->Sender, response.release(), 0, Event->Cookie);
        if (Span) {
            Span.EndOk();
        }

        OnDestroy(true);
        DoDestroy();
    }

    NKikimrProto::EReplyStatus TBlobDepotAgent::TQuery::CheckBlockForTablet(ui64 tabletId, ui32 generation) {
        const NKikimrProto::EReplyStatus status = Agent.BlocksManager.CheckBlockForTablet(tabletId, generation, this);
        if (status != NKikimrProto::OK) {
            if (status != NKikimrProto::UNKNOWN) {
                EndWithError(status, "block race detected");
            } else if (!--BlockChecksRemain) {
                EndWithError(NKikimrProto::ERROR, "failed to obtain blocked generation");
            }
        }
        return status;
    }

    void TBlobDepotAgent::TQuery::ConfirmBlock(ui64 tabletId) {
        Agent.BlocksManager.ConfirmBlock(tabletId, this);
    }

    ui32 TBlobDepotAgent::TQuery::GetKnownBlock(ui64 tabletId) const {
        return std::get<0>(Agent.BlocksManager.GetBlockForTablet(tabletId));
    }

    void TBlobDepotAgent::TQuery::DoDestroy() {
        Y_ABORT_UNLESS(!Destroyed);
        Destroyed = true;
        Agent.QueryWatchdogMap.erase(QueryWatchdogMapIter);
        TIntrusiveListItem<TQuery, TExecutingQueries>::Unlink();
        if (Agent.PendingRecommissionAck && Agent.ExecutingQueries.Empty()) {
            NTabletPipe::SendData(Agent.SelfId(), Agent.PipeId, Agent.PendingRecommissionAck.release(),
                Agent.NextTabletRequestId++);
        }
        TIntrusiveListItem<TQuery, TPendingBlockChecks>::Unlink();
        TIntrusiveListItem<TQuery, TPendingId>::Unlink();
        if (Agent.RemoveHotWriteCreditWaiter(this)) {
            Agent.ProcessHotWriteCreditQueue();
        }
        Agent.DeletePendingQueries.PushBack(this);
        TRequestSender::ClearRequestsInFlight();

        if (TDuration duration(TActivationContext::Monotonic() - StartTime); duration >= WatchdogDuration) {
            YDB_LOG(WatchdogPriority, "Query execution took too much time",
                {"marker", "BDA00"},
                {"agentId", Agent.LogId},
                {"queryId", GetQueryId()},
                {"duration", duration});
        }
    }

    TString TBlobDepotAgent::TQuery::GetQueryId() const {
        if (!QueryIdString) {
            TStringStream s;
            s << Hex(QueryId);
            if (const ui64 tabletId = GetTabletId()) {
                s << '@' << tabletId;
            }
            QueryIdString = std::move(s.Str());
        }
        return QueryIdString;
    }

    TString TBlobDepotAgent::TQuery::GetName() const {
        switch (Event->GetTypeRewrite()) {
#define XX(TYPE) case TEvBlobStorage::TYPE: return #TYPE;
            ENUMERATE_INCOMING_EVENTS(XX)
#undef XX
        }
        Y_ABORT();
    }

} // NKikimr::NBlobDepot
