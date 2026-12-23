#include "read_session_actor.h"

#include "helpers.h"
#include "read_init_auth_actor.h"

#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/metrics/metrics.h>
#include <ydb/library/persqueue/topic_parser/counters.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>

#include <library/cpp/protobuf/util/repeated_field_utils.h>
#include <library/cpp/random_provider/random_provider.h>

#include <util/string/join.h>
#include <util/string/strip.h>

#include <cstdlib>
#include <optional>
#include <utility>

namespace NKikimr::NGRpcProxy::V1 {

using namespace NKikimrClient;
using namespace NMsgBusProxy;
using namespace PersQueue::V1;

// TODO: add here tracking of bytes in/out

template <EProtocol Protocol>
TReadSessionActor<Protocol>::TReadSessionActor(
        TEvStreamReadRequest* request, const ui64 cookie,
        const TActorId& schemeCache, const TActorId& newSchemeCache,
        TIntrusivePtr<NMonitoring::TDynamicCounters> counters,
        const TMaybe<TString> clientDC,
        const NPersQueue::TTopicsListController& topicsHandler)
    : TBase(NKikimrServices::PQ_READ_PROXY)
    , TRlHelpers({}, request, READ_BLOCK_SIZE, false)
    , Request(request)
    , ClientDC(clientDC.GetOrElse("other"))
    , StartTimestamp(TInstant::Now())
    , SchemeCache(schemeCache)
    , NewSchemeCache(newSchemeCache)
    , ReadWithoutConsumer(false)
    , InitDone(false)
    , RangesMode(false)
    , MaxReadMessagesCount(0)
    , MaxReadSize(0)
    , MaxTimeLagMs(0)
    , ReadTimestampMs(0)
    , ReadSizeBudget(0)
    , ForceACLCheck(false)
    , RequestNotChecked(true)
    , LastACLCheckTimestamp(TInstant::Zero())
    , NextAssignId(1)
    , ReadOnlyLocal(false)
    , Cookie(cookie)
    , Counters(counters)
    , BytesInflight_(0)
    , RequestedBytes(0)
    , ReadsInfly(0)
    , TopicsHandler(topicsHandler)
    , DirectRead(false)
    , AutoPartitioningSupport(false)
{
    Y_ASSERT(Request);

    Authority = Request->GetAuthority();

    if (auto value = Request->GetPeerMetaValues(NYdb::YDB_APPLICATION_NAME)) {
        UserAgent = *value;
    }
    if (auto value = Request->GetPeerMetaValues(NYdb::YDB_SDK_BUILD_INFO_HEADER)) {
        SdkBuildInfo = *value;
    }
    if (auto value = Request->GetPeerMetaValues("x-ydb-supports-replication-messages")) {
        SupportsReplicationMessages = *value == "true";
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Bootstrap(const TActorContext& ctx) {
    if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        ++(*GetServiceCounters(Counters, "pqproxy|readSession")
           ->GetNamedCounter("sensor", "SessionsCreatedTotal", true));
    }

    Request->Attach(ctx.SelfID);
    if (!ReadFromStreamOrDie(ctx)) {
        return;
    }

    StartTime = ctx.Now();
    this->Become(&TReadSessionActor<Protocol>::TThis::StateFunc);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(typename IContext::TEvNotifiedWhenDone::TPtr&, const TActorContext& ctx) {
    LOG_I("Grpc closed");
    Die(ctx);
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::ReadFromStreamOrDie(const TActorContext& ctx) {
    if (!Request->Read()) {
        LOG_I("Grpc read failed at start");
        Die(ctx);
        return false;
    }

    return true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(typename IContext::TEvReadFinished::TPtr& ev, const TActorContext& ctx) {
    auto& request = ev->Get()->Record;

    if constexpr (Protocol == EProtocol::PQv1) {
        const auto token = request.token();
        request.set_token("");

        if (!token.empty()) { // TODO: refresh token here
            ctx.Send(ctx.SelfID, new TEvPQProxy::TEvAuth(token));
        }
    }

    LOG_D("Grpc read done",
        {"success", ev->Get()->Success},
        {"data", request});

    if (!ev->Get()->Success) {
        LOG_I("Grpc read failed");
        ctx.Send(ctx.SelfID, new TEvPQProxy::TEvDone());
        return;
    }

    auto getAssignId = [](auto& request) {
        if constexpr (Protocol == EProtocol::PQv1) {
            return request.assign_id();
        } else {
            return request.partition_session_id();
        }
    };

    if constexpr (Protocol == EProtocol::PQv1) {
        switch (request.request_case()) {
            case TClientMessage::kInitRequest: {
                return (void)ctx.Send(ctx.SelfID, new TEvReadInit(request, Request->GetPeerName()));
            }

            case TClientMessage::kStatus: {
                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvGetStatus(getAssignId(request.status())));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kRead: {
                return (void)ctx.Send(ctx.SelfID, new TEvPQProxy::TEvRead());
            }

            case TClientMessage::kReleased: {
                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvReleased(getAssignId(request.released())));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kStartRead: {
                const auto& req = request.start_read();

                const ui64 readOffset = req.read_offset();
                const bool verifyReadOffset = req.verify_read_offset();

                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvStartRead(
                        getAssignId(request.start_read()), readOffset, req.commit_offset(), verifyReadOffset, TMaybe<ui64>{}
                ));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kCommit: {
                const auto& req = request.commit();

                if (!req.cookies_size() && !RangesMode) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "can't commit without cookies", ctx);
                }

                if (RangesMode && !req.offset_ranges_size()) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "can't commit without offsets", ctx);
                }

                THashMap<ui64, TEvPQProxy::TCommitCookie> commitCookie;
                THashMap<ui64, TEvPQProxy::TCommitRange> commitRange;

                for (const auto& c : req.cookies()) {
                    commitCookie[c.assign_id()].Cookies.push_back(c.partition_cookie());
                }

                for (const auto& c : req.offset_ranges()) {
                    commitRange[c.assign_id()].Ranges.emplace_back(c.start_offset(), c.end_offset());
                }

                for (auto& [id, cookies] : commitCookie) {
                    ctx.Send(ctx.SelfID, new TEvPQProxy::TEvCommitCookie(id, std::move(cookies)));
                }

                for (auto& [id, range] : commitRange) {
                    ctx.Send(ctx.SelfID, new TEvPQProxy::TEvCommitRange(id, std::move(range)));
                }

                return (void)ReadFromStreamOrDie(ctx);
            }

            default: {
                return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "unsupported request", ctx);
            }
        }
    } else {
        switch (request.client_message_case()) {
            case TClientMessage::kInitRequest: {
                return (void)ctx.Send(ctx.SelfID, new TEvReadInit(request, Request->GetPeerName()));
            }

            case TClientMessage::kReadRequest: {
                return (void)ctx.Send(ctx.SelfID, new TEvPQProxy::TEvRead(request.read_request().bytes_size()));
            }

            case TClientMessage::kPartitionSessionStatusRequest: {
                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvGetStatus(getAssignId(request.partition_session_status_request())));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kStopPartitionSessionResponse: {
                if (ReadWithoutConsumer) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "it is forbidden to send StopPartitionSessionResponse when reading without a consumer", ctx);
                }

                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvReleased(getAssignId(request.stop_partition_session_response()), request.stop_partition_session_response().graceful()));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kStartPartitionSessionResponse: {
                const auto& req = request.start_partition_session_response();

                const ui64 readOffset = req.read_offset();
                TMaybe<ui64> commitOffset = req.has_commit_offset() ? req.commit_offset() : TMaybe<ui64>{};
                TMaybe<ui64> maxOffset =  req.has_max_offset() ? req.max_offset() + 1 : TMaybe<ui64>{}; // input max_offset is inclusive, maxOffset is exclusive
                if (ReadWithoutConsumer && req.has_commit_offset()) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "can't commit when reading without a consumer", ctx);
                }

                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvStartRead(
                        getAssignId(req), readOffset, commitOffset,
                        req.has_read_offset(), maxOffset
                ));
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kCommitOffsetRequest: {
                const auto& req = request.commit_offset_request();

                if (ReadWithoutConsumer) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "can't commit when reading without a consumer", ctx);
                }
                if (!RangesMode || !req.commit_offsets_size()) {
                    return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "can't commit without offsets", ctx);
                }

                THashMap<ui64, TEvPQProxy::TCommitRange> commitRange;

                for (const auto& pc : req.commit_offsets()) {
                    for (const auto& c : pc.offsets()) {
                        commitRange[pc.partition_session_id()].Ranges.emplace_back(c.start(), c.end());
                    }
                }

                for (auto& [id, range] : commitRange) {
                    ctx.Send(ctx.SelfID, new TEvPQProxy::TEvCommitRange(id, std::move(range)));
                }

                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kUpdateTokenRequest: {
                if (const auto token = request.update_token_request().token()) { // TODO: refresh token here
                    ctx.Send(ctx.SelfID, new TEvPQProxy::TEvAuth(token));
                }
                return (void)ReadFromStreamOrDie(ctx);
            }

            case TClientMessage::kDirectReadAck: {
                const auto& ddrr = request.direct_read_ack();
                ctx.Send(ctx.SelfID, new TEvPQProxy::TEvDirectReadAck(ddrr.partition_session_id(), ddrr.direct_read_id()));
                return (void)ReadFromStreamOrDie(ctx);
            }


            default: {
                return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "unsupported request", ctx);
            }
        }
    }
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::WriteToStreamOrDie(const TActorContext& ctx, TServerMessage&& response, bool finish) {
    const ui64 sz = response.ByteSize();
    ActiveWrites.push(sz);

    BytesInflight_ += sz;
    if (BytesInflight) {
        (*BytesInflight) += sz;
    }

    bool res = false;
    if (!finish) {
        res = Request->Write(std::move(response));
    } else {
        const Ydb::StatusIds::StatusCode status = response.status();
        res = Request->WriteAndFinish(std::move(response), status);
    }

    if (!res) {
        LOG_I("Grpc write failed at start");
        Die(ctx);
    }

    return res;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(typename IContext::TEvWriteFinished::TPtr& ev, const TActorContext& ctx) {
    if (!ev->Get()->Success) {
        LOG_I("Grpc write failed");
        return Die(ctx);
    }

    YDB_LOG_ENSURE(!ActiveWrites.empty());
    const auto sz = ActiveWrites.front();
    ActiveWrites.pop();

    YDB_LOG_ENSURE(BytesInflight_ >= sz);
    BytesInflight_ -= sz;
    if (BytesInflight) {
        (*BytesInflight) -= sz;
    }

    ProcessReads(ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Die(const TActorContext& ctx) {
    if (Dead) {
        return;
    }
    Dead = true;

    if (AuthInitActor) {
        ctx.Send(AuthInitActor, new TEvents::TEvPoisonPill());
    }

    for (const auto& [_, info] : Partitions) {
        if (info.Actor) {
            ctx.Send(info.Actor, new TEvents::TEvPoisonPill());
        }

        if (!info.Released) {
            // TODO: counters
            auto it = TopicCounters.find(info.Topic->GetInternalName());
            YDB_LOG_ENSURE(it != TopicCounters.end());
            it->second.PartitionsInfly.Dec();
            it->second.PartitionsReleased.Inc();
            if (info.Releasing) {
                it->second.PartitionsToBeReleased.Dec();
            }
        }
    }

    for (const auto& [_, holder] : Topics) {
        if (holder->PipeClient) {
            NTabletPipe::CloseClient(ctx, holder->PipeClient);
        }
    }

    if (BytesInflight) {
        (*BytesInflight) -= BytesInflight_;
    }
    if (SessionsActive) {
        --(*SessionsActive);
    }
    if (SessionsActive) {
        PartsPerSession.DecFor(Partitions.size(), 1);
    }

    if (Request) {
        // Write to audit log if it is needed and we have not written yet.
        Request->AuditLogRequestEnd(Ydb::StatusIds::SUCCESS);
    }

    LOG_I("Is DEAD");
    ctx.Send(GetPQReadServiceActorID(), new TEvPQProxy::TEvSessionDead(Cookie));
    TRlHelpers::PassAway(TBase::SelfId());
    TBase::Die(ctx);
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::OnUnhandledException(const std::exception& exc) {
    auto ctx = *NActors::TlsActivationContext;
    LOG_C("Unhandled exception",
        {"typeName", TypeName(exc)},
        {"exception", exc.what()},
        {"backTrace", TBackTrace::FromCurrentException().PrintToString()});

    CloseSession(PersQueue::ErrorCode::ErrorCode::ERROR, "Internal error", ctx.AsActorContext());

    return true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvDone::TPtr&, const TActorContext& ctx) {
    CloseSession(PersQueue::ErrorCode::OK, "reads done signal, closing everything", ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvCloseSession::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->ErrorCode, ev->Get()->Reason, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvDieCommand::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ev->Get()->ErrorCode, ev->Get()->Reason, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvCommitCookie::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end()) { // stale commit - ignore it
        return;
    }

    for (const auto c : ev->Get()->CommitInfo.Cookies) {
        if (RangesMode) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "commits cookies in ranges commit mode is prohibited", ctx);
        }

        it->second.NextCommits.insert(c);
    }

    ctx.Send(it->second.Actor, new TEvPQProxy::TEvCommitCookie(ev->Get()->AssignId, std::move(ev->Get()->CommitInfo)));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvCommitRange::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end()) { // stale commit - ignore it
        return;
    }

    for (const auto& [b, e] : ev->Get()->CommitInfo.Ranges) {
        if (!RangesMode) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "commits ranges in cookies commit mode is prohibited", ctx);
        }

        if (b >= e || it->second.NextRanges.Intersects(b, e) || b < it->second.Offset) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "offsets range [" << b << ", " << e << ")"
                << " has already committed offsets, double committing is forbiden or incorrect", ctx);
        }

        it->second.NextRanges.InsertInterval(b, e);
    }

    ctx.Send(it->second.Actor, new TEvPQProxy::TEvCommitRange(ev->Get()->AssignId, std::move(ev->Get()->CommitInfo)));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvAuth::TPtr& ev, const TActorContext& ctx) {
    const auto& auth = ev->Get()->Auth;
    if (!auth.empty() && auth != Auth) {
        Auth = auth;
        Request->RefreshToken(auth, ctx, ctx.SelfID);
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvDirectReadAck::TPtr& ev, const TActorContext& ctx) {
    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end()) {
        // do nothing - already released partition
        return;
    }

    auto directReadId = ev->Get()->DirectReadId;

    LOG_D("Got DirectReadAck from client",
        {"partition", it->second.Partition},
        {"directReadId", directReadId},
        {"bytesInflight", BytesInflight_});

    if (it->second.MaxProcessedDirectReadId + 1 != directReadId) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "direct reads must be confirmed in strict order - expecting " << (it->second.MaxProcessedDirectReadId + 1)
            << " but got " << directReadId, ctx);
    }

    if (it->second.LastDirectReadId + MAX_PENDING_DIRECT_READ_ACKS < directReadId) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder() << "too many pending DirectReadAcks", ctx);
    }

    it->second.MaxProcessedDirectReadId = directReadId;
    it->second.PendingDirectReadAcks.push(directReadId);
    ProcessDirectReads(it, ctx);
    ProcessReads(ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::ProcessDirectReads(TPartitionsMap::iterator it, const TActorContext& ctx) {
    auto& pendingAcks = it->second.PendingDirectReadAcks;
    auto& directReads = it->second.DirectReads;
    while (!pendingAcks.empty()) {
        auto directReadId = pendingAcks.front();
        auto drIt = directReads.find(directReadId);
        if (drIt == directReads.end()) {
            return;
        }

        LOG_D("Processing direct read ack",
            {"directReadId", directReadId});
        pendingAcks.pop();
        BytesInflight_ -= drIt->second.ByteSize;
        if (BytesInflight) {
            (*BytesInflight) -= drIt->second.ByteSize;
        }

        auto assignId = it->first;
        directReads.erase(drIt);

        ctx.Send(it->second.Actor, new TEvPQProxy::TEvDirectReadAck(assignId, directReadId));
    }

    // All in-flight direct reads are acked: flush the deferred window-exhausted
    // end_partition_session (if any) so the client stops the partition session
    // only after it has received every data batch.
    SendWindowExhaustedIfNeeded(it, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::SendWindowExhaustedIfNeeded(TPartitionsMap::iterator it, const TActorContext& ctx) {
    auto& partitionInfo = it->second;
    if (!partitionInfo.WindowExhausted || !partitionInfo.DirectReads.empty()) {
        return;
    }

    partitionInfo.WindowExhausted = false;

    if (partitionInfo.Releasing || partitionInfo.ReleaseSent) {
        // The partition is already being released: a stop_partition_session
        // request is on its way to the client (or the partition was never
        // announced to it). The stop is the authoritative teardown signal,
        // so a separate end_partition_session would be redundant and could
        // arrive out of order with it.
        return;
    }

    if constexpr (Protocol == EProtocol::Topic) {
        TServerMessage result;
        result.set_status(Ydb::StatusIds::SUCCESS);
        auto* r = result.mutable_end_partition_session();
        r->set_partition_session_id(partitionInfo.Partition.AssignId);

        LOG_I("Sending to client end partition stream event (max_offset reached, direct reads drained)");
        SendControlMessage(partitionInfo.Partition, std::move(result), ctx);
    }

    partitionInfo.WindowExhaustedSent = true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvStartRead::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end() || it->second.Releasing) {
        // do nothing - already released partition
        LOG_W("Got irrelevant StartRead from client",
            {"partition", ev->Get()->AssignId},
            {"offset", ev->Get()->ReadOffset});
        return;
    }

    LOG_I("Got StartRead from client",
        {"partition", it->second.Partition},
        {"readOffset", ev->Get()->ReadOffset},
        {"commitOffset", ev->Get()->CommitOffset},
        {"maxOffset", ev->Get()->MaxOffset});

    // proxy request to partition - allow initing
    // TODO: add here VerifyReadOffset too and check it againts Committed position
    ctx.Send(it->second.Actor, new TEvPQProxy::TEvLockPartition(
        ev->Get()->ReadOffset, ev->Get()->CommitOffset, ev->Get()->VerifyReadOffset, true, ev->Get()->MaxOffset
    ));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvReleased::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end()) {
        return;
    }

    auto& partitionInfo = it->second;

    LOG_I("Got Released from client",
        {"partition", partitionInfo.Partition});

    if (!partitionInfo.LockSent) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "release of partition that is not requested is forbiden for " << partitionInfo.Partition, ctx);
    }

    if (ev->Get()->Graceful || !DirectRead) {
        if (!partitionInfo.Releasing) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "graceful release of partition that is not requested for release is forbiden for " << partitionInfo.Partition, ctx);
        }

        if (partitionInfo.Stopping) { // Ignore release for graceful request if alredy got stopping
            return;
        }

        if (DirectRead) {
            if (!partitionInfo.DirectReads.empty()) {
                return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                    << "releasing partition, but not all direct reads are done " << partitionInfo.Partition, ctx);
            }
            if (!SendReleaseSignal(partitionInfo, true, ctx)) {
                return;
            }
        }
    } else {
        YDB_LOG_ENSURE(DirectRead);
        if (!partitionInfo.Stopping) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "release of partition that is not requested is forbiden for " << partitionInfo.Partition, ctx);
        }

        //TODO: filter all direct reads
    }

    ReleasePartition(it, true, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvGetStatus::TPtr& ev, const TActorContext& ctx) {
    auto it = Partitions.find(ev->Get()->AssignId);
    if (it == Partitions.end() || it->second.Releasing) {
        // Ignore request - client asking status after releasing of partition.
        return;
    }

    ctx.Send(it->second.Actor, new TEvPQProxy::TEvGetStatus(ev->Get()->AssignId));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::DropPartition(TPartitionsMapIterator& it, const TActorContext& ctx) {
    ctx.Send(it->second.Actor, new TEvents::TEvPoisonPill());

    bool res = ActualPartitionActors.erase(it->second.Actor);
    YDB_LOG_ENSURE(res);

    if (--NumPartitionsFromTopic[it->second.Topic->GetInternalName()] == 0) {
        // TODO: counters
        res = TopicCounters.erase(it->second.Topic->GetInternalName());
        YDB_LOG_ENSURE(res);
    }

    if (SessionsActive) {
        PartsPerSession.DecFor(Partitions.size(), 1);
    }

    for (auto& [readId, dr] : it->second.DirectReads) {
        BytesInflight_ -= dr.ByteSize;
        if (BytesInflight) {
            (*BytesInflight) -= dr.ByteSize;
        }

        YDB_LOG_ENSURE((ui64)readId > it->second.MaxProcessedDirectReadId);
        ReadSizeBudget += dr.ByteSize; // bring back all not performed reads in budget
    }

    BalancerGeneration.erase(it->first);
    it = Partitions.erase(it);

    if (SessionsActive) {
        PartsPerSession.IncFor(Partitions.size(), 1);
    }

    // If now have available bytes inflight to read
    ProcessReads(ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvCommitDone::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    const auto* msg = ev->Get();

    auto assignId = msg->AssignId;
    auto partitionIt = Partitions.find(assignId);
    if (partitionIt == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #01", ctx);
    }

    auto& partition = partitionIt->second;
    YDB_LOG_ENSURE(partition.Offset < msg->Offset);
    partition.NextRanges.EraseInterval(partition.Offset, msg->Offset);

    if (msg->StartCookie == Max<ui64>()) { // means commit at start
        return;
    }

    TServerMessage result;
    result.set_status(Ydb::StatusIds::SUCCESS);

    if (!RangesMode) {
        if constexpr (Protocol == EProtocol::PQv1) {
            for (ui64 i = msg->StartCookie; i <= msg->LastCookie; ++i) {
                auto c = result.mutable_committed()->add_cookies();
                c->set_partition_cookie(i);
                c->set_assign_id(msg->AssignId);
                partition.NextCommits.erase(i);
                partition.ReadIdCommitted = i;
            }
        } else { // commit on cookies not supported in this case
            YDB_LOG_ENSURE(false,
                {"reason", "cookie commits not supported"},
                {"protocol", static_cast<int>(Protocol)});
        }
    } else {
        if constexpr (Protocol == EProtocol::PQv1) {
            auto c = result.mutable_committed()->add_offset_ranges();
            c->set_assign_id(msg->AssignId);
            c->set_start_offset(partition.Offset);
            c->set_end_offset(msg->Offset);
        } else {
            auto c = result.mutable_commit_offset_response()->add_partitions_committed_offsets();
            c->set_partition_session_id(msg->AssignId);
            c->set_committed_offset(msg->Offset);
        }
    }

    partition.Offset = msg->Offset;
    partition.EndOffset = msg->EndOffset;
    partition.ReadingFinished = msg->ReadingFinishedSent;

    LOG_D("Replying for commits",
        {"assignId", msg->AssignId},
        {"from", msg->StartCookie},
        {"to", msg->LastCookie},
        {"offset", partition.Offset});
    if (!WriteToStreamOrDie(ctx, std::move(result))) {
        return;
    }

    NotifyChildren(partition, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::NotifyChildren(const TPartitionActorInfo& partition, const TActorContext& ctx) {
    if (partition.IsLastOffsetCommitted()) {
        auto topicName = partition.Topic->GetInternalName();
        auto topicIt = Topics.find(partition.Topic->GetInternalName());
        if (topicIt == Topics.end()) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "unknown topic: " << topicName, ctx);
        }

        const auto& topic = topicIt->second;
        auto partitionGraph = topic->GetPartitionGraph();
        const auto& directChildren = partitionGraph->GetPartition(partition.Partition.Partition)->DirectChildren;
        if (!directChildren.empty()) {
            for (auto& [_, actorInfo]: Partitions) {
                for (auto& child: directChildren) {
                    if (actorInfo.Partition.Partition == child->Id && actorInfo.Topic->GetInternalName() == topicName) {
                        ctx.Send(actorInfo.Actor, new TEvPQProxy::TEvParentCommitedToFinish(partition.Partition.Partition));
                    }
                }
            }
        }
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvReadSessionStatus::TPtr& ev, const TActorContext& ctx) {
    auto result = MakeHolder<TEvPQProxy::TEvReadSessionStatusResponse>();

    for (const auto& [_, info] : Partitions) {
        auto part = result->Record.AddPartition();
        part->SetTopic(info.Partition.DiscoveryConverter->GetPrimaryPath());
        part->SetPartition(info.Partition.Partition);
        part->SetAssignId(info.Partition.AssignId);
        part->SetReadIdCommitted(info.ReadIdCommitted);
        part->SetLastReadId(info.ReadIdToResponse - 1);
        part->SetTimestampMs(info.AssignTimestamp.MilliSeconds());

        for (const auto c : info.NextCommits) {
            part->AddNextCommits(c);
        }
    }

    result->Record.SetSession(Session);
    result->Record.SetTimestamp(StartTimestamp.MilliSeconds());
    result->Record.SetClientNode(PeerName);
    result->Record.SetProxyNodeId(ctx.SelfID.NodeId());

    ctx.Send(ev->Sender, result.Release());
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(typename TEvReadInit::TPtr& ev, const TActorContext& ctx) {
    if constexpr (Protocol == EProtocol::Topic) {
        for (const auto& settings : ev->Get()->Request.init_request().topics_read_settings()) {
            Request->CountResourcePath(settings.path());
        }
    }

    if (!Topics.empty()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "got second init request", ctx);
    }

    const auto& init = ev->Get()->Request.init_request();

    if (!init.topics_read_settings_size()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "no topics in init request", ctx);
    }

    ReadWithoutConsumer = init.consumer().empty();

    if (ReadWithoutConsumer) {
        ClientId = NKikimr::NPQ::CLIENTID_WITHOUT_CONSUMER;
        ClientPath = "";
    } else {
        ClientId = NPersQueue::ConvertNewConsumerName(init.consumer(), ctx);
        if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
            ClientPath = init.consumer();
        } else {
            ClientPath = NPersQueue::StripLeadSlash(NPersQueue::MakeConsumerPath(init.consumer()));
        }
    }


    Session = TStringBuilder() << ClientPath
        << "_" << ctx.SelfID.NodeId()
        << "_" << Cookie
        << "_" << TAppData::RandomProvider->GenRand64()
        << "_" << "v1";


    PeerName = ev->Get()->PeerName;

    if constexpr (Protocol == EProtocol::PQv1) {
        RangesMode = init.ranges_mode();
        MaxReadMessagesCount = NormalizeMaxReadMessagesCount(init.read_params().max_read_messages_count());
        PartitionMaxInFlightBytes = 0;
        MaxReadSize = NormalizeMaxReadSize(init.read_params().max_read_size());
        MaxTimeLagMs = init.max_lag_duration_ms();
        ReadTimestampMs = static_cast<ui64>(init.start_from_written_at_ms());
        ReadOnlyLocal = init.read_only_original();
    } else {
        RangesMode = true;
        MaxReadMessagesCount = NormalizeMaxReadMessagesCount(0);
        PartitionMaxInFlightBytes = init.partition_max_in_flight_bytes();
        MaxReadSize = NormalizeMaxReadSize(0);
        MaxTimeLagMs = 0; // max_lag per topic only
        ReadTimestampMs = 0; // read_from per topic only
        ReadOnlyLocal = true;
        DirectRead = init.direct_read();
        for (const auto codec : init.client_codecs().codecs()) {
            if (NYdb::NTopic::IsBatchCodec(static_cast<NYdb::NTopic::ECodec>(codec))) {
                SupportedBatchCodecs.insert(codec);
            }
        }
        if (init.reader_name()) {
            PeerName = init.reader_name();
        }
        AutoPartitioningSupport = init.auto_partitioning_support();
    }

    if (MaxTimeLagMs < 0) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "max_lag_duration_ms must be nonnegative number", ctx);
    }

    if (ReadTimestampMs < 0) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "start_from_written_at_ms must be nonnegative number", ctx);
    }


    auto getTopicPath = [&](const auto& settings) {
        if constexpr (Protocol == EProtocol::PQv1) {
            return settings.topic();
        } else {
            return TopicsHandler.GetConverterFactory()->GetNoDCMode()
                ? Request->NormalizePath(settings.path())
                : TString(settings.path());
        }
    };

    auto getReadFrom = [](const auto& settings) {
        if constexpr (Protocol == EProtocol::PQv1) {
            return settings.start_from_written_at_ms();
        } else {
            return ::google::protobuf::util::TimeUtil::TimestampToMilliseconds(settings.read_from());
        }
    };
    auto database = Request->GetDatabaseName().GetOrElse(TString());

    for (const auto& topic : init.topics_read_settings()) {
        const TString path = getTopicPath(topic);
        if (path.empty()) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "empty topic in init request", ctx);
        }

        const i64 read_from = getReadFrom(topic);
        if (read_from < 0) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "start_from_written_at_ms must be nonnegative number", ctx);
        }

        TopicsToResolve.insert(path);
    }

    if (Request->GetSerializedToken().empty()) {
        if (AppData(ctx)->EnforceUserTokenRequirement || AppData(ctx)->PQConfig.GetRequireCredentialsInNewProtocol()) {
            return CloseSession(PersQueue::ErrorCode::ACCESS_DENIED,
                "unauthenticated access is forbidden, please provide credentials", ctx);
        }
    } else {
        YDB_LOG_ENSURE(Request->GetYdbToken());
        Auth = *(Request->GetYdbToken());
        Token = new NACLib::TUserToken(Request->GetSerializedToken());
    }

    TopicsList = TopicsHandler.GetReadTopicsList(TopicsToResolve, ReadOnlyLocal, database,
        Protocol == EProtocol::Topic && AppData(ctx)->FeatureFlags.GetEnableRelativePaths());

    if (!TopicsList.IsValid) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TopicsList.Reason, ctx);
    }

    for (const auto& topic : init.topics_read_settings()) {
        const TString path = getTopicPath(topic);
        auto it = TopicsList.ClientTopics.find(path);
        if (it == TopicsList.ClientTopics.end()) {
            return CloseSession(PersQueue::ErrorCode::ACCESS_DENIED,
                TStringBuilder() << "unknown topic " << path, ctx);
        }

        for (const auto& converter : it->second) {
            const auto internalName = converter->GetOriginalPath();
            if constexpr (Protocol != EProtocol::PQv1) {
                auto [alias, inserted] = AliasedTopicPaths.emplace(internalName,
                    TStringBuf(topic.path()).StartsWith('/') && topic.path() != path ? TString(topic.path()) : TString());
                if (!inserted && alias->second != topic.path()) {
                    alias->second.clear(); // Ambiguous request: keep the existing response path.
                }
            }
            if constexpr (Protocol == EProtocol::PQv1) {
                for (const i64 pg : topic.partition_group_ids()) {
                    if (pg <= 0) {
                        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST,
                            "partition group id must be positive number", ctx);
                    }

                    if (pg > Max<ui32>()) {
                        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                            << "partition group id is too big: " << pg << " > " << Max<ui32>(), ctx);
                    }

                    TopicGroups[internalName].push_back(static_cast<ui32>(pg));
                }

                MaxLagByTopic[internalName] = MaxTimeLagMs;
                ReadFromTimestamp[internalName] = getReadFrom(topic);
            } else {
                for (const i64 p : topic.partition_ids()) {
                    if (p < 0) {
                        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST,
                            "partition id must be nonnegative number", ctx);
                    }

                    if (p + 1 > Max<ui32>()) {
                        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                            << "partition id is too big: " << p << " > " << Max<ui32>() - 1, ctx);
                    }

                    TopicGroups[internalName].push_back(static_cast<ui32>(p + 1));
                }

                MaxLagByTopic[internalName] = ::google::protobuf::util::TimeUtil::DurationToMilliseconds(topic.max_lag());;
                ReadFromTimestamp[internalName] = getReadFrom(topic);
            }
        }
    }

    LOG_I("Read init",
        {"from", PeerName},
        {"request", ev->Get()->Request});

    if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        SetupCounters();
    }

    RunAuthActor(ctx);

    auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");
    Aggr = {{{{"Account", ClientPath.substr(0, ClientPath.find("/"))}}, {"total"}}};
    if (!ReadWithoutConsumer) {
        SLIErrors = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsError"}, true, "sensor", false);
        SLITotal = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsTotal"}, true, "sensor", false);
        SLITotal.Inc();
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::SetupBytesReadByUserAgentCounter() {
    static constexpr auto protocol = Protocol == EProtocol::PQv1 ? "pqv1" : "topic";
    BytesReadByUserAgent = GetServiceCounters(Counters, "pqproxy|userAgents", false)
        ->GetSubgroup("host", "")
        ->GetSubgroup("protocol", protocol)
        ->GetSubgroup("consumer", ReadWithoutConsumer ? ClientPath : NPQ::MetricsConsumerName(ClientId))
        ->GetSubgroup("sdk_build_info", CleanupCounterValueString(SdkBuildInfo))
        ->GetSubgroup("user_agent", DropUserAgentSuffix(CleanupCounterValueString(UserAgent)))
        ->GetExpiringNamedCounter("sensor", "BytesReadByUserAgent", true);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::SetupCounters() {
    if (SessionsCreated) {
        return;
    }

    auto subGroup = GetServiceCounters(Counters, "pqproxy|readSession");
    if (!ReadWithoutConsumer) {
        subGroup = subGroup->GetSubgroup("Client", ClientId)->GetSubgroup("ConsumerPath", NPQ::MetricsConsumerName(ClientId));
    }
    const TString name = "sensor";

    BytesInflight = subGroup->GetExpiringNamedCounter(name, "BytesInflight", false);
    Errors = subGroup->GetExpiringNamedCounter(name, "Errors", true);
    PipeReconnects = subGroup->GetExpiringNamedCounter(name, "PipeReconnects", true);
    SessionsActive = subGroup->GetExpiringNamedCounter(name, "SessionsActive", false);
    SessionsCreated = subGroup->GetExpiringNamedCounter(name, "SessionsCreated", true);
    PartsPerSession = NKikimr::NPQ::TPercentileCounter(
        subGroup->GetSubgroup(name, "PartsPerSession"),
        {}, {}, "Count",
        TVector<std::pair<ui64, TString>>{{1, "1"}, {2, "2"}, {5, "5"},
                                          {10, "10"}, {20, "20"}, {50, "50"},
                                          {70, "70"}, {100, "100"}, {150, "150"},
                                          {300,"300"}, {99999999, "99999999"}},
        false, true);

    ++(*SessionsCreated);
    ++(*SessionsActive);
    PartsPerSession.IncFor(Partitions.size(), 1); // for 0

    SetupBytesReadByUserAgentCounter();
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::SetupTopicCounters(const NPersQueue::TTopicConverterPtr& topic) {
    auto& topicCounters = TopicCounters[topic->GetInternalName()];
    auto subGroup = GetServiceCounters(Counters, "pqproxy|readSession");
    auto aggr = NPersQueue::GetLabels(topic);
    TVector<std::pair<TString, TString>> cons;
    if (!ReadWithoutConsumer) {
        cons = {{"Client", ClientId}, {"ConsumerPath", NPQ::MetricsConsumerName(ClientId)}};
    }

    topicCounters.PartitionsLocked       = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsLocked"}, true);
    topicCounters.PartitionsReleased     = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsReleased"}, true);
    topicCounters.PartitionsToBeReleased = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsToBeReleased"}, false);
    topicCounters.PartitionsToBeLocked   = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsToBeLocked"}, false);
    topicCounters.PartitionsInfly        = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsInfly"}, false);
    topicCounters.Errors                 = NPQ::TMultiCounter(subGroup, aggr, cons, {"PartitionsErrors"}, true);
    topicCounters.Commits                = NPQ::TMultiCounter(subGroup, aggr, cons, {"Commits"}, true);
    topicCounters.WaitsForData           = NPQ::TMultiCounter(subGroup, aggr, cons, {"WaitsForData"}, true);

    topicCounters.CommitLatency          = CommitLatency;
    topicCounters.SLIBigLatency          = SLIBigLatency;
    topicCounters.SLITotal               = SLITotal;

    SetupBytesReadByUserAgentCounter();
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::SetupTopicCounters(const NPersQueue::TTopicConverterPtr& topic,
        const TString& cloudId, const TString& dbId, const TString& dbPath, const bool isServerless, const TString& folderId)
{
    auto& topicCounters = TopicCounters[topic->GetInternalName()];
    auto subGroup = NPersQueue::GetCountersForTopic(Counters, isServerless);
    auto subgroups = NPersQueue::GetSubgroupsForTopic(topic, cloudId, dbId, dbPath, folderId);
    if (!ReadWithoutConsumer)
        subgroups.push_back({"consumer", NPQ::MetricsConsumerName(ClientId)});

    topicCounters.PartitionsLocked       = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.started"}, true, "name");
    topicCounters.PartitionsReleased     = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.stopped"}, true, "name");
    topicCounters.PartitionsToBeReleased = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.stopping_count"}, false, "name");
    topicCounters.PartitionsToBeLocked   = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.starting_count"}, false, "name");
    topicCounters.PartitionsInfly        = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.count"}, false, "name");
    topicCounters.Errors                 = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.partition_session.errors"}, true, "name");
    topicCounters.Commits                = NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_read.commits"}, true, "name");

    topicCounters.CommitLatency          = CommitLatency;
    topicCounters.SLIBigLatency          = SLIBigLatency;
    topicCounters.SLITotal               = SLITotal;

    SetupBytesReadByUserAgentCounter();
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvAuthResultOk::TPtr& ev, const TActorContext& ctx) {
    LOG_I("Auth ok",
        {"topics", ev->Get()->TopicAndTablets.size()},
        {"initDone", InitDone});

    LastACLCheckTimestamp = ctx.Now();
    AuthInitActor = TActorId();

    if (!InitDone) {
        const ui32 initBorder = AppData(ctx)->PQConfig.GetReadInitLatencyBigMs();
        const ui32 readBorder = AppData(ctx)->PQConfig.GetReadLatencyBigMs();
        const ui32 readBorderFromDisk = AppData(ctx)->PQConfig.GetReadLatencyFromDiskBigMs();

        auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");
        if (!ReadWithoutConsumer) {
            InitLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "ReadInit", initBorder, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
            CommitLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "Commit", AppData(ctx)->PQConfig.GetCommitLatencyBigMs(), {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
            SLIBigLatency = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsBigLatency"}, true, "sensor", false);
            ReadLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "Read", readBorder, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
            ReadLatencyFromDisk = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "ReadFromDisk", readBorderFromDisk, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
            SLIBigReadLatency = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"ReadBigLatency"}, true, "sensor", false);
            ReadsTotal = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"ReadsTotal"}, true, "sensor", false);
        }

        const ui32 initDurationMs = (ctx.Now() - StartTime).MilliSeconds();
        if (InitLatency) {
            InitLatency.IncFor(initDurationMs, 1);
        }

        if (SLIBigLatency) {
            if (initDurationMs >= initBorder) {
                SLIBigLatency.Inc();
            }
        }
        const bool skipRestrictedTopics = AppData(ctx)->FeatureFlags.GetEnableSkipReadTopicsWithRestrictedWriteMode();
        std::optional<NPQ::TWriteModeError> firstWriteModeError;
        for (const auto& [name, t] : ev->Get()->TopicAndTablets) { // TODO: return something from Init and Auth Actor (Full Path - ?)
            if (auto error = NPQ::GetWriteModeError(t.WriteMode)) {
                if (!skipRestrictedTopics) {
                    return CloseSession(ConvertOldCode(error->Code), error->Reason, ctx);
                }
                LOG_I("Skipping topic with restricted write mode",
                    {"topic", t.TopicNameConverter->GetPrimaryPath()},
                    {"reason", error->Reason});
                if (!firstWriteModeError) {
                    firstWriteModeError = std::move(error);
                }
                // Future ACL checks describe only topics admitted to this session.
                TopicsList.Topics.erase(name);
                continue;
            }

            auto internalName = t.TopicNameConverter->GetInternalName();
            if constexpr (Protocol != EProtocol::PQv1) {
                auto it = AliasedTopicPaths.find(name);
                if (it != AliasedTopicPaths.end() && name != internalName) {
                    auto value = std::move(it->second);
                    AliasedTopicPaths.erase(it);
                    auto [alias, inserted] = AliasedTopicPaths.emplace(internalName, TString());
                    if (inserted) {
                        alias->second = std::move(value);
                    } else if (alias->second != value) {
                        alias->second.clear();
                    }
                }
            }
            {
                auto it = TopicGroups.find(name);
                if (it != TopicGroups.end()) {
                    auto value = std::move(it->second);
                    TopicGroups.erase(it);
                    TopicGroups[internalName] = std::move(value);
                }
            }
            {
                auto it = ReadFromTimestamp.find(name);
                if (it != ReadFromTimestamp.end()) {
                    auto value = std::move(it->second);
                    ReadFromTimestamp.erase(it);
                    ReadFromTimestamp[internalName] = std::move(value);
                }
            }
            {
                auto it = MaxLagByTopic.find(name);
                if (it != MaxLagByTopic.end()) {
                    auto value = std::move(it->second);
                    MaxLagByTopic.erase(it);
                    MaxLagByTopic[internalName] = std::move(value);
                }
            }

            Topics[internalName] = TTopicHolder::FromTopicInfo(t);
            FullPathToConverter[t.TopicNameConverter->GetPrimaryPath()] = t.TopicNameConverter;
            FullPathToConverter[t.TopicNameConverter->GetSecondaryPath()] = t.TopicNameConverter;

            if (!GetMeteringMode()) {
                SetMeteringMode(t.MeteringMode);
            } else if (*GetMeteringMode() != t.MeteringMode) {
                return CloseSession(PersQueue::ErrorCode::BAD_REQUEST,
                    "cannot read from topics with different metering modes", ctx);
            }
        }

        if (Topics.empty() && firstWriteModeError) {
            return CloseSession(ConvertOldCode(firstWriteModeError->Code), firstWriteModeError->Reason, ctx);
        }

        if (IsQuotaRequired()) {
            YDB_LOG_ENSURE(MaybeRequestQuota(1, EWakeupTag::RlInit, ctx));
        } else  if (!InitSession(ctx)) {
            return;
        }
    } else {
        for (const auto& [name, t] : ev->Get()->TopicAndTablets) {
            auto it = Topics.find(t.TopicNameConverter->GetInternalName());
            if (it == Topics.end()) {
                return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                    << "list of topics changed, new topic found: " << t.TopicNameConverter->GetPrintableString(), ctx);
            }
            if (t.MeteringMode != *GetMeteringMode()) {
                return CloseSession(PersQueue::ErrorCode::OVERLOAD, TStringBuilder()
                    << "metering mode of topic: " << name << " has been changed", ctx);
            }
            it->second->SetPartitionGraph(t.PartitionGraph);
        }
    }

    while (!Locks.empty()) {
        ctx.Send(ctx.SelfID, std::move(Locks.front()));
        Locks.pop_front();
    }
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::InitSession(const TActorContext& ctx) {
    TServerMessage result;
    result.set_status(Ydb::StatusIds::SUCCESS);

    result.mutable_init_response()->set_session_id(Session);
    if (!WriteToStreamOrDie(ctx, std::move(result))) {
        return false;
    }

    if (!ReadFromStreamOrDie(ctx)) {
        return false;
    }

    for (auto& [_, holder] : Topics) {
        if (!ReadWithoutConsumer) {
            holder->PipeClient = CreatePipeClient(holder->TabletID, ctx);
        }

        YDB_LOG_ENSURE(holder->FullConverter);
        auto it = TopicGroups.find(holder->FullConverter->GetInternalName());
        if (it != TopicGroups.end()) {
            holder->Groups = it->second;
        }
    }

    InitDone = true;

    for (const auto& [topicName, topic] : Topics) {
        if (ReadWithoutConsumer) {
            if (topic->Groups.empty()) {
                if (!AutoPartitioningSupport) {
                    CloseSession(PersQueue::ErrorCode::BAD_REQUEST, "explicitly specify the partitions when reading without a consumer by non-autoscale aware client", ctx);
                    return false;
                }
                for (auto partitionId : topic->GetPartitionGraph()->GetRootPartitions()) {
                    if (!SendLockPartitionToSelf(partitionId, topicName, topic, ctx)) {
                        return false;
                    }
                }
            } else {
                for (auto group : topic->Groups) {
                    if (!SendLockPartitionToSelf(group-1, topicName, topic, ctx)) {
                        return false;
                    }
                }
            }
        } else {
            RegisterSession(topic->FullConverter->GetInternalName(), topic->PipeClient, topic->Groups, ctx);
        }

        NumPartitionsFromTopic[topic->FullConverter->GetInternalName()] = 0;
    }

    LogSession(ctx);

    ctx.Schedule(TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec()), new TEvents::TEvWakeup(EWakeupTag::RecheckAcl));

    return true;
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::SendLockPartitionToSelf(ui32 partitionId, TString topicName, const TTopicHolder::TPtr& topic, const TActorContext& ctx) {
    auto partitionIt = topic->Partitions.find(partitionId);
    if (partitionIt == topic->Partitions.end()) {
        CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder() << "no partition " << partitionId << " in topic " << topicName, ctx);
        return false;
    }
    THolder<TEvPersQueue::TEvLockPartition> res{new TEvPersQueue::TEvLockPartition};
    res->Record.SetSession(Session);
    res->Record.SetPartition(partitionId);
    res->Record.SetTopic(topicName);
    res->Record.SetPath(topic->FullConverter->GetPrimaryPath());
    res->Record.SetGeneration(1);
    res->Record.SetStep(1);
    res->Record.SetClientId(ClientId);
    res->Record.SetTabletId(partitionIt->second.TabletId);
    ctx.Send(ctx.SelfID, res.Release());

    return true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::RegisterSession(const TString& topic, const TActorId& pipe, const TVector<ui32>& groups, const TActorContext& ctx) {
    LOG_I("Register session",
        {"topic", topic});

    auto request = MakeHolder<TEvPersQueue::TEvRegisterReadSession>();

    auto& req = request->Record;
    req.SetSession(Session);
    req.SetClientNode(PeerName);
    ActorIdToProto(pipe, req.MutablePipeClient());
    req.SetClientId(ClientId);

    for (ui32 i = 0; i < groups.size(); ++i) {
        req.AddGroups(groups[i]);
    }

    NTabletPipe::SendData(ctx, pipe, request.Release());
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPersQueue::TEvLockPartition::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_ENSURE(record.GetSession() == Session);
    YDB_LOG_ENSURE(record.GetClientId() == ClientId);

    auto path = record.GetPath();
    if (path.empty()) {
        path = record.GetTopic();
    }

    auto converterIter = FullPathToConverter.find(NPersQueue::NormalizeFullPath(path));
    if (converterIter == FullPathToConverter.end()) {
        LOG_D("Ignored ev lock not recognized",
            {"path", path},
            {"reason", "path"});
        return;
    }

    auto& converter = converterIter->second;
    const auto name = converter->GetInternalName();

    auto topicIt = Topics.find(name);
    if (topicIt == Topics.end() || (!ReadWithoutConsumer && topicIt->second->PipeClient != ActorIdFromProto(record.GetPipeClient()))) {
        LOG_A("Ignored ev lock is unknown",
            {"path", name},
            {"reason", "topic"});
        return;
    }

    auto& topic = topicIt->second;

    auto partitionGraph = topic->GetPartitionGraph();
    auto* partitionNode = partitionGraph->GetPartition(record.GetPartition());
    if (!partitionNode) {
        Locks.push_back(ev->Release());
        if (!AuthInitActor) {
            RunAuthActor(ctx);
        }
        return;
    }

    // TODO: counters
    if (NumPartitionsFromTopic[name]++ == 0) {
        if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
            SetupTopicCounters(converter, topic->CloudId, topic->DbId, topic->DbPath, topic->IsServerless, topic->FolderId);
        } else {
            SetupTopicCounters(converter);
        }
    }

    topic->Partitions.emplace(record.GetPartition(), NGRpcProxy::TPartitionInfo{record.GetTabletId()});

    // TODO: counters
    auto it = TopicCounters.find(name);
    YDB_LOG_ENSURE(it != TopicCounters.end());

    YDB_LOG_ENSURE(record.GetGeneration() > 0);
    const ui64 assignId = NextAssignId++;
    YDB_LOG_ENSURE(converterIter->second != nullptr);

    BalancerGeneration[assignId] = {record.GetGeneration(), record.GetStep()};
    const TPartitionId partitionId{converterIter->second, record.GetPartition(), assignId};
    auto [error, maxLag, readTimestampMs] = GetReadFrom(converter);
    if (error) {
        return CloseSession(PersQueue::ErrorCode::ERROR, error, ctx);
    }

    std::unordered_set<ui64> notCommitedToFinishParents;
    for (auto& parent: partitionNode->DirectParents) {
        for (auto& [_, actorInfo]: Partitions) { // TODO: map
            if (actorInfo.Partition.Partition == parent->Id && actorInfo.Topic->GetInternalName() == name && !actorInfo.IsLastOffsetCommitted()) {
                notCommitedToFinishParents.emplace(actorInfo.Partition.Partition);
            }
        }
    }

    const auto database = topic->DbPath;
    const TActorId actorId = ctx.Register(new TPartitionActor(
        ctx.SelfID, ClientId, ClientPath, Cookie, Session, partitionId, record.GetGeneration(),
        record.GetStep(), record.GetTabletId(), it->second, ClientDC, RangesMode,
        converterIter->second, database, DirectRead, Protocol, maxLag, readTimestampMs,
        topic, notCommitedToFinishParents, PartitionMaxInFlightBytes, SupportedBatchCodecs));

    if (SessionsActive) {
        PartsPerSession.DecFor(Partitions.size(), 1);
    }

    bool res = Partitions.emplace(assignId, TPartitionActorInfo(actorId, partitionId, converterIter->second, ctx.Now())).second;
    YDB_LOG_ENSURE(res);

    if (SessionsActive) {
        PartsPerSession.IncFor(Partitions.size(), 1);
    }

    res = ActualPartitionActors.insert(actorId).second;
    YDB_LOG_ENSURE(res);

    it->second.PartitionsLocked.Inc();
    it->second.PartitionsInfly.Inc();

    LOG_I("Assign",
        {"from", PeerName},
        {"user", (Token ? Token->GetUserSID() : "-")},
        {"topic", converter->GetPrintableString()},
        {"record", record});

    ctx.Send(actorId, new TEvPQProxy::TEvLockPartition(0, {}, false, false, {}));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvPartitionStatus::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    auto assignId = ev->Get()->Partition.AssignId;
    auto it = Partitions.find(assignId);
    if (it == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #02", ctx);
    }

    auto topicName = it->second.Topic->GetInternalName();
    auto topicIt = Topics.find(it->second.Topic->GetInternalName());
    if (topicIt == Topics.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown topic partition_session_id: " << assignId, ctx);
    }

    TServerMessage result;
    result.set_status(Ydb::StatusIds::SUCCESS);
    if (ev->Get()->Init) {
        if (it->second.LockSent) {
            return CloseSession(PersQueue::ErrorCode::ERROR, TStringBuilder()
                << "Inconsistent state #01", ctx);
        }

        it->second.LockSent = true;
        it->second.Offset = ev->Get()->Offset;
        it->second.ConsumerHasAnyCommits = ev->Get()->ClientHasAnyCommits;
        it->second.EndOffset = ev->Get()->EndOffset;

        if constexpr (Protocol == EProtocol::PQv1) {
            result.mutable_assigned()->mutable_topic()->set_path(it->second.Topic->GetFederationPath());
            result.mutable_assigned()->set_cluster(it->second.Topic->GetCluster());
            result.mutable_assigned()->set_partition(ev->Get()->Partition.Partition);
            result.mutable_assigned()->set_assign_id(it->first);

            result.mutable_assigned()->set_read_offset(ev->Get()->Offset);
            result.mutable_assigned()->set_end_offset(ev->Get()->EndOffset);
        } else {
            auto database = Request->GetDatabaseName().GetOrElse(AppData(ctx)->PQConfig.GetDatabase());
            auto alias = AliasedTopicPaths.find(topicName);
            if (alias != AliasedTopicPaths.end() && !alias->second.empty() && it->second.Topic->GetClientsideName().StartsWith("/")) {
                result.mutable_start_partition_session_request()->mutable_partition_session()->set_path(alias->second);
            } else if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen() || database == AppData(ctx)->PQConfig.GetDatabase() || database == AppData(ctx)->PQConfig.GetTestDatabaseRoot() || database == "/Root") {
                result.mutable_start_partition_session_request()->mutable_partition_session()->set_path(it->second.Topic->GetFederationPathWithDC());
            } else {
                result.mutable_start_partition_session_request()->mutable_partition_session()->set_path(it->second.Topic->GetModernName());
            }

            result.mutable_start_partition_session_request()->mutable_partition_session()->set_partition_id(ev->Get()->Partition.Partition);
            result.mutable_start_partition_session_request()->mutable_partition_session()->set_partition_session_id(it->first);

            if (ReadWithoutConsumer) {
                result.mutable_start_partition_session_request()->set_committed_offset(0);
            } else {
                result.mutable_start_partition_session_request()->set_committed_offset(ev->Get()->Offset);
            }

            result.mutable_start_partition_session_request()->mutable_partition_offsets()->set_start(ev->Get()->Offset);
            result.mutable_start_partition_session_request()->mutable_partition_offsets()->set_end(ev->Get()->EndOffset);
            if (ev->Get()->RetainedStartOffset) {
                result.mutable_start_partition_session_request()->set_retained_start_offset(*ev->Get()->RetainedStartOffset);
            }

            if (DirectRead) {
                result.mutable_start_partition_session_request()->mutable_partition_location()->set_node_id(ev->Get()->NodeId);
                result.mutable_start_partition_session_request()->mutable_partition_location()->set_generation(ev->Get()->Generation);
            }

        }
    } else {
        if (!it->second.LockSent) {
            return CloseSession(PersQueue::ErrorCode::ERROR, TStringBuilder()
                << "Inconsistent state #02", ctx);
        }

        if constexpr (Protocol == EProtocol::PQv1) {
            result.mutable_partition_status()->mutable_topic()->set_path(it->second.Topic->GetFederationPath());
            result.mutable_partition_status()->set_cluster(it->second.Topic->GetCluster());
            result.mutable_partition_status()->set_partition(ev->Get()->Partition.Partition);
            result.mutable_partition_status()->set_assign_id(it->first);

            result.mutable_partition_status()->set_committed_offset(ev->Get()->Offset);
            result.mutable_partition_status()->set_end_offset(ev->Get()->EndOffset);
            result.mutable_partition_status()->set_write_watermark_ms(ev->Get()->WriteTimestampEstimateMs);
        } else {
            result.mutable_partition_session_status_response()->set_partition_session_id(it->first);

            result.mutable_partition_session_status_response()->set_committed_offset(ev->Get()->Offset);
            result.mutable_partition_session_status_response()->mutable_partition_offsets()->set_start(ev->Get()->Offset);
            result.mutable_partition_session_status_response()->mutable_partition_offsets()->set_end(ev->Get()->EndOffset);
            *result.mutable_partition_session_status_response()->mutable_write_time_high_watermark() =
                ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(ev->Get()->WriteTimestampEstimateMs);
            result.mutable_partition_session_status_response()->set_read_offset(ev->Get()->ReadOffset);
        }
    }

    LOG_D("Sending to client partition status");
    // A status read_offset must not overtake the data already read at that offset.
    SendControlMessage(it->second.Partition, std::move(result), ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvUpdateSession::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    if (!DirectRead) {
        return;
    }
    auto assignId = ev->Get()->Partition.AssignId;
    auto it = Partitions.find(assignId);
    if (it == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #03", ctx);
    }

    auto& partitionInfo = it->second;

    TServerMessage result;
    result.set_status(Ydb::StatusIds::SUCCESS);

    if (!partitionInfo.LockSent) {
        return CloseSession(PersQueue::ErrorCode::ERROR, TStringBuilder()
            << "Inconsistent state #03", ctx);
    }

    if constexpr (Protocol == EProtocol::Topic) {
        result.mutable_update_partition_session()->set_partition_session_id(assignId);
        result.mutable_update_partition_session()->mutable_partition_location()->set_node_id(ev->Get()->NodeId);
        result.mutable_update_partition_session()->mutable_partition_location()->set_generation(ev->Get()->Generation);

    }

    LOG_I("Sending to client update partition stream event");
    SendControlMessage(partitionInfo.Partition, std::move(result), ctx);
}



template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::SendControlMessage(TPartitionId id, TServerMessage&& message, const TActorContext& ctx, bool buffer) {
    id.AssignId = 0;

    auto it = PartitionToControlMessages.find(id);
    if (!buffer || it == PartitionToControlMessages.end()) {
        return WriteToStreamOrDie(ctx, std::move(message));
    } else {
        YDB_LOG_ENSURE(it->second.Infly);
        it->second.ControlMessages.push_back(std::move(message));
    }

    return true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPersQueue::TEvError::TPtr& ev, const TActorContext& ctx) {
    CloseSession(ConvertOldCode(ev->Get()->Record.GetCode()), ev->Get()->Record.GetDescription(), ctx);
}

template <EProtocol Protocol>
bool TReadSessionActor<Protocol>::SendReleaseSignal(TPartitionActorInfo& partition, bool kill, const TActorContext& ctx) {
    TServerMessage result;
    result.set_status(Ydb::StatusIds::SUCCESS);

    if (kill) partition.Stopping = true;

    if constexpr (Protocol == EProtocol::PQv1) {
        result.mutable_release()->mutable_topic()->set_path(partition.Topic->GetFederationPath());
        result.mutable_release()->set_cluster(partition.Topic->GetCluster());
        result.mutable_release()->set_partition(partition.Partition.Partition);
        result.mutable_release()->set_assign_id(partition.Partition.AssignId);
        result.mutable_release()->set_forceful_release(kill);
        result.mutable_release()->set_commit_offset(partition.Offset);
    } else {
        result.mutable_stop_partition_session_request()->set_partition_session_id(partition.Partition.AssignId);
        result.mutable_stop_partition_session_request()->set_graceful(!kill);
        result.mutable_stop_partition_session_request()->set_committed_offset(partition.Offset);
        if (DirectRead) {
            result.mutable_stop_partition_session_request()->set_last_direct_read_id(partition.LastDirectReadId);
            ctx.Send(NPQ::MakePQDReadCacheServiceActorId(),
                 new TEvPQProxy::TEvDirectReadDestroyPartitionSession(Session, partition.Partition.AssignId));

        }
    }

    if (!SendControlMessage(partition.Partition, std::move(result), ctx)) {
        return false;
    }

    YDB_LOG_ENSURE(partition.LockSent);

    partition.ReleaseSent = true;
    return true;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPersQueue::TEvReleasePartition::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_ENSURE(record.GetSession() == Session);
    YDB_LOG_ENSURE(record.GetClientId() == ClientId);

    auto pathIter = FullPathToConverter.find(NPersQueue::NormalizeFullPath(record.GetPath()));
    YDB_LOG_ENSURE(pathIter != FullPathToConverter.end());

    auto it = Topics.find(pathIter->second->GetInternalName());
    YDB_LOG_ENSURE(it != Topics.end());

    if (it->second->PipeClient != ActorIdFromProto(record.GetPipeClient())) {
        return;
    }

    auto& converter = it->second->FullConverter;

    auto tit = TopicCounters.find(converter->GetInternalName());
    YDB_LOG_ENSURE(tit != TopicCounters.end());
    auto& counters = tit->second;

    auto doRelease = [&](TPartitionsMap::iterator& it) {
        YDB_LOG_ENSURE(it != Partitions.end());
        auto& partitionInfo = it->second;

        counters.PartitionsToBeReleased.Inc();

        LOG_I("Releasing",
            {"partition", it->second.Partition});
        partitionInfo.Releasing = true;

        if (!partitionInfo.LockSent) { // no lock yet - can release silently
            ReleasePartition(it, true, ctx);
        } else {
            SendReleaseSignal(partitionInfo, false, ctx);
        }
    };

    ui32 partitionId = record.GetGroup() - 1;
    bool found = false;

    // Release partitions by partition id
    LOG_D("Gone release",
        {"partition", partitionId});

    for (auto it = Partitions.begin(); it != Partitions.end(); ++it) {
        auto& partitionInfo = it->second;
        if (partitionInfo.Topic->GetInternalName() == converter->GetInternalName() && partitionId == partitionInfo.Partition.Partition) {
            if (!partitionInfo.Releasing) {
                doRelease(it);
            }

            found = true;
            break;
        }
    }

    if (!found) {
        return CloseSession(PersQueue::ErrorCode::ErrorCode::ERROR,
                            TStringBuilder() << "internal error: releasing unknown partition " << partitionId,
                            ctx);
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvPartitionReleased::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    auto assignId = ev->Get()->Partition.AssignId;
    auto it = Partitions.find(assignId);
    if (it == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #04", ctx);
    }

    auto& partitionInfo = it->second;

    if (!partitionInfo.Releasing) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "partition " << partitionInfo.Partition << " not in releasing state", ctx);
    }

    ReleasePartition(it, false, ctx); // no reads could be here - this is release from partition
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::InformBalancerAboutRelease(typename TPartitionsMap::iterator it, const TActorContext& ctx) {
    const auto& partitionInfo = it->second;
    const auto& converter = partitionInfo.Topic;

    auto jt = Topics.find(converter->GetInternalName());
    YDB_LOG_ENSURE(jt != Topics.end());
    const auto& topicInfo = jt->second;

    auto request = MakeHolder<TEvPersQueue::TEvPartitionReleased>();

    auto& req = request->Record;
    req.SetSession(Session);
    ActorIdToProto(topicInfo->PipeClient, req.MutablePipeClient());
    req.SetClientId(ClientId);
    req.SetTopic(converter->GetPrimaryPath());
    req.SetPartition(partitionInfo.Partition.Partition);

    LOG_I("Released",
        {"partition", partitionInfo.Partition});
    NTabletPipe::SendData(ctx, topicInfo->PipeClient, request.Release());
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::CloseSession(PersQueue::ErrorCode::ErrorCode code, const TString& reason, const TActorContext& ctx) {
    if (code != PersQueue::ErrorCode::OK) {
        if (InternalErrorCode(code) && SLIErrors) {
            SLIErrors.Inc();
        }

        if (Errors) {
            ++(*Errors);
        } else if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
            ++(*GetServiceCounters(Counters, "pqproxy|readSession")->GetCounter("Errors", true));
        }

        TServerMessage result;
        result.set_status(ConvertPersQueueInternalCodeToStatus(code));
        FillIssue(result.add_issues(), code, reason);

        LOG_I("Closed with error",
            {"reason", reason});
        if (!WriteToStreamOrDie(ctx, std::move(result), true)) {
            return;
        }
    } else {
        LOG_I("Closed");
        const Ydb::StatusIds::StatusCode statusCode = ConvertPersQueueInternalCodeToStatus(code);
        if (!Request->Finish(statusCode)) {
            LOG_I("Grpc double finish failed");
        }
    }
    Die(ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx) {
    const auto* msg = ev->Get();

    if (msg->Status != NKikimrProto::OK) {
        if (msg->Dead) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "one of topics is deleted, tablet " << msg->TabletId, ctx);
        }

        return CloseSession(PersQueue::ErrorCode::TABLET_PIPE_DISCONNECTED, TStringBuilder()
            << "unable to connect to one of topics, tablet " << msg->TabletId, ctx);
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx) {
    ProcessBalancerDead(ev->Get()->TabletId, ev->Sender, ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::ReleasePartition(TPartitionsMapIterator& it, bool couldBeReads, const TActorContext& ctx) {
    auto& partition = it->second;

    // TODO: counters
    auto jt = TopicCounters.find(partition.Topic->GetInternalName());
    YDB_LOG_ENSURE(jt != TopicCounters.end());
    auto& counters = jt->second;

    counters.PartitionsReleased.Inc();
    counters.PartitionsInfly.Dec();

    if (!partition.Released && partition.Releasing) {
        counters.PartitionsToBeReleased.Dec();
    }

    YDB_LOG_ENSURE(couldBeReads || !partition.Reading);
    typename TFormedReadResponse<TServerMessage>::TPtr response;

    LOG_I("Got all from client, actual releasing",
        {"partition", partition.Partition});


    // process reads
    if (partition.Reading) {
        auto readIt = PartitionToReadResponse.find(partition.Actor);
        YDB_LOG_ENSURE(readIt != PartitionToReadResponse.end());
        if (--readIt->second->RequestsInfly == 0) {
            response = readIt->second;
        }
    }

    InformBalancerAboutRelease(it, ctx);

    partition.Released = true; // to force drop
    DropPartition(it, ctx); // partition will be dropped

    if (response) {
        if (const auto ru = CalcRuConsumption(PrepareResponse(response))) {
            response->RequiredQuota = ru;
            if (MaybeRequestQuota(ru, EWakeupTag::RlAllowed, ctx)) {
                YDB_LOG_ENSURE(!PendingQuota);
                PendingQuota = response;
            } else {
                WaitingQuota.push_back(response);
            }
        } else {
            ProcessAnswer(response, ctx);
        }
    }
}

template <EProtocol Protocol>
TActorId TReadSessionActor<Protocol>::CreatePipeClient(ui64 tabletId, const TActorContext& ctx) {
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.CheckAliveness = false;
    clientConfig.RetryPolicy = RetryPolicyForPipes;
    return ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, tabletId, clientConfig));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::ProcessBalancerDead(ui64 tabletId, const TActorId& pipe, const TActorContext& ctx) {
    for (auto& [topicName, topic] : Topics) {
        if (topic->TabletID == tabletId) {
            if (topic->PipeClient != pipe) {
                // Other pipe. Events was reordered
                break;
            }

            LOG_I("Balancer dead, restarting all from topic",
                {"topic", topic->FullConverter->GetPrintableString()});

            // Drop all partitions from this topic
            for (auto it = Partitions.begin(); it != Partitions.end();) {
                auto& partition = it->second;
                if (partition.Topic->GetInternalName() == topicName) { // partition from this topic
                    // kill actor
                    auto jt = it;
                    ++it;

                    if (jt->second.LockSent && !SendReleaseSignal(jt->second, true, ctx)) {
                        return;
                    }

                    ReleasePartition(jt, true, ctx);
                    if (Dead) {
                        return;
                    }
                } else {
                    ++it;
                }
            }

            topic->PipeClient = CreatePipeClient(topic->TabletID, ctx);

            if (InitDone) {
                if (PipeReconnects) {
                    ++(*PipeReconnects);
                }

                if (Errors) {
                    ++(*Errors);
                }

                RegisterSession(topicName, topic->PipeClient, topic->Groups, ctx);
            }
        }
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(NGRpcService::TGRpcRequestProxy::TEvRefreshTokenResponse::TPtr& ev , const TActorContext& ctx) {
    if (ev->Get()->Authenticated && ev->Get()->InternalToken && !ev->Get()->InternalToken->GetSerializedToken().empty()) {
        Token = ev->Get()->InternalToken;
        ForceACLCheck = true;

        if constexpr (Protocol == EProtocol::Topic) {
            TServerMessage result;
            result.set_status(Ydb::StatusIds::SUCCESS);
            result.mutable_update_token_response();
            if (!WriteToStreamOrDie(ctx, std::move(result))) {
                return;
            }
        }
    } else {
        if (ev->Get()->Retryable) {
            TServerMessage serverMessage;
            serverMessage.set_status(Ydb::StatusIds::UNAVAILABLE);
            Request->WriteAndFinish(std::move(serverMessage), Ydb::StatusIds::UNAVAILABLE);
        } else {
            Request->RaiseIssues(ev->Get()->Issues);
            Request->ReplyUnauthenticated("refreshed token is invalid");
        }
        Die(ctx);
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvRead::TPtr& ev, const TActorContext& ctx) {
    RequestNotChecked = true;

    if (!ReadFromStreamOrDie(ctx)) {
        return;
    }

    LOG_D("Got read request",
        {"guid", ev->Get()->Guid});

    if constexpr (Protocol == EProtocol::PQv1) {
        Reads.emplace_back(ev->Release());
    } else {
        ReadSizeBudget += ev->Get()->MaxSize;
    }

    ProcessReads(ctx);
}

template <typename TServerMessage>
i64 TFormedReadResponse<TServerMessage>::ApplyResponse(TServerMessage&& resp) {
    constexpr EProtocol Protocol = std::is_same_v<TServerMessage, PersQueue::V1::MigrationStreamingReadServerMessage> ? EProtocol::PQv1 : EProtocol::Topic;

    if constexpr (Protocol == EProtocol::PQv1) {
        YDB_LOG_ENSURE(resp.data_batch().partition_data_size() == 1);
        Response.mutable_data_batch()->add_partition_data()->Swap(resp.mutable_data_batch()->mutable_partition_data(0));
    } else {
        YDB_LOG_ENSURE(resp.read_response().partition_data_size() == 1);
        Response.mutable_read_response()->add_partition_data()->Swap(resp.mutable_read_response()->mutable_partition_data(0));
    }

    Response.set_status(Ydb::StatusIds::SUCCESS);

    i64 prev = Response.ByteSize();
    std::swap<i64>(prev, ByteSize);
    return ByteSize - prev;
}


template <typename TServerMessage>
i64 TFormedReadResponse<TServerMessage>::ApplyDirectReadResponse(TEvPQProxy::TEvDirectReadResponse::TPtr& ev) {

    constexpr EProtocol Protocol = std::is_same_v<TServerMessage, PersQueue::V1::MigrationStreamingReadServerMessage> ? EProtocol::PQv1 : EProtocol::Topic;
    YDB_LOG_ENSURE(Protocol == EProtocol::Topic);

    IsDirectRead = true;
    AssignId = ev->Get()->AssignId;
    DirectReadId = ev->Get()->DirectReadId;
    DirectReadByteSize = ev->Get()->ByteSize;

    i64 diff = DirectReadByteSize - ByteSize;
    ByteSize = DirectReadByteSize;
    return diff;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPersQueue::TEvReplicationData::TPtr& ev, const TActorContext& ctx) {
    if (!SupportsReplicationMessages) {
        return;
    }
    const auto& record = ev->Get()->Record;
    if (!ActualPartitionActors.contains(ev->Sender) || !Partitions.contains(record.GetPartitionSessionId())) {
        return;
    }
    if constexpr (Protocol == EProtocol::Topic) {
        TServerMessage response;
        response.set_status(Ydb::StatusIds::SUCCESS);
        auto* partitionData = response.mutable_read_response()->add_partition_data();
        partitionData->set_partition_session_id(record.GetPartitionSessionId());
        auto* batch = partitionData->add_batches();
        batch->set_codec(Ydb::Topic::CODEC_RAW);
        auto* message = batch->add_message_data();
        message->set_offset(0);
        message->set_data(record.GetPayload());
        message->set_uncompressed_size(record.GetPayload().size());
        auto* metadata = message->add_metadata_items();
        metadata->set_key("_ydb_service_replication_message");
        metadata->set_value("true");
        if (!WriteToStreamOrDie(ctx, std::move(response))) {
            return;
        }
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(typename TEvReadResponse::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    auto& response = ev->Get()->Response;
    ui64 partitionCookie;
    ui64 assignId;

    if constexpr (Protocol == EProtocol::PQv1) {
        if (response.data_batch().partition_data_size() != 1) {
            return CloseSession(PersQueue::ErrorCode::ErrorCode::BAD_REQUEST, "partition_data must contains one element", ctx);
        }
        partitionCookie = response.data_batch().partition_data(0).cookie().partition_cookie();
        if (partitionCookie == 0) { // cookie is assigned
            return CloseSession(PersQueue::ErrorCode::ErrorCode::BAD_REQUEST, "partition_cookie must be assigned", ctx);
        }
        assignId = response.data_batch().partition_data(0).cookie().assign_id();
    } else {
        if (response.read_response().partition_data_size() != 1) {
            return CloseSession(PersQueue::ErrorCode::ErrorCode::BAD_REQUEST, "partition_data must contains one element", ctx);
        }
        assignId = response.read_response().partition_data(0).partition_session_id();
    }

    typename TFormedReadResponse<TServerMessage>::TPtr formedResponse;
    {
        auto it = PartitionToReadResponse.find(ev->Sender);
        YDB_LOG_ENSURE(it != PartitionToReadResponse.end());
        formedResponse = it->second;
    }

    auto it = Partitions.find(assignId);
    if (it == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #05", ctx);
    }
    auto& partitionInfo = it->second;

    if (!partitionInfo.Reading) {
        return CloseSession(PersQueue::ErrorCode::ERROR, TStringBuilder()
            << "Inconsistent state #05", ctx);
    }

    partitionInfo.Reading = false;

    if constexpr (Protocol == EProtocol::PQv1) {
        partitionInfo.ReadIdToResponse = partitionCookie + 1;
    }

    LOG_D("Read done",
        {"guid", formedResponse->Guid},
        {"partition", partitionInfo.Partition},
        {"size", response.ByteSize()});

    const i64 diff = formedResponse->ApplyResponse(std::move(response));
    if (ev->Get()->FromDisk) {
        formedResponse->FromDisk = true;
    }

    formedResponse->WaitQuotaTime = Max(formedResponse->WaitQuotaTime, ev->Get()->WaitQuotaTime);
    --formedResponse->RequestsInfly;

    BytesInflight_ += diff;
    if (BytesInflight) {
        (*BytesInflight) += diff;
    }

    if (formedResponse->RequestsInfly == 0) {
        if (const auto ru = CalcRuConsumption(PrepareResponse(formedResponse))) {
            formedResponse->RequiredQuota = ru;
            if (MaybeRequestQuota(ru, EWakeupTag::RlAllowed, ctx)) {
                YDB_LOG_ENSURE(!PendingQuota);
                PendingQuota = formedResponse;
            } else {
                WaitingQuota.push_back(formedResponse);
            }
        } else {
            ProcessAnswer(formedResponse, ctx);
        }
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvDirectReadResponse::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    Y_DEBUG_ABORT_UNLESS(Protocol == EProtocol::Topic);

    ui64 assignId;

    assignId = ev->Get()->AssignId;

    typename TFormedReadResponse<TServerMessage>::TPtr formedResponse;
    {
        auto it = PartitionToReadResponse.find(ev->Sender);
        YDB_LOG_ENSURE(it != PartitionToReadResponse.end());
        formedResponse = it->second;
    }

    auto it = Partitions.find(assignId);
    if (it == Partitions.end()) {
        return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
            << "unknown partition_session_id " << assignId << " #06", ctx);
    }

    YDB_LOG_ENSURE(it->second.Reading);
    it->second.Reading = false;

    LOG_D("Direct read preparation done",
        {"guid", formedResponse->Guid},
        {"partition", it->second.Partition},
        {"size", ev->Get()->ByteSize},
        {"directReadId", ev->Get()->DirectReadId});

    const i64 diff = formedResponse->ApplyDirectReadResponse(ev);

    --formedResponse->RequestsInfly;
    YDB_LOG_ENSURE(formedResponse->RequestsInfly == 0);

    BytesInflight_ += diff;
    if (BytesInflight) {
        (*BytesInflight) += diff;
    }

    YDB_LOG_ENSURE(formedResponse->RequestsInfly == 0);

    if (const auto ru = CalcRuConsumption(PrepareResponse(formedResponse))) {
        formedResponse->RequiredQuota = ru;
        if (MaybeRequestQuota(ru, EWakeupTag::RlAllowed, ctx)) {
            YDB_LOG_ENSURE(!PendingQuota);
            PendingQuota = formedResponse;
        } else {
            WaitingQuota.push_back(formedResponse);
        }
    } else {
        ProcessAnswer(formedResponse, ctx);
    }
}





template <EProtocol Protocol>
ui64 TReadSessionActor<Protocol>::PrepareResponse(typename TFormedReadResponse<TServerMessage>::TPtr formedResponse) {

    if (formedResponse->IsDirectRead) {
        return formedResponse->DirectReadByteSize;
    }

    formedResponse->ByteSizeBeforeFiltering = formedResponse->Response.ByteSize();

    if constexpr (Protocol == EProtocol::PQv1) {
        formedResponse->HasMessages = HasMessages(formedResponse->Response.data_batch());
    } else {
        formedResponse->HasMessages = HasMessages(formedResponse->Response.read_response());
    }

    return formedResponse->HasMessages ? formedResponse->Response.ByteSize() : 0;
}


template <EProtocol Protocol>
void TReadSessionActor<Protocol>::ProcessAnswer(typename TFormedReadResponse<TServerMessage>::TPtr formedResponse, const TActorContext& ctx) {
    ui32 readDurationMs = (ctx.Now() - formedResponse->Start - formedResponse->WaitQuotaTime).MilliSeconds();

    const ui64 diff = formedResponse->ByteSizeBeforeFiltering;
    ui64 sizeEstimation = 0;

    if (formedResponse->IsDirectRead) {
        sizeEstimation = formedResponse->DirectReadByteSize;
    } else {
        sizeEstimation = formedResponse->HasMessages ? formedResponse->Response.ByteSize() : 0;

        if (formedResponse->FromDisk) {
            if (ReadLatencyFromDisk)
                ReadLatencyFromDisk.IncFor(readDurationMs, 1);
        } else {
            if (ReadLatency)
                ReadLatency.IncFor(readDurationMs, 1);
        }

        const auto latencyThreshold = formedResponse->FromDisk
            ? AppData(ctx)->PQConfig.GetReadLatencyFromDiskBigMs()
            : AppData(ctx)->PQConfig.GetReadLatencyBigMs();
        if (readDurationMs >= latencyThreshold && SLIBigReadLatency) {
            SLIBigReadLatency.Inc();
        }
    }

    YDB_LOG_ENSURE(formedResponse->RequestsInfly == 0);

    if constexpr (Protocol == EProtocol::Topic) {
        formedResponse->Response.mutable_read_response()->set_bytes_size(sizeEstimation);
    }

    BytesReadByUserAgent->Add(sizeEstimation);

    if (formedResponse->IsDirectRead) {
        auto it = Partitions.find(formedResponse->AssignId);
        if (it == Partitions.end()) {
            return CloseSession(PersQueue::ErrorCode::BAD_REQUEST, TStringBuilder()
                << "unknown partition_session_id " << formedResponse->AssignId << " #07", ctx);
        }
        it->second.DirectReads[formedResponse->DirectReadId] = {formedResponse->DirectReadId, sizeEstimation};
        it->second.LastDirectReadId = formedResponse->DirectReadId;

        YDB_LOG_ENSURE(diff == 0); // diff is zero; sizeEstimation already counted in inflight;

        ProcessDirectReads(it, ctx);
    } else if (formedResponse->HasMessages) {
        LOG_D("Response to read",
            {"guid", formedResponse->Guid});
        if (!WriteToStreamOrDie(ctx, std::move(formedResponse->Response))) {
            return;
        }
    } else {
        LOG_D("Empty read result, start new reading",
            {"guid", formedResponse->Guid});
    }
    BytesInflight_ -= diff;
    if (BytesInflight) {
        (*BytesInflight) -= diff;
    }

    for (const auto& id : formedResponse->PartitionsTookPartInControlMessages) {
        auto it = PartitionToControlMessages.find(id);
        YDB_LOG_ENSURE(it != PartitionToControlMessages.end());

        if (--it->second.Infly == 0) {
            for (auto& r : it->second.ControlMessages) {
                if (!WriteToStreamOrDie(ctx, std::move(r))) {
                    return;
                }
            }

            PartitionToControlMessages.erase(it);
        }
    }

    for (const auto& id : formedResponse->PartitionsTookPartInRead) {
        PartitionToReadResponse.erase(id);
    }

    RequestedBytes -= formedResponse->RequestedBytes;
    ReadsInfly--;

    if constexpr (Protocol == EProtocol::Topic) {
        ReadSizeBudget += formedResponse->RequestedBytes;
        ReadSizeBudget -= sizeEstimation;
    }

    // Bring back available partitions.
    // If some partition was removed from partitions container, it is not bad because it will be checked during read processing.
    AvailablePartitions.insert(formedResponse->PartitionsBecameAvailable.begin(), formedResponse->PartitionsBecameAvailable.end());
    LOG_D("Process answer. Aval",
        {"parts", AvailablePartitions.size()});


    if constexpr (Protocol == EProtocol::PQv1) {
        if (!formedResponse->HasMessages) {
            // process new read
            // Start new reading request with the same guid
            Reads.emplace_back(new TEvPQProxy::TEvRead(formedResponse->Guid));
        }
    }


    ProcessReads(ctx);
}

template <EProtocol Protocol>
ui32 TReadSessionActor<Protocol>::NormalizeMaxReadMessagesCount(ui32 sourceValue) {
    ui32 count = Min<ui32>(sourceValue, Max<i32>());

    if (count == 0) {
        count = Max<i32>();
    }

    return count;
}

template <EProtocol Protocol>
ui32 TReadSessionActor<Protocol>::NormalizeMaxReadSize(ui32 sourceValue) {
    ui32 size = Min<ui32>(sourceValue, MAX_READ_SIZE);

    if (size == 0) {
        size = MAX_READ_SIZE;
    }

    return size;
}

template <EProtocol Protocol>
std::tuple<TString, ui32, ui64> TReadSessionActor<Protocol>::GetReadFrom(const NPersQueue::TTopicConverterPtr& topic) const {
    auto jt = ReadFromTimestamp.find(topic->GetInternalName());
    if (jt == ReadFromTimestamp.end()) {
        LOG_A("Error searching for topic",
            {"internalName", topic->GetInternalName()},
            {"prettyName", topic->GetPrintableString()});

        for (const auto& kv : ReadFromTimestamp) {
            LOG_A("Have topic",
                {"topic", kv.first});
        }

        return {"internal error", 0, 0};
    }

    ui64 readTimestampMs = Max(ReadTimestampMs, jt->second);

    auto lagsIt = MaxLagByTopic.find(topic->GetInternalName());
    YDB_LOG_ENSURE(lagsIt != MaxLagByTopic.end());
    const ui32 maxLag = lagsIt->second;

    return {TString{}, maxLag, readTimestampMs};
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::ProcessReads(const TActorContext& ctx) {
    auto shouldContinueReads = [this]() {
        if constexpr (Protocol == EProtocol::PQv1) {
            return !Reads.empty() && ReadsInfly < MAX_INFLY_READS;
        } else {
            return ReadSizeBudget > 0;
        }
    };
    while (shouldContinueReads() && BytesInflight_ + RequestedBytes < MAX_INFLY_BYTES) {
        ui32 count = MaxReadMessagesCount;
        ui64 size = MaxReadSize;
        ui32 partitionsAsked = 0;

        TString guid;
        if constexpr (Protocol == EProtocol::PQv1) {
            guid = Reads.front()->Guid;
        } else {
            guid = CreateGuidAsString();
        }

        typename TFormedReadResponse<TServerMessage>::TPtr formedResponse =
            new TFormedReadResponse<TServerMessage>(guid, ctx.Now());

        while (!AvailablePartitions.empty()) {
            auto part = *AvailablePartitions.begin();
            AvailablePartitions.erase(AvailablePartitions.begin());

            auto it = Partitions.find(part.AssignId);
            if (it == Partitions.end() || it->second.Releasing) { // this is already released partition
                continue;
            }

            ++partitionsAsked; // add this partition to reading

            const ui32 ccount = Min<ui32>(part.MsgLag * LAG_GROW_MULTIPLIER, count);
            count -= ccount;

            ui64 csize = (ui64)Min<double>(part.SizeLag * LAG_GROW_MULTIPLIER, size);
            if constexpr (Protocol == EProtocol::Topic) {
                csize = Min<i64>(csize, ReadSizeBudget);
            }

            size -= csize;
            YDB_LOG_ENSURE(csize < Max<i32>());

            auto [error, maxLag, readTimestampMs] = GetReadFrom(it->second.Topic);
            if (error) {
                return CloseSession(PersQueue::ErrorCode::ERROR, error, ctx);
            }

            auto ev = MakeHolder<TEvPQProxy::TEvRead>(guid, ccount, csize, maxLag, readTimestampMs);

            LOG_D("Performing read request ms",
                {"guid", ev->Guid},
                {"from", it->second.Partition},
                {"count", ccount},
                {"size", csize},
                {"partitionsAsked", partitionsAsked},
                {"maxTimeLag", maxLag});

            YDB_LOG_ENSURE(!it->second.Reading);
            it->second.Reading = true;

            formedResponse->PartitionsTookPartInRead.insert(it->second.Actor);
            auto id = it->second.Partition;
            id.AssignId = 0;
            PartitionToControlMessages[id].Infly++;

            bool res = formedResponse->PartitionsTookPartInControlMessages.insert(id).second;
            YDB_LOG_ENSURE(res);

            RequestedBytes += csize;
            formedResponse->RequestedBytes += csize;

            ReadSizeBudget -= csize;

            ctx.Send(it->second.Actor, ev.Release());
            res = PartitionToReadResponse.emplace(it->second.Actor, formedResponse).second;
            YDB_LOG_ENSURE(res);

            // Do not aggregate messages from different partitions together.
            if constexpr (Protocol == EProtocol::Topic) {
                break;
            }

            if (count == 0 || size == 0) {
                break;
            }
        }

        if (partitionsAsked == 0) {
            break;
        }

        if (ReadsTotal)
            ReadsTotal.Inc();
        formedResponse->RequestsInfly = partitionsAsked;
        ReadsInfly++;

        i64 diff = formedResponse->Response.ByteSize();
        BytesInflight_ += diff;
        formedResponse->ByteSize = diff;

        if (BytesInflight) {
            (*BytesInflight) += diff;
        }

        if constexpr (Protocol == EProtocol::PQv1) {
            Reads.pop_front();
        }
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvPartitionReady::TPtr& ev, const TActorContext& ctx) {
    if (!ActualPartitionActors.contains(ev->Sender)) {
        return;
    }

    LOG_D("Partition ready for read",
        {"partition", ev->Get()->Partition},
        {"readOffset", ev->Get()->ReadOffset},
        {"endOffset", ev->Get()->EndOffset},
        {"WTime", ev->Get()->WTime},
        {"sizeLag", ev->Get()->SizeLag});

    auto it = PartitionToReadResponse.find(ev->Sender); // check whether this partition is taking part in read response
    auto& container = it != PartitionToReadResponse.end() ? it->second->PartitionsBecameAvailable : AvailablePartitions;

    bool res = container.emplace(
        ev->Get()->Partition.AssignId,
        ev->Get()->WTime,
        ev->Get()->SizeLag,
        ev->Get()->EndOffset - ev->Get()->ReadOffset).second;
    YDB_LOG_ENSURE(res);
    LOG_D("TEvPartitionReady. Aval",
        {"parts", AvailablePartitions.size()});

    ProcessReads(ctx);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
    const auto tag = static_cast<EWakeupTag>(ev->Get()->Tag);
    OnWakeup(tag);

    switch (tag) {
        case EWakeupTag::RlInit:
            return (void)InitSession(ctx);

        case EWakeupTag::RecheckAcl:
            return RecheckACL(ctx);

        case EWakeupTag::RlAllowed:
            if (auto counters = Request->GetCounters()) {
                counters->AddConsumedRequestUnits(PendingQuota->RequiredQuota);
            }

            ProcessAnswer(PendingQuota, ctx);

            if (!WaitingQuota.empty()) {
                PendingQuota = WaitingQuota.front();
                WaitingQuota.pop_front();
            } else {
                PendingQuota = nullptr;
            }
            if (PendingQuota) {
                YDB_LOG_ENSURE(MaybeRequestQuota(PendingQuota->RequiredQuota, EWakeupTag::RlAllowed, ctx));
            }
            break;

        case EWakeupTag::RlNoResource:
        case EWakeupTag::RlInitNoResource:
            if (PendingQuota) {
                YDB_LOG_ENSURE(MaybeRequestQuota(PendingQuota->RequiredQuota, EWakeupTag::RlAllowed, ctx));
            } else {
                return CloseSession(PersQueue::ErrorCode::OVERLOAD, "throughput limit exceeded", ctx);
            }
            break;
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::LogSession(const TActorContext& ctx) {
    LOG_I("Read session",
        {"userAgent", UserAgent},
        {"proto", Protocol == EProtocol::PQv1 ? "v1" : "topic"},
        {"user", Token ? Token->GetUserSID() : "-"},
        {"database", Request->GetDatabaseName().GetOrElse(TString())},
        {"consumerName", ReadWithoutConsumer ? "-" : NPQ::MetricsConsumerName(ClientId)},
        {"ipaddress", PeerName},
        {"nodeId", ctx.SelfID.NodeId()},
        {"authority", Authority},
        {"topics", FormatReadSessionTopics(Topics)},
        {"durationSec", (ctx.Now() - StartTime).Seconds()});

    LogSessionDeadline = ctx.Now() + TDuration::Hours(1) + TDuration::Seconds(rand() % 60);
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::RecheckACL(const TActorContext& ctx) {
    const auto timeout = TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec());

    ctx.Schedule(timeout, new TEvents::TEvWakeup(EWakeupTag::RecheckAcl));

    if (ctx.Now() >= LogSessionDeadline) {
        LogSession(ctx);
    }

    const bool authTimedOut = (ctx.Now() - LastACLCheckTimestamp) > timeout;

    if (Token && !AuthInitActor && (ForceACLCheck || (authTimedOut && RequestNotChecked))) {
        ForceACLCheck = false;
        RequestNotChecked = false;

        LOG_D("Checking auth because of timeout");
        RunAuthActor(ctx);
    }
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::RunAuthActor(const TActorContext& ctx) {
    YDB_LOG_ENSURE(!AuthInitActor);
    AuthInitActor = ctx.Register(new TReadInitAndAuthActor(
        ctx, ctx.SelfID, ClientId, Cookie, Session, Request->GetDatabaseName().GetOrElse(TString()), NewSchemeCache, Counters, Token, TopicsList,
        TopicsHandler.GetLocalCluster(), ReadWithoutConsumer));
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvReadingStarted::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();

    auto it = Topics.find(msg->Topic);
    if (it == Topics.end()) {
        return;
    }

    auto& topic = it->second;
    NTabletPipe::SendData(ctx, topic->PipeClient, new TEvPersQueue::TEvReadingPartitionStartedRequest(topic->PipeClient, ClientId, msg->PartitionId));
}

template <EProtocol Protocol>
typename TReadSessionActor<Protocol>::TPartitionsMap::iterator TReadSessionActor<Protocol>::ResolvePartitionActorEvent(const TActorId& sender, const TString& topic, ui32 partitionId, ui64 assignId) {
    if (!ActualPartitionActors.contains(sender)) {
        return Partitions.end();
    }

    auto partitionIt = Partitions.find(assignId);
    if (partitionIt == Partitions.end()) {
        return Partitions.end();
    }

    if (partitionIt->second.Topic->GetInternalName() != topic
            || partitionIt->second.Partition.Partition != partitionId) {
        return Partitions.end();
    }

    return partitionIt;
}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvReadingFinished::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();

    auto partitionIt = ResolvePartitionActorEvent(ev->Sender, msg->Topic, msg->PartitionId, msg->AssignId);
    if (partitionIt == Partitions.end()) {
        // Stale/late event: the partition may have already been released or the
        // session is shutting down. Ignore it instead of tearing down the whole
        // session, matching the other stale-event paths in this actor. Do not
        // notify the balancer either: it must not learn about a partition this
        // session no longer holds.
        return;
    }
    auto& partitionInfo = partitionIt->second;

    // The topic holder for the partition's topic. The partition's topic is
    // registered in Topics; the guard keeps this handler safe independently of
    // ResolvePartitionActorEvent.
    auto topicIt = Topics.find(partitionInfo.Topic->GetInternalName());
    if (topicIt == Topics.end()) {
        return;
    }
    auto& topic = topicIt->second;

    NTabletPipe::SendData(ctx, topic->PipeClient, new TEvPersQueue::TEvReadingPartitionFinishedRequest(topic->PipeClient, ClientId, partitionInfo.Partition.Partition, AutoPartitioningSupport, msg->FirstMessage));

    partitionInfo.EndOffset = msg->EndOffset;
    partitionInfo.ReadingFinished = true;

    NotifyChildren(partitionInfo, ctx);

    if constexpr (Protocol == EProtocol::Topic) {
        if (AutoPartitioningSupport) {
            TServerMessage result;
            result.set_status(Ydb::StatusIds::SUCCESS);
            auto* r = result.mutable_end_partition_session();
            r->set_partition_session_id(partitionInfo.Partition.AssignId);

            for (const auto& range : msg->ChildPartitionKeyRanges) {
                auto* out = r->add_child_partition_key_ranges();
                if (range.HasFromBound()) {
                    out->set_from_bound(range.GetFromBound());
                }
                if (range.HasToBound()) {
                    out->set_to_bound(range.GetToBound());
                }
            }
            for (auto p : msg->AdjacentPartitionIds) {
                r->add_adjacent_partition_ids(p);
            }
            for (auto p : msg->ChildPartitionIds) {
                r->add_child_partition_ids(p);
                if (ReadWithoutConsumer && topic->Groups.empty()) {
                    if (!SendLockPartitionToSelf(p, partitionInfo.Topic->GetInternalName(), topic, ctx)) {
                        return;
                    }
                }
            }

            if (partitionInfo.WindowExhaustedSent) {
                // The client already received end_partition_session for this
                // partition session when its max_offset window was exhausted.
                // A second one (even with child partition ids after a split)
                // would be a duplicate for the same partition session id.
                LOG_I("Suppressing duplicate end partition stream event (max_offset exhaustion already reported)",
                    {"partition", partitionInfo.Partition});
            } else {
                LOG_I("Sending to client end partition stream event");
                SendControlMessage(partitionInfo.Partition, std::move(result), ctx);
            }

            // A real finish supersedes a deferred exhaustion EOF: drop the
            // latch so a later flush in SendWindowExhaustedIfNeeded cannot
            // emit a duplicate empty end_partition_session.
            partitionInfo.WindowExhausted = false;
        }
    }

}

template <EProtocol Protocol>
void TReadSessionActor<Protocol>::Handle(TEvPQProxy::TEvReadWindowExhausted::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();

    auto partitionIt = ResolvePartitionActorEvent(ev->Sender, msg->Topic, msg->PartitionId, msg->AssignId);
    if (partitionIt == Partitions.end()) {
        // Stale/late event: the partition may have already been released or the
        // session is shutting down. Ignore it instead of tearing down the whole
        // session, matching the other stale-event paths in this actor.
        return;
    }
    auto& partitionInfo = partitionIt->second;

    // Do NOT update EndOffset and do NOT mark the partition as ReadingFinished.

    // The partition is still alive: the client's read window (max_offset) is
    // exhausted, not the partition itself. The read balancer is deliberately
    // NOT notified - it treats Finish as a closed-by-split/merge partition.
    // The partition stays locked to this session until the session is closed;
    // the balancer releases it on session disconnect.

    if constexpr (Protocol == EProtocol::Topic) {
        // Unlike TEvReadingFinished (auto-partitioning close), this EOF signal is
        // sent unconditionally: it reflects the client's own max_offset window and
        // is independent of auto-partitioning support, so it must reach every
        // Topic-protocol client that set max_offset.
        //
        // For direct read the last data batch goes to StreamDirectRead while
        // this EOF goes to the control StreamRead, so the client could receive
        // the EOF first, stop the partition session and drop the batch. Defer
        // the EOF until all in-flight direct reads are acked.
        partitionInfo.WindowExhausted = true;
        // A formed read response for this partition may still be in flight
        // (e.g. parked in the quota queue under METERING_MODE_REQUEST_UNITS)
        // and not yet counted in DirectReads. In that case only latch the
        // flag and leave the sending to ProcessDirectReads, which runs after
        // ProcessAnswer inserts the read into DirectReads and once more on
        // every direct_read_ack. Regular (non-direct) reads never reach
        // ProcessDirectReads, so for them the EOF must be sent right away.
        if (!DirectRead || PartitionToReadResponse.find(ev->Sender) == PartitionToReadResponse.end()) {
            SendWindowExhaustedIfNeeded(partitionIt, ctx);
        }
    }
}


// explicit instantation
template struct TFormedReadResponse<PersQueue::V1::MigrationStreamingReadServerMessage>;
template struct TFormedReadResponse<Topic::StreamReadMessage::FromServer>;

// explicit instantation
template class TReadSessionActor<EProtocol::PQv1>;
template class TReadSessionActor<EProtocol::Topic>;

}
