#include "blobstorage_replproxy.h"
#include "blobstorage_replbroker.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/backpressure/queue_backpressure_client.h>
#include <ydb/library/actors/core/interconnect.h>
#include <util/generic/fwd.h>
#include <util/generic/queue.h>
#include <util/generic/deque.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_REPL

using namespace NKikimrServices;
using namespace NKikimr::NRepl;

namespace NKikimr {

    namespace NRepl {

        // forward declaration
        IActor *CreateVDiskProxyActor(
                std::shared_ptr<TReplCtx> replCtx,
                TTrackableVector<TVDiskProxy::TScheduledBlob>&& ids,
                const TVDiskID& vdiskId,
                const TActorId& serviceId);

        ////////////////////////////////////////////////////////////////////////////
        // TVDiskProxy
        ////////////////////////////////////////////////////////////////////////////
        TVDiskProxy::TVDiskProxy(std::shared_ptr<TReplCtx> replCtx, const TVDiskID& vdisk, const TActorId& serviceId)
            : ReplCtx(std::move(replCtx))
            , VDiskId(vdisk)
            , ServiceId(serviceId)
            , Ids(TMemoryConsumer(ReplCtx->VCtx->Replication))
            , DataPortion(TMemoryConsumer(ReplCtx->VCtx->Replication))
        {}

        TActorId TVDiskProxy::Run(const TActorId& parentId) {
            Y_VERIFY_DEBUG_S(State == Initial, ReplCtx->VCtx->VDiskLogPrefix);
            State = RunProxy;
            YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxy::Run"),
                {"marker", "BSVR19"});
            ParentId = parentId;
            ProxyId = TActivationContext::Register(CreateVDiskProxyActor(ReplCtx, std::move(Ids), VDiskId, ServiceId), ParentId);
            return ProxyId;
        }

        void TVDiskProxy::SendNextRequest() {
            TActorIdentity(ParentId).Send(ProxyId, NActors::NewEvent<TEvReplProxyNext>());
        }

        void TVDiskProxy::HandleNext(TEvReplProxyNextResult::TPtr &ev) {
            // transit to Ok state on first message
            if (State == RunProxy) {
                State = Ok;
            }
            Y_VERIFY_S(State == Ok, ReplCtx->VCtx->VDiskLogPrefix);
            HandlePortion(ev->Get()->Portion);
            Stat = ev->Get()->Stat;
            HasTransientErrors = HasTransientErrors || ev->Get()->HasTransientErrors;
            BSQueueNotReady = BSQueueNotReady || ev->Get()->BSQueueNotReady;
        }

        void TVDiskProxy::HandlePortion(TNextPortion &portion) {
            switch (portion.Status) {
                case TNextPortion::Ok:
                    State = Ok;
                    Y_VERIFY_S(portion.DataPortion.Valid(), ReplCtx->VCtx->VDiskLogPrefix);
                    break;
                case TNextPortion::Eof:
                    State = Eof;
                    break;
                case TNextPortion::Error:
                    State = Error;
                    break;
                default:
                    Y_ABORT("Unexpected value: %d", portion.Status);
            }

            Y_VERIFY_S(!DataPortion.Valid(), ReplCtx->VCtx->VDiskLogPrefix);
            DataPortion = std::move(portion.DataPortion);
        }


        ////////////////////////////////////////////////////////////////////////////
        // Proxy Actor
        // TVDiskProxy uses this actor to communicate with a concrete VDisk.
        // TVDiskProxy sends the following messages:
        //   * TEvReplProxyNext
        //
        // TVDiskProxy receives the following messages:
        //   * TEvReplProxyNextResult
        //
        ////////////////////////////////////////////////////////////////////////////
        class TVDiskProxyActor : public TActorBootstrapped<TVDiskProxyActor> {
            using TQueueItem = std::unique_ptr<TEvBlobStorage::TEvVGetResult>;

            struct TCompare {
                bool operator ()(const TQueueItem& left, const TQueueItem& right) const {
                    return left->Record.GetCookie() > right->Record.GetCookie();
                }
            };

            enum {
                EvProcessDelayedEvent = EventSpaceBegin(TEvents::ES_PRIVATE),
            };
            struct TEvProcessDelayedEvent : TEventLocal<TEvProcessDelayedEvent, EvProcessDelayedEvent> {
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> Event;
                TEvProcessDelayedEvent(std::unique_ptr<TEvBlobStorage::TEvVGetResult> event)
                    : Event(std::move(event))
                {}
            };

            using TResultQueue = TPriorityQueue<TQueueItem, TVector<TQueueItem>, TCompare>;

            std::shared_ptr<TReplCtx> ReplCtx;
            const TBlobStorageGroupType GType;
            TActorId Recipient;
            TTrackableVector<TVDiskProxy::TScheduledBlob> Ids;
            TVDiskID VDiskId;
            TActorId ServiceId;
            TProxyStat Stat;
            ui32 SendIdx;
            ui32 CurPosIdx;
            ui32 RequestsInFlight;
            const ui32 MaxRequestsInFlight;
            TNextPortion Prefetch;
            ui32 PrefetchDataSize;
            bool RequestFromVDiskProxyPending;
            bool Finished;
            bool HasTransientErrors = false;
            bool BSQueueNotReady = false;
            ui64 NextSendCookie;
            ui64 NextReceiveCookie;
            TResultQueue ResultQueue;
            std::shared_ptr<TMessageRelevanceTracker> Tracker = std::make_shared<TMessageRelevanceTracker>();
            bool Terminated = false;

            TQueue<std::unique_ptr<TEvBlobStorage::TEvVGet>> SchedulerRequestQ;
            TQueue<ui32> RequestEnds; // for every request in flight, the index in Ids following its last query
            THashMap<ui64, TReplMemTokenId> RequestTokens;

            friend class TActorBootstrapped<TVDiskProxyActor>;

            void Bootstrap(const TActorId& parentId) {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxyActor::Bootstrap"),
                    {"marker", "BSVR20"});

                // remember parent actor id
                Recipient = parentId;

                // ensure we have LogoBlobs to fetch
                Y_VERIFY_S(!Ids.empty(), ReplCtx->VCtx->VDiskLogPrefix);

                // send initial request
                Become(&TThis::StateFunc);
                ProcessPendingRequests();
            }

            void SendRequest() {
                // query timestamp
                TInstant timestamp = TAppData::TimeProvider->Now();

                // create new VGet request and fill in basic parameters
                TInstant deadline = ReplCtx->VDiskCfg->ReplRequestTimeout.ToDeadLine(timestamp);
                const ui64 getCookie = NextSendCookie++;
                auto req = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(VDiskId, deadline,
                        NKikimrBlobStorage::EGetHandleClass::AsyncRead, TEvBlobStorage::TEvVGet::EFlags::None,
                        getCookie);
                req->MessageRelevanceTracker = Tracker;

                ui64 maxResponseSize = ReplCtx->VDiskCfg->ReplMaxResponseSize;
                if (const auto& quoter = ReplCtx->VCtx->ReplNodeRequestQuoter) {
                    maxResponseSize = Min(maxResponseSize, quoter->GetMaxPacketSize());
                }

                // prepare a set of extreme queries
                Y_VERIFY_S(SendIdx < Ids.size(), ReplCtx->VCtx->VDiskLogPrefix);
                ui32 numIDsRemain = Min<size_t>(Ids.size() - SendIdx, ReplCtx->VDiskCfg->ReplRequestElements);
                ui32 responseSize = 0;
                ui64 bytes = 0;
                for (ui32 i = 0; i < numIDsRemain; ++i) {
                    const TLogoBlobID& id = Ids[SendIdx].Id;
                    // calculate worst case response data size for this kind of request
                    responseSize += GType.GetExpectedVGetReplyProtobufSize(id);
                    if (responseSize > maxResponseSize && i != 0) {
                        // break only if we have sent at least one request
                        break;
                    }

                    ui64 cookie = SendIdx;
                    req->AddExtremeQuery(id, 0, 0, &cookie);
                    bytes += Ids[SendIdx].ExpectedReplySize;
                    ++SendIdx;
                }
                RequestEnds.push(SendIdx);

                if (Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvQueryReplMemToken>(bytes), 0, getCookie)) {
                    SchedulerRequestQ.push(std::move(req));
                } else {
                    Send(ServiceId, req.release());
                }
                ++RequestsInFlight;

                // update stats
                Stat.VDiskReqs++;

                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxyActor::SendRequest"),
                    {"marker", "BSVR21"});
            }

            void Handle(TEvReplMemToken::TPtr& ev) {
                // send scheduled item and remember result token for this request
                Y_VERIFY_S(SchedulerRequestQ, ReplCtx->VCtx->VDiskLogPrefix);
                auto& item = SchedulerRequestQ.front();
                Send(ServiceId, item.release());
                SchedulerRequestQ.pop();
                RequestTokens.emplace(ev->Cookie, ev->Get()->Token);
            }

            void Handle(TEvReplProxyNext::TPtr& /*ev*/) {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxyActor::Handle(TEvReplProxyNext)"),
                    {"marker", "BSVR22"});

                // increase number of unsatisfied TEvReplProxyNext requests by one more request
                Y_VERIFY_S(!RequestFromVDiskProxyPending, ReplCtx->VCtx->VDiskLogPrefix);
                RequestFromVDiskProxyPending = true;

                // try to resolve this request via prefetch
                ProcessPendingRequests();
            }

            void ProcessPendingRequests() {
                // if there are unsatisfied requests, try to satisfy them as far as we have data in prefetch
                if (RequestFromVDiskProxyPending && Prefetch.Valid()) {
                    Send(Recipient, NActors::NewEvent<TEvReplProxyNextResult>(VDiskId, std::move(Prefetch), Stat, HasTransientErrors, BSQueueNotReady));
                    Prefetch.Reset();
                    PrefetchDataSize = 0;
                    RequestFromVDiskProxyPending = false;
                    if (Finished) {
                        return PassAway();
                    }
                }
                // send request(s) if prefetch queue is not full
                while (!Finished
                        && Prefetch.DataPortion.GetNumItems() < ReplCtx->VDiskCfg->ReplPrefetchElements
                        && PrefetchDataSize < ReplCtx->VDiskCfg->ReplPrefetchDataSize
                        && SendIdx != Ids.size()
                        && RequestsInFlight < MaxRequestsInFlight) {
                    SendRequest();
                }
            }

            void PutResponseQueueItem(TNextPortion&& portion) {
                // we consider ourself finished when last status is either EOF or ERROR; such response must be ultimately last
                Y_VERIFY_S(!Finished, ReplCtx->VCtx->VDiskLogPrefix);
                Finished = portion.Status != TNextPortion::Ok;

                // update prefetch cumulative data size
                PrefetchDataSize += portion.DataPortion.GetItemsDataTotalSize();

                // update status; the only possible situation is when we change OK status to EOF/ERROR
                Prefetch.Status = portion.Status;

                // put new data after existing one
                Prefetch.AppendDataPortion(std::move(portion.DataPortion));

                // reply to VDiskProxy and make additional requests to VDisk if required
                ProcessPendingRequests();
            }

            void Handle(TEvBlobStorage::TEvVGetResult::TPtr& ev) {
                YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxyActor::Handle(TEvVGetResult)"),
                    {"marker", "BSVR23"},
                    {"msg", ev->Get()->ToString()});

                // update actual memory usage
                const ui64 actualBytes = ev->Get()->GetCachedByteSize();
                const auto& record = ev->Get()->Record;
                if (const auto it = RequestTokens.find(record.GetCookie()); it != RequestTokens.end()) {
                    Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvUpdateReplMemToken>(it->second, actualBytes));
                }

                // limit bandwidth
                const auto& quoter = ReplCtx->VCtx->ReplNodeRequestQuoter;
                const TMonotonic now = TActivationContext::Monotonic();
                const TDuration duration = quoter
                    ? quoter->Take(now, actualBytes)
                    : TDuration::Zero();
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> event(ev->Release().Release());
                if (duration != TDuration::Zero()) {
                    Schedule(duration, NActors::NewEvent<TEvProcessDelayedEvent>(std::move(event)));
                    auto deltaMicrosec = quoter->MergeThrottledIntervalAndGetDeltaMicrosec(now, duration);
                    ReplCtx->MonGroup.ReplNodeRequestThrottledMicroseconds() += deltaMicrosec;
                } else {
                    ProcessScheduledResult(event);
                }
            }

            void Handle(TEvProcessDelayedEvent::TPtr ev) {
                ProcessScheduledResult(ev->Get()->Event);
            }

            void ProcessScheduledResult(std::unique_ptr<TEvBlobStorage::TEvVGetResult>& ev) {
                ReplCtx->MonGroup.ReplVGetBytesReceived() += ev->GetCachedByteSize();

                // if result came out-of-order, then put it into result queue, otherwise process message and any
                // possible pending messages which came out-of-order before this one
                TEvBlobStorage::TEvVGetResult *msg = ev.get();
                if (msg->Record.GetCookie() == NextReceiveCookie) {
                    ui64 cookie = NextReceiveCookie;
                    ProcessResult(msg);
                    if (Terminated) {
                        return;
                    }
                    ReleaseMemToken(cookie);
                    while (!ResultQueue.empty()) {
                        const TQueueItem& top = ResultQueue.top();
                        if (top->Record.GetCookie() != NextReceiveCookie) {
                            break;
                        }
                        ui64 cookie = NextReceiveCookie;
                        ProcessResult(top.get());
                        if (Terminated) {
                            return;
                        }
                        ReleaseMemToken(cookie);
                        ResultQueue.pop();
                    }
                } else {
                    ResultQueue.push(std::move(ev));
                }
            }

            void ReleaseMemToken(ui64 cookie) {
                Y_VERIFY_S(!Terminated, ReplCtx->VCtx->VDiskLogPrefix);
                if (RequestTokens) {
                    auto it = RequestTokens.find(cookie);
                    Y_VERIFY_S(it != RequestTokens.end(), ReplCtx->VCtx->VDiskLogPrefix);
                    Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplMemToken>(it->second));
                    RequestTokens.erase(it);
                }
            }

            // A reply answers every query of its request, in the same order. A query with a part id gets one item; a query
            // for the whole blob gets an item for each part found.
            bool HasExpectedItems(const NKikimrBlobStorage::TEvVGetResult& rec, ui32 endPosIdx) const {
                ui32 pos = CurPosIdx;
                for (const auto& q : rec.GetResult()) {
                    if (!q.HasCookie()) {
                        return false;
                    } else if (pos != endPosIdx && q.GetCookie() == pos) {
                        ++pos;
                    } else if (pos == CurPosIdx || q.GetCookie() != pos - 1 || Ids[pos - 1].Id.PartId()) {
                        return false;
                    }
                }
                return pos == endPosIdx;
            }

            void ProcessResult(TEvBlobStorage::TEvVGetResult *msg) {
                const ui64 cookie = msg->Record.GetCookie();
                Y_VERIFY_S(cookie == NextReceiveCookie, ReplCtx->VCtx->VDiskLogPrefix);
                ++NextReceiveCookie;

                Y_VERIFY_S(RequestsInFlight > 0, ReplCtx->VCtx->VDiskLogPrefix);
                --RequestsInFlight;
                const ui32 endPosIdx = RequestEnds.front();
                RequestEnds.pop();

                // ignore any further results if already finished
                if (Finished) {
                    return;
                }

                // process VGetResult status
                TNextPortion portion(TNextPortion::Error, TMemoryConsumer(ReplCtx->VCtx->Replication));
                const NKikimrBlobStorage::TEvVGetResult &rec = msg->Record;
                switch (rec.GetStatus()) {
                    case NKikimrProto::OK:
                        portion.Status = TNextPortion::Ok;
                        ++Stat.VDiskRespOK;
                        break;
                    case NKikimrProto::RACE:
                        ++Stat.VDiskRespRACE;
                        HasTransientErrors = true;
                        break;
                    case NKikimrProto::ERROR:
                        ++Stat.VDiskRespERROR;
                        HasTransientErrors = true;
                        break;
                    case NKikimrProto::NOTREADY:
                        ++Stat.VDiskRespNOTREADY;
                        HasTransientErrors = true;
                        BSQueueNotReady = true;
                        break;
                    case NKikimrProto::DEADLINE:
                        ++Stat.VDiskRespDEADLINE;
                        HasTransientErrors = true;
                        break;
                    case NKikimrProto::TRYLATER:
                    case NKikimrProto::TRYLATER_TIME:
                    case NKikimrProto::TRYLATER_SIZE:
                        Y_ABORT_S(ReplCtx->VCtx->VDiskLogPrefix
                            << "unexpected Status# " << EReplyStatus_Name(rec.GetStatus()) << " from BS_QUEUE");
                    default:
                        ++Stat.VDiskRespOther;
                        YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "TVDiskProxyActor::Handle(TEvVGetResult)"),
                            {"marker", "BSVR24"},
                            {"status", rec.GetStatus()});
                        break;
                }
                if (portion.Status == TNextPortion::Ok && !HasExpectedItems(rec, endPosIdx)) {
                    YDB_LOG_ERROR(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Replication reply does not match its request"),
                        {"marker", "BSVR45"},
                        {"firstPosIdx", CurPosIdx},
                        {"endPosIdx", endPosIdx},
                        {"msg", msg->ToString()});
                    HasTransientErrors = true;
                    portion.Status = TNextPortion::Error;
                }
                if (portion.Status != TNextPortion::Ok) {
                    YDB_LOG_DEBUG(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "EvVGet failed"),
                        {"marker", "BSVR25"},
                        {"status", rec.GetStatus()});
                    PutResponseQueueItem(std::move(portion));
                } else {
                    // handle Ok status
                    ui32 size = rec.GetResult().size();
                    for (ui32 i = 0; i < size; i++) {
                        const NKikimrBlobStorage::TQueryResult &q = rec.GetResult(i);
                        ui64 cookie = q.GetCookie();
                        const TLogoBlobID id = LogoBlobIDFromLogoBlobID(q.GetBlobID());
                        const TLogoBlobID& requested = Ids[cookie].Id;
                        if (CurPosIdx == cookie)
                            ++CurPosIdx;

                        if ((requested.PartId() ? id : id.FullID()) != requested || !msg->IsPayloadIdValid(q) ||
                                (q.GetStatus() == NKikimrProto::OK && (!id.PartId() || id.PartId() > GType.TotalPartCount()))) {
                            YDB_LOG_ERROR(VDISKP(ReplCtx->VCtx->VDiskLogPrefix, "Invalid blob part or payload in replication reply"),
                                {"marker", "BSVR44"},
                                {"blobId", id},
                                {"requested", requested});
                            HasTransientErrors = true;
                            ++Stat.LogoBlobNotOK;
                            portion.DataPortion.AddError(requested, NKikimrProto::ERROR);
                            continue;
                        }

                        if (q.GetStatus() == NKikimrProto::OK) {
                            Y_VERIFY_DEBUG_S(msg->HasBlob(q), ReplCtx->VCtx->VDiskLogPrefix);
                            TRope buffer = msg->GetBlobData(q);
                            if (buffer.size() != GType.PartSize(id)) {
                                TString message = VDISKP(ReplCtx->VCtx->VDiskLogPrefix,
                                    "Received incorrect data BlobId# %s Buffer.size# %zu;"
                                    " VDISK CAN NOT REPLICATE A BLOB BECAUSE HAS FOUND INCONSISTENCY IN BLOB SIZE",
                                    id.ToString().data(), buffer.size());
                                YDB_LOG_CRIT(message,
                                    {"marker", "BSVR26"},
                                    {"blobId", id},
                                    {"bufferSize", buffer.size()});
                                Y_DEBUG_ABORT_S(ReplCtx->VCtx->VDiskLogPrefix << message);

                                // count this blob as erroneous one
                                portion.DataPortion.AddError(id, NKikimrProto::ERROR);
                            } else {
                                Stat.LogoBlobGotIt++;
                                Stat.LogoBlobDataSize += buffer.size();
                                portion.DataPortion.Add(id, std::move(buffer));
                            }
                        } else {
                            portion.DataPortion.AddError(id, q.GetStatus());
                            if (q.GetStatus() == NKikimrProto::OVERRUN) { // FIXME: implement overrun in query exec code
                                Stat.OverflowedMsgs++;
                            } else if (q.GetStatus() == NKikimrProto::NODATA) {
                                Stat.LogoBlobNoData++;
                            } else {
                                Stat.LogoBlobNotOK++;
                            }
                        }
                    }
                    Y_VERIFY_S(CurPosIdx <= Ids.size(), ReplCtx->VCtx->VDiskLogPrefix);
                    if (CurPosIdx == Ids.size())
                        portion.Status = TNextPortion::Eof;

                    // if we haven't received actual data items at all, then send next request
                    if (!portion.DataPortion.Valid() && portion.Status == TNextPortion::Ok)
                        ProcessPendingRequests();
                    else
                        PutResponseQueueItem(std::move(portion));
                }
            }

            void PassAway() override {
                Y_VERIFY_S(!Terminated, ReplCtx->VCtx->VDiskLogPrefix);
                Terminated = true;
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvPruneQueue>());
                TActorBootstrapped::PassAway();
            }

            STRICT_STFUNC(StateFunc,
                hFunc(TEvReplProxyNext, Handle)
                hFunc(TEvReplMemToken, Handle)
                hFunc(TEvBlobStorage::TEvVGetResult, Handle)
                cFunc(TEvents::TSystem::Poison, PassAway)
                hFunc(TEvProcessDelayedEvent, Handle)
            )

        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::BS_VDISK_REPL_PROXY;
            }

            TVDiskProxyActor(
                    std::shared_ptr<TReplCtx> replCtx,
                    TTrackableVector<TVDiskProxy::TScheduledBlob>&& ids,
                    const TVDiskID& vdiskId,
                    const TActorId& serviceId)
                : ReplCtx(std::move(replCtx))
                , GType(ReplCtx->VCtx->Top->GType)
                , Ids(std::move(ids))
                , VDiskId(vdiskId)
                , ServiceId(serviceId)
                , Stat()
                , SendIdx(0)
                , CurPosIdx(0)
                , RequestsInFlight(0)
                , MaxRequestsInFlight(3)
                , Prefetch(TNextPortion::Unknown, TMemoryConsumer(ReplCtx->VCtx->Replication))
                , PrefetchDataSize(0)
                , RequestFromVDiskProxyPending(true)
                , Finished(false)
                , NextSendCookie(1)
                , NextReceiveCookie(1)
            {}

            ~TVDiskProxyActor() {}
        };

        IActor *CreateVDiskProxyActor(std::shared_ptr<TReplCtx> replCtx,
                TTrackableVector<TVDiskProxy::TScheduledBlob>&& ids,
                const TVDiskID& vdiskId,
                const TActorId& serviceId) {
            return new TVDiskProxyActor(std::move(replCtx), std::move(ids), vdiskId, serviceId);
        }

    } // NRepl

} // NKikimr
