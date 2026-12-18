#include "rdma_impl.h"
#include <ibdrv/verbs_loader.h>
#include <util/stream/output.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <util/datetime/base.h>

#include <library/cpp/monlib/metrics/metric_registry.h>
#include <library/cpp/monlib/metrics/metric_sub_registry.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/system/thread.h>
#include <util/system/yield.h>

#include <iterator>

namespace NInterconnect::NRdma {

NMonitoring::TDynamicCounterPtr MakeCounters(NMonitoring::TDynamicCounters* counters) {
    if (!counters) {
        static NMonitoring::TDynamicCounterPtr dummy(new NMonitoring::TDynamicCounters());
        return dummy;
    }
    return counters;
}

static void SigHandler(int) noexcept {
    // Empty handler. We just need to interrupt read syscall
}

void SetSigHandler() noexcept {
    struct sigaction sigActionData;
    sigemptyset(&sigActionData.sa_mask);
    sigActionData.sa_handler = &SigHandler;
    sigActionData.sa_flags = 0;
    sigaction(SIGUSR1, &sigActionData, nullptr);
}

class TSimpleCq: public TSimpleCqBase {
public:
    TSimpleCq(NActors::TActorSystem* as, size_t sz, NMonitoring::TDynamicCounters* c) noexcept
        : TSimpleCqBase(as, sz, c, true)
    {}

    int Init(const TRdmaCtx* ctx, const TRdmaRuntimeParams& params, std::shared_ptr<IMemPool> memPool, IQpCache::TPtr qpCache) noexcept {
        return TSimpleCqBase::Init(ctx, params, std::move(memPool), nullptr, qpCache);
    }

    virtual ~TSimpleCq() {
        // Stop the polling thread before releasing this wrapper's verbs-resource reference.
        Cont.store(false, std::memory_order_relaxed);
        if (Thread.Running()) {
            Thread.Join();
        }

        DrainWaiters();
        DrainQpCache();
    }
};

class TSimpleEventDrivenCq: public TSimpleCqBase {
public:
    TSimpleEventDrivenCq(NActors::TActorSystem* as, size_t sz, NMonitoring::TDynamicCounters* c) noexcept
        : TSimpleCqBase(as, sz, c, false)
    {}

    int Init(const TRdmaCtx* ctx, const TRdmaRuntimeParams& params, std::shared_ptr<IMemPool> memPool, IQpCache::TPtr qpCache) noexcept {
        VerbsResources->CompChannel = ibv_create_comp_channel(ctx->GetContext());
        if (!VerbsResources->CompChannel) {
            return errno;
        }

        int err = TSimpleCqBase::Init(ctx, params, std::move(memPool), VerbsResources->CompChannel, qpCache);
        if (err) {
            return err;
        }

        err = ibv_req_notify_cq(VerbsResources->Cq, 0);
        if (err) {
            return errno;
        }

        return 0;
    }

    void NotifyErr() noexcept override {
        DoNotifyErr();
        WakeUntilFinished();
    }

    void Idle() noexcept override final {
        struct ibv_cq *evCq = nullptr;
        void *evCtx = nullptr;

        int err = ibv_get_cq_event(VerbsResources->CompChannel, &evCq, &evCtx);
        if (err) {
            if (errno != EINTR) {
                DoNotifyErr();
                return;
            }
        }

        if (!evCq) {
            return;
        }
        // TODO: batch ack
        ibv_ack_cq_events(evCq, 1);
        err = ibv_req_notify_cq(evCq, 0);
        if (err) {
            Cerr << "Couldn't request CQ notification\n" << Endl;
            DoNotifyErr();
            Y_DEBUG_ABORT_UNLESS(false);
        }
    }

    virtual ~TSimpleEventDrivenCq() {
        // For event driven CQ stopping is a bit complicated

        // 1. Lock the verbs builder. This prevents possibility to add new WR. Not nessesearly but just to be sure
        // No deadlock here - the builder routine is protected by TryLock semantic.
        VerbsBuildingState.Lock.Acquire();

        // 2. Set flag to exit from loop
        Cont.store(false, std::memory_order_relaxed);

        // 3. Send signal to the thread to interrupt waiting on the read syscall ()
        // NOTE: There is a tiny chanse the signal was send before thread blocked on the read syscall
        // so in this case repeat send signal until cq thread finished
        if (Thread.Running()) {
            WakeUntilFinished();
            // 4. Join the thread. Native verbs resources may outlive this wrapper
            // while associated QPs still exist.
            Thread.Join();
        }

        DrainWaiters();
        DrainQpCache();
    }
};

ICq::TPtr CreateSimpleCq(const TRdmaCtx* ctx, NActors::TActorSystem* as, TRdmaRuntimeParams runtimeParams, std::shared_ptr<IMemPool> memPool, NMonitoring::TDynamicCounters* counter, IQpCache::TPtr qpCache, TCqDestroyer cqDestroyer) noexcept {
    return CreateCq<TSimpleCq>(ctx, as, runtimeParams, std::move(memPool), counter, std::move(qpCache), std::move(cqDestroyer));
}

ICq::TPtr CreateSimpleEventDrivenCq(const TRdmaCtx* ctx, NActors::TActorSystem* as, TRdmaRuntimeParams runtimeParams, std::shared_ptr<IMemPool> memPool, NMonitoring::TDynamicCounters* counter, IQpCache::TPtr qpCache, TCqDestroyer cqDestroyer) noexcept {
    return CreateCq<TSimpleEventDrivenCq>(ctx, as, runtimeParams, std::move(memPool), counter, std::move(qpCache), std::move(cqDestroyer));
}

const int TQueuePair::UnknownQpState = IBV_QPS_UNKNOWN;

TQueuePair::~TQueuePair() {
    if (Qp) {
        ibv_destroy_qp(Qp);
    }
}

int TQueuePair::Init(TRdmaCtx* ctx, ICq* icq, int maxWr) noexcept {
    Ctx = ctx;
    VerbsResources = icq->GetVerbsResources();
    ibv_cq* cq = icq->GetCq();
    Y_ABORT_UNLESS(cq);
    const ibv_device_attr& attr = ctx->GetDevAttr();

    if (maxWr < 0) {
        maxWr = attr.max_qp_wr;
    }

    ibv_qp_init_attr qpInitAttr;
    bzero(&qpInitAttr, sizeof(qpInitAttr));
    qpInitAttr.send_cq = cq;
    qpInitAttr.recv_cq = cq;
    qpInitAttr.srq = icq->GetSrq();
    qpInitAttr.cap.max_send_wr = static_cast<ui32>(maxWr);
    qpInitAttr.cap.max_send_sge = static_cast<ui32>(attr.max_sge);
    // With SRQ attached the QP has no private receive queue; receive capacity is owned by SRQ.
    if (!qpInitAttr.srq) {
        qpInitAttr.cap.max_recv_wr = static_cast<ui32>(maxWr);
        qpInitAttr.cap.max_recv_sge = static_cast<ui32>(attr.max_sge);
    }
    qpInitAttr.qp_type = IBV_QPT_RC;

    TStringStream ss;
    ctx->Output(ss);

    Qp = ibv_create_qp(ctx->GetProtDomain(), &qpInitAttr);
    if (Qp) {
        return 0;
    } else {
        VerbsResources.reset();
        return errno;
    }
}

int TQueuePair::ToErrorState() noexcept {
    struct ibv_qp_attr qpAttr;
    memset(&qpAttr, 0, sizeof(qpAttr));

    qpAttr.qp_state = IBV_QPS_ERR;
    qpAttr.port_num = Ctx->GetPortNum();

    return ibv_modify_qp(Qp, &qpAttr, IBV_QP_STATE);
}

int TQueuePair::ToResetState() noexcept {
    struct ibv_qp_attr qpAttr;
    memset(&qpAttr, 0, sizeof(qpAttr));

    qpAttr.qp_state = IBV_QPS_RESET;
    qpAttr.port_num = Ctx->GetPortNum();

    return ibv_modify_qp(Qp, &qpAttr, IBV_QP_STATE);
}

static bool HasEceVerbs() noexcept {
    // Older libibverbs may lack either symbol. The ibdrv wrappers throw if one is missing.
    static constexpr const char* symbols[] = {"ibv_query_ece", "ibv_set_ece"};
    static const bool available = ibdrv_try_load_ibverbs(symbols, std::size(symbols), nullptr, 0) == 0;
    return available;
}

int TQueuePair::QueryEce(TEce& ece) const noexcept {
    if (!HasEceVerbs()) {
        return EOPNOTSUPP;
    }
    ibv_ece value{};
    if (const int err = ibv_query_ece(Qp, &value)) {
        return err;
    }
    ece = {value.vendor_id, value.options, value.comp_mask};
    return 0;
}

int TQueuePair::SetEce(const TEce& ece) noexcept {
    if (!HasEceVerbs()) {
        return EOPNOTSUPP;
    }
    ibv_ece value{ece.VendorId, ece.Options, ece.CompMask};
    return ibv_set_ece(Qp, &value);
}

int TQueuePair::ToInitState() noexcept {
    ibv_qp_attr qpAttr{};
    qpAttr.qp_state = IBV_QPS_INIT;
    qpAttr.qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE;
    qpAttr.pkey_index = 0;
    qpAttr.port_num = Ctx->GetPortNum();

    return ibv_modify_qp(Qp, &qpAttr, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

int TQueuePair::InitToRtsState(const THandshakeData& hd) noexcept {
    {   // modify QP to RTR
        struct ibv_qp_attr qpAttr;
        memset(&qpAttr, 0, sizeof(qpAttr));

        qpAttr.qp_state = IBV_QPS_RTR;
        qpAttr.path_mtu = (ibv_mtu)hd.MtuIndex;
        qpAttr.dest_qp_num = hd.QpNum;
        qpAttr.ah_attr.grh.dgid.global.subnet_prefix = hd.SubnetPrefix;
        qpAttr.ah_attr.grh.dgid.global.interface_id = hd.InterfaceId;
        qpAttr.ah_attr.grh.sgid_index = Ctx->GetGidIndex();
        qpAttr.ah_attr.grh.hop_limit = 1;
        qpAttr.ah_attr.grh.traffic_class = hd.TrafficClass;
        qpAttr.ah_attr.is_global = 1;
        qpAttr.ah_attr.port_num = Ctx->GetPortNum();
        qpAttr.max_dest_rd_atomic = 1;
        qpAttr.min_rnr_timer = 12;

        int err = ibv_modify_qp(Qp, &qpAttr, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
        if (err) {
            return err;
        }
    }

    {   // modify QP to RTS
        struct ibv_qp_attr  qpAttr;
        memset(&qpAttr, 0, sizeof(qpAttr));
        qpAttr.qp_state      = IBV_QPS_RTS;
        qpAttr.sq_psn        = 0;
        qpAttr.max_rd_atomic = 1;
        qpAttr.timeout       = 16;
        qpAttr.retry_cnt     = 2;
        qpAttr.rnr_retry     = 2;

        int err = ibv_modify_qp(Qp, &qpAttr, IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
        if (err) {
            return err;
        }
    }

    return 0;
}

int TQueuePair::PostSend(struct ::ibv_send_wr *wr, struct ::ibv_send_wr **bad_wr) noexcept {
    return ibv_post_send(Qp, wr, bad_wr);
}

ui32 TQueuePair::GetQpNum() const noexcept {
   return Qp->qp_num;
}

void TQueuePair::Output(IOutputStream& os) const noexcept {
    struct ibv_qp_attr attr;
    struct ibv_qp_init_attr init_attr;
    int err = ibv_query_qp(Qp, &attr,
        IBV_QP_STATE, &init_attr);

    os << GetQpNum() << ",";
    if (err) {
        os << "query err: " << err;
    } else {
        os << attr.qp_state;
    }
    if (Ctx) {
        os << ", ctx: " << *Ctx;
    }
}

TQueuePair::TQpState TQueuePair::GetState(bool forseUpdate) const noexcept {
    static_assert(sizeof(ibv_qp_state) <= sizeof(int));
    struct ibv_qp_attr attr;
    struct ibv_qp_init_attr init_attr;

    if (LastState != UnknownQpState && !forseUpdate) {
        return TQpS { .State = LastState };
    }

    int err = ibv_query_qp(Qp, &attr, IBV_QP_STATE, &init_attr);

    if (err) {
        return TQpErr { .Err = err };
    }

    LastState = attr.qp_state;

    return TQpS { .State = attr.qp_state };
}

TRdmaCtx* TQueuePair::GetCtx() const noexcept {
    return Ctx;
}

ui32 TQueuePair::GetMinMtuIndex(ui32 mtuIndex) const noexcept {
    return std::min(mtuIndex, (ui32)Ctx->GetPortAttr().active_mtu);
}

size_t TQueuePair::GetDeviceIndex() const noexcept {
    return Ctx->GetDeviceIndex();
}

bool TQueuePair::IsRtsState(TQpS state) noexcept {
     enum ibv_qp_state qpState = static_cast<enum ibv_qp_state>(state.State);
     return qpState == IBV_QPS_RTS;
}

THandshakeData TQueuePair::GetHandshakeData() const noexcept {
    return THandshakeData {
        .QpNum = GetQpNum(),
        .SubnetPrefix = Ctx->GetGid().global.subnet_prefix,
        .InterfaceId = Ctx->GetGid().global.interface_id,
        .MtuIndex = Ctx->GetPortAttr().active_mtu
    };
}

void TIbVerbsBuilderImpl::AddReadVerb(void* mrAddr, ui32 mrlKey, void* dstAddr, ui32 dstRkey, ui32 dstSize,
    std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept
{
    auto& item = WorkBuf.emplace_back();
    item.SgList.emplace_back(ibv_sge {
        .addr = reinterpret_cast<ui64>(mrAddr),
        .length = dstSize,
        .lkey = mrlKey,
    });
    item.Wr = ibv_send_wr {
       .wr_id = 0/*wrId*/,
       .sg_list = nullptr,
       .num_sge = 1,
       .opcode = IBV_WR_RDMA_READ,
       .send_flags = IBV_SEND_SIGNALED,
       .wr = {
           .rdma = {
               .remote_addr = reinterpret_cast<ui64>(dstAddr),
               .rkey = dstRkey,
            },
        },
    };
    item.IoCb = std::move(ioCb);
}

bool TIbVerbsBuilderImpl::AddSendVerb(const TRcBuf& packet,
    std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept
{
    Y_ABORT_UNLESS(packet);
    auto memReg = TryExtractFromRcBuf(packet);
    if (Y_UNLIKELY(memReg.Empty())) {
        return false;
    }

    const TContiguousSpan span = packet.GetContiguousSpan();

    const TSendSge sg {
        .Data = span.Data(),
        .Size = span.Size(),
        .MemRegion = memReg.GetMemRegion(),
    };

    AddSendVerb(std::span<const TSendSge>(&sg, 1), std::move(ioCb));

    return true;
}

void TIbVerbsBuilderImpl::AddSendVerb(std::span<const TSendSge> sgList,
    std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept
{
    Y_ABORT_UNLESS(!sgList.empty());
    Y_ABORT_UNLESS(sgList.size() <= static_cast<size_t>(Max<int>()));

    auto& item = WorkBuf.emplace_back();
    item.SgList.reserve(sgList.size());
    item.SendMemRegions.reserve(sgList.size());
    for (const auto& sg : sgList) {
        Y_ABORT_UNLESS(sg.Data);
        Y_ABORT_UNLESS(sg.Size <= Max<ui32>());
        Y_ABORT_UNLESS(sg.MemRegion);
        item.SgList.emplace_back(ibv_sge {
            .addr = reinterpret_cast<ui64>(sg.Data),
            .length = static_cast<ui32>(sg.Size),
        });
        item.SendMemRegions.emplace_back(sg.MemRegion);
    }

    item.Wr = ibv_send_wr {
       .wr_id = 0/*wrId*/,
       .sg_list = nullptr,
       .num_sge = static_cast<int>(item.SgList.size()),
       .opcode = IBV_WR_SEND,
       .send_flags = IBV_SEND_SIGNALED,
    };
    item.IoCb = std::move(ioCb);
}

ibv_send_wr* TIbVerbsBuilderImpl::BuildListOfVerbs(std::vector<TWr*>& wr) noexcept {
    Y_ABORT_UNLESS(HoldedQp);
    size_t deviceIndex = HoldedQp->GetDeviceIndex();
    Y_ABORT_UNLESS(wr.size() == WorkBuf.size());
    Y_ABORT_UNLESS(wr.size());

    auto attach = [&](size_t i) {
        Y_ABORT_UNLESS(!WorkBuf[i].SgList.empty());
        Y_ABORT_UNLESS(WorkBuf[i].Wr.num_sge == static_cast<int>(WorkBuf[i].SgList.size()));

        WorkBuf[i].Wr.sg_list = WorkBuf[i].SgList.data();
        WorkBuf[i].Wr.wr_id = wr[i]->GetId();

        if (!WorkBuf[i].SendMemRegions.empty()) {
            Y_ABORT_UNLESS(WorkBuf[i].SendMemRegions.size() == WorkBuf[i].SgList.size());
            for (size_t sgIndex = 0; sgIndex != WorkBuf[i].SgList.size(); ++sgIndex) {
                WorkBuf[i].SgList[sgIndex].lkey = WorkBuf[i].SendMemRegions[sgIndex]->GetLKey(deviceIndex);
            }
        }

        wr[i]->AttachCb(std::move(WorkBuf[i].IoCb));
        wr[i]->ResetTimer();
    };

    attach(0);

    for (size_t i = 1; i < WorkBuf.size(); i++) {
        WorkBuf[i - 1].Wr.next = &WorkBuf[i].Wr;
        attach(i);
    }

    // Publish the whole batch with one fence. TSan still needs a distinct
    // synchronization address for every work request to avoid making
    // unrelated completions appear synchronized.
    atomic_thread_fence(std::memory_order_release);
    for (TWr* item : wr) {
        item->TsanReleaseForCompletion();
    }

    return &WorkBuf[0].Wr;
}

size_t TIbVerbsBuilderImpl::GetVerbsNum() const noexcept {
    return WorkBuf.size();
}

// Creates builder for work requests, hint - number of expected verbs to preallocate memory
std::unique_ptr<IIbVerbsBuilder> CreateIbVerbsBuilder(size_t hint) noexcept {
    return std::make_unique<TIbVerbsBuilderImpl>(hint);
}

}

template<>
void Out<ibv_qp_state>(IOutputStream& os, ibv_qp_state state) {
    switch (state) {
        case IBV_QPS_RESET:
            os << "QPS_RESET";
            break;
        case IBV_QPS_INIT:
            os << "QPS_INIT";
            break;
        case IBV_QPS_RTR:
            os << "QPS_RTR";
            break;
        case IBV_QPS_RTS:
            os << "QPS_RTS";
            break;
        case IBV_QPS_SQD:
            os << "QPS_SQD";
            break;
        case IBV_QPS_SQE:
            os << "QPS_SQE";
            break;
        case IBV_QPS_ERR:
            os << "QPS_ERR";
            break;
        case IBV_QPS_UNKNOWN:
            os << "QPS_UNKNOWN";
            break;
        default:
            Y_DEBUG_ABORT_UNLESS(false, "unknown qp state");
            os << "???";
    }
}

template<>
void Out<std::unique_ptr<NInterconnect::NRdma::TQueuePair>>(IOutputStream& os, const std::unique_ptr<NInterconnect::NRdma::TQueuePair>& qp) {
    if (qp) {
        os << "[";
        qp->Output(os);
        os << "]";
    } else {
        os << "[none]";
    }
}

IOutputStream& operator<<(IOutputStream& os, const std::unique_ptr<NInterconnect::NRdma::TQueuePair>& qp) {
    Out<std::unique_ptr<NInterconnect::NRdma::TQueuePair>>(os, qp);
    return os;
}

template<>
void Out<std::shared_ptr<NInterconnect::NRdma::TQueuePair>>(IOutputStream& os, const std::shared_ptr<NInterconnect::NRdma::TQueuePair>& qp) {
    if (qp) {
        os << "[";
        qp->Output(os);
        os << "]";
    } else {
        os << "[none]";
    }
}

IOutputStream& operator<<(IOutputStream& os, const std::shared_ptr<NInterconnect::NRdma::TQueuePair>& qp) {
    Out<std::shared_ptr<NInterconnect::NRdma::TQueuePair>>(os, qp);
    return os;
}

template<>
void Out<NInterconnect::NRdma::THandshakeData>(IOutputStream& os, const NInterconnect::NRdma::THandshakeData& hd) {
    ibv_gid gid;
    gid.global.subnet_prefix = hd.SubnetPrefix;
    gid.global.interface_id = hd.InterfaceId; 
    os << "[" << hd.QpNum << ", " << gid << ", " << hd.MtuIndex << "]";
}

IOutputStream& operator<<(IOutputStream& os, const NInterconnect::NRdma::THandshakeData& hd) {
    Out<NInterconnect::NRdma::THandshakeData>(os, hd);
    return os;
}
