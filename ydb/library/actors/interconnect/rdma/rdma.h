#pragma once

#include <util/generic/noncopyable.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>
#include <ydb/library/actors/core/actorid.h>

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <variant>

struct ibv_qp;
struct ibv_cq;
struct ibv_srq;
struct ibv_wc;
union ibv_gid;
struct ibv_send_wr;


namespace NActors {
    class TActorSystem;
    struct TActorContext;
}

namespace NMonitoring {
    struct TDynamicCounters;
}

class IOutputStream;
class TRcBuf;

namespace NInterconnect::NRdma {

class TRdmaCtx;
class TCqCommon;
class TCqVerbsResources;
class TCqActor;
class IMemPool;
class TMemRegion;
struct TEvRdmaIoDone;

class TQueuePair;
class IIbVerbsBuilder;

struct TSendSge {
    const void* Data;
    size_t Size;
    const TMemRegion* MemRegion;
};

struct TRdmaRuntimeParams {
    int MaxCqe;   // max capacity of single queue under CQ actor abstruction. -1 - use limit from rdma context
    int MaxWr;    // max number of work request in the pool (for READ verbs)
    int MaxSrqWr; // max number of work request for shared recieve queue
    int RecieveBufSz; // Size of one wr buffer
    ui16 KeepQpPreinited;
    ui16 MaxWrPerQp;
    ui32 QpActorPoolId;
};

// Wrapper for ibv Completion Queue
// Hides logic to controll work request count
// https://www.rdmamojo.com/2012/11/03/ibv_create_cq/
class ICq : public std::enable_shared_from_this<ICq>{
    ICq() {};
    friend class TCqCommon;
    friend class TCqActor;
    friend class TQueuePair;
public:
    class IWr {
    public:
        virtual ~IWr() = default;
        virtual ui64 GetId() noexcept = 0; // Returns id to post WR
        virtual void Release() noexcept = 0;
    };
    using TPtr = std::shared_ptr<ICq>;
    virtual ~ICq() = default;
    virtual ibv_cq* GetCq() noexcept = 0;
    virtual ibv_srq* GetSrq() noexcept = 0;

    struct TBusy {}; // try later
    struct TErr {};  // fatal error, cq must be recreated. All associated qp failed.

    using TAllocResult = std::variant<IWr*, TBusy, TErr>;

    struct TWrStats {
        ui32 Total; // Total number of work requests
        ui32 Ready; // Number of work requests ready to allocate
    };

    virtual std::optional<TErr> DoWrBatchAsync(std::shared_ptr<TQueuePair> qp, std::unique_ptr<IIbVerbsBuilder> builder) noexcept = 0;
    virtual TWrStats GetWrStats() const noexcept = 0;

    virtual bool RegisterQpAsync(ui32 qpNum, NActors::TActorId actorId) noexcept = 0;
    virtual bool DeregisterQpAsync(ui32 qpNum) noexcept = 0;

    static bool IsWrSuccess(const TAllocResult& ar) {
        return std::holds_alternative<IWr*>(ar);
    }
    static bool IsWrBusy(const TAllocResult& ar) {
        return std::holds_alternative<TBusy>(ar);
    }
    static bool IsWrErr(const TAllocResult& ar) {
        return std::holds_alternative<TErr>(ar);
    }

    // QP cache part
    struct TQpCacheEmpty {}; // The cache is being filled asynchronously.
    struct TQpNoResources {}; // Temporary resource exhaustion; the caller should back off.
    struct TQpCacheError {}; // Terminal cache or CQ error.
    using TGetQpResult = std::variant<std::shared_ptr<TQueuePair>, TQpCacheEmpty, TQpNoResources, TQpCacheError>;
    virtual TGetQpResult GetQp(const NActors::TActorContext& actorCtx) noexcept = 0;
private:
    virtual std::shared_ptr<TCqVerbsResources> GetVerbsResources() noexcept = 0;
    virtual void NotifyErr() noexcept = 0;
    virtual void StopQpCache() noexcept = 0;
};

class IQpCache;
using TCqDestroyer = std::function<void(ICq*)>;

ICq::TPtr CreateSimpleCq(const TRdmaCtx* ctx, NActors::TActorSystem* as, TRdmaRuntimeParams runtimeParams, std::shared_ptr<IMemPool> memPool, NMonitoring::TDynamicCounters* counter, std::shared_ptr<IQpCache> qpCache = {}, TCqDestroyer cqDestroyer = {}) noexcept;
ICq::TPtr CreateSimpleEventDrivenCq(const TRdmaCtx* ctx, NActors::TActorSystem* as, TRdmaRuntimeParams runtimeParams, std::shared_ptr<IMemPool> memPool, NMonitoring::TDynamicCounters* counter, std::shared_ptr<IQpCache> qpCache = {}, TCqDestroyer cqDestroyer = {}) noexcept;

struct THandshakeData {
    ui32 QpNum;
    ui64 SubnetPrefix;
    ui64 InterfaceId;
    ui32 MtuIndex;
    ui8 TrafficClass = 0;
};

struct TEce {
    ui32 VendorId;
    ui32 Options;
    ui32 CompMask;
};

// Wrapper for ibv Queue Pair
// https://www.rdmamojo.com/2012/12/21/ibv_create_qp/
class TQueuePair: public NNonCopyable::TMoveOnly {
public:
    using TPtr = std::shared_ptr<TQueuePair>;
    struct TQpS {
        int State;
    };
    static bool IsRtsState(TQpS state) noexcept;
    struct TQpErr {
        int Err;
    };
    using TQpState = std::variant<TQpS, TQpErr>;
    TQueuePair() = default;
    ~TQueuePair();
    int Init(TRdmaCtx* ctx, ICq* cq, int maxWr) noexcept;
    int ToErrorState() noexcept;
    int ToResetState() noexcept;
    int QueryEce(TEce& ece) const noexcept;
    int SetEce(const TEce& ece) noexcept;
    int ToInitState() noexcept;
    int InitToRtsState(const THandshakeData& hd) noexcept;
    // IBV_QPS_RTS - Ready To Send state
    // https://www.rdmamojo.com/2013/01/12/ibv_modify_qp/
    int ToRtsState(const THandshakeData& hd) noexcept {
        const int err = ToInitState();
        return err ? err : InitToRtsState(hd);
    }
    int PostSend(struct ::ibv_send_wr *wr, struct ::ibv_send_wr **bad_wr) noexcept;
    ui32 GetQpNum() const noexcept;
    THandshakeData GetHandshakeData() const noexcept;
    void Output(IOutputStream&) const noexcept;
    TQpState GetState(bool forseUpdate) const noexcept;
    TRdmaCtx* GetCtx() const noexcept;
    size_t GetDeviceIndex() const noexcept;
    ui32 GetMinMtuIndex(ui32 mtuIndex) const noexcept;

private:
    static const int UnknownQpState;
    ibv_qp* Qp = nullptr;
    TRdmaCtx* Ctx = nullptr;
    mutable int LastState = UnknownQpState;
    std::shared_ptr<TCqVerbsResources> VerbsResources;
};

class TIbVerbsBuilderImpl;

class IIbVerbsBuilder : public NNonCopyable::TNonCopyable {
    // Do not allow other implementations
    friend class TIbVerbsBuilderImpl;
public:
    virtual ~IIbVerbsBuilder() = default;
    // !!!
    // The builder never owns buffers. The caller must keep every buffer alive
    // until the matching completion callback is delivered
    virtual void AddReadVerb(void* mrAddr, ui32 mrlKey, void* dstAddr, ui32 dstRkey, ui32 dstSize,
        std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept = 0;
    virtual bool AddSendVerb(const TRcBuf& packet,
        std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept = 0;
    virtual void AddSendVerb(std::span<const TSendSge> sgList,
        std::function<void(NActors::TActorSystem* as, TEvRdmaIoDone*)> ioCb) noexcept = 0;
private:
    IIbVerbsBuilder() noexcept = default;
};

std::unique_ptr<IIbVerbsBuilder> CreateIbVerbsBuilder(size_t hint) noexcept;


}
