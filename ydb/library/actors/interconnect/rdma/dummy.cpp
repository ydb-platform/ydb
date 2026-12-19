#include "ctx.h"
#include "link_manager.h"
#include "rdma.h"

#include <util/stream/output.h>
#include <cerrno>
#include <vector>

// This file containt dummy implementation of rdma low lewel function for unsupported platforms

namespace NInterconnect::NRdma {

const NLinkMgr::TCtxsMap& NLinkMgr::GetAllCtxs() {
    static NLinkMgr::TCtxsMap dummy;
    return dummy;
}

// Same is in ibverbs
const int TQueuePair::UnknownQpState = 7;

std::unique_ptr<IIbVerbsBuilder> CreateIbVerbsBuilder(size_t) noexcept { return {}; }

TQueuePair::~TQueuePair() { }

int TQueuePair::Init(TRdmaCtx*, ICq*, int) noexcept { return 1; }

ui32 TQueuePair::GetMinMtuIndex(ui32) const noexcept { return 0; }

size_t TQueuePair::GetDeviceIndex() const noexcept { return 0; }

TRdmaCtx* TQueuePair::GetCtx() const noexcept { return nullptr; }

ui32 TQueuePair::GetQpNum() const noexcept { return 0; }

int TQueuePair::QueryEce(TEce&) const noexcept { return EOPNOTSUPP; }

int TQueuePair::SetEce(const TEce&) noexcept { return EOPNOTSUPP; }

int TQueuePair::ToInitState() noexcept { return 0; }

int TQueuePair::InitToRtsState(const THandshakeData&) noexcept { return 0; }

bool TQueuePair::IsRtsState(TQueuePair::TQpS) noexcept { return false; }

TQueuePair::TQpState TQueuePair::GetState(bool /*forseUpdate*/) const noexcept {
    return TQpErr { .Err = 22 };
}

int TQueuePair::ToErrorState() noexcept {
    return -1;
}

THandshakeData TQueuePair::GetHandshakeData() const noexcept {
    return THandshakeData {0, 0, 0, 0};
}

int TRdmaCtx::GetMaxSge() const noexcept { return 0; }

namespace NLinkMgr {
    TRdmaCtx* GetCtx(NInterconnect::TAddress const&) { return nullptr; }
    TRdmaCtx* GetCtxByInterface(const TString&) { return nullptr; }
    bool Init() { return false; }
}

}

template<>
void Out<std::shared_ptr<NInterconnect::NRdma::TQueuePair>>(IOutputStream& os, const std::shared_ptr<NInterconnect::NRdma::TQueuePair>&) {
    os << "[dummy qp]";
}

template<>
void Out<NInterconnect::NRdma::THandshakeData>(IOutputStream& os, const NInterconnect::NRdma::THandshakeData&) {
    os << "[dummy handshake data]";
}

IOutputStream& operator<<(IOutputStream& os, const NInterconnect::NRdma::THandshakeData& hd) {
    Out<NInterconnect::NRdma::THandshakeData>(os, hd);
    return os;
}
