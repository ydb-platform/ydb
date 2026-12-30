#pragma once

#include "rdma/rdma.h"

#include <ydb/library/actors/protos/interconnect.pb.h>

#include <cerrno>

namespace NInterconnect::NRdma {

using NActorsInterconnect::TRdmaHandshake;

inline void WriteEce(TRdmaHandshake& handshake, const TEce& ece) {
    auto* proto = handshake.MutableEce();
    proto->SetVendorId(ece.VendorId);
    proto->SetOptions(ece.Options);
    proto->SetCompMask(ece.CompMask);
}

inline TEce ReadEce(const TRdmaHandshake::TEce& proto) {
    return {proto.GetVendorId(), proto.GetOptions(), proto.GetCompMask()};
}

void OfferEce(auto& qp, bool enabled, TRdmaHandshake& request) {
    TEce local;
    if (enabled && qp.QueryEce(local) == 0 && local.VendorId && local.Options) {
        WriteEce(request, local);
    }
}

bool TryApplyEceOffer(auto& qp, const TRdmaHandshake::TEce& offer) {
    if (!offer.GetVendorId() || !offer.GetOptions()) {
        return false;
    }
    TEce local;
    if (qp.QueryEce(local) || local.VendorId != offer.GetVendorId()) {
        return false;
    }
    // Only the provider understands the vendor-specific options.
    return qp.SetEce(ReadEce(offer)) == 0;
}

int PrepareIncomingQp(auto& qp, const THandshakeData& hd, bool enableEce,
        const TRdmaHandshake& request, TRdmaHandshake& response) {
    if (const int err = qp.ToInitState()) {
        return err;
    }

    const bool applied = enableEce && request.HasEce() && TryApplyEceOffer(qp, request.GetEce());
    if (const int err = qp.InitToRtsState(hd)) {
        return err;
    }
    if (applied) {
        // The provider reports the negotiated options after modifying the QP.
        // Once applied, we cannot silently fall back to a plain RDMA reply.
        TEce accepted;
        if (const int err = qp.QueryEce(accepted)) {
            return err;
        }
        if (accepted.VendorId != request.GetEce().GetVendorId()) {
            return EINVAL;
        }
        WriteEce(response, accepted);
    }
    return 0;
}

int PrepareOutgoingQp(auto& qp, const THandshakeData& hd,
        const TRdmaHandshake& request, const TRdmaHandshake& response) {
    if (const int err = qp.ToInitState()) {
        return err;
    }
    if (response.HasEce()) {
        const auto& accepted = response.GetEce();
        if (!request.HasEce() || accepted.GetVendorId() != request.GetEce().GetVendorId() || !accepted.HasOptions()) {
            return EINVAL;
        }
        if (const int err = qp.SetEce(ReadEce(accepted))) {
            return err;
        }
    }
    return qp.InitToRtsState(hd);
}

} // namespace NInterconnect::NRdma
