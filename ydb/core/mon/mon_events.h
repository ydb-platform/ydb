#pragma once

#include <ydb/core/protos/mon.pb.h>
#include <ydb/library/actors/http/http.h>

namespace NMonitoring {

struct TEvMon {
    static void SetForwardedAddress(NKikimrMonProto::TSockAddr& proto,
        const NHttp::THttpConfig::SocketAddressType& address, NActors::TActorId requester);

    enum {
        EvMonitoringRequest = NActors::NMon::HttpInfo + 10,
        EvMonitoringResponse,
        EvRegisterHandler,
        EvMonitoringCancelRequest,
        EvCleanupProxy,
        EvUpdatePathNormalizer,
        End
    };

    static_assert(EvMonitoringRequest > NActors::NMon::End, "expect EvMonitoringRequest > NMon::End");
    static_assert(End < EventSpaceEnd(NActors::TEvents::ES_MON), "expect End < EventSpaceEnd(TEvents::ES_MON)");

    struct TEvMonitoringRequest : NActors::TEventPB<TEvMonitoringRequest, NKikimrMonProto::TEvMonitoringRequest, EvMonitoringRequest> {
        TEvMonitoringRequest() = default;
    };

    struct TEvMonitoringResponse : NActors::TEventPB<TEvMonitoringResponse, NKikimrMonProto::TEvMonitoringResponse, EvMonitoringResponse> {
        TEvMonitoringResponse() = default;
    };

    struct TEvRegisterHandler : NActors::TEventLocal<TEvRegisterHandler, EvRegisterHandler> {
        NActors::TMon::TRegisterHandlerFields Fields;

        TEvRegisterHandler(const NActors::TMon::TRegisterHandlerFields& fields)
            : Fields(fields)
        {}
    };

    struct TEvMonitoringCancelRequest : NActors::TEventPB<TEvMonitoringCancelRequest, NKikimrMonProto::TEvMonitoringCancelRequest, EvMonitoringCancelRequest> {
        TEvMonitoringCancelRequest() = default;
    };

    struct TEvCleanupProxy : NActors::TEventLocal<TEvCleanupProxy, EvCleanupProxy> {
        NActors::TActorId Requester;

        explicit TEvCleanupProxy(NActors::TActorId requester)
            : Requester(requester)
        {}
    };

    struct TEvUpdatePathNormalizer : NActors::TEventLocal<TEvUpdatePathNormalizer, EvUpdatePathNormalizer> {
        std::shared_ptr<const std::function<TString(TStringBuf)>> PathNormalizer;

        explicit TEvUpdatePathNormalizer(std::shared_ptr<const std::function<TString(TStringBuf)>> normalizer)
            : PathNormalizer(std::move(normalizer))
        {}
    };
};

} // namespace NMonitoring
