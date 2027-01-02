#pragma once
#include "json_pipe_req.h"
#include "log.h"

namespace NKikimr::NViewer {

using namespace NActors;

class TViewerMultipartCounter : public TViewerPipeClient {
public:
    using TThis = TViewerMultipartCounter;
    using TBase = TViewerPipeClient;

    TViewerMultipartCounter(IViewer* viewer, NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev)
        : TBase(viewer, ev)
    {}

    ui32 MaxCounter = 10;
    ui32 Counter = 0;
    ui32 Period = 1000;
    ui32 FailChance = 0;
    TString ContentType = "application/json";
    NHttp::THttpOutgoingResponsePtr HttpResponse;

    TString GetLogPrefix() const {
        return "MULTIPART_COUNTER ";
    }

    void Bootstrap() override {
        if (TBase::NeedToRedirect()) {
            return;
        }
        NHttp::TUrlParameters params(HttpEvent->Get()->Request->GetParameters());
        MaxCounter = std::clamp<ui32>(FromStringWithDefault(params.Get("max_counter"), MaxCounter), 1, 100000);
        Period = std::clamp<ui32>(FromStringWithDefault(params.Get("period"), Period), 1, 100000);
        FailChance = std::clamp<ui32>(FromStringWithDefault(params.Get("fail_chance"), FailChance), 0, 100);
        if (params.Has("content_type")) {
            ContentType = params.Get("content_type");
        }
        YDB_LOG_DEBUG_COMP(NKikimrServices::VIEWER, "Started",
            {"logPrefix", GetLogPrefix()},
            {"maxCounter", MaxCounter},
            {"period", Period},
            {"failChance", FailChance},
            {"contentType", ContentType});
        HttpResponse = HttpEvent->Get()->Request->CreateResponseString(Viewer->GetChunkedHTTPOK(GetRequest(), "multipart/x-mixed-replace;boundary=boundary"));
        Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(HttpResponse));
        Become(&TThis::StateWork, TDuration::MilliSeconds(Period), new TEvents::TEvWakeup());
    }

    void HandleTimer() {
        ++Counter;
        if (FailChance > 0 && ((ui32)NPrivate::TRandom() % 100) < FailChance) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::VIEWER, "Simulate fail",
                {"logPrefix", GetLogPrefix()});
            Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk("failed", HttpEvent->Get()->Request));
            return ReplyAndPassAway();
        } else {
            YDB_LOG_DEBUG_COMP(NKikimrServices::VIEWER, "Dump counter",
                {"logPrefix", GetLogPrefix()},
                {"counter", Counter});
            TStringBuilder content;
            content << "{\"Counter\":" << Counter << "}";
            TStringBuilder data;
            data << "--boundary\r\nContent-Type: " << ContentType << "\r\n\r\n" << content << "\r\n";
            auto dataChunk = HttpResponse->CreateDataChunk(data);
            Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk(dataChunk));
        }

        if (Counter >= MaxCounter) {
            {
                auto dataChunk = HttpResponse->CreateDataChunk("--boundary--\r\n");
                dataChunk->SetEndOfData();
                Send(HttpEvent->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk(dataChunk));
            }
            return ReplyAndPassAway();
        } else {
            Schedule(TDuration::MilliSeconds(Period), new TEvents::TEvWakeup());
        }
    }

    void ReplyAndPassAway() override {
        YDB_LOG_DEBUG_COMP(NKikimrServices::VIEWER, "Done",
            {"logPrefix", GetLogPrefix()});
        HttpEvent.Reset(); // to avoid double reply
        TBase::ReplyAndPassAway("ok");
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::Wakeup, HandleTimer);
            default:
                return TBase::StateWork(ev);
        }
    }
};

}
