#include "http_service.h"

#include "http_req.h"

#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/http/http_proxy.h>
#include <ydb/library/http_proxy/error/error.h>

#include <util/stream/file.h>
#include <util/string/ascii.h>
#include <util/system/error.h>

namespace NKikimr::NHttpProxy {

    using namespace NActors;

    TString BuildError(MimeTypes mimeType, HttpCodes httpCode, const TString& errorName, const TString& errorText);

    class THttpProxyActor : public NPQ::TBaseActor<THttpProxyActor>
                           , public NPQ::TConstantLogPrefix {
        using TBase = NPQ::TBaseActor<THttpProxyActor>;
    public:
        explicit THttpProxyActor(const THttpProxyConfig& cfg);

        void Bootstrap(const TActorContext& ctx);

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(NHttp::TEvHttpProxy::TEvHttpIncomingRequest, Handle);
            }
        }

        void Handle(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev, const TActorContext& ctx);

        NKikimrConfig::TServerlessProxyConfig Config;
        THolder<THttpRequestProcessors> Processors;
        THolder<NYdb::TDriver> Driver;
        // Keeps the IAM response facility alive for ServiceAccountCredentialsProvider.
        std::shared_ptr<NYdb::ICoreFacility> CoreFacility;
        std::shared_ptr<NYdb::ICredentialsProvider> ServiceAccountCredentialsProvider;
        TIntrusivePtr<NHttp::TSocketDescriptor> PreboundSocket;
    };

    THttpProxyActor::THttpProxyActor(const THttpProxyConfig& cfg)
        : TBase(NKikimrServices::HTTP_PROXY)
        , Config(cfg.Config)
    {
        CoreFacility = cfg.CoreFacility;
        ServiceAccountCredentialsProvider = cfg.CredentialsProvider;
        Processors = MakeHolder<THttpRequestProcessors>(Config);
        if (cfg.UseSDK) {
            auto config = NYdb::TDriverConfig().SetNetworkThreadsNum(1)
                .SetClientThreadsNum(1)
                .SetMaxQueuedRequests(10000)
                .SetGRpcKeepAlivePermitWithoutCalls(true)
                .SetGRpcKeepAliveTimeout(TDuration::Seconds(90))
                .SetDiscoveryMode(NYdb::EDiscoveryMode::Async);
            if (Config.GetCaCert()) {
                config.UseSecureConnection(TFileInput(Config.GetCaCert()).ReadAll());
            }
            Driver = MakeHolder<NYdb::TDriver>(std::move(config));
        }
        const ui16 httpPort = Config.GetHttpConfig().GetPort();
        PreboundSocket = NHttp::TryBindListeningSocket({}, httpPort);
        if (!PreboundSocket) {
            Cerr << "HttpProxy: failed to pre-bind port " << httpPort
                 << " (LastSystemError=" << LastSystemError() << "); acceptor will retry asynchronously"
                 << Endl;
        }
    }

    void THttpProxyActor::Bootstrap(const TActorContext& ctx) {
        TBase::Become(&THttpProxyActor::StateWork);
        const auto& config = Config.GetHttpConfig();
        THolder<NHttp::TEvHttpProxy::TEvAddListeningPort> ev =
            THolder<NHttp::TEvHttpProxy::TEvAddListeningPort>(NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(config.GetPort()));
        ev->MaxRecycledRequestsCount = 0;
        ev->Secure = config.GetSecure();
        ev->CertificateFile = config.GetCert();
        ev->PrivateKeyFile = config.GetKey();
        ev->PreboundSocket = std::move(PreboundSocket);

        ctx.Send(NActors::IEventHandle::Create(MakeHttpServerServiceID(), TActorId(),
                                           ev.Release(), 0, true));
        ctx.Send(MakeHttpServerServiceID(),
                 NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/", MakeHttpProxyID()));
    }

    void THttpProxyActor::Handle(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev,
                                 const TActorContext& ctx) {
        if (AsciiEqualsIgnoreCase(ev->Get()->Request->URL, "/ping")) {
            auto res = ev->Get()->Request->CreateResponseOK("");
            ctx.Send(ev->Sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(res));
            return;
        }

        THttpRequestContext context(Config,
                                    ev->Get()->Request,
                                    ev->Sender,
                                    Driver.Get(),
                                    ServiceAccountCredentialsProvider);

        LOG_I("Incoming request from request url database",
            {"sourceAddress", context.SourceAddress},
            {"methodName", context.MethodName},
            {"url", context.Request->URL},
            {"databasePath", context.DatabasePath},
            {"requestId", context.RequestId});

        auto contentType = context.ContentType;
        try {
            auto signature = context.GetSignature();
            auto methodName = context.MethodName;
            Processors->Execute(std::move(methodName), std::move(context), std::move(signature), ctx);
        } catch (const NKikimr::NSQS::TSQSException& e) {
            context.DoReply({
                .HttpCode = HTTP_BAD_REQUEST,
                .ContentType = contentType,
                .Message = "AccessDeniedException",
                .Body = BuildError(contentType, HTTP_BAD_REQUEST, "AccessDeniedException", e.what())
            });
        }
    }

    NActors::IActor* CreateHttpProxy(const THttpProxyConfig& config) {
        return new THttpProxyActor(config);
    }

} // namespace NKikimr::NHttpProxy

