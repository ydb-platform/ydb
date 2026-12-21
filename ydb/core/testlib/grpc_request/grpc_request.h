#pragma once

#include <ydb/core/grpc_services/base/base.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/empty.pb.h>

namespace NKikimr::Tests::NGrpc {

template <typename TReq, typename TRes>
class TBiStreamContext : public NGRpcServer::IGRpcStreamingContext<TReq, TRes> {
public:
    void Cancel() override {
    }

    void Attach(NActors::TActorId) override {
        ++AttachCount;
    }

    bool Read() override {
        return true;
    }

    bool Finish(const grpc::Status&) override {
        ++FinishCount;
        return true;
    }

    NYdbGrpc::TAuthState& GetAuthState() const override {
        return AuthState_;
    }

    TString GetPeerName() const override {
        return "127.0.0.1";
    }

    TVector<TStringBuf> GetPeerMetaValues(TStringBuf) const override {
        return {};
    }

    grpc_compression_level GetCompressionLevel() const override {
        return GRPC_COMPRESS_LEVEL_NONE;
    }

    void UseDatabase(const TString&) override {
    }

    TString GetRpcMethodName() const override {
        return {};
    }

    bool Write(TRes&&, const grpc::WriteOptions& = {}) override {
        return true;
    }

    bool WriteAndFinish(TRes&&, const grpc::Status&) override {
        ++WriteAndFinishCount;
        return true;
    }

    bool WriteAndFinish(TRes&&, const grpc::WriteOptions&, const grpc::Status&) override {
        ++WriteAndFinishWithOptionsCount;
        return true;
    }

public:
    ui32 AttachCount = 0;
    ui32 FinishCount = 0;
    ui32 WriteAndFinishCount = 0;
    ui32 WriteAndFinishWithOptionsCount = 0;

private:
    mutable NYdbGrpc::TAuthState AuthState_{true};
};

template<typename TRes>
struct TResultHolder {
    std::optional<Ydb::StatusIds::StatusCode> ResultStatus;
    NYql::TIssues Issues;

    std::unique_ptr<const NProtoBuf::Message> Response;

    TRes AsResult() const {
        auto* r = dynamic_cast<const TRes*>(Response.get());
        UNIT_ASSERT(r);

        return *r;
    }
};

template<typename TReq, typename TRes>
class TRequestCtx: public NKikimr::NGRpcService::IRequestOpCtx {
public:
    using TRequest = TRequestCtx;

    TRequestCtx(
            const TReq& request,
            TString topicPath,
            TString databaseName,
            std::shared_ptr<TResultHolder<TRes>> resultHolder,
            NActors::TActorId notifyActor = {}
        )
        : Request(request)
        , TopicPath(topicPath)
        , DatabaseName(databaseName)
        , ResultHolder(resultHolder)
        , NotifyActor(notifyActor)
    {
    };

    const TString path() const {
        return TopicPath;
    }

    TMaybe<TString> GetTraceId() const override {
        return Nothing();
    }

    const TMaybe<TString> GetDatabaseName() const override {
        return DatabaseName;
    }

    TString GetRpcMethodName() const override {
        // We have no grpc method, but the closest analog is protobuf name
        if (const NProtoBuf::Message* req = GetRequest()) {
            return req->GetDescriptor()->name();
        }
        return {};
    }

    const TIntrusiveConstPtr<NACLib::TUserToken>& GetInternalToken() const override {
        return UserToken;
    }

    const TString& GetSerializedToken() const override {
        static TString emptyString;
        return UserToken == nullptr ? emptyString : UserToken->GetSerializedToken();
    }

    bool IsClientLost() const override {
        return false;
    };

    const google::protobuf::Message* GetRequest() const override {
        return &Request;
    };

    const TMaybe<TString> GetRequestType() const override {
        return Nothing();
    };

    void SetFinishAction(std::function<void()>&& cb) override {
        Y_UNUSED(cb);
    };

    google::protobuf::Arena* GetArena() override {
        return nullptr;
    };

    bool HasClientCapability(const TString& capability) const override {
        Y_UNUSED(capability);
        return false;
    };

    void ReplyWithYdbStatus(Ydb::StatusIds::StatusCode status) override {
        ProcessYdbStatusCode(status, google::protobuf::Empty{});
    };

    void ReplyWithRpcStatus(grpc::StatusCode code, const TString& msg = "", const TString& details = "") override {
        Y_UNUSED(code);
        Y_UNUSED(msg);
        Y_UNUSED(details);

        Y_UNREACHABLE();
    }

    TString GetPeerName() const override {
        return "";
    }

    TInstant GetDeadline() const override {
        return TInstant();
    }

    const TMaybe<TString> GetPeerMetaValues(const TString&) const override {
        return Nothing();
    }

    TVector<TStringBuf> FindClientCert() const override {
        return TVector<TStringBuf>();
    }

    TMaybe<NKikimr::NRpcService::TRlPath> GetRlPath() const override {
        return Nothing();
    }

    void RaiseIssue(const NYql::TIssue& issue) override {
        ResultHolder->Issues.AddIssue(issue);
    }

    void RaiseIssues(const NYql::TIssues& issues) override {
        ResultHolder->Issues = issues;
    };

    const TString& GetRequestName() const override {
        return DummyString;
    };

    bool GetDiskQuotaExceeded() const override {
        return false;
    };

    void AddAuditLogPart(const TStringBuf& name, const TString& value) override {
        Y_UNUSED(name);
        Y_UNUSED(value);
    };

    const NKikimr::NGRpcService::TAuditLogParts& GetAuditLogParts() const override {
        return DummyAuditLogParts;
    };

    void SetRuHeader(ui64 ru) override {
        Y_UNUSED(ru);
    };

    void AddServerHint(const TString& hint) override {
        Y_UNUSED(hint);
    };

    void SetCostInfo(float consumed_units) override {
        Y_UNUSED(consumed_units);
    };

    void SetStreamingNotify(NYdbGrpc::IRequestContextBase::TOnNextReply&& cb) override {
        Y_UNUSED(cb);
    };

    void FinishStream(ui32 status) override {
        Y_UNUSED(status);
    };

    void SendSerializedResult(TString&& in, Ydb::StatusIds::StatusCode status, EStreamCtrl flag = EStreamCtrl::CONT)
            override {
        Y_UNUSED(flag);
        Y_UNUSED(in);
        Y_UNUSED(status);

        Y_UNREACHABLE();
    };

    void Reply(NProtoBuf::Message* resp, ui32 status = 0) override {
        ResultHolder->ResultStatus = Ydb::StatusIds::StatusCode(status);
        ResultHolder->Response.reset(resp);
        NotifyCompletion();
    };

    void SendOperation(const Ydb::Operations::Operation& operation) override {
        Y_UNUSED(operation);
    };

    NWilson::TTraceId GetWilsonTraceId() const override {
        return {};
    }

    void SendResult(const google::protobuf::Message& result, Ydb::StatusIds::StatusCode status) override {
        ProcessYdbStatusCode(status, result);
    };

    void SendResult(
            const google::protobuf::Message& result,
            Ydb::StatusIds::StatusCode status,
            const google::protobuf::RepeatedPtrField<NKikimr::NGRpcService::TYdbIssueMessageType>& message) override {

        Y_UNUSED(message);
        ProcessYdbStatusCode(status, result);
    };

    const Ydb::Operations::OperationParams& operation_params() const {
        return DummyParams;
    }

    static TRequestCtx* GetProtoRequest(std::shared_ptr<IRequestOpCtx> request) {
        return static_cast<TRequestCtx*>(request.get());
    }

protected:
    void FinishRequest() override {
    };

private:
    const TReq Request;
    const Ydb::Operations::OperationParams DummyParams;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TString DummyString;
    const NKikimr::NGRpcService::TAuditLogParts DummyAuditLogParts;
    const TString TopicPath;
    const TString DatabaseName;

    std::shared_ptr<TResultHolder<TRes>> ResultHolder;
    const NActors::TActorId NotifyActor;

    void ProcessYdbStatusCode(Ydb::StatusIds::StatusCode& status, const google::protobuf::Message& result) {
        ResultHolder->ResultStatus = status;

        auto* c = result.New();
        c->CopyFrom(result);
        ResultHolder->Response.reset(c);
        NotifyCompletion();
    }

    // Wakes up the waiting test thread via the actor system, establishing a
    // happens-before edge so the result written above is safely visible there.
    void NotifyCompletion() {
        if (NotifyActor) {
            NActors::TActivationContext::Send(NotifyActor, std::make_unique<NActors::TEvents::TEvWakeup>());
        }
    }
};
    

} // namespace NKikimr::Tests::NGrpc
