#pragma once

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/type_switcher.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

#include <util/generic/mapfindptr.h>

#include <functional>
#include <iostream>
#include <mutex>
#include <unordered_map>

namespace NYdb::NSdkTest {

inline std::string ReadBuildInfo(grpc::ServerContext* context) {
    const auto& metadata = context->client_metadata();
    const auto it = metadata.find(YDB_SDK_BUILD_INFO_HEADER);
    Y_ABORT_UNLESS(it != metadata.end());
    return {it->second.data(), it->second.length()};
}

class TMockDiscoveryService : public Ydb::Discovery::V1::DiscoveryService::Service {
public:
    grpc::Status ListEndpoints(
            grpc::ServerContext* context,
            const Ydb::Discovery::ListEndpointsRequest* request,
            Ydb::Discovery::ListEndpointsResponse* response) override
    {
        {
            std::lock_guard guard(MetadataLock_);
            BuildInfo = ReadBuildInfo(context);
            const auto& metadata = context->client_metadata();
            if (const auto it = metadata.find(YDB_AUTH_TICKET_HEADER); it != metadata.end()) {
                AuthTicket.assign(it->second.data(), it->second.length());
            }
        }

        std::cerr << "ListEndpoints: " << request->ShortDebugString() << std::endl;

        const auto* result = MapFindPtr(MockResults, request->database());
        Y_ABORT_UNLESS(result, "Mock service doesn't have a result for database '%s'", request->database().c_str());

        auto* op = response->mutable_operation();
        op->set_ready(true);
        op->set_status(Ydb::StatusIds::SUCCESS);
        auto status = OnListEndpoints ? OnListEndpoints(*request, *context) : grpc::Status::OK;
        if (status.ok()) {
            op->mutable_result()->PackFrom(SelectSnapshot ? SelectSnapshot(*request, *context) : *result);
        }
        return status;
    }

    std::function<grpc::Status(const Ydb::Discovery::ListEndpointsRequest&, const grpc::ServerContext&)> OnListEndpoints;
    std::function<const Ydb::Discovery::ListEndpointsResult&(const Ydb::Discovery::ListEndpointsRequest&, const grpc::ServerContext&)> SelectSnapshot;
    // From database name to result
    std::unordered_map<std::string, Ydb::Discovery::ListEndpointsResult> MockResults;
    std::string BuildInfo;
    std::string AuthTicket;

private:
    std::mutex MetadataLock_;
};

class TMockTableService : public Ydb::Table::V1::TableService::Service {
public:
    grpc::Status StreamExecuteScanQuery(grpc::ServerContext* context, const Ydb::Table::ExecuteScanQueryRequest*,
                                        grpc::ServerWriter<Ydb::Table::ExecuteScanQueryPartialResponse>*) override {
        if (!FirstRead.TrySetValue(context->peer())) {
            OtherRead.TrySetValue(context->peer());
        }
        if (!SessionStarted.GetFuture().Wait(TDuration::Seconds(10))) {
            return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "timed out waiting for CreateSession");
        }
        return grpc::Status::OK;
    }

    NThreading::TPromise<TStringType> FirstRead = NThreading::NewPromise<TStringType>();
    NThreading::TPromise<TStringType> OtherRead = NThreading::NewPromise<TStringType>();
    NThreading::TPromise<void> SessionStarted = NThreading::NewPromise<void>();
    NThreading::TPromise<void> FirstSession;

    grpc::Status CreateSession(
            grpc::ServerContext* context,
            const Ydb::Table::CreateSessionRequest* request,
            Ydb::Table::CreateSessionResponse* response) override
    {
        if (FirstSession.Initialized() && FirstSession.TrySetValue()) {
            SessionStarted.GetFuture().Wait(TDuration::Seconds(10));
            return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "test RPC released");
        }
        BuildInfo = ReadBuildInfo(context);
        SessionStarted.TrySetValue();

        std::cerr << "CreateSession: " << request->ShortDebugString() << std::endl;

        Ydb::Table::CreateSessionResult result;
        result.set_session_id(ReportPeer ? context->peer() : TStringType{"my-session-id"});

        auto* op = response->mutable_operation();
        op->set_ready(true);
        op->set_status(Ydb::StatusIds::SUCCESS);
        op->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    bool ReportPeer = false;
    std::string BuildInfo;
};

template<class TService>
std::unique_ptr<grpc::Server> StartGrpcServer(const std::string& address, TService& service) {
    grpc::ServerBuilder builder;
    builder.AddListeningPort(TStringType{address}, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    return builder.BuildAndStart();
}

class TDeferredAuthProvider final : public ICredentialsProvider {
public:
    TDeferredAuthProvider()
        : AuthInfo_(NThreading::NewPromise<std::string>())
    {}

    std::string GetAuthInfo() const override {
        throw TAuthenticationError("Synchronous credentials access");
    }

    NThreading::TFuture<std::string> GetAuthInfoAsync() const override {
        return AuthInfo_.GetFuture();
    }

    bool IsValid() const override {
        return true;
    }

    void SetReady() {
        AuthInfo_.SetValue("token");
    }

private:
    NThreading::TPromise<std::string> AuthInfo_;
};

class TDeferredCredentialsFactory final : public ICredentialsProviderFactory {
public:
    TDeferredCredentialsFactory()
        : Provider_(std::make_shared<TDeferredAuthProvider>())
    {}

    TCredentialsProviderPtr CreateProvider() const override {
        return Provider_;
    }

    void SetReady() {
        Provider_->SetReady();
    }

private:
    std::shared_ptr<TDeferredAuthProvider> Provider_;
};

} // namespace NYdb::NSdkTest
