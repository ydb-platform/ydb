#include "grpc_service_client.h"

#include <grpcpp/security/credentials.h>

namespace NGrpcActorClient::NPrivate {
namespace {

class TDeadlineCredentials final : public grpc::MetadataCredentialsPlugin {
public:
    TDeadlineCredentials(TMonotonic deadline, std::shared_ptr<std::atomic_bool> expiredBeforeSend)
        : Deadline(deadline)
        , ExpiredBeforeSend(std::move(expiredBeforeSend))
    {}

    bool IsBlocking() const override {
        return false;
    }

    grpc::Status GetMetadata(grpc::string_ref, grpc::string_ref, const grpc::AuthContext&,
            std::multimap<grpc::string, grpc::string>*) override {
        // gRPC requests initial metadata after resolution and subchannel selection.
        if (TMonotonic::Now() >= Deadline) {
            ExpiredBeforeSend->store(true);
            return {grpc::StatusCode::DEADLINE_EXCEEDED, "Request deadline exceeded before sending gRPC metadata"};
        }
        return grpc::Status::OK;
    }

private:
    const TMonotonic Deadline;
    const std::shared_ptr<std::atomic_bool> ExpiredBeforeSend;
};

} // namespace

std::shared_ptr<grpc::CallCredentials> MakeDeadlineCredentials(TMonotonic deadline, std::shared_ptr<std::atomic_bool> expiredBeforeSend) {
    // The guard emits no credentials and also applies to plaintext channels.
    return grpc::experimental::MetadataCredentialsFromPlugin(
        std::make_unique<TDeadlineCredentials>(deadline, std::move(expiredBeforeSend)), GRPC_SECURITY_NONE);
}

} // namespace NGrpcActorClient::NPrivate
