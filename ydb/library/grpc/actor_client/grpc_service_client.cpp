#include "grpc_service_client.h"

#include <grpcpp/alarm.h>
#include <grpcpp/security/credentials.h>

#include <mutex>
#include <optional>

namespace NGrpcActorClient::NPrivate {

// Native gRPC timers exclude Linux suspend time. Bound the time to recheck
// BOOTTIME after resume using gRPC's event engine, independent of the actor
// scheduler's throttled catch-up. Only live finite calls have an armed alarm.
class TCallDeadline : public std::enable_shared_from_this<TCallDeadline> {
public:
    TCallDeadline(TMonotonic deadline, NYdbGrpc::IQueueClientContextPtr context)
        : Deadline(deadline), Context(std::move(context))
    {}

    void Check() {
        const auto now = TMonotonic::Now();
        if (now >= Deadline) {
            Context->Cancel();
            return;
        }
        const auto delay = Min(Deadline - now, TDuration::MilliSeconds(100));
        const auto wake = gpr_time_add(gpr_now(GPR_CLOCK_MONOTONIC),
            gpr_time_from_micros(delay.MicroSeconds(), GPR_TIMESPAN));
        // A short timer can fire while Set is still returning. Give each tick
        // its own alarm so it never rewrites the callback currently executing.
        std::lock_guard lock(Mutex);
        Alarm.emplace();
        Alarm->Set(wake, [weak = weak_from_this()](bool ok) {
            if (ok) {
                if (auto watch = weak.lock()) {
                    watch->Check();
                }
            }
        });
    }

private:
    const TMonotonic Deadline;
    const NYdbGrpc::IQueueClientContextPtr Context;
    std::mutex Mutex;
    std::optional<grpc::Alarm> Alarm;
};

std::shared_ptr<TCallDeadline> WatchDeadline(TMonotonic deadline, NYdbGrpc::IQueueClientContextPtr context) {
    auto watch = std::make_shared<TCallDeadline>(deadline, std::move(context));
    watch->Check();
    return watch;
}

namespace {

class TDeadlineCredentials final : public grpc::MetadataCredentialsPlugin {
public:
    explicit TDeadlineCredentials(TMonotonic deadline)
        : Deadline(deadline)
    {}

    bool IsBlocking() const override {
        return false;
    }

    grpc::Status GetMetadata(grpc::string_ref, grpc::string_ref, const grpc::AuthContext&,
            std::multimap<grpc::string, grpc::string>*) override {
        // gRPC requests initial metadata after resolution and subchannel selection.
        if (TMonotonic::Now() >= Deadline) {
            return {grpc::StatusCode::DEADLINE_EXCEEDED, "Request deadline exceeded before sending gRPC metadata"};
        }
        return grpc::Status::OK;
    }

private:
    const TMonotonic Deadline;
};

} // namespace

std::shared_ptr<grpc::CallCredentials> MakeDeadlineCredentials(TMonotonic deadline) {
    // The guard emits no credentials and also applies to plaintext channels.
    return grpc::experimental::MetadataCredentialsFromPlugin(
        std::make_unique<TDeadlineCredentials>(deadline), GRPC_SECURITY_NONE);
}

} // namespace NGrpcActorClient::NPrivate
