#include "grpc_request.h"

#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

namespace NYdbGrpc {

const char* GRPC_USER_AGENT_HEADER = "user-agent";

grpc::Status MakeGrpcStatus(grpc::StatusCode code, const TString& message, const TGrpcErrorDetails& details) {
    return grpc::Status(code, message, details.Serialize(code, message));
}

Ydb::Issue::IssueMessage TGrpcErrorDetails::MakeIssue(const TString& message) const {
    constexpr ui32 ErrorSeverity = 1;
    Ydb::Issue::IssueMessage issue;
    issue.set_issue_code(IssueCode.value_or(0));
    issue.set_severity(ErrorSeverity);
    issue.set_message(message);
    return issue;
}

TString TGrpcErrorDetails::Serialize(grpc::StatusCode code, const TString& message) const {
    if (!IssueCode && !MinimalRetryDelay) {
        return {};
    }

    google::rpc::Status status;
    status.set_code(code);
    status.set_message(message);
    if (MinimalRetryDelay) {
        google::rpc::RetryInfo retryInfo;
        auto* delay = retryInfo.mutable_retry_delay();
        delay->set_seconds(MinimalRetryDelay->Seconds());
        delay->set_nanos(MinimalRetryDelay->NanoSecondsOfSecond());
        status.add_details()->PackFrom(retryInfo);
    }
    if (IssueCode) {
        status.add_details()->PackFrom(MakeIssue(message));
    }
    return status.SerializeAsString();
}

class TStreamAdaptor: public IStreamAdaptor {
public:
    TStreamAdaptor()
        : StreamIsReady_(true)
    {}

    void Enqueue(std::function<void()>&& fn, bool urgent) override {
        with_lock(Mtx_) {
            if (!UrgentQueue_.empty() || !NormalQueue_.empty()) {
                Y_ABORT_UNLESS(!StreamIsReady_);
            }
            auto& queue = urgent ? UrgentQueue_ : NormalQueue_;
            if (StreamIsReady_ && queue.empty()) {
                StreamIsReady_ = false;
            } else {
                queue.push_back(std::move(fn));
                return;
            }
        }
        fn();
    }

    size_t ProcessNext() override {
        size_t left = 0;
        std::function<void()> fn;
        with_lock(Mtx_) {
            Y_ABORT_UNLESS(!StreamIsReady_);
            auto& queue = UrgentQueue_.empty() ? NormalQueue_ : UrgentQueue_;
            if (queue.empty()) {
                // Both queues are empty
                StreamIsReady_ = true;
            } else {
                fn = std::move(queue.front());
                queue.pop_front();
                left = UrgentQueue_.size() + NormalQueue_.size();
            }
        }
        if (fn)
            fn();
        return left;
    }
private:
    bool StreamIsReady_;
    TList<std::function<void()>> NormalQueue_;
    TList<std::function<void()>> UrgentQueue_;
    TMutex Mtx_;
};

IStreamAdaptor::TPtr CreateStreamAdaptor() {
    return std::make_unique<TStreamAdaptor>();
}

} // namespace NYdbGrpc
