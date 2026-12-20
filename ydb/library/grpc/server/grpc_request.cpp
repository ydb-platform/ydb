#include "grpc_request.h"

#include <ydb/public/api/protos/ydb_issue_message.pb.h>

#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

namespace NYdbGrpc {

const char* GRPC_USER_AGENT_HEADER = "user-agent";

TString MakeResourceExhaustedRetryDetails(const TString& message, NYql::TIssuesIds::EIssueCode issueCode) {
    google::rpc::RetryInfo retryInfo;
    retryInfo.mutable_retry_delay()->set_seconds(1);

    Ydb::Issue::IssueMessage issue;
    issue.set_issue_code(issueCode);
    issue.set_severity(NYql::TSeverityIds::S_ERROR);
    issue.set_message(message);

    google::rpc::Status status;
    status.set_code(grpc::StatusCode::RESOURCE_EXHAUSTED);
    status.set_message(message);
    status.add_details()->PackFrom(retryInfo);
    status.add_details()->PackFrom(issue);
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
