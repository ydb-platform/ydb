#include "queue_url_holder.h"
#include <ydb/core/base/path.h>

namespace NKikimr::NSqsTopic {
    TString MakeFullTopicPath(const TRichQueueUrl& queueUrl) {
        if (queueUrl.TopicPath.StartsWith(CanonizePath(queueUrl.Database) + "/")) {
            return CanonizePath(queueUrl.TopicPath);
        }
        return CanonizePath(NKikimr::JoinPath({queueUrl.Database, queueUrl.TopicPath}));
    }

    TQueueUrlHolder::TQueueUrlHolder(std::expected<TRichQueueUrl, TString> queueUrl)
        : QueueUrl_(std::move(queueUrl))
    {
        if (FormalValidQueueUrl()) {
            FullTopicPath_ = MakeFullTopicPath(*QueueUrl_);
        }
    }

    TQueueUrlHolder::~TQueueUrlHolder() = default;
    std::expected<TString, TString> TQueueUrlHolder::GetTopicPath() const {
        return QueueUrl_.transform([](const TRichQueueUrl& r) { return r.TopicPath; });
    }

    bool TQueueUrlHolder::FormalValidQueueUrl() const {
        return QueueUrl_.has_value() && !QueueUrl_.value().TopicPath.empty();
    }

} // namespace NKikimr::NSqsTopic
