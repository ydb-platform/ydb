#pragma once
#include <ydb/services/sqs_topic/queue_url/utils.h>

namespace NKikimr::NSqsTopic {

    // GetQueueUrl writes an absolute topic name as is, so TopicPath may already start with the database.
    // A path outside the database is still joined to it, so it cannot leave the database the request
    // was authorized for.
    TString MakeFullTopicPath(const TRichQueueUrl& queueUrl);

    class TQueueUrlHolder {
    public:
        explicit TQueueUrlHolder(std::expected<TRichQueueUrl, TString> queueUrl);
        ~TQueueUrlHolder();

        std::expected<TString, TString> GetTopicPath() const;

        bool FormalValidQueueUrl() const;

    protected:
        std::expected<TRichQueueUrl, TString> QueueUrl_;
        TString FullTopicPath_;
    };
} // namespace NKikimr::NSqsTopic
