#pragma once

#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NKikimr::NSQS {

struct TTopicParams {
    // SQS MessageRetentionPeriod, in seconds. Stored on the consumer, not as topic retention.
    ui64 MessageRetentionPeriod = 0;
    bool HasContentBasedDeduplication = false;
    bool ContentBasedDeduplication = false;
    ui64 DefaultDelayMessageTimeMs = 0;
    TMaybe<ui64> DefaultProcessingTimeoutSeconds; // Zero is a valid value, it differs from the default of the topic.
    ui64 DefaultReceiveMessageWaitTimeMs = 0;
    ui64 ReadRequestAttemptIdPeriodMs = 0;
    ui64 MaxReceiveCount = 0;
    TString RedriveTargetQueueName;
    TString QueueName;
    TString AccountName;
    TString CloudId;
    TString FolderId;
};

Ydb::Topic::CreateTopicRequest BuildCreateTopicTx(
    const TString& queuePath,
    const TString& versionName,
    bool isFifo,
    const TTopicParams& params
);

} // namespace NKikimr::NSQS
