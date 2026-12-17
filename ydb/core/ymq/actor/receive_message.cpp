#include "action.h"
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/ymq/actor/cfg/cfg.h>
#include "error.h"
#include "executor.h"
#include "log.h"
#include "params.h"

#include "topic_pqrb_metrics.h"

#include <ydb/core/persqueue/public/mlp/mlp.h>
#include <ydb/core/ymq/attributes/attributes.h>
#include <ydb/core/ymq/attributes/attributes_md5.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/core/ymq/base/helpers.h>
#include <ydb/core/ymq/base/utils.h>
#include <ydb/core/ymq/proto/records.pb.h>
#include <ydb/public/lib/value/value.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/monlib/metrics/histogram_collector.h>

using NKikimr::NClient::TValue;

namespace NKikimr::NSQS {

class TReceiveMessageActor
    : public TActionActor<TReceiveMessageActor>
{
public:
    static constexpr bool NeedQueueAttributes() {
        return true;
    }

    TReceiveMessageActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::ReceiveMessage, std::move(cb))
    {
    }

private:
    TDuration GetVisibilityTimeout() const {
        if (Request().HasVisibilityTimeout()) {
            return TDuration::Seconds(Request().GetVisibilityTimeout());
        } else {
            return QueueAttributes_->VisibilityTimeout;
        }
    }

    TInstant WaitDeadline() const {
        return StartTs_ + WaitTime_;
    }

    bool MaybeScheduleWait() {
        const TInstant waitDeadline = WaitDeadline();
        const TInstant now = TActivationContext::Now();
        const TDuration timeLeft = now < waitDeadline ? waitDeadline - now : TDuration::Zero();
        if (timeLeft >= TDuration::MilliSeconds(Cfg().GetMinTimeLeftForReceiveMessageWaitMs())) {
            const TDuration waitStep = Min(TDuration::Seconds(1), waitDeadline - now);
            this->Schedule(waitStep, new TEvWakeup());
            TotalWaitDuration_ += waitStep;
            RLOG_SQS_DEBUG("Schedule wait for " << waitStep.MilliSeconds() << "ms");
            Retried_ = true;
            return true;
        } else {
            return false;
        }
    }

    bool DoValidate() override {
        if (!GetQueueName()) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::MISSING_PARAMETER, "No QueueName parameter.");
            return false;
        }

        const auto& cfg = Cfg();

        if (Request().GetWaitTimeSeconds()
            && cfg.GetMaxWaitTimeoutMs()
            && TDuration::Seconds(Request().GetWaitTimeSeconds()) > TDuration::MilliSeconds(cfg.GetMaxWaitTimeoutMs())) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::INVALID_PARAMETER_VALUE,
                      TStringBuilder() << "WaitTimeSeconds parameter must be less than or equal to "
                           << TDuration::MilliSeconds(cfg.GetMaxWaitTimeoutMs()).Seconds() << " seconds.");
            return false;
        }

        if (Request().GetMaxNumberOfMessages() > cfg.GetMaxNumberOfReceiveMessages()) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::INVALID_PARAMETER_VALUE,
                      TStringBuilder() << "MaxNumberOfMessages parameter must be between 1 and " << cfg.GetMaxNumberOfReceiveMessages()
                           << ", if provided.");
            return false;
        }

        if (Request().HasVisibilityTimeout() && TDuration::Seconds(Request().GetVisibilityTimeout()) > TLimits::MaxVisibilityTimeout) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::INVALID_PARAMETER_VALUE, "VisibilityTimeout parameter must be less than or equal to 12 hours.");
            return false;
        }

        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutableReceiveMessage()->MutableError();
    }

    void InitParams() {
        if (ParamsAreInited_) {
            return;
        }
        ParamsAreInited_ = true;

        if (Request().HasWaitTimeSeconds()) {
            WaitTime_ = TDuration::Seconds(Request().GetWaitTimeSeconds());
        } else {
            WaitTime_ = QueueAttributes_->ReceiveMessageWaitTime;
        }

        if (IsFifoQueue()) {
            if (Request().GetReceiveRequestAttemptId()) {
                ReceiveAttemptId_ = Request().GetReceiveRequestAttemptId();
            } else {
                ReceiveAttemptId_ = CreateGuidAsString();
            }
        }

        MaxMessagesCount_ = ClampVal(static_cast<size_t>(Request().GetMaxNumberOfMessages()), TLimits::MinBatchSize, TLimits::MaxBatchSize);
    }

    void DoAction() override {
        Become(&TThis::StateFunc);
        Y_ABORT_UNLESS(QueueAttributes_.Defined());

        InitParams();

        if (!FeatureFlags_.EnableSQSMigrationFinished_ || !IsTopicCreated()) {
            auto receiveRequest = MakeHolder<TSqsEvents::TEvReceiveMessageBatch>();
            receiveRequest->RequestId = RequestId_;
            receiveRequest->MaxMessagesCount = MaxMessagesCount_;
            receiveRequest->ReceiveAttemptId = ReceiveAttemptId_;
            receiveRequest->VisibilityTimeout = GetVisibilityTimeout();
            if (WaitTime_ && !FeatureFlags_.EnableSQSMigrationCompatibility_) {
                receiveRequest->WaitDeadline = WaitDeadline();
            }

            Send(QueueLeader_, std::move(receiveRequest));
        } else {
            DoActionTopicImplementation();
        }
    }

    TString DoGetQueueName() const override {
        return Request().GetQueueName();
    }

    void DoFinish() override {
        if (!Retried_) {
            const TDuration duration = GetRequestDuration();
            this->Send(
                QueueLeader_,
                new TSqsEvents::TEvLocalCounterChanged(
                    TSqsEvents::TEvLocalCounterChanged::ECounterType::ReceiveMessageImmediateDuration,
                    duration.MilliSeconds()
                )
            );
        }
    }

    void DoActionTopicImplementation() {
        NPQ::NMLP::TReaderSettings settings = {
            .DatabasePath = GetDatabaseName(),
            .TopicName = GetTopicName(),
            .Consumer = ConsumerName,
            .WaitTime = WaitTime_,
            .ProcessingTimeout = GetVisibilityTimeout(),
            .MaxNumberOfMessage = static_cast<ui32>(MaxMessagesCount_),
            .SkipMessageGroups = std::move(LockedMessageGroups_),
        };
        // Only client-supplied receive-request-attempt-id enables replay semantics; an
        // auto-generated id would be unique per request and never replayed.
        if (IsFifoQueue() && Request().GetReceiveRequestAttemptId()) {
            settings.ReceiveAttemptId = Request().GetReceiveRequestAttemptId();
        }
        Register(NPQ::NMLP::CreateReader(SelfId(), std::move(settings)));
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup, HandleWakeup);
            hFunc(NPQ::NMLP::TEvReadResponse, Handle);
            hFunc(TSqsEvents::TEvGetMessageGroupsResponse, Handle);
            hFunc(TSqsEvents::TEvReceiveMessageBatchResponse, HandleReceiveMessageBatchResponse);
        }
    }

    void HandleReceiveMessageBatchResponse(TSqsEvents::TEvReceiveMessageBatchResponse::TPtr& ev) {
        if (ev->Get()->Retried) {
            Retried_ = true;
        }

        if (ev->Get()->Failed) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::INTERNAL_FAILURE);
        } else if (ev->Get()->OverLimit) {
            MakeError(Response_.MutableReceiveMessage(), NErrors::OVER_LIMIT);
        } else {
            if (ev->Get()->Messages.empty()) {
                // Fall through to the topic path only when the migration topic exists.
                // Otherwise Compatibility with TopicCreated=false would hit a missing topic
                // and surface as an error instead of an empty AWS-compatible receive.
                if (FeatureFlags_.EnableSQSMigrationCompatibility_ && IsTopicCreated()) {
                    if (FeatureFlags_.EnableSQSMigrationFinished_ || !IsFifo_) {
                        return DoActionTopicImplementation();
                    } else {
                        Send(QueueLeader_, new TSqsEvents::TEvGetMessageGroups(RequestId_));
                        return;
                    }
                }
                if (MaybeScheduleWait()) {
                    return;
                } else {
                    this->Send(
                        QueueLeader_,
                        new TSqsEvents::TEvLocalCounterChanged(
                            TSqsEvents::TEvLocalCounterChanged:: ECounterType::ReceiveMessageEmptyCount,
                            1
                        )
                    );
                }
            }

            for (auto& message : ev->Get()->Messages) {
                auto* item = Response_.MutableReceiveMessage()->AddMessages();
                item->SetApproximateFirstReceiveTimestamp(message.FirstReceiveTimestamp.MilliSeconds());
                item->SetApproximateReceiveCount(message.ReceiveCount);
                item->SetMessageId(message.MessageId);
                item->SetData(message.Data);
                item->SetMD5OfMessageBody(MD5::Calc(message.Data));
                item->SetReceiptHandle(EncodeReceiptHandle(message.ReceiptHandle));
                RLOG_SQS_DEBUG("Encoded receipt handle: " << message.ReceiptHandle);
                item->SetSentTimestamp(message.SentTimestamp.MilliSeconds());
                if (message.SenderId) {
                    item->SetSenderId(message.SenderId);
                }

                if (message.MessageAttributes) {
                    TMessageAttributeList attrs;
                    if (attrs.ParseFromString(message.MessageAttributes)) {
                        for (auto& a : *attrs.MutableAttributes()) {
                            item->AddMessageAttributes()->Swap(&a);
                        }
                    }
                    if (item->MessageAttributesSize() > 0) {
                        const TString md5 = CalcMD5OfMessageAttributes(item->GetMessageAttributes());
                        item->SetMD5OfMessageAttributes(md5);
                    }
                }

                if (IsFifoQueue()) {
                    item->SetMessageDeduplicationId(message.MessageDeduplicationId);
                    item->SetMessageGroupId(message.MessageGroupId);
                    item->SetSequenceNumber(message.SequenceNumber);
                }
            }
        }
        SendReplyAndDie();
    }

    void Handle(TSqsEvents::TEvGetMessageGroupsResponse::TPtr& ev) {
        auto status = ev->Get()->StatusCode;
        if (status == Ydb::StatusIds::SUCCESS) {
            LockedMessageGroups_ = std::move(ev->Get()->MessageGroups);
            DoActionTopicImplementation();
        } else if (status == Ydb::StatusIds::OVERLOADED) {
            // a lot of messages. do not fetch from topic
            SendReplyAndDie();
        } else {
            MakeError(Response_.MutableReceiveMessage(), NErrors::INTERNAL_FAILURE);
            SendReplyAndDie();
        }
    }

    void Handle(NPQ::NMLP::TEvReadResponse::TPtr& ev) {
        if (ev->Get()->WaitDuration) {
            TotalWaitDuration_ += ev->Get()->WaitDuration;
            Retried_ = true;
        }
        const auto status = ev->Get()->Status;
        if (status != Ydb::StatusIds::SUCCESS) {
            if (status == Ydb::StatusIds::SCHEME_ERROR) {
                // The topic (and therefore the queue) no longer exists: the queue is being
                // deleted or recreated. Match AWS SQS / GetQueueAttributes and report
                // NonExistentQueue without leaking the internal topic path.
                MakeError(Response_.MutableReceiveMessage(), NErrors::NON_EXISTENT_QUEUE);
            } else {
                MakeError(Response_.MutableReceiveMessage(), NErrors::INTERNAL_FAILURE, ev->Get()->ErrorDescription);
            }
        } else {
            auto&& messages = ev->Get()->Messages;
            if (messages.empty()) {
                if (QueueCounters_ && !ShouldReportTopicActionMetricsToPqrb()) {
                    INC_COUNTER_COUPLE(QueueCounters_, ReceiveMessage_EmptyCount, empty_receive_attempts_count_per_second);
                }
                ReportTopicReceiveMetricsToPqrb(ev->Get()->BalancerTabletId, 0, 0, 1);
            } else {
                ui64 bytesRead = 0;
                const TInstant now = TActivationContext::Now();
                for (auto&& message : messages) {
                    bytesRead += message.Data.size();
                    if (QueueCounters_ && !ShouldReportTopicActionMetricsToPqrb()) {
                        const ui32 receiveCount = message.ApproximateReceiveCount ? message.ApproximateReceiveCount.value() : 1;
                        COLLECT_HISTOGRAM_COUNTER(QueueCounters_, MessageReceiveAttempts, receiveCount);
                        COLLECT_HISTOGRAM_COUNTER(QueueCounters_, receive_attempts_count_rate, receiveCount);

                        const TDuration messageResideDuration = now - message.SentTimestamp;
                        COLLECT_HISTOGRAM_COUNTER(QueueCounters_, MessageReside_Duration, messageResideDuration.MilliSeconds());
                        COLLECT_HISTOGRAM_COUNTER(QueueCounters_, reside_duration_milliseconds, messageResideDuration.MilliSeconds());
                    }

                    auto* item = Response_.MutableReceiveMessage()->AddMessages();
                    if (message.ApproximateFirstReceiveTimestamp) {
                        item->SetApproximateFirstReceiveTimestamp(message.ApproximateFirstReceiveTimestamp->MilliSeconds());
                    }
                    if (message.ApproximateReceiveCount) {
                        item->SetApproximateReceiveCount(message.ApproximateReceiveCount.value());
                    }
                    item->SetMessageId(ToMessageId(message.MessageId, ev->Get()->TopicSchemeshardId, ev->Get()->TopicPathId));
                    item->SetMD5OfMessageBody(MD5::Calc(message.Data));
                    item->SetData(std::move(message.Data));

                    TReceipt receipt;
                    receipt.SetSource(NSQS::TReceipt::Topic);
                    receipt.SetOffset(message.MessageId.Offset);
                    receipt.SetShard(message.MessageId.PartitionId);
                    item->SetReceiptHandle(EncodeReceiptHandle(receipt));

                    item->SetSentTimestamp(message.SentTimestamp.MilliSeconds());

                    if (auto it = message.Attributes.find("sender_id"); it != message.Attributes.end()) {
                        item->SetSenderId(std::move(it->second));
                    }

                    Ydb::Ymq::V1::Message ymqMessage;
                    if (NSQS::DeserializeUserAttributes(ymqMessage, message.Attributes)) {
                        if (ymqMessage.message_attributes_size() > 0) {
                            item->SetMD5OfMessageAttributes(ymqMessage.m_d_5_of_message_attributes());
                            for (auto&& [name, v] : ymqMessage.message_attributes()) {
                                auto* value = item->AddMessageAttributes();
                                value->SetName(std::move(name));
                                if (auto&& d = v.string_value()) {
                                    value->SetStringValue(std::move(d));
                                } else if (auto&& d = v.binary_value()) {
                                    value->SetBinaryValue(std::move(d));
                                } else {
                                    continue;
                                }
                                value->SetDataType(std::move(v.data_type()));
                            }
                        }
                    } else {
                        RLOG_SQS_WARN("Unable to deserialize message attributes");
                    }

                    if (!message.MessageGroupId.empty()) {
                        item->SetMessageGroupId(message.MessageGroupId);
                    }

                    if (IsFifoQueue()) {
                        if (!message.MessageDeduplicationId.empty()) {
                            item->SetMessageDeduplicationId(message.MessageDeduplicationId);
                        }
                        item->SetSequenceNumber(message.MessageId.Offset);
                    }
                }

                if (QueueCounters_ && !ShouldReportTopicActionMetricsToPqrb()) {
                    ADD_COUNTER_COUPLE(QueueCounters_, ReceiveMessage_Count, received_count_per_second, messages.size());
                    ADD_COUNTER_COUPLE(QueueCounters_, ReceiveMessage_BytesRead, received_bytes_per_second, bytesRead);
                }
                ReportTopicReceiveMetricsToPqrb(ev->Get()->BalancerTabletId, messages.size(), bytesRead, 0);
            }
        }
        SetBalancerTabletId(ev->Get()->BalancerTabletId);
        SendReplyAndDie();
    }

    void ReportTopicReceiveMetricsToPqrb(
        ui64 balancerTabletId,
        ui64 receivedCount,
        ui64 bytesRead,
        ui64 emptyCount
    ) {
        NKikimrPQ::TEvTopicSqsActionMetrics metrics;
        auto* receive = metrics.MutableReceiveMessage();
        if (receivedCount > 0) {
            receive->SetReceiveMessageCount(receivedCount);
            receive->SetReceiveMessageBytesRead(bytesRead);
        }
        if (emptyCount > 0) {
            receive->SetReceiveMessageEmptyCount(emptyCount);
        }
        SendTopicPqrbMetrics(balancerTabletId, GetDatabaseName(), GetTopicName(), metrics);
    }

    bool HandleWakeup(TEvWakeup::TPtr& ev) override {
        if (!TActionActor::HandleWakeup(ev)) {
            DoAction();
        }
        return true;
    }

    TDuration GetRequestWaitDuration() const override {
        return TotalWaitDuration_;
    }

    TString DumpState() override {
        TStringBuilder ret;
        ret << TActionActor::DumpState()
            << " Retried: " << Retried_
            << " WaitTime: " << WaitTime_
            << " ParamsAreInited: " << ParamsAreInited_
            << " MaxMessagesCount: " << MaxMessagesCount_
            << " TotalWaitDuration: " << TotalWaitDuration_
            << " ReceiveAttemptId: " << ReceiveAttemptId_;
        return std::move(ret);
    }

    const TReceiveMessageRequest& Request() const {
        return SourceSqsRequest_.GetReceiveMessage();
    }

private:
    TString ReceiveAttemptId_;
    bool Retried_ = false;
    TDuration WaitTime_ = TDuration::Zero();
    bool ParamsAreInited_ = false;
    size_t MaxMessagesCount_ = 0;
    TDuration TotalWaitDuration_;

    std::vector<TString> LockedMessageGroups_;
};

IActor* CreateReceiveMessageActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TReceiveMessageActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
