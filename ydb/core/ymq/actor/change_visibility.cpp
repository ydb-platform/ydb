#include "action.h"
#include "error.h"
#include "log.h"
#include "params.h"

#include <ydb/core/persqueue/public/mlp/mlp.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/core/ymq/base/helpers.h>

#include <util/generic/map.h>

namespace NKikimr::NSQS {

class TChangeMessageVisibilityActor
    : public TActionActor<TChangeMessageVisibilityActor>
{
    enum class EChangeVisibilityStatus {
        OK,
        NotFound,
        NotInFly,
        Failed,
    };

public:
    TChangeMessageVisibilityActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, bool isBatch, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, isBatch ? EAction::ChangeMessageVisibilityBatch : EAction::ChangeMessageVisibility, std::move(cb))
        , IsBatch_(isBatch)
    {
    }

protected:
    void AppendEntry(const TChangeMessageVisibilityRequest& entry, TChangeMessageVisibilityResponse* resp, size_t requestIndexInBatch) {
        try {
            if (!entry.HasVisibilityTimeout()) {
                MakeError(resp, NErrors::MISSING_PARAMETER, "VisibilityTimeout was not provided.");
                return;
            }

            const TDuration newVisibilityTimeout = TDuration::Seconds(entry.GetVisibilityTimeout());
            if (newVisibilityTimeout > TLimits::MaxVisibilityTimeout) {
                MakeError(resp, NErrors::INVALID_PARAMETER_VALUE, "VisibilityTimeout parameter must be less than or equal to 12 hours.");
                return;
            }

            TReceipt receipt;
            if (!TryDecodeReceiptHandle(entry.GetReceiptHandle(), receipt)) {
                RLOG_SQS_WARN("Failed to decode receipt handle " << entry.GetReceiptHandle());
                MakeError(resp, NErrors::RECEIPT_HANDLE_IS_INVALID);
                return;
            }
            RLOG_SQS_DEBUG("Decoded receipt handle: " << receipt);
            if (receipt.GetSource() != TReceipt::Topic) {
                throw yexception() << "Invalid receipt handle source";
            }

            const NPQ::NMLP::TMessageId messageId(static_cast<ui32>(receipt.GetShard()), receipt.GetOffset());
            MLPEntries_.push_back({messageId, requestIndexInBatch});
            MLPRequest_.Messages.push_back(messageId);
            MLPRequest_.Deadlines.emplace_back(NowTimestamp_ + newVisibilityTimeout);
        } catch (...) {
            RLOG_SQS_WARN("Failed to process receipt handle " << entry.GetReceiptHandle() << ": " << CurrentExceptionMessage());
            MakeError(resp, NErrors::RECEIPT_HANDLE_IS_INVALID);
        }
    }

    void ProcessAnswer(TChangeMessageVisibilityResponse* resp, EChangeVisibilityStatus status) {
        switch (status) {
        case EChangeVisibilityStatus::OK:
            break;
        case EChangeVisibilityStatus::NotFound:
            MakeError(resp, NErrors::INVALID_PARAMETER_VALUE, "No such message.");
            break;
        case EChangeVisibilityStatus::NotInFly:
            MakeError(resp, NErrors::MESSAGE_NOT_INFLIGHT);
            break;
        case EChangeVisibilityStatus::Failed:
            MakeError(resp, NErrors::INTERNAL_FAILURE);
            break;
        }
    }

    bool DoValidate() override {
        if (IsBatch_) {
            if (BatchRequest().EntriesSize() == 0) {
                MakeError(Response_.MutableChangeMessageVisibilityBatch(), NErrors::EMPTY_BATCH_REQUEST);
                return false;
            } else if (BatchRequest().EntriesSize() > TLimits::MaxBatchSize) {
                MakeError(Response_.MutableChangeMessageVisibilityBatch(), NErrors::TOO_MANY_ENTRIES_IN_BATCH_REQUEST);
                return false;
            }
        }

        return true;
    }

    TError* MutableErrorDesc() override {
        return IsBatch_ ? Response_.MutableChangeMessageVisibilityBatch()->MutableError() : Response_.MutableChangeMessageVisibility()->MutableError();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);
        NowTimestamp_ = TActivationContext::Now();

        if (IsBatch_) {
            for (size_t i = 0, size = BatchRequest().EntriesSize(); i < size; ++i) {
                const auto& entry = BatchRequest().GetEntries(i);
                auto* response = Response_.MutableChangeMessageVisibilityBatch()->AddEntries();
                response->SetId(entry.GetId());
                AppendEntry(entry, response, i);
            }
        } else {
            AppendEntry(Request(), Response_.MutableChangeMessageVisibility(), 0);
        }

        if (!MLPRequest_.Messages.empty()) {
            MLPRequest_.DatabasePath = GetDatabaseName();
            MLPRequest_.TopicName = GetTopicName();
            MLPRequest_.Consumer = ConsumerName;
            Register(NPQ::NMLP::CreateMessageDeadlineChanger(SelfId(), std::move(MLPRequest_)));
            WaitingForChange_ = true;
        }

        if (!WaitingForChange_) {
            SendReplyAndDie();
        }
    }

    TString DoGetQueueName() const override {
        return IsBatch_ ? BatchRequest().GetQueueName() : Request().GetQueueName();
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup, HandleWakeup);
            hFunc(NPQ::NMLP::TEvChangeResponse, Handle);
        }
    }

    void Handle(NPQ::NMLP::TEvChangeResponse::TPtr& ev) {
        TMap<std::pair<ui32, ui64>, NPQ::NMLP::EOperationResult> results;
        if (ev->Get()->Status == Ydb::StatusIds::SUCCESS) {
            for (const auto& message : ev->Get()->Messages) {
                results.emplace(std::pair(message.MessageId.PartitionId, message.MessageId.Offset), message.Status);
            }
        }

        auto status = [&](const NPQ::NMLP::TMessageId& messageId) {
            const auto it = results.find(std::pair(messageId.PartitionId, messageId.Offset));
            if (it == results.end()) {
                return EChangeVisibilityStatus::Failed;
            }
            switch (it->second) {
                case NPQ::NMLP::EOperationResult::Success:
                    return EChangeVisibilityStatus::OK;
                case NPQ::NMLP::EOperationResult::NotFound:
                    return EChangeVisibilityStatus::NotFound;
                case NPQ::NMLP::EOperationResult::NotInFlight:
                    return EChangeVisibilityStatus::NotInFly;
                case NPQ::NMLP::EOperationResult::Failed:
                    return EChangeVisibilityStatus::Failed;
            }
            Y_UNREACHABLE();
        };

        for (const auto& [messageId, entryIndex] : MLPEntries_) {
            if (IsBatch_) {
                Y_ABORT_UNLESS(entryIndex < Response_.GetChangeMessageVisibilityBatch().EntriesSize());
                ProcessAnswer(Response_.MutableChangeMessageVisibilityBatch()->MutableEntries(entryIndex), status(messageId));
            } else {
                ProcessAnswer(Response_.MutableChangeMessageVisibility(), status(messageId));
            }
        }

        SendReplyAndDie();
    }

    const TChangeMessageVisibilityRequest& Request() const {
        return SourceSqsRequest_.GetChangeMessageVisibility();
    }

    const TChangeMessageVisibilityBatchRequest& BatchRequest() const {
        return SourceSqsRequest_.GetChangeMessageVisibilityBatch();
    }

private:
    const bool IsBatch_;
    bool WaitingForChange_ = false;
    NPQ::NMLP::TMessageDeadlineChangerSettings MLPRequest_;
    struct TMLPEntry {
        NPQ::NMLP::TMessageId MessageId;
        size_t EntryIndex;
    };
    std::vector<TMLPEntry> MLPEntries_;
    TInstant NowTimestamp_;
};

IActor* CreateChangeMessageVisibilityActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TChangeMessageVisibilityActor(sourceSqsRequest, false, std::move(cb));
}

IActor* CreateChangeMessageVisibilityBatchActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TChangeMessageVisibilityActor(sourceSqsRequest, true, std::move(cb));
}

} // namespace NKikimr::NSQS
