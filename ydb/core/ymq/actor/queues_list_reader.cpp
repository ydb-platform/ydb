#include "queues_list_reader.h"
#include <ydb/core/ymq/actor/cfg/cfg.h>
#include "executor.h"
#include "events.h"
#include "yql_result.h"

namespace NKikimr::NSQS {

TQueuesListReader::TQueuesListReader(const TIntrusivePtr<TTransactionCounters>& transactionCounters)
    : TActor(&TQueuesListReader::StateFunc)
    , TransactionCounters(transactionCounters)
{
}

TQueuesListReader::~TQueuesListReader() {
}

STATEFN(TQueuesListReader::StateFunc) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvReadQueuesList, HandleReadQueuesList);
        hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
    default:
        LOG_SQS_ERROR("Unknown type of event came to SQS user settings reader actor: " << ev->Type << " (" << ev->GetTypeName() << "), sender: " << ev->Sender);
    }
}

void TQueuesListReader::HandleReadQueuesList(TSqsEvents::TEvReadQueuesList::TPtr& ev) {
    Recipients.insert(ev->Sender);

    if (!ListingQueues) {
        ListingQueues = true;
        Result = MakeHolder<TSqsEvents::TEvQueuesList>();
        CurrentUser = TString();
        CurrentQueue = TString();
        NextRequest();
    }
}

void TQueuesListReader::HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    ev->Get()->Call();
}

void TQueuesListReader::NextRequest() {
    TExecutorBuilder(SelfId(), "")
        .QueryId(GET_QUEUES_LIST_ID)
        .RetryOnTimeout()
        .OnExecuted([this](const NKqp::TEvKqp::TEvQueryResponse& ev) { OnQueuesList(ev.Record); })
        .Counters(TransactionCounters)
        .Params()
            .Utf8("FROM_USER", CurrentUser)
            .Utf8("FROM_QUEUE", CurrentQueue)
            .Uint64("BATCH_SIZE", YqlReadBatchSize(Cfg().GetQueuesListReadBatchSize()))
        .ParentBuilder().Start();
}

void TQueuesListReader::OnQueuesList(const NKikimrKqp::TEvQueryResponse& record) {
    LOG_SQS_TRACE("Handle queues list: " << record);
    if (record.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
        auto parser = YqlResultSet(record);
        const bool cloudMode = Cfg().GetYandexCloudMode();
        TString lastUser;
        TString lastQueue;
        size_t rows = 0;
        while (parser.TryNextRow()) {
            ++rows;
            TString user = parser.ColumnParser("Account").GetOptionalUtf8().value_or("");
            TString queue = parser.ColumnParser("QueueName").GetOptionalUtf8().value_or("");
            lastUser = user;
            lastQueue = queue;

            const ui64 state = parser.ColumnParser("QueueState").GetOptionalUint64().value_or(0);
            if (state != 1 && state != 3) { // not finished queue creation
                continue;
            }

            auto leaderTabletId = parser.ColumnParser("MasterTabletId").GetOptionalUint64();
            if (!leaderTabletId) {
                LOG_SQS_ERROR("Queue [" << user << "/" << queue << "] without leader tablet id detected");
                continue;
            }

            Result->SortedQueues.emplace_back();
            auto& rec = Result->SortedQueues.back();
            rec.UserName = std::move(user);
            rec.QueueName = std::move(queue);
            rec.LeaderTabletId = *leaderTabletId;
            if (cloudMode) {
                rec.CustomName = parser.ColumnParser("CustomQueueName").GetOptionalUtf8().value_or("");
            } else {
                rec.CustomName = rec.QueueName;
            }
            if (auto version = parser.ColumnParser("Version").GetOptionalUint64()) {
                rec.Version = *version;
            }
            if (auto tablesFormat = parser.ColumnParser("TablesFormat").GetOptionalUint32()) {
                rec.TablesFormat = *tablesFormat;
            }
            rec.FolderId = parser.ColumnParser("FolderId").GetOptionalUtf8().value_or("");
            rec.ShardsCount = parser.ColumnParser("Shards").GetOptionalUint64().value_or(0);
            rec.DlqName = parser.ColumnParser("DlqName").GetOptionalUtf8().value_or("");
            rec.CreatedTimestamp = TInstant::MilliSeconds(parser.ColumnParser("CreatedTimestamp").GetOptionalUint64().value_or(0));
            rec.IsFifo = parser.ColumnParser("FifoQueue").GetOptionalBool().value_or(false);
            // TopicCreated may be missing for queues created by older versions.
            if (auto topicCreated = parser.ColumnParser("TopicCreated").GetOptionalBool()) {
                rec.TopicCreated = *topicCreated;
            }
        }

        const ui64 batchSize = YqlReadBatchSize(Cfg().GetQueuesListReadBatchSize());
        const bool truncated = YqlResultTruncated(record) || rows == batchSize;
        if (rows == 0) {
            std::sort(Result->SortedQueues.begin(), Result->SortedQueues.end()); // If .Queues table consists of many shards, result is possibly not sorted.
            Success();
        } else if (truncated) {
            if (lastUser == CurrentUser && lastQueue == CurrentQueue) {
                LOG_SQS_ERROR("Queues list scan cursor did not advance");
                Fail();
                return;
            }
            CurrentUser = lastUser;
            CurrentQueue = lastQueue;
            NextRequest();
        } else {
            std::sort(Result->SortedQueues.begin(), Result->SortedQueues.end()); // If .Queues table consists of many shards, result is possibly not sorted.
            Success();
        }
    } else {
        LOG_SQS_WARN("Get queues list request failed: " << record);
        Fail();
    }
}

void TQueuesListReader::Success() {
    if (Recipients.size() == 1) {
        Send(*Recipients.begin(), std::move(Result));
    } else {
        for (const auto& recipientId : Recipients) {
            auto result = MakeHolder<TSqsEvents::TEvQueuesList>();
            result->SortedQueues = Result->SortedQueues;
            result->Success = Result->Success;
            Send(recipientId, result.Release());
        }
    }

    Recipients.clear();

    ListingQueues = false;
}

void TQueuesListReader::Fail() {
    for (const auto& recipientId : Recipients) {
        Send(recipientId, new TSqsEvents::TEvQueuesList(false));
    }

    Recipients.clear();

    ListingQueues = false;
}

} // namespace NKikimr::NSQS
