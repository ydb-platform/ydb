#pragma once

#include <ydb/core/ymq/base/queue_path.h>

#include <ydb/core/ymq/queues/fifo/queries.h>
#include <ydb/core/ymq/queues/std/queries.h>

#include <ydb/library/yverify_stream/yverify_stream.h>

#include <util/string/builder.h>
#include <util/string/printf.h>

namespace NKikimr::NSQS {

class TDbQueriesMaker {
public:
    TDbQueriesMaker(
        const TString& root,
        const TString& userName,
        const TString& queueName,
        ui64 queueVersion,
        bool isFifo,
        ui32 tablesFormat
    )
        : Root_(root)
        , QueueName_(queueName)
        , TablesFormat_(tablesFormat)
        , IsFifo_(isFifo)
    {
        if (tablesFormat == 1) {
            QueueTablesFolder_ = TStringBuilder() << Root_ << "/" << (IsFifo_ ? ".FIFO" : ".STD");
        } else {
            TQueuePath path(Root_, userName, queueName, queueVersion);
            QueueTablesFolder_ = path.GetVersionedQueuePath();
        }
    }

    TString operator() (EQueryId id) const;
    TString GetMatchQueueAttributesQuery() const;

private:
    const char* GetAttrKeys() const {
        return TablesFormat_ == 1
            ? "QueueIdNumberHash = $QUEUE_ID_NUMBER_HASH AND QueueIdNumber = $QUEUE_ID_NUMBER"
            : "State = 0";
    }

    const char* GetQueryById(EQueryId id) const {
        const char* query = IsFifo_ ? GetFifoQueryById(id) : GetStdQueryById(id);
        Y_VERIFY_S(query, "unknown query id " << id << " fifo=" << IsFifo_);
        return query;
    }

    TString FillQuery(const char* query) const;

private:
    TString Root_;
    TString QueueTablesFolder_;
    TString QueueName_;
    ui32 TablesFormat_;
    bool IsFifo_;
};

} // namespace NKikimr::NSQS
