#pragma once

#include <ydb/core/protos/counters_columnshard.pb.h>
#include <ydb/core/protos/counters_datashard.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>

namespace NKikimr::NColumnShard {

class TTabletCountersHandle {
private:
    TTabletCountersBase& TabletCounters;

public:
    TTabletCountersHandle(TTabletCountersBase& stats)
        : TabletCounters(stats)
    {
    }

    void SetCounter(NColumnShard::ESimpleCounters counter, ui64 num) const {
        TabletCounters.Simple()[counter].Set(num);
    }

    void IncCounter(NColumnShard::ECumulativeCounters counter, ui64 num = 1) const {
        TabletCounters.Cumulative()[counter].Increment(num);
    }

    void IncCounter(NColumnShard::EPercentileCounters counter, const TDuration& latency) const {
        TabletCounters.Percentile()[counter].IncrementFor(latency.MicroSeconds());
    }

    void IncCounter(NDataShard::ESimpleCounters counter, ui64 num = 1) const {
        TabletCounters.Simple()[counter].Add(num);
    }

    void IncCounter(NDataShard::ECumulativeCounters counter, ui64 num = 1) const {
        TabletCounters.Cumulative()[counter].Increment(num);
    }

    void IncCounter(NDataShard::EPercentileCounters counter, ui64 num) const {
        TabletCounters.Percentile()[counter].IncrementFor(num);
    }

    void IncCounter(NDataShard::EPercentileCounters counter, const TDuration& latency) const {
        TabletCounters.Percentile()[counter].IncrementFor(latency.MilliSeconds());
    }

    ui64 GetValue(NColumnShard::ESimpleCounters counter) const {
        return TabletCounters.Simple()[counter].Get();
    }

    ui64 GetValue(NColumnShard::ECumulativeCounters counter) const {
        return TabletCounters.Cumulative()[counter].Get();
    }

    const TTabletPercentileCounter& GetValue(NColumnShard::EPercentileCounters counter) const {
        return TabletCounters.Percentile()[counter];
    }

    ui64 GetValue(NDataShard::ESimpleCounters counter) const {
        return TabletCounters.Simple()[counter].Get();
    }

    ui64 GetValue(NDataShard::ECumulativeCounters counter) const {
        return TabletCounters.Cumulative()[counter].Get();
    }

    const TTabletPercentileCounter& GetCounter(NDataShard::EPercentileCounters counter) const {
        return TabletCounters.Percentile()[counter];
    }

    void OnNoTxEnqueued() const {
        TabletCounters.Simple()[COUNTER_NO_TX_WAITING_COMMIT_BATCHES].Add(1);
    }

    void OnNoTxCommittedImmediately(ui64 requests) const {
        IncCounter(COUNTER_NO_TX_COMMITTED_IMMEDIATELY_BATCHES);
        IncCounter(COUNTER_NO_TX_COMMITTED_REQUESTS, requests);
    }

    void OnQueuedNoTxFinished(ui64 requests, TDuration latency, bool aborted) const {
        TabletCounters.Simple()[COUNTER_NO_TX_WAITING_COMMIT_BATCHES].Sub(1);
        if (!GetValue(COUNTER_NO_TX_WAITING_COMMIT_BATCHES)) {
            SetCounter(COUNTER_NO_TX_OLDEST_COMMIT_WAIT_MS, 0);
        }
        IncCounter(COUNTER_NO_TX_ENQUEUE_TO_COMPLETION, latency);
        if (aborted) {
            IncCounter(COUNTER_NO_TX_ABORTED_FROM_QUEUE_BATCHES);
        } else {
            IncCounter(COUNTER_NO_TX_COMMITTED_FROM_QUEUE_BATCHES);
            IncCounter(COUNTER_NO_TX_COMMITTED_REQUESTS, requests);
        }
    }

    void OnNoTxRepliesDelayed(ui64 requests) const {
        TabletCounters.Simple()[COUNTER_NO_TX_WAITING_REPLY_REQUESTS].Add(requests);
    }

    void OnDelayedNoTxRepliesSent(ui64 requests, TDuration delay) const {
        TabletCounters.Simple()[COUNTER_NO_TX_WAITING_REPLY_REQUESTS].Sub(requests);
        if (!GetValue(COUNTER_NO_TX_WAITING_REPLY_REQUESTS)) {
            SetCounter(COUNTER_NO_TX_OLDEST_REPLY_WAIT_MS, 0);
        }
        IncCounter(COUNTER_NO_TX_REPLY_DELAY, delay);
    }

    void OnWriteSuccess(const ui64 blobsWritten, const ui64 bytesWritten) const {
        IncCounter(NColumnShard::COUNTER_OPERATIONS_BLOBS_WRITTEN, blobsWritten);
        IncCounter(NColumnShard::COUNTER_OPERATIONS_BYTES_WRITTEN, bytesWritten);
        IncCounter(NColumnShard::COUNTER_WRITE_SUCCESS);
    }

    void OnBulkWriteSuccess(const ui64 blobsWritten, const ui64 bytesWritten) const {
        IncCounter(NColumnShard::COUNTER_OPERATIONS_BLOBS_WRITTEN, blobsWritten);
        IncCounter(NColumnShard::COUNTER_OPERATIONS_BULK_BYTES_WRITTEN, bytesWritten);
        IncCounter(NColumnShard::COUNTER_WRITE_SUCCESS);
    }

    void OnWriteFailure() const {
        IncCounter(NColumnShard::COUNTER_WRITE_FAIL);
    }

    void OnScanStarted(const NOlap::TSelectInfo::TStats& countersDelta) const {
        IncCounter(NColumnShard::COUNTER_READ_INDEX_PORTIONS, countersDelta.Portions);
        IncCounter(NColumnShard::COUNTER_READ_INDEX_BLOBS, countersDelta.Blobs);
        IncCounter(NColumnShard::COUNTER_READ_INDEX_ROWS, countersDelta.Rows);
        IncCounter(NColumnShard::COUNTER_READ_INDEX_BYTES, countersDelta.Bytes);
    }

    void OnCompactionWriteIndexCompleted(bool success, const ui64 blobsWritten, const ui64 bytesWritten) const {
        IncCounter(success ? NColumnShard::COUNTER_SPLIT_COMPACTION_SUCCESS : NColumnShard::COUNTER_SPLIT_COMPACTION_FAIL);
        IncCounter(NColumnShard::COUNTER_SPLIT_COMPACTION_BLOBS_WRITTEN, blobsWritten);
        IncCounter(NColumnShard::COUNTER_SPLIT_COMPACTION_BYTES_WRITTEN, bytesWritten);
    }

    void OnWritePutBlobsSuccess(const ui64 rowsWritten, const bool isDelete) const {
        IncCounter(isDelete ? COUNTER_OPERATIONS_ROWS_DELETED : COUNTER_OPERATIONS_ROWS_WRITTEN, rowsWritten);
    }

    void OnWritePutBulkBlobsSuccess(const ui64 rowsWritten, const bool isDelete) const {
        IncCounter(isDelete ? COUNTER_OPERATIONS_ROWS_DELETED : COUNTER_OPERATIONS_BULK_ROWS_WRITTEN, rowsWritten);
    }

    void OnDropPortionEvent(const ui64 rawBytes, const ui64 blobBytes, const ui64 rows) const {
        IncCounter(NColumnShard::COUNTER_RAW_BYTES_ERASED, rawBytes);
        IncCounter(NColumnShard::COUNTER_BYTES_ERASED, blobBytes);
        IncCounter(NColumnShard::COUNTER_ROWS_ERASED, rows);
    }

    void FillStats(::NKikimrTableStats::TTableStats& output) const {
        output.SetRowUpdates(GetValue(COUNTER_OPERATIONS_ROWS_WRITTEN) + GetValue(COUNTER_OPERATIONS_BULK_ROWS_WRITTEN));
        // Physical portion cleanup also erases rows rewritten by compaction.
        output.SetRowDeletes(GetValue(COUNTER_OPERATIONS_ROWS_DELETED));
        output.SetRowReads(0);   // all reads are range reads
        output.SetRangeReadRows(GetValue(COUNTER_READ_INDEX_ROWS));

        output.SetImmediateTxCompleted(GetValue(COUNTER_IMMEDIATE_TX_COMPLETED));
        output.SetTxRejectedByOverload(GetValue(COUNTER_WRITE_OVERLOAD));
        output.SetTxRejectedBySpace(GetValue(COUNTER_DISK_GROUP_OUT_OF_SPACE));
        output.SetPlannedTxCompleted(GetValue(COUNTER_PLANNED_TX_COMPLETED));
        output.SetTxCompleteLagMsec(GetValue(COUNTER_TX_COMPLETE_LAG));
    }
};

}   // namespace NKikimr::NColumnShard
