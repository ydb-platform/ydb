#pragma once

#include "scan_common.h"

#include <optional>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NDataShard {

// TODO: move to tx/datashard/build_index/
class TBufferData: public TNonCopyable {
public:
    TBufferData()
        : Rows{std::make_shared<NTxProxy::TUploadRows>()} {
    }

    ~TBufferData() {
        UpdateBufferBytes(-static_cast<i64>(BufferBytes));
    }

    void TrackBufferBytes(NMonitoring::TDynamicCounters::TCounterPtr counter) {
        Y_ENSURE(IsEmpty());
        BufferBytesCounter = std::move(counter);
    }

    std::shared_ptr<NTxProxy::TUploadRows> GetRowsData() const {
        return Rows;
    }

    ui64 GetRows() const {
        return Rows->size();
    }

    bool IsEmpty() const {
        return Rows->empty();
    }

    ui64 GetBufferBytes() const {
        return BufferBytes;
    }

    ui64 GetRowCellBytes() const {
        return RowCellBytes;
    }

    const std::optional<ui64>& GetReadBytes() const {
        return ReadBytes;
    }

    void AddReadBytes(ui64 bytes) {
        ReadBytes = ReadBytes.value_or(0) + bytes;
    }

    void FlushTo(TBufferData& other) {
        Y_ENSURE(this != &other);
        Y_ENSURE(other.IsEmpty());
        other.Rows.swap(Rows);
        if (BufferBytesCounter != other.BufferBytesCounter) {
            UpdateBufferBytes(-static_cast<i64>(BufferBytes));
            other.UpdateBufferBytes(BufferBytes);
        }
        other.BufferBytes = std::exchange(BufferBytes, 0);
        other.RowCellBytes = std::exchange(RowCellBytes, 0);
        other.ReadBytes = std::exchange(ReadBytes, {});
        other.LastKey = std::exchange(LastKey, {});
    }

    void Clear() {
        Rows->clear();
        UpdateBufferBytes(-static_cast<i64>(BufferBytes));
        BufferBytes = 0;
        RowCellBytes = 0;
        ReadBytes.reset();
        LastKey = {};
    }

    void AddRow(TConstArrayRef<TCell> rowKey, TConstArrayRef<TCell> rowValue, TConstArrayRef<TCell> originalKey = {}) {
        AddRow(rowKey, rowValue, TSerializedCellVec::Serialize(rowValue), originalKey);
    }

    void AddRow(TConstArrayRef<TCell> rowKey, TConstArrayRef<TCell> rowValue, TString&& rowValueSerialized,  TConstArrayRef<TCell> originalKey = {}) {
        AppendRow(TSerializedCellVec{rowKey}, std::move(rowValueSerialized), CountRowCellBytes(rowKey, rowValue));
        LastKey = TSerializedCellVec{originalKey};
    }

    void AddRow(TSerializedCellVec&& rowKey, TString&& rowValue, ui64 rowCellBytes, ui64 readBytes) {
        AppendRow(std::move(rowKey), std::move(rowValue), rowCellBytes);
        LastKey = Rows->back().first;
        AddReadBytes(readBytes);
    }

    bool HasReachedLimits(const TIndexBuildScanSettings& scanSettings) const {
        return Rows->size() > scanSettings.GetMaxBatchRows() || BufferBytes > scanSettings.GetMaxBatchBytes();
    }

    auto&& ExtractLastKey() {
        return std::move(LastKey);
    }

    const auto& GetLastKey() const {
        return LastKey;
    }

private:
    void AppendRow(TSerializedCellVec&& rowKey, TString&& rowValue, ui64 rowCellBytes) {
        Rows->emplace_back(std::move(rowKey), std::move(rowValue));
        const auto bytes = Rows->back().first.GetBuffer().size() + Rows->back().second.size();
        BufferBytes += bytes;
        RowCellBytes += rowCellBytes;
        UpdateBufferBytes(bytes);
    }

    void UpdateBufferBytes(i64 delta) {
        if (BufferBytesCounter) {
            *BufferBytesCounter += delta;
        }
    }

    NMonitoring::TDynamicCounters::TCounterPtr BufferBytesCounter;
    std::shared_ptr<NTxProxy::TUploadRows> Rows;
    ui64 BufferBytes = 0;
    ui64 RowCellBytes = 0;
    std::optional<ui64> ReadBytes;
    TSerializedCellVec LastKey;
};

}
