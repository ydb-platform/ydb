#pragma once

#include "common_helper.h"
#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/datashard/buffer_data.h>
#include <ydb/core/tx/datashard/datashard_user_table.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/tx/datashard/scan_common.h>
#include <ydb/core/tablet_flat/flat_scan_lead.h>
#include <ydb/core/protos/tx_datashard.pb.h>

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/random/fast.h>

namespace NKikimr::NDataShard::NKMeans {

using NKikimr::NKMeans::IClusters;
using namespace NTableIndex::NKMeans;

TTableRange CreateRangeFrom(const TUserTable& table, TClusterId parent, TCell& from, TCell& to);

NTable::TLead CreateLeadFrom(const TTableRange& range);

inline bool HasReachedPrefixCacheLimits(const TBufferData& rows, const TIndexBuildScanSettings& settings) {
    const ui64 maxBytes = settings.HasMaxPrefixCacheBytes() ? settings.GetMaxPrefixCacheBytes() : settings.GetMaxBatchBytes();
    return rows.GetRows() > settings.GetMaxBatchRows() || rows.GetBufferBytes() > maxBytes;
}

bool TryAddUploadRow(TBufferData& buffer, const TIndexBuildScanSettings& scanSettings,
    TConstArrayRef<TCell> pk, TConstArrayRef<TCell> data, TConstArrayRef<TCell> originalKey = {});

bool TryAddRowToLevel(TBufferData& buffer, const TIndexBuildScanSettings& scanSettings,
    TClusterId parent, TClusterId child, const TString& embedding, bool isPostingLevel);

class TPostingWriter {
public:
    TPostingWriter(TBatchRowsUploader& uploader, const TIndexBuildScanSettings& settings)
        : Uploader(uploader)
        , Settings(settings)
    {}

    void SetOutput(TBufferData* output) {
        Output = output;
    }

    std::vector<std::pair<ui32, double>>& GetMatches() {
        return Matches;
    }

    bool HasPending() const {
        return Pending.has_value();
    }

    // firstForeign is present when the output table stores foreign flags and distances.
    void WriteRow(TClusterId child, TConstArrayRef<TCell> sourceKey, TConstArrayRef<TCell> data,
        TConstArrayRef<TCell> originalKey, bool isPostingLevel, std::optional<bool> firstForeign);
    bool Resume();

private:
    size_t WriteMatches(TClusterId child, TConstArrayRef<TCell> sourceKey, TConstArrayRef<TCell> data,
        TConstArrayRef<TCell> originalKey, bool isPostingLevel, std::optional<bool> firstForeign, size_t next);

    struct TPendingRow {
        TClusterId Child;
        TOwnedCellVec SourceKey;
        TOwnedCellVec Data;
        TOwnedCellVec OriginalKey;
        bool IsPostingLevel;
        std::optional<bool> FirstForeign;
        size_t Next;
    };

    TBatchRowsUploader& Uploader;
    const TIndexBuildScanSettings& Settings;
    TBufferData* Output = nullptr;
    std::vector<std::pair<ui32, double>> Matches;
    std::optional<TPendingRow> Pending;
};

google::protobuf::RepeatedPtrField<TProtoStringType> MakeUploadDataColumns(const TUserTable& table,
    const TProtoStringType& embedding, const google::protobuf::RepeatedPtrField<TProtoStringType>& data,
    NKikimrSchemeOp::EIndexType indexType,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& pkColumns = {});

TTags MakeScanTags(const TUserTable& table, const TProtoStringType& embedding,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& data, bool forBuild, NTable::TPos& embeddingPos,
    NTable::TPos& dataPos, NTable::TPos* isForeignPos = nullptr);

std::shared_ptr<NTxProxy::TUploadTypes> MakeOutputTypes(const TUserTable& table, NKikimrTxDataShard::EKMeansState uploadState,
    const TProtoStringType& embedding, const google::protobuf::RepeatedPtrField<TProtoStringType>& data,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& pkColumns = {}, bool withForeignFlag = false);

class TSampler {
    struct TProbability {
        ui64 P = 0;
        ui64 I = 0;

        auto operator<=>(const TProbability&) const = default;
    };

    ui32 K = 0;
    TReallyFastRng32 Rng;
    ui64 MaxProbability = 0;
    ui64 TotalSeen = 0;

    // We are using binary heap, because we don't want to do batch processing here,
    // serialization is more expensive than compare
    TVector<TProbability> MaxRows;
    TVector<TString> DataRows;

public:

    TSampler(ui32 k, ui64 seed,  ui64 maxProbability = Max<ui64>())
        : K(k)
        , Rng(seed)
        , MaxProbability(maxProbability)

    {}

    void Add(const auto& getValue) {
        ++TotalSeen;
        const auto probability = GetProbability();
        if (probability > MaxProbability) {
            return;
        }

        if (DataRows.size() < K) {
            MaxRows.push_back({probability, DataRows.size()});
            DataRows.emplace_back(getValue());
            if (DataRows.size() == K) {
                std::make_heap(MaxRows.begin(), MaxRows.end());
                MaxProbability = MaxRows.front().P;
            }
        } else {
            // TODO(mbkkt) use tournament tree to make less compare and swaps
            std::pop_heap(MaxRows.begin(), MaxRows.end());
            DataRows[MaxRows.back().I] = getValue();
            MaxRows.back().P = probability;
            std::push_heap(MaxRows.begin(), MaxRows.end());
            MaxProbability = MaxRows.front().P;
        }
    }

    std::pair<TVector<TProbability>, TVector<TString>> Finish() {
        MaxProbability = Max<ui64>();
        TotalSeen = 0;
        return {
            std::exchange(MaxRows, {}),
            std::exchange(DataRows, {})
        };
    }

    ui64 GetMaxProbability() const {
        return MaxProbability;
    }

    ui64 GetTotalSeen() const {
        return TotalSeen;
    }

    TString Debug() const {
        return TStringBuilder() << "Sample: " << DataRows.size() << " TotalSeen: " << TotalSeen;
    }

private:
    ui64 GetProbability() {
        while (true) {
            auto p = Rng.GenRand64();
            // We exclude max ui64 from generated probabilities, so we can use this value as initial max
            if (Y_LIKELY(p != std::numeric_limits<ui64>::max())) {
                return p;
            }
        }
    }
};

}
