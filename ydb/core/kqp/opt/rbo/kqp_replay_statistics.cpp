#include "kqp_replay_statistics.h"

#include <yql/essentials/core/histogram/eq_height_histogram_reader.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <util/system/unaligned_mem.h>

namespace NKikimr::NKqp {
namespace {

using NKikimrKqp::TReplayColumnStatistics;

std::shared_ptr<TCountMinSketch> ReadSketch(TStringBuf data) {
    // FromString assumes a trusted native header and aborts on a size mismatch.
    Y_ENSURE(data.size() >= sizeof(TCountMinSketch), "Truncated replay sketch");
    const auto width = ReadUnaligned<ui64>(data.data());
    const auto depth = ReadUnaligned<ui64>(data.data() + sizeof(ui64));
    const auto bytes = data.size() - sizeof(TCountMinSketch);
    Y_ENSURE(width && depth && width <= bytes / sizeof(ui32) / depth
        && TCountMinSketch::StaticSize(width, depth) == data.size(), "Invalid replay sketch dimensions");
    return std::shared_ptr<TCountMinSketch>(TCountMinSketch::FromString(data.data(), data.size()));
}

TString WriteHistogram(const TEqHeightHistogram& histogram) {
    TEqHeightHistogramResult result;
    result.SetNumBuckets(histogram.GetNumBuckets());
    result.SetTotalCount(histogram.GetTotalCount());
    result.SetMaxRankError(histogram.GetMaxRankError());
    for (size_t i = 0; i < histogram.GetNumBuckets(); ++i) {
        const auto bucket = histogram.GetBucket(i);
        auto* out = result.AddBuckets();
        out->SetUpperBound(bucket.UpperBound.data(), bucket.UpperBound.size());
        out->SetCumulativeCount(bucket.CumulativeCount);
    }
    return result.SerializeAsString();
}

} // namespace

void SaveReplayStatistics(const NYql::TTypeAnnotationContext& types, TReplayColumnStatistics& output,
                          const TReplayHistograms& histograms) {
    output.SetFormatVersion(TReplayColumnStatistics::V1);
    // New RBO looks up both base and index tables by their full physical names.
    // Preserve the actual inputs, including statistics of candidates that lost.
    for (const auto& [path, stats] : types.ColumnStatisticsByTableName) {
        if (!stats) {
            continue;
        }
        auto& table = (*output.MutableTables())[path];
        for (const auto& [name, column] : stats->Data) {
            auto& out = (*table.MutableColumns())[name];
            out.SetType(column.Type);
            if (column.NumUniqueVals) {
                out.SetNumUniqueVals(*column.NumUniqueVals);
            }
            if (column.HyperLogLog) {
                out.SetHyperLogLog(*column.HyperLogLog);
            }
            if (column.CountMinSketch) {
                const auto data = column.CountMinSketch->AsStringBuf();
                out.SetCountMinSketch(data.data(), data.size());
            }
            if (column.EqWidthHistogramEstimator) {
                out.SetEqWidthHistogram(histograms.at(column.EqWidthHistogramEstimator)->Serialize());
            }
        }
        table.ClearTuples();
        for (const auto& [key, tuple] : stats->MultiData) {
            auto* out = table.AddTuples();
            for (const auto& name : tuple.Columns) {
                out->AddColumns(name);
            }
            for (const auto& type : tuple.Types) {
                out->AddTypes(type);
            }
            if (tuple.CountMinSketch) {
                const auto data = tuple.CountMinSketch->AsStringBuf();
                out->SetCountMinSketch(data.data(), data.size());
            }
            if (tuple.EqHeightHistogram) {
                out->SetEqHeightHistogram(WriteHistogram(*tuple.EqHeightHistogram));
            }
        }
    }
}

void RestoreReplayStatistics(const TReplayColumnStatistics& input, NYql::TTypeAnnotationContext& types,
                             TReplayHistograms* histograms) {
    Y_ENSURE(input.GetFormatVersion() == TReplayColumnStatistics::V1,
        "Unsupported replay column statistics version " << input.GetFormatVersion());
    for (const auto& [path, table] : input.GetTables()) {
        if (table.GetColumns().empty() && table.GetTuples().empty()) {
            continue;
        }
        auto stats = MakeIntrusive<NYql::TOptimizerStatistics::TColumnStatMap>();
        for (const auto& [name, in] : table.GetColumns()) {
            auto& column = stats->Data[name];
            column.Type = in.GetType();
            if (in.HasNumUniqueVals()) {
                column.NumUniqueVals = in.GetNumUniqueVals();
            }
            if (in.HasHyperLogLog()) {
                column.HyperLogLog = in.GetHyperLogLog();
            }
            if (in.HasCountMinSketch()) {
                column.CountMinSketch = ReadSketch(in.GetCountMinSketch());
            }
            if (in.HasEqWidthHistogram()) {
                const auto& data = in.GetEqWidthHistogram();
                Y_ENSURE(data.size() >= TEqWidthHistogram::GetBinarySize(1), "Truncated replay histogram");
                auto histogram = std::make_shared<TEqWidthHistogram>(data.data(), data.size());
                Y_ENSURE(histogram->GetNumBuckets() && histogram->GetType() < EHistogramValueType::NotSupported,
                    "Invalid replay histogram");
                column.EqWidthHistogramEstimator = MakeHistogramEstimator(histogram, histograms);
            }
        }
        for (const auto& in : table.GetTuples()) {
            Y_ENSURE(in.ColumnsSize() > 1 && in.ColumnsSize() == in.TypesSize(), "Invalid replay statistics tuple");
            TVector<TString> columns(in.GetColumns().begin(), in.GetColumns().end());
            auto& tuple = stats->MultiData[NYql::MakeMultiColumnKey(columns)];
            tuple.Columns = std::move(columns);
            tuple.Types.assign(in.GetTypes().begin(), in.GetTypes().end());
            if (in.HasCountMinSketch()) {
                tuple.CountMinSketch = ReadSketch(in.GetCountMinSketch());
            }
            if (in.HasEqHeightHistogram()) {
                TEqHeightHistogramResult result;
                Y_ENSURE(result.ParseFromString(in.GetEqHeightHistogram()), "Invalid replay tuple histogram");
                tuple.EqHeightHistogram = std::make_shared<TEqHeightHistogram>(result);
            }
        }
        types.ColumnStatisticsByTableName[path] = std::move(stats);
    }
}

} // namespace NKikimr::NKqp
