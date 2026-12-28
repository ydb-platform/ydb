#include "cs_scan_stats.h"

#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/protos/cs_scan_stats.pb.h>

#include <algorithm>
#include <tuple>

namespace NKikimr::NKqp {
    namespace {
        using namespace NColumnShard;
        using NJson::TJsonValue;

        TStringBuf ColumnName(const TColumnNameResolver& resolveColumn, ui32 id) {
            return resolveColumn ? resolveColumn(id) : TStringBuf{};
        }

        void AddMeasurement(TJsonValue& node, TStringBuf key, const TMeasurement& measurement) {
            if (measurement.GetCount()) {
                auto& value = node[key];
                value["Sum"] = measurement.GetSum();
                value["Min"] = measurement.GetMin();
                value["Max"] = measurement.GetMax();
                value["Count"] = measurement.GetCount();
            }
        }

        TJsonValue FetchDetails(TFetchColumnsDetails& fetch, const TColumnNameResolver& resolveColumn) {
            auto& reads = *fetch.MutableReadBytesPerColumn();
            std::ranges::sort(reads.pointer_begin(), reads.pointer_end(), {}, &TFetchColumnsDetails::TColumnReadBytes::GetColumnId);
            TJsonValue details;
            ui64 total = 0;
            for (const auto& read : reads) {
                if (!read.GetReadBytes().GetCount()) {
                    continue;
                }
                auto& column = details["ReadBytesPerColumn"].AppendValue(NJson::JSON_MAP);
                column["Column"] = ColumnName(resolveColumn, read.GetColumnId());
                AddMeasurement(column, "ReadBytes", read.GetReadBytes());
                total += read.GetReadBytes().GetSum();
            }
            if (details.IsDefined()) {
                details["TotalReadBytes"] = total;
            }
            return details;
        }

        TJsonValue AssembleDetails(TAssembleDetails& assemble, const TColumnNameResolver& resolveColumn) {
            auto& entries = *assemble.MutableColumns();
            std::ranges::sort(entries.pointer_begin(), entries.pointer_end(), {}, [](const auto* entry) {
                return std::tuple{entry->GetColumnId(), TStringBuf(entry->GetCodec()), TStringBuf(entry->GetEncoding())};
            });
            TJsonValue details;
            ui64 input = 0;
            ui64 output = 0;
            bool hasInput = false;
            bool hasOutput = false;
            for (const auto& entry : entries) {
                if (!entry.GetInputBytes().GetCount() && !entry.GetOutputBytes().GetCount()) {
                    continue;
                }
                auto& column = details["Columns"].AppendValue(NJson::JSON_MAP);
                column["Column"] = ColumnName(resolveColumn, entry.GetColumnId());
                column["Codec"] = entry.GetCodec().empty() ? "NONE" : entry.GetCodec();
                column["Encoding"] = entry.GetEncoding().empty() ? "NONE" : entry.GetEncoding();
                if (entry.GetInputBytes().GetCount()) {
                    AddMeasurement(column, "InputBytes", entry.GetInputBytes());
                    input += entry.GetInputBytes().GetSum();
                    hasInput = true;
                }
                if (entry.GetOutputBytes().GetCount()) {
                    AddMeasurement(column, "OutputBytes", entry.GetOutputBytes());
                    output += entry.GetOutputBytes().GetSum();
                    hasOutput = true;
                }
            }
            if (hasInput) {
                details["TotalInputBytes"] = input;
            }
            if (hasOutput) {
                details["TotalOutputBytes"] = output;
            }
            return details;
        }

        TJsonValue StepDetails(TStep& step, const TColumnNameResolver& resolveColumn) {
            TJsonValue details;
            const auto addRows = [&](const auto& filter) {
                AddMeasurement(details, "InputRows", filter.GetInputRows());
                AddMeasurement(details, "OutputRows", filter.GetOutputRows());
            };
            const auto addColumns = [&](auto& filter) {
                std::ranges::sort(*filter.MutableColumnIds());
                for (const auto id : filter.GetColumnIds()) {
                    details["Columns"].AppendValue(ColumnName(resolveColumn, id));
                }
            };
            switch (step.GetDetailsCase()) {
                case TStep::kReserveMemory:
                    AddMeasurement(details, "RequestedMemoryBytes", step.GetReserveMemory());
                    break;
                case TStep::kFetchColumns:
                    return FetchDetails(*step.MutableFetchColumns(), resolveColumn);
                case TStep::kAssemble:
                    return AssembleDetails(*step.MutableAssemble(), resolveColumn);
                case TStep::kPKFilter:
                    addRows(step.GetPKFilter());
                    addColumns(*step.MutablePKFilter());
                    break;
                case TStep::kShardingFilter:
                    addRows(step.GetShardingFilter());
                    addColumns(*step.MutableShardingFilter());
                    break;
                case TStep::kDeletionFilter:
                    addRows(step.GetDeletionFilter());
                    details["Skipped"] = step.GetDeletionFilter().GetSkipped();
                    break;
                case TStep::kDuplicateFilter:
                    addRows(step.GetDuplicateFilter());
                    break;
                case TStep::kProgram:
                case TStep::DETAILS_NOT_SET:
                    break;
            }
            return details;
        }
    } // namespace

    NJson::TJsonValue SerializeCsScanStats(NColumnShard::TScanStats& scan, const TColumnNameResolver& resolveColumn) {
        NJson::TJsonValue result;
        NColumnShard::TMeasurement memory;
        ui64 active = 0;
        ui64 wait = 0;
        auto& metasteps = *scan.MutableMetasteps();
        std::ranges::sort(metasteps.pointer_begin(), metasteps.pointer_end(), {}, &NColumnShard::TMetastep::GetKind);
        for (auto& meta : metasteps) {
            NJson::TJsonValue steps;
            ui64 metaActive = 0;
            ui64 metaWait = 0;
            for (auto& step : *meta.MutableSteps()) {
                if (!step.GetCalls()) {
                    continue;
                }
                auto& item = steps.AppendValue(NJson::JSON_MAP);
                item["Name"] = step.GetName();
                item["Calls"] = step.GetCalls();
                item["ActiveTimeUs"] = step.GetActiveTimeUs();
                item["WaitTimeUs"] = step.GetWaitTimeUs();
                if (step.HasReserveMemory()) {
                    MergeMeasurement(memory, step.GetReserveMemory());
                }
                if (auto details = StepDetails(step, resolveColumn); details.IsDefined()) {
                    item["Details"] = std::move(details);
                }
                metaActive += step.GetActiveTimeUs();
                metaWait += step.GetWaitTimeUs();
            }
            if (!steps.IsDefined()) {
                continue;
            }
            auto& item = result["Metasteps"].AppendValue(NJson::JSON_MAP);
            item["Name"] = NColumnShard::EMetastepKind_Name(meta.GetKind());
            item["Calls"] = meta.GetCalls();
            item["ActiveTimeUs"] = metaActive;
            item["WaitTimeUs"] = metaWait;
            item["Steps"] = std::move(steps);
            if (meta.GetKind() == NColumnShard::PREPARE_SOURCE) {
                result["SourcesCount"] = meta.GetCalls();
            }
            active += metaActive;
            wait += metaWait;
        }
        if (result.IsDefined()) {
            result["ActiveTimeUs"] = active;
            result["WaitTimeUs"] = wait;
            AddMeasurement(result, "RequestedMemoryBytes", memory);
        }
        return result;
    }
} // namespace NKikimr::NKqp
