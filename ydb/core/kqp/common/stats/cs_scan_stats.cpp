#include "cs_scan_stats.h"

#include <ydb/core/protos/cs_scan_stats.pb.h>

#include <util/datetime/base.h>

#include <algorithm>

namespace NKikimr::NKqp {

    namespace {

        void MergeColumnIds(google::protobuf::RepeatedField<ui32>& target, const google::protobuf::RepeatedField<ui32>& source) {
            if (source.empty() || std::equal(target.begin(), target.end(), source.begin(), source.end())) {
                return;
            }
            target.Add(source.begin(), source.end());
            std::sort(target.begin(), target.end());
            target.Truncate(std::unique(target.begin(), target.end()) - target.begin());
        }

        void MergeMeasurement(NColumnShard::TMeasurement& target, const NColumnShard::TMeasurement& source) {
            target.SetSum(target.GetSum() + source.GetSum());
            target.SetCount(target.GetCount() + source.GetCount());
        }

        void MergeAssemble(NColumnShard::TAssembleDetails& target, const NColumnShard::TAssembleDetails& source) {
            auto& columns = *target.MutableColumns();
            for (const auto& column : source.GetColumns()) {
                const auto it = std::find_if(columns.begin(), columns.end(), [&column](const auto& current) {
                    return current.GetColumnId() == column.GetColumnId() && current.HasCodec() == column.HasCodec() && current.GetCodec() == column.GetCodec();
                });
                if (it == columns.end()) {
                    *columns.Add() = column;
                    continue;
                }
                auto& current = *it;
                auto& encodings = *current.MutableEncodings();
                for (const auto& encoding : column.GetEncodings()) {
                    if (std::find(encodings.begin(), encodings.end(), encoding) == encodings.end()) {
                        *encodings.Add() = encoding;
                    }
                }
                if (column.HasInputBytes()) {
                    MergeMeasurement(*current.MutableInputBytes(), column.GetInputBytes());
                }
                if (column.HasOutputBytes()) {
                    MergeMeasurement(*current.MutableOutputBytes(), column.GetOutputBytes());
                }
            }
        }

        template <class T>
        void MergeFilterRows(T& target, const T& source) {
            if (source.HasInputRows()) {
                MergeMeasurement(*target.MutableInputRows(), source.GetInputRows());
            }
            if (source.HasOutputRows()) {
                MergeMeasurement(*target.MutableOutputRows(), source.GetOutputRows());
            }
        }

        void MergeReserveMemory(NColumnShard::TReserveMemoryDetails& target, const NColumnShard::TReserveMemoryDetails& source) {
            auto& stages = *target.MutableRequestedBytes();
            for (const auto& stage : source.GetRequestedBytes()) {
                const auto it = std::find_if(stages.begin(), stages.end(), [&stage](const auto& current) {
                    return stage.GetStage() == current.GetStage();
                });
                auto& current = it == stages.end() ? *stages.Add() : *it;
                current.SetStage(stage.GetStage());
                auto& bytesByType = *current.MutableRequestedBytesByMemType();
                for (const auto& [type, bytes] : stage.GetRequestedBytesByMemType()) {
                    bytesByType[type] += bytes;
                }
            }
        }

        void MergeStepDetails(NColumnShard::TStep& target, const NColumnShard::TStep& source) {
            switch (source.GetDetailsCase()) {
                case NColumnShard::TStep::kReserveMemory:
                    MergeReserveMemory(*target.MutableReserveMemory(), source.GetReserveMemory());
                    break;
                case NColumnShard::TStep::kFetchColumns: {
                    auto& bytesByColumn = *target.MutableFetchColumns()->MutableReadBytesPerColumn();
                    for (const auto& [columnId, bytes] : source.GetFetchColumns().GetReadBytesPerColumn()) {
                        bytesByColumn[columnId] += bytes;
                    }
                    break;
                }
                case NColumnShard::TStep::kAssemble:
                    MergeAssemble(*target.MutableAssemble(), source.GetAssemble());
                    break;
                case NColumnShard::TStep::kPKFilter: {
                    auto& filter = *target.MutablePKFilter();
                    MergeColumnIds(*filter.MutableColumnIds(), source.GetPKFilter().GetColumnIds());
                    MergeFilterRows(filter, source.GetPKFilter());
                    break;
                }
                case NColumnShard::TStep::kShardingFilter: {
                    auto& filter = *target.MutableShardingFilter();
                    MergeColumnIds(*filter.MutableColumnIds(), source.GetShardingFilter().GetColumnIds());
                    MergeFilterRows(filter, source.GetShardingFilter());
                    break;
                }
                case NColumnShard::TStep::kDeletionFilter: {
                    auto& filter = *target.MutableDeletionFilter();
                    filter.SetSkipped(filter.GetSkipped() + source.GetDeletionFilter().GetSkipped());
                    MergeFilterRows(filter, source.GetDeletionFilter());
                    break;
                }
                case NColumnShard::TStep::kDuplicateFilter:
                    MergeFilterRows(*target.MutableDuplicateFilter(), source.GetDuplicateFilter());
                    break;
                case NColumnShard::TStep::kProgram:
                    target.MutableProgram();
                    break;
                case NColumnShard::TStep::DETAILS_NOT_SET:
                    break;
            }
        }

        void MergeStep(NColumnShard::TStep& target, const NColumnShard::TStep& source) {
            target.SetCalls(target.GetCalls() + source.GetCalls());
            target.SetActiveTimeUs(
                (TDuration::MicroSeconds(target.GetActiveTimeUs()) + TDuration::MicroSeconds(source.GetActiveTimeUs())).MicroSeconds());
            target.SetWaitTimeUs(
                (TDuration::MicroSeconds(target.GetWaitTimeUs()) + TDuration::MicroSeconds(source.GetWaitTimeUs())).MicroSeconds());
            if (target.GetDetailsCase() == NColumnShard::TStep::DETAILS_NOT_SET || target.GetDetailsCase() == source.GetDetailsCase()) {
                MergeStepDetails(target, source);
            }
        }

        template <class T>
        void InsertAt(google::protobuf::RepeatedPtrField<T>& values, int index, const T& value) {
            *values.Add() = value;
            for (int i = values.size() - 1; i > index; --i) {
                values.SwapElements(i, i - 1);
            }
        }

        void MergeMetastep(NColumnShard::TMetastep& target, const NColumnShard::TMetastep& source) {
            auto& steps = *target.MutableSteps();
            const auto& incomingSteps = source.GetSteps();
            // Insert missing steps before the next shared step, preserving script order where possible.
            int insertBefore = steps.size();
            for (auto it = incomingSteps.rbegin(); it != incomingSteps.rend(); ++it) {
                const auto existing = std::find_if(steps.begin(), steps.end(), [&](const NColumnShard::TStep& step) {
                    return step.GetName() == it->GetName();
                });
                if (existing != steps.end()) {
                    insertBefore = std::min(insertBefore, static_cast<int>(existing - steps.begin()));
                    MergeStep(*existing, *it);
                } else {
                    InsertAt(steps, insertBefore, *it);
                }
            }
        }

    } // namespace

    void MergeScanStats(NColumnShard::TScanStats& target, const NColumnShard::TScanStats& source) {
        auto& metasteps = *target.MutableMetasteps();
        for (const auto& incoming : source.GetMetasteps()) {
            const auto kind = incoming.GetKind();
            const auto existing = std::find_if(metasteps.begin(), metasteps.end(), [kind](const NColumnShard::TMetastep& metastep) {
                return metastep.GetKind() == kind;
            });
            if (existing != metasteps.end()) {
                MergeMetastep(*existing, incoming);
            } else {
                const auto next = std::find_if(metasteps.begin(), metasteps.end(), [kind](const NColumnShard::TMetastep& metastep) {
                    return metastep.GetKind() > kind;
                });
                InsertAt(metasteps, next - metasteps.begin(), incoming);
            }
        }
    }

} // namespace NKikimr::NKqp
