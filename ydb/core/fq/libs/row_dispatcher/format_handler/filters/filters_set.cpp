#include "filters_set.h"
#include "purecalc_filter.h"

#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/parser_abstract.h>

#include <ydb/library/actors/core/log.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq::NRowDispatcher {

namespace {

class TTopicFilters: public ITopicFilters {
    class TStats {
    public:
        void AddFilterLatency(TDuration filterLatency) {
            FilterLatency_ = std::max(FilterLatency_, filterLatency);
        }

        void FillStatistics(TFiltersStatistic& statistics) {
            statistics.FilterLatency = std::exchange(FilterLatency_, TDuration::Zero());
        }

    private:
        TDuration FilterLatency_;
    };

public:
    TTopicFilters(NActors::TActorId owner, TTopicFiltersConfig config, NMonitoring::TDynamicCounterPtr counters)
        : Owner_(owner)
        , Config_(std::move(config))
        , Counters_(std::move(counters))
    {
    }

    void ProcessData(const TVector<ui64>& columnIndex, std::span<const ui64> offsets,
        const TVector<std::span<NYql::NUdf::TUnboxedValue>>& values, ui64 numberRows,
        const TVector<std::span<const TColumnFailure>>& failures = {}, bool skipErrors = false) override {
        YDB_LOG_TRACE("ProcessData for clients",
            {"logPrefix", LogPrefix},
            {"runHandlers", RunHandlers_.size()},
            {"numberRows", numberRows});

        if (!numberRows) {
            return;
        }

        const TInstant startProgram = TInstant::Now();
        for (const auto& [_, runHandler] : RunHandlers_) {
            const auto consumer = runHandler->GetConsumer();
            if (!consumer->IsStarted()) {
                continue;
            }
            if (const auto nextOffset = consumer->GetNextMessageOffset(); nextOffset && offsets[numberRows - 1] < *nextOffset) {
                YDB_LOG_TRACE("Ignore processing for historical offset",
                    {"logPrefix", LogPrefix},
                    {"clientId", consumer->GetClientId()});
                continue;
            }

            TRowSelection selection{ .End = numberRows };
            if (const auto nextOffset = consumer->GetNextMessageOffset()) {
                selection.Begin = std::lower_bound(offsets.begin(), offsets.end(), *nextOffset) - offsets.begin();
            }
            bool failed = false;
            TVector<ui64> invalid;
            TVector<ui64> selected;
            std::unique_ptr<TMemoryQuota> selectionMemory;
            for (auto columnId : consumer->GetColumnIds()) {
                if (failures.empty()) {
                    break;
                }
                const auto index = columnIndex.at(columnId);
                for (const auto& failure : failures.at(index)) {
                    if (failure.Row < selection.Begin) {
                        continue;
                    }
                    if (!skipErrors) {
                        Y_ENSURE(failure.Status);
                        consumer->OnError(*failure.Status);
                        failed = true;
                        break;
                    }
                    if (invalid.empty()) {
                        selectionMemory =
                            std::make_unique<TMemoryQuota>(Config_.MemoryQuotaManager, "ClientRowSelectionMemory", Config_.ReadGroupCounters);
                        selectionMemory->Reserve(((numberRows + 63) / 64 + numberRows) * sizeof(ui64));
                        invalid.resize((numberRows + 63) / 64);
                        selected.reserve(numberRows);
                    }
                    invalid[failure.Row / 64] |= ui64{ 1 } << (failure.Row % 64);
                }
                if (failed) {
                    break;
                }
            }
            if (failed) {
                continue;
            }
            if (!invalid.empty()) {
                for (ui64 row = selection.Begin; row < numberRows; ++row) {
                    if (!(invalid[row / 64] & (ui64{ 1 } << (row % 64)))) {
                        selected.push_back(row);
                    }
                }
                selection.Indices = std::span<const ui64>(selected);
            }
            PushToRunner(runHandler, offsets, columnIndex, values, numberRows, selection);
        }
        Stats_.AddFilterLatency(TInstant::Now() - startProgram);
    }

    void OnCompileResponse(TEvRowDispatcher::TEvPurecalcCompileResponse::TPtr& ev) override {
        YDB_LOG_TRACE("Got compile response",
            {"logPrefix", LogPrefix},
            {"cookie", ev->Cookie});

        auto compileHandlerStatus = RemoveCompileProgram(ev->Cookie);
        if (compileHandlerStatus.IsFail()) {
            YDB_LOG_ERROR("Got compile error",
                {"logPrefix", LogPrefix},
                {"error", compileHandlerStatus.GetError().GetErrorMessage()});
            return;
        }
        const auto compileHandler = compileHandlerStatus.DetachResult();

        if (!ev->Get()->ProgramHolder) {
            compileHandler->OnCompileError(ev);
            return;
        }
        compileHandler->OnCompileResponse(ev);

        auto runHandlerStatus = AddRunProgram(compileHandler->GetConsumer(), compileHandler->GetProgram());
        if (runHandlerStatus.IsFail()) {
            YDB_LOG_ERROR("Run program error",
                {"logPrefix", LogPrefix},
                {"error", runHandlerStatus.GetError().GetErrorMessage()});
            return;
        }

        StartProgram(compileHandler->GetConsumer());
    }

    TStatus AddPrograms(IProcessedDataConsumer::TPtr consumer, IProgramHolder::TPtr programHolder) override {
        auto status = AddProgram(consumer, std::move(programHolder));
        if (!status) {
            RemoveProgram(consumer->GetClientId());
            return status;
        }

        StartProgram(consumer);

        return TStatus::Success();
    }

    void RemoveProgram(NActors::TActorId clientId) override {
        YDB_LOG_TRACE("Remove program",
            {"logPrefix", LogPrefix},
            {"clientId", clientId});

        AbortCompileProgram(clientId);
        RemoveRunProgram(clientId);
    }

    void FillStatistics(TFiltersStatistic& statistics) override {
        Stats_.FillStatistics(statistics);
    }

private:
    void StartProgram(IProcessedDataConsumer::TPtr consumer) {
        if (CompileHandlers_.contains(consumer->GetClientId())) {
            return;
        }

        YDB_LOG_TRACE("Start program",
            {"logPrefix", LogPrefix},
            {"clientId", consumer->GetClientId()});

        consumer->OnStart();
    }

    TStatus AddProgram(IProcessedDataConsumer::TPtr consumer, IProgramHolder::TPtr programHolder) {
        YDB_LOG_TRACE("Create program",
            {"logPrefix", LogPrefix},
            {"clientId", consumer->GetClientId()});

        if (!programHolder) {
            auto runHandlerStatus = AddRunProgram(std::move(consumer), std::move(programHolder));
            return runHandlerStatus.IsSuccess() ? TStatus::Success() : runHandlerStatus.GetError();
        }

        YDB_LOG_TRACE("Create purecalc program for new query",
            {"logPrefix", LogPrefix},
            {"query", programHolder->GetQuery()},
            {"clientId", consumer->GetClientId()});

        const auto cookie = NextCookie_++;
        auto compileHandlerStatus = AddCompileProgram(std::move(consumer), std::move(programHolder), cookie);
        if (compileHandlerStatus.IsFail()) {
            return compileHandlerStatus;
        }
        const auto compileHandler = compileHandlerStatus.DetachResult();
        compileHandler->Compile();

        return TStatus::Success();
    }

    TValueStatus<IProgramCompileHandler::TPtr> AddCompileProgram(
        IProcessedDataConsumer::TPtr consumer, IProgramHolder::TPtr programHolder, ui64 cookie) {
        const auto clientId = consumer->GetClientId();

        const auto [inflightIter, inflightInserted] = InFlightCompilations_.emplace(cookie, clientId);
        if (!inflightInserted) {
            return TStatus::Fail(EStatusId::INTERNAL_ERROR, "Got duplicated compilation event id");
        }

        auto compileHandler =
            CreateProgramCompileHandler(std::move(consumer), std::move(programHolder), cookie, Config_.CompileServiceId, Owner_, Counters_);
        auto [iter, inserted] = CompileHandlers_.emplace(clientId, std::move(compileHandler));
        if (!inserted) {
            InFlightCompilations_.erase(inflightIter);
            return TStatus::Fail(EStatusId::INTERNAL_ERROR,
                TStringBuilder() << "Failed to compile new program, program with client id " << clientId << " already exists");
        }
        return iter->second;
    }

    void AbortCompileProgram(NActors::TActorId clientId) {
        const auto iter = CompileHandlers_.find(clientId);
        if (iter == CompileHandlers_.end()) {
            return;
        }

        iter->second->AbortCompilation();

        const auto cookie = iter->second->GetCookie();
        InFlightCompilations_.erase(cookie);

        CompileHandlers_.erase(iter);
    }

    TValueStatus<IProgramCompileHandler::TPtr> RemoveCompileProgram(ui64 cookie) {
        const auto requestIter = InFlightCompilations_.find(cookie);
        if (requestIter == InFlightCompilations_.end()) {
            return TStatus::Fail(EStatusId::INTERNAL_ERROR, TStringBuilder() << "Compile response ignored for id " << cookie);
        }
        const auto clientId = requestIter->second;
        InFlightCompilations_.erase(requestIter);

        const auto iter = CompileHandlers_.find(clientId);
        if (iter == CompileHandlers_.end()) {
            return TStatus::Fail(EStatusId::INTERNAL_ERROR,
                TStringBuilder() << "Compile response ignored for id " << cookie << ", program with client id " << clientId << " not found");
        }
        const auto result = iter->second;
        CompileHandlers_.erase(iter);

        return result;
    }

    TValueStatus<IProgramRunHandler::TPtr> AddRunProgram(IProcessedDataConsumer::TPtr consumer, IProgramHolder::TPtr programHolder) {
        const auto clientId = consumer->GetClientId();

        auto runHandler = CreateProgramRunHandler(std::move(consumer), std::move(programHolder), Counters_);
        const auto [iter, inserted] = RunHandlers_.emplace(clientId, std::move(runHandler));
        if (!inserted) {
            return TStatus::Fail(EStatusId::INTERNAL_ERROR,
                TStringBuilder() << "Failed to run new program, program with client id " << clientId << " already exists");
        }
        return iter->second;
    }

    void RemoveRunProgram(NActors::TActorId clientId) {
        const auto iter = RunHandlers_.find(clientId);
        if (iter == RunHandlers_.end()) {
            return;
        }
        RunHandlers_.erase(iter);
    }

    void PushToRunner(IProgramRunHandler::TPtr programRunHandler, std::span<const ui64> /* offsets */, const TVector<ui64>& columnIndex,
        const TVector<std::span<NYql::NUdf::TUnboxedValue>>& values, ui64 numberRows, const TRowSelection& selection) {
        const auto consumer = programRunHandler->GetConsumer();
        const auto& columnIds = consumer->GetColumnIds();

        TVector<std::span<NYql::NUdf::TUnboxedValue>> result;
        result.reserve(columnIds.size());
        for (ui64 columnId : columnIds) {
            Y_ENSURE(columnId < columnIndex.size(),
                "Unexpected column id " << columnId << ", it is larger than index array size " << columnIndex.size());
            const ui64 index = columnIndex[columnId];

            Y_ENSURE(index < values.size(), "Unexpected column index " << index << ", it is larger than values array size " << values.size());
            if (const auto value = values[index]; !value.empty()) {
                result.emplace_back(value);
            } else {
                YDB_LOG_TRACE("Ignore processing for client that got parsing error on column",
                    {"logPrefix", LogPrefix},
                    {"clientId", consumer->GetClientId()},
                    {"columnId", columnId});
                return;
            }
        }

        YDB_LOG_TRACE("Pass rows to purecalc filter",
            {"logPrefix", LogPrefix},
            {"numberRows", numberRows},
            {"clientId", consumer->GetClientId()});
        programRunHandler->ProcessData(result, numberRows, selection);
    }

private:
    // NOLINTNEXTLINE(readability-identifier-naming)
    TStringBuf LogPrefix = "TTopicFilters: ";
    NActors::TActorId Owner_;
    TTopicFiltersConfig Config_;

    ui64 NextCookie_ = 1;   // 0 <=> compilation is not started
    std::unordered_map<ui64, NActors::TActorId> InFlightCompilations_;
    std::unordered_map<NActors::TActorId, IProgramCompileHandler::TPtr> CompileHandlers_;
    std::unordered_map<NActors::TActorId, IProgramRunHandler::TPtr> RunHandlers_;

    // Metrics
    NMonitoring::TDynamicCounterPtr Counters_;
    TStats Stats_;
};

}   // anonymous namespace

ITopicFilters::TPtr CreateTopicFilters(NActors::TActorId owner, TTopicFiltersConfig config, NMonitoring::TDynamicCounterPtr counters) {
    return MakeIntrusive<TTopicFilters>(owner, std::move(config), std::move(counters));
}

}   // namespace NFq::NRowDispatcher
