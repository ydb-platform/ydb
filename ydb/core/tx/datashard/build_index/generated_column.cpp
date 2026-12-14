#include "generated_column.h"

#include "../datashard_user_table.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/aligned_page_pool.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

#include <util/string/builder.h>

namespace NKikimr::NDataShard {
namespace {

using NResourceBroker::MakeResourceBrokerID;
using NResourceBroker::TEvResourceBroker;

struct TGeneratedColumnReservation {
    static constexpr ui64 TaskId = 1;

    TActorSystem* const ActorSystem;
    const TActorId Client;
    bool Submitted = true;

    ~TGeneratedColumnReservation() {
        if (Submitted) {
            ActorSystem->Send(new IEventHandle(MakeResourceBrokerID(), Client,
                new TEvResourceBroker::TEvFinishTask(TaskId, true)));
        }
    }
};

NGeneratedColumns::TRowColumn MakeColumnSchema(const TUserTable::TUserColumn& column) {
    return {column.Name, column.Type, column.NotNull, column.TypeMod};
}

class TGeneratedColumnWorker final : public TActorBootstrapped<TGeneratedColumnWorker> {
    struct TInputColumn {
        size_t Position;
        bool Key;
    };

public:
    TGeneratedColumnWorker(const TUserTable& table, const NKikimrIndexBuilder::TColumnBuildSetting& setting,
        const NKikimrConfig::TGeneratedColumnBuildConfig& config, ui64 tabletId, ui64 uploadBatchBytes,
        TVector<ui32>& scanTags)
        : Config(config)
        , TabletId(tabletId)
        , UploadBatchBytes(uploadBatchBytes)
    {
        const auto& expression = setting.default_from_expression();
        for (const auto& name : expression.GetDependencyColumnNames()) {
            const auto column = FindIf(table.Columns, [&](const auto& entry) { return entry.second.Name == name; });
            Y_ENSURE(column != table.Columns.end(), "Unknown generated dependency: " << name);
            InputSchema.push_back(MakeColumnSchema(column->second));

            const size_t keyPosition = FindIndex(table.KeyColumnIds, column->first);
            if (keyPosition < table.KeyColumnIds.size()) {
                InputColumns.push_back({keyPosition, true});
            } else {
                InputColumns.push_back({scanTags.size(), false});
                scanTags.push_back(column->first);
            }
        }
        InputCells.reserve(InputColumns.size());

        const auto& outputName = setting.GetColumnName();
        const auto outputColumn = FindIf(table.Columns, [&](const auto& entry) { return entry.second.Name == outputName; });
        Y_ENSURE(outputColumn != table.Columns.end(), "Unknown generated output column");
        OutputSchema = MakeColumnSchema(outputColumn->second);
        Bytecode = setting.GetGeneratedProgram();
    }

    void Bootstrap(const TActorId& owner) {
        Owner = owner;
        if (!Config.GetMaxEvaluationBatchRows() || !Config.GetMaxEvaluationBatchBytes()
            || !Config.GetMaxResultBatchBytes() || !Config.GetProgramMemoryLimitBytes())
        {
            return FailReady("Generated column build limits must be positive");
        }
        if (Bytecode.size() > Config.GetMaxProgramBytes()) {
            return FailReady("Generated column program exceeds the configured byte limit");
        }

        const ui64 input = Config.GetMaxEvaluationBatchBytes();
        const ui64 result = Config.GetMaxResultBatchBytes();
        // The worker can hold an input batch while the scan retains a lookahead row.
        // Reserve for a result chunk and a pending value, both upload buffers, and
        // the uploader's serialized request. Each upload buffer can cross its
        // byte limit by a full result row.
        ui64 memory = Bytecode.size();
        for (ui64 bytes : {Config.GetProgramMemoryLimitBytes(), input, input, result, result,
                           UploadBatchBytes, result, UploadBatchBytes, result, UploadBatchBytes, result})
        {
            if (bytes > Max<ui64>() - memory) {
                return FailReady("Generated column memory reservation overflows");
            }
            memory += bytes;
        }

        Reservation = std::make_shared<TGeneratedColumnReservation>(TActivationContext::ActorSystem(), SelfId());
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(TGeneratedColumnReservation::TaskId,
            "generated_column_backfill", NResourceBroker::TResourceValues{{1, memory}}, "build_index", 10, nullptr);
        submit->SetOwner(TabletId, 0);
        submit->Task.KeepOnClientDeath = true;
        submit->Task.OwnerLease = Reservation;
        Become(&TThis::StateWaitingForResources);
        Send(MakeResourceBrokerID(), submit.Release());
    }

private:
    void FailReady(const TString& issue) {
        auto ready = MakeHolder<TEvGeneratedColumn::TEvReady>();
        ready->Issues.AddIssue(issue);
        Send(Owner, ready.Release());
        PassAway();
    }

    STFUNC(StateWaitingForResources) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvResourceBroker::TEvResourceAllocated, Handle);
            hFunc(TEvResourceBroker::TEvTaskOperationError, Handle);
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
        }
    }

    void Handle(TEvResourceBroker::TEvTaskOperationError::TPtr& ev) {
        if (ev->Get()->TaskId == TGeneratedColumnReservation::TaskId) {
            Reservation->Submitted = false;
            FailReady(TStringBuilder() << "Cannot reserve memory for generated column backfill: " << ev->Get()->Status.Message);
        }
    }

    void Handle(TEvResourceBroker::TEvResourceAllocated::TPtr& ev) {
        if (ev->Get()->TaskId != TGeneratedColumnReservation::TaskId) {
            return;
        }

        const TAlignedPagePoolCounters counters(AppData()->Counters, "generated_column_backfill");
        auto result = NGeneratedColumns::PrepareRowProgram(
            Bytecode, InputSchema, OutputSchema, *AppData()->FunctionRegistry, Config.GetProgramMemoryLimitBytes(), &counters);
        Bytecode = {};
        Program = std::move(result.Program);

        auto ready = MakeHolder<TEvGeneratedColumn::TEvReady>();
        ready->Success = bool(Program);
        ready->Issues = std::move(result.Issues);
        if (Program) {
            ready->Reservation = Reservation;
        }
        Send(Owner, ready.Release());
        if (Program) {
            Become(&TThis::StateWork);
        } else {
            PassAway();
        }
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvGeneratedColumn::TEvEvaluateBatch, Handle);
            hFunc(TEvGeneratedColumn::TEvResultAck, Handle);
            hFunc(TEvGeneratedColumn::TEvContinueEvaluation, Handle);
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
        }
    }

    void Handle(TEvGeneratedColumn::TEvEvaluateBatch::TPtr& ev) {
        if (ev->Sender != Owner || Batch) {
            return;
        }

        Batch.Reset(ev->Release());
        NextRow = 0;
        StartResult();
    }

    void Handle(TEvGeneratedColumn::TEvResultAck::TPtr& ev) {
        if (ev->Sender == Owner && Batch && !Result) {
            StartResult();
        }
    }

    void Handle(TEvGeneratedColumn::TEvContinueEvaluation::TPtr& ev) {
        if (ev->Sender == SelfId() && Result) {
            EvaluateRows();
        }
    }

    void StartResult() {
        Result = MakeHolder<TEvGeneratedColumn::TEvResultBatch>();
        Result->Reservation = Reservation;
        ResultBytes = 0;
        EvaluateRows();
    }

    TString Evaluate(const TEvGeneratedColumn::TInputRow& input) {
        const auto key = input.Key.GetCells();
        const auto row = input.Cells.GetCells();
        for (const auto& column : InputColumns) {
            InputCells.push_back((column.Key ? key : row)[column.Position]);
        }
        Y_DEFER { InputCells.clear(); };
        return Program->Evaluate(InputCells);
    }

    void EvaluateRows() {
        constexpr size_t MaxRowsPerTurn = 64;
        const auto deadline = TActivationContext::Monotonic() + TDuration::MilliSeconds(1);
        const auto limit = Config.GetMaxResultBatchBytes();
        size_t rows = 0;
        try {
            while (NextRow < Batch->Rows.size()) {
                auto& row = Batch->Rows[NextRow];
                if (PendingValue.empty()) {
                    PendingValue = Evaluate(row);
                    row.Cells = {};
                }
                const auto rowBytes = row.Key.GetBuffer().size() + PendingValue.size();
                Y_ENSURE(rowBytes <= limit, "Generated column result exceeds the backfill result limit of " << limit << " bytes");
                if (rowBytes > limit - ResultBytes) {
                    break;
                }

                ResultBytes += rowBytes;
                Result->Rows.push_back({std::move(row.Key), std::exchange(PendingValue, {})});
                ++NextRow;
                if (NextRow < Batch->Rows.size() &&
                    (++rows == MaxRowsPerTurn || TActivationContext::Monotonic() >= deadline))
                {
                    Send(SelfId(), new TEvGeneratedColumn::TEvContinueEvaluation);
                    return;
                }
            }
        } catch (const TMemoryLimitExceededException&) {
            Result->Issues.AddIssue("Generated column evaluation exceeded its memory limit");
        } catch (...) {
            Result->Issues.AddIssue(TStringBuilder() << "Scan failed " << CurrentExceptionMessage());
        }

        Result->HasMore = Result->Issues.Empty() && NextRow < Batch->Rows.size();
        if (!Result->HasMore) {
            Batch.Reset();
            PendingValue = {};
        }
        Send(Owner, Result.Release());
    }

    const NKikimrConfig::TGeneratedColumnBuildConfig Config;
    const ui64 TabletId;
    const ui64 UploadBatchBytes;
    std::shared_ptr<TGeneratedColumnReservation> Reservation;
    THolder<TEvGeneratedColumn::TEvEvaluateBatch> Batch;
    THolder<TEvGeneratedColumn::TEvResultBatch> Result;
    ui64 ResultBytes = 0;
    size_t NextRow = 0;
    TString PendingValue;

    TActorId Owner;
    TVector<TInputColumn> InputColumns;
    TVector<TCell> InputCells;
    TVector<NGeneratedColumns::TRowColumn> InputSchema;
    NGeneratedColumns::TRowColumn OutputSchema;
    TString Bytecode;
    std::unique_ptr<NGeneratedColumns::IRowProgram> Program;
};

}

IActor* CreateGeneratedColumnWorker(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, const NKikimrConfig::TGeneratedColumnBuildConfig& config,
    ui64 tabletId, ui64 uploadBatchBytes, TVector<ui32>& scanTags)
{
    return new TGeneratedColumnWorker(table, column, config, tabletId, uploadBatchBytes, scanTags);
}

}
