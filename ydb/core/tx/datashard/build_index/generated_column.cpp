#include "generated_column.h"

#include "../datashard_user_table.h"

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/aligned_page_pool.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

#include <util/string/builder.h>

namespace NKikimr::NDataShard {
// Payload budget, excluding container/allocator metadata and actor/runtime overhead.
// Keep every intermediate sum/product checked: configuration fields are uint64.
bool TryCalculateGeneratedColumnReservation(ui64 bytecode, ui64 program, ui64 input,
    ui64 result, ui64 upload, ui64& memory)
{
    const auto add = [](ui64 a, ui64 b, ui64& sum) {
        if (b > Max<ui64>() - a) {
            return false;
        }
        sum = a + b;
        return true;
    };
    const auto multiply = [](ui64 bytes, ui64 count, ui64& product) {
        if (bytes > Max<ui64>() / count) {
            return false;
        }
        product = bytes * count;
        return true;
    };
    ui64 inputAndLookahead, resultAndPending, uploadWithOvershoot, buffersAndRequest;
    return multiply(input, 2, inputAndLookahead)
        && multiply(result, 2, resultAndPending)
        && add(upload, result, uploadWithOvershoot)
        // Two upload buffers plus one serialized request, each including a full extra result row.
        && multiply(uploadWithOvershoot, 3, buffersAndRequest)
        && add(bytecode, program, memory)
        && add(memory, inputAndLookahead, memory)
        && add(memory, resultAndPending, memory)
        && add(memory, buffersAndRequest, memory);
}

namespace {

using NResourceBroker::MakeResourceBrokerID;
using NResourceBroker::TEvResourceBroker;

NGeneratedColumns::TRowColumn MakeColumnSchema(const TUserTable::TUserColumn& column) {
    return {column.Name, column.Type, column.NotNull, column.TypeMod};
}

class TGeneratedColumnWorker final : public TActorBootstrapped<TGeneratedColumnWorker> {
    static constexpr ui64 ReservationTaskId = 1;

    struct TInputColumn {
        size_t Position;
        bool Key;
    };

public:
    TGeneratedColumnWorker(const TUserTable& table, const NKikimrIndexBuilder::TColumnBuildSetting& setting,
        const NKikimrConfig::TGeneratedColumnBuildConfig& config, ui64 tabletId, ui64 uploadBatchBytes,
        const TColumnsTags& tags, TVector<ui32>& scanTags)
        : Config(config)
        , TabletId(tabletId)
        , UploadBatchBytes(uploadBatchBytes)
    {
        const auto& expression = setting.default_from_expression();
        for (const auto& name : expression.GetDependencyColumnNames()) {
            const auto* columnId = tags.FindPtr(name);
            Y_ENSURE(columnId, "Unknown generated dependency: " << name);
            const auto& column = table.Columns.at(*columnId);
            InputSchema.push_back(MakeColumnSchema(column));

            const size_t keyPosition = FindIndex(table.KeyColumnIds, *columnId);
            if (keyPosition < table.KeyColumnIds.size()) {
                InputColumns.push_back({keyPosition, true});
            } else {
                InputColumns.push_back({scanTags.size(), false});
                scanTags.push_back(*columnId);
            }
        }
        InputCells.reserve(InputColumns.size());

        OutputSchema = MakeColumnSchema(table.Columns.at(setting.GetColumnId()));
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

        ui64 memory;
        if (!TryCalculateGeneratedColumnReservation(Bytecode.size(), Config.GetProgramMemoryLimitBytes(),
            Config.GetMaxEvaluationBatchBytes(), Config.GetMaxResultBatchBytes(), UploadBatchBytes, memory))
        {
            return FailReady("Generated column memory reservation overflows");
        }

        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(ReservationTaskId,
            "generated_column_backfill", NResourceBroker::TResourceValues{{1, memory}}, "build_index", 10, nullptr);
        submit->SetOwner(TabletId, 0);
        const auto broker = MakeResourceBrokerID();
        Reservation = submit->MakeReservation(*TActivationContext::ActorSystem(), SelfId(), broker);
        Become(&TThis::StateWaitingForResources);
        Send(broker, submit.Release());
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
        if (ev->Get()->TaskId == ReservationTaskId) {
            Reservation.Disarm();
            FailReady(TStringBuilder() << "Cannot reserve memory for generated column backfill: " << ev->Get()->Status.Message);
        }
    }

    void Handle(TEvResourceBroker::TEvResourceAllocated::TPtr& ev) {
        if (ev->Get()->TaskId != ReservationTaskId) {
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

    // Ready allows one EvaluateBatch in flight. Each ResultBatch with HasMore waits for the owner's Ack;
    // the final result allows the next batch. Only self-sent continuations resume evaluation within a result.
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
        EvaluateRows();
    }

    TString Evaluate(const TEvGeneratedColumn::TInputRow& input) {
        const auto key = input.Key.GetCells();
        Y_DEFER { InputCells.clear(); RowCells.clear(); };
        Y_ENSURE(TSerializedCellVec::TryParseCells(input.Cells, RowCells));
        const TConstArrayRef<TCell> row = RowCells;
        for (const auto& column : InputColumns) {
            InputCells.push_back((column.Key ? key : row)[column.Position]);
        }
        return Program->Evaluate(InputCells);
    }

    bool AppendResultRow() {
        const auto limit = Config.GetMaxResultBatchBytes();
        auto& row = Batch->Rows[NextRow];
        if (PendingValue.empty()) {
            PendingValue = Evaluate(row);
            TString().swap(row.Cells);
        }
        const auto rowBytes = row.Key.GetBuffer().size() + PendingValue.size();
        Y_ENSURE(rowBytes <= limit, "Generated column result exceeds the backfill result limit of " << limit << " bytes");
        if (rowBytes > limit - Result->ResultBytes) {
            return false;
        }

        Result->ResultBytes += rowBytes;
        Result->Rows.push_back({std::move(row.Key), std::exchange(PendingValue, {}), row.ReadBytes});
        ++NextRow;
        return true;
    }

    void EvaluateRows() {
        constexpr size_t MaxRowsPerTurn = 64;
        const auto deadline = TActivationContext::Monotonic() + TDuration::MilliSeconds(1);
        size_t rows = 0;
        try {
            while (NextRow < Batch->Rows.size()) {
                if (!AppendResultRow()) {
                    break;
                }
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

        if (!Result->Issues.Empty()) {
            Result->Rows.clear();
            Result->ResultBytes = 0;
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
    NResourceBroker::TResourceReservation Reservation;
    THolder<TEvGeneratedColumn::TEvEvaluateBatch> Batch;
    THolder<TEvGeneratedColumn::TEvResultBatch> Result;
    size_t NextRow = 0;
    TString PendingValue;

    TActorId Owner;
    TVector<TInputColumn> InputColumns;
    TVector<TCell> InputCells;
    TVector<TCell> RowCells;
    TVector<NGeneratedColumns::TRowColumn> InputSchema;
    NGeneratedColumns::TRowColumn OutputSchema;
    TString Bytecode;
    std::unique_ptr<NGeneratedColumns::IRowProgram> Program;
};

}

IActor* CreateGeneratedColumnWorker(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, const NKikimrConfig::TGeneratedColumnBuildConfig& config,
    ui64 tabletId, ui64 uploadBatchBytes, const TColumnsTags& tags, TVector<ui32>& scanTags)
{
    return new TGeneratedColumnWorker(table, column, config, tabletId, uploadBatchBytes, tags, scanTags);
}

}
