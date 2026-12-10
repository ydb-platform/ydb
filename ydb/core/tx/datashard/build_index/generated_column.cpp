#include "generated_column.h"

#include "../datashard_user_table.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/aligned_page_pool.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

#include <util/string/builder.h>

namespace NKikimr::NDataShard {
namespace {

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
        const NKikimrConfig::TGeneratedColumnBuildConfig& config, TVector<ui32>& scanTags)
        : Config(config)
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
        auto ready = MakeHolder<TEvGeneratedColumn::TEvReady>();
        if (!Config.GetMaxEvaluationBatchRows() || !Config.GetMaxEvaluationBatchBytes()
            || !Config.GetMaxResultBatchBytes() || !Config.GetProgramMemoryLimitBytes())
        {
            ready->Issues.AddIssue("Generated column build limits must be positive");
        } else if (Bytecode.size() > Config.GetMaxProgramBytes()) {
            ready->Issues.AddIssue("Generated column program exceeds the configured byte limit");
        } else {
            const TAlignedPagePoolCounters counters(AppData()->Counters, "generated_column_backfill");
            auto result = NGeneratedColumns::PrepareRowProgram(
                Bytecode, InputSchema, OutputSchema, *AppData()->FunctionRegistry, Config.GetProgramMemoryLimitBytes(), &counters);
            Program = std::move(result.Program);
            ready->Success = bool(Program);
            ready->Issues = std::move(result.Issues);
        }
        Bytecode = {};
        Send(Owner, ready.Release());
        if (Program) {
            Become(&TThis::StateWork);
        } else {
            PassAway();
        }
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvGeneratedColumn::TEvEvaluateBatch, Handle);
            hFunc(TEvGeneratedColumn::TEvResultAck, Handle);
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
        }
    }

    void Handle(TEvGeneratedColumn::TEvEvaluateBatch::TPtr& ev) {
        if (ev->Sender != Owner || Batch) {
            return;
        }

        Batch.Reset(ev->Release());
        NextRow = 0;
        SendResult();
    }

    void Handle(TEvGeneratedColumn::TEvResultAck::TPtr& ev) {
        if (ev->Sender == Owner && Batch) {
            SendResult();
        }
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

    void SendResult() {
        auto result = MakeHolder<TEvGeneratedColumn::TEvResultBatch>();
        const auto limit = Config.GetMaxResultBatchBytes();
        ui64 bytes = 0;
        try {
            while (NextRow < Batch->Rows.size()) {
                auto& row = Batch->Rows[NextRow];
                if (PendingValue.empty()) {
                    PendingValue = Evaluate(row);
                    row.Cells = {};
                }
                const auto rowBytes = row.Key.GetBuffer().size() + PendingValue.size();
                Y_ENSURE(rowBytes <= limit, "Generated column result exceeds the backfill result limit of " << limit << " bytes");
                if (rowBytes > limit - bytes) {
                    break;
                }

                bytes += rowBytes;
                result->Rows.push_back({std::move(row.Key), std::exchange(PendingValue, {})});
                ++NextRow;
            }
        } catch (const TMemoryLimitExceededException&) {
            result->Issues.AddIssue("Generated column evaluation exceeded its memory limit");
        } catch (...) {
            result->Issues.AddIssue(TStringBuilder() << "Scan failed " << CurrentExceptionMessage());
        }

        result->HasMore = result->Issues.Empty() && NextRow < Batch->Rows.size();
        if (!result->HasMore) {
            Batch.Reset();
            PendingValue = {};
        }
        Send(Owner, result.Release());
    }

    const NKikimrConfig::TGeneratedColumnBuildConfig Config;
    THolder<TEvGeneratedColumn::TEvEvaluateBatch> Batch;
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
    TVector<ui32>& scanTags)
{
    return new TGeneratedColumnWorker(table, column, config, scanTags);
}

}
