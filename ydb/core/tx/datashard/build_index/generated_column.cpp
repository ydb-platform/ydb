#include "generated_column.h"

#include "../datashard_user_table.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/generated_columns/row_program.h>

#include <util/generic/algorithm.h>

#include <atomic>
#include <memory>

namespace NKikimr::NDataShard {
namespace {

NGeneratedColumns::TRowColumn MakeColumnSchema(const TUserTable::TUserColumn& column) {
    return {column.Name, column.Type, column.NotNull, column.TypeMod};
}

class TGeneratedColumnProgram final : public IGeneratedColumnProgram {
    struct TInputColumn {
        size_t Position;
        bool Key;
    };

public:
    TGeneratedColumnProgram(const TUserTable& table, const NKikimrIndexBuilder::TColumnBuildSetting& setting,
        TVector<ui32>& scanTags)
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

    bool Compile(NYql::TIssues& issues) override {
        if (IsCancelled()) {
            return false;
        }
        if (Program) {
            return true;
        }
        auto result = NGeneratedColumns::PrepareRowProgram(Bytecode, InputSchema, OutputSchema, *AppData()->FunctionRegistry);
        issues.AddIssues(result.Issues);
        if (IsCancelled()) {
            return false;
        }
        Program = std::move(result.Program);
        return bool(Program);
    }

    void Cancel() override {
        Cancelled->store(true);
    }

    bool IsCancelled() const override {
        return Cancelled->load();
    }

    TString Evaluate(TConstArrayRef<TCell> key, TConstArrayRef<TCell> row) override {
        Y_ENSURE(Program, "Generated column program has not been compiled");
        InputCells.clear();
        for (const auto& column : InputColumns) {
            InputCells.push_back((column.Key ? key : row)[column.Position]);
        }
        return Program->Evaluate(InputCells);
    }

private:
    TVector<TInputColumn> InputColumns;
    TVector<TCell> InputCells;
    TVector<NGeneratedColumns::TRowColumn> InputSchema;
    NGeneratedColumns::TRowColumn OutputSchema;
    TString Bytecode;
    const std::shared_ptr<std::atomic<bool>> Cancelled = std::make_shared<std::atomic<bool>>(false);
    THolder<NGeneratedColumns::IRowProgram> Program;
};

}

IGeneratedColumnProgram::TPtr CreateGeneratedColumnProgram(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, TVector<ui32>& scanTags)
{
    return MakeIntrusive<TGeneratedColumnProgram>(table, column, scanTags);
}

}
