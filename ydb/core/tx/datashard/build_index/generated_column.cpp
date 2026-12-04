#include "generated_column.h"

#include "../datashard_user_table.h"

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/library/generated_columns/sql_program.h>

#include <yql/essentials/ast/yql_ast_escaping.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/stream/str.h>
#include <util/string/builder.h>

#include <atomic>
#include <memory>

namespace NKikimr::NDataShard {
namespace {

NGeneratedColumns::TSqlColumn MakeColumnSchema(const TUserTable::TUserColumn& column) {
    return {column.Name, column.Type, column.NotNull, column.TypeMod};
}

TString QuoteIdentifier(const TString& name) {
    TStringStream result;
    NYql::EscapeArbitraryAtom(name, '`', &result);
    return result.Str();
}

TString BuildQuery(const TString& expression, const TString& outputName, NScheme::TTypeInfo outputType) {
    TString value = TStringBuilder() << '(' << expression << ')';
    if (outputType.GetTypeId() == NScheme::NTypeIds::JsonDocument) {
        // PureCalc's limited view returns Json from JSON_QUERY.
        value = TStringBuilder() << "CAST(" << value << " AS JsonDocument)";
    }
    return TStringBuilder() << "SELECT " << value << " AS " << QuoteIdentifier(outputName) << " FROM Input;";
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
        THashSet<TString> seen;
        for (size_t i = 0; i < table.KeyColumnIds.size(); ++i) {
            const auto& column = table.Columns.at(table.KeyColumnIds[i]);
            InputColumns.push_back({i, true});
            InputSchema.push_back(MakeColumnSchema(column));
            seen.insert(column.Name);
        }

        const auto& expression = setting.default_from_expression();
        for (const auto& name : expression.GetDependencyColumnNames()) {
            if (!seen.insert(name).second) {
                continue;
            }

            const auto column = FindIf(table.Columns, [&](const auto& entry) { return entry.second.Name == name; });
            Y_ENSURE(column != table.Columns.end(), "Unknown generated dependency: " << name);
            InputColumns.push_back({scanTags.size(), false});
            InputSchema.push_back(MakeColumnSchema(column->second));
            scanTags.push_back(column->first);
        }
        InputCells.reserve(InputColumns.size());

        const auto& outputName = setting.GetColumnName();
        const auto outputColumn = FindIf(table.Columns, [&](const auto& entry) { return entry.second.Name == outputName; });
        Y_ENSURE(outputColumn != table.Columns.end(), "Unknown generated output column");
        OutputSchema.push_back(MakeColumnSchema(outputColumn->second));
        Query = BuildQuery(expression.GetExprText(), outputName, outputColumn->second.Type);
    }

    bool Compile(NYql::TIssues& issues) override {
        if (IsCancelled()) {
            return false;
        }
        if (Program) {
            return true;
        }
        auto result = NGeneratedColumns::CompileSqlProgram(Query, InputSchema, OutputSchema);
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

    TStringBuf GetQuery() const override {
        return Query;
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
    TVector<NGeneratedColumns::TSqlColumn> InputSchema;
    TVector<NGeneratedColumns::TSqlColumn> OutputSchema;
    TString Query;
    const std::shared_ptr<std::atomic<bool>> Cancelled = std::make_shared<std::atomic<bool>>(false);
    THolder<NGeneratedColumns::ISqlProgram> Program;
};

}

IGeneratedColumnProgram::TPtr CreateGeneratedColumnProgram(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, TVector<ui32>& scanTags)
{
    return MakeIntrusive<TGeneratedColumnProgram>(table, column, scanTags);
}

}
