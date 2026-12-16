#pragma once

#include "registry.h"

#include <ydb/core/formats/arrow/printer/printer.h>
#include <ydb/core/formats/arrow/process_columns.h>
#include <ydb/core/formats/arrow/program/custom_registry.h>
#include <ydb/core/formats/arrow/program/graph_execute.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/columnshard/engines/scheme/indexes/abstract/checker.h>

#include <ydb/library/formats/arrow/protos/ssa.pb.h>

namespace NKikimr::NOlap {

class TProgramContainer {
private:
    using TColumnInfo = NArrow::NSSA::TColumnInfo;
    NKikimrSSA::TProgram ProgramProto;
    std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph> Program;
    std::shared_ptr<arrow::RecordBatch> ProgramParameters;   // TODO
    NArrow::NSSA::TKernelsRegistry KernelsRegistry;
    std::optional<THashSet<ui32>> OverrideProcessingColumnsSet;
    std::optional<std::vector<ui32>> OverrideProcessingColumnsVector;
    // Unit tests turn hints on without AppData feature flags. Production uses EnableCsPatternIndexHints.
    bool PatternIndexHintsEnabled = false;
    bool DeduplicationEnabled = false;

public:
    bool IsGenerated(const ui32 columnId) const {
        if (!Program) {
            return false;
        }
        return Program->IsGenerated(columnId);
    }

    const THashSet<ui32>& GetSourceColumns() const;
    const THashSet<ui32>& GetEarlyFilterColumns() const;
    const THashSet<ui32>& GetProcessingColumns() const;

    TString ProtoDebugString() const {
        return TStringBuilder{}
            << "Proto:" << Endl
            << ProgramProto.DebugString()
            << "Pretty:" << Endl
            << NKikimr::NArrow::NPrinter::SSAToPrettyString(ProgramProto);
    }

    TString DebugString() const {
        return Program ? Program->DebugString() : "NO_PROGRAM";
    }

    bool HasDistinctCommand() const {
        for (const auto& cmd : ProgramProto.GetCommand()) {
            if (cmd.GetLineCase() == NKikimrSSA::TProgram::TCommand::kDistinct) {
                return true;
            }
        }
        return false;
    }

    std::optional<ui32> GetDistinctKeyColumnIdOptional() const {
        for (const auto& cmd : ProgramProto.GetCommand()) {
            if (cmd.GetLineCase() != NKikimrSSA::TProgram::TCommand::kDistinct) {
                continue;
            }
            const auto& distinct = cmd.GetDistinct();
            // Id is optional in proto; 0 is a valid column id when explicitly set (do not treat as "unset").
            if (distinct.HasKeyColumn() && distinct.GetKeyColumn().HasId()) {
                return static_cast<ui32>(distinct.GetKeyColumn().GetId());
            }
            return std::nullopt;
        }
        return std::nullopt;
    }

    bool HasProcessingColumnIds() const {
        return !!Program || !!OverrideProcessingColumnsVector;
    }
    // Columns and their order expected in the result of a read without a program
    const std::optional<std::vector<ui32>>& GetOverrideProcessingColumnsVector() const {
        return OverrideProcessingColumnsVector;
    }

    void OverrideProcessingColumns(const std::vector<TString>& data, const NArrow::NSSA::IColumnResolver& resolver) {
        if (data.empty()) {
            return;
        }
        YDB_LOG_VERIFY(!Program);
        std::vector<ui32> columnsVector;
        THashSet<ui32> columnsSet;
        for (auto&& i : data) {
            const ui32 id = resolver.GetColumnIdVerified(i);
            columnsVector.emplace_back(id);
            columnsSet.emplace(id);
        }
        OverrideProcessingColumnsVector = std::move(columnsVector);
        OverrideProcessingColumnsSet = std::move(columnsSet);
    }

    void OverrideProcessingColumns(const std::vector<ui32>& data) {
        std::vector<ui32> columnsVector = data;
        THashSet<ui32> columnsSet(data.begin(), data.end());
        OverrideProcessingColumnsVector = std::move(columnsVector);
        OverrideProcessingColumnsSet = std::move(columnsSet);
    }

    void EnableDeduplication() {
        YDB_LOG_VERIFY(!Program);
        DeduplicationEnabled = true;
    }

    bool HasDeduplication() const {
        return DeduplicationEnabled;
    }

    void SetPatternIndexHintsEnabled(const bool value) {
        PatternIndexHintsEnabled = value;
    }

    [[nodiscard]] TConclusionStatus Init(
        const NArrow::NSSA::IColumnResolver& columnResolver, NKikimrSchemeOp::EOlapProgramType programType, TString serializedProgram) noexcept;
    [[nodiscard]] TConclusionStatus Init(
        const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TOlapProgram& olapProgramProto) noexcept;
    [[nodiscard]] TConclusionStatus Init(const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TProgram& programProto) noexcept;

    const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph>& GetChainVerified() const {
        YDB_LOG_VERIFY(!!Program);
        return Program;
    }

    const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph>& GetGraphOptional() const {
        return Program;
    }

    [[nodiscard]] TConclusion<std::unique_ptr<NArrow::NAccessor::TAccessorsCollection>> ApplyProgram(
        std::unique_ptr<NArrow::NAccessor::TAccessorsCollection>&& collection) const;
    [[nodiscard]] TConclusion<std::shared_ptr<arrow::RecordBatch>> ApplyProgram(
        const std::shared_ptr<arrow::RecordBatch>& batch, const NArrow::NSSA::IColumnResolver& resolver) const;

    bool HasProgram() const;

private:
    [[nodiscard]] TConclusionStatus ParseProgram(const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TProgram& program);
};

}   // namespace NKikimr::NOlap
