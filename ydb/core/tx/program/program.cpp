#include "builder.h"
#include "program.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/program/collection.h>
#include <ydb/core/formats/arrow/program/execution.h>
#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

const THashSet<ui32>& TProgramContainer::GetSourceColumns() const {
    if (!Program) {
        return Default<THashSet<ui32>>();
    }
    return Program->GetSourceColumns();
}

bool TProgramContainer::HasProgram() const {
    return !!Program;
}

const THashSet<ui32>& TProgramContainer::GetEarlyFilterColumns() const {
    if (!Program) {
        return Default<THashSet<ui32>>();
    }
    return Program->GetFilterColumns();
}

TConclusionStatus TProgramContainer::Init(
    const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TProgram& programProto) try {
    ProgramProto = programProto;
    if (IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD)) {
        TString out;
        ::google::protobuf::TextFormat::PrintToString(programProto, &out);
        YDB_LOG_DEBUG("",
            {"event", "parse_program"},
            {"program", out});
    }

    if (programProto.HasKernels()) {
        try {
            if (!KernelsRegistry.Parse(programProto.GetKernels())) {
                return TConclusionStatus::Fail("Can't parse kernels");
            }
        } catch (...) {
            YDB_LOG_ERROR("",
                {"event", "program_parsed_error"},
                {"result", CurrentExceptionMessage()});
            return TConclusionStatus::Fail(TStringBuilder() << "Can't initialize program, exception thrown: " << CurrentExceptionMessage());
        }
    }

    auto parseStatus = ParseProgram(columnResolver, programProto);
    if (parseStatus.IsFail()) {
        return parseStatus;
    }
    YDB_LOG_DEBUG("",
        {"event", "program_parsed"},
        {"result", DebugString()});
    return TConclusionStatus::Success();
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

TConclusionStatus TProgramContainer::Init(
    const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TOlapProgram& olapProgramProto) try {
    NKikimrSSA::TProgram programProto;
    if (!programProto.ParseFromString(olapProgramProto.GetProgram())) {
        return TConclusionStatus::Fail("Can't parse TProgram protobuf");
    }

    if (olapProgramProto.HasParameters()) {
        Y_ABORT_UNLESS(olapProgramProto.HasParametersSchema(), "Parameters are present, but there is no schema.");

        auto schema = NArrow::DeserializeSchema(olapProgramProto.GetParametersSchema());
        ProgramParameters = NArrow::DeserializeBatch(olapProgramProto.GetParameters(), schema);
    }

    ProgramProto = programProto;

    auto initStatus = Init(columnResolver, ProgramProto);
    if (initStatus.IsFail()) {
        return initStatus;
    }
    return TConclusionStatus::Success();
} catch (const NConclusion::TVerifyFailedException& e) {
    return TConclusionStatus::Fail(e.what());
}

TConclusionStatus TProgramContainer::Init(
    const NArrow::NSSA::IColumnResolver& columnResolver, NKikimrSchemeOp::EOlapProgramType programType, TString serializedProgram) {
    Y_ABORT_UNLESS(serializedProgram);
    Y_ABORT_UNLESS(!OverrideProcessingColumnsVector);

    NKikimrSSA::TOlapProgram olapProgramProto;

    switch (programType) {
        case NKikimrSchemeOp::EOlapProgramType::OLAP_PROGRAM_SSA_PROGRAM_WITH_PARAMETERS:
            if (!olapProgramProto.ParseFromString(serializedProgram)) {
                return TConclusionStatus::Fail("Can't parse TOlapProgram protobuf");
            }

            break;
        default:
            return TConclusionStatus::Fail(TStringBuilder() << "Unsupported olap program version: " << (ui32)programType);
    }

    return Init(columnResolver, olapProgramProto);
}

TConclusionStatus TProgramContainer::ParseProgram(const NArrow::NSSA::IColumnResolver& columnResolver, const NKikimrSSA::TProgram& program) {
    using TId = NKikimrSSA::TProgram::TCommand;

    YDB_LOG_DEBUG("",
        {"parseProtoProgram", program.DebugString()});
    NArrow::NSSA::TProgramBuilder programBuilder(columnResolver, KernelsRegistry);
    if (PatternIndexHintsEnabled || (HasAppData() && AppData()->FeatureFlags.GetEnableCsPatternIndexHints())) {
        programBuilder.EnablePatternIndexHints();
    }
    if (DeduplicationEnabled) {
        programBuilder.EnableDeduplication();
    }
    bool hasProjection = false;
    for (auto& cmd : program.GetCommand()) {
        switch (cmd.GetLineCase()) {
            case TId::kAssign: {
                auto status = programBuilder.ReadAssign(cmd.GetAssign(), ProgramParameters);
                if (status.IsFail()) {
                    return status;
                }
                break;
            }
            case TId::kFilter: {
                auto status = programBuilder.ReadFilter(cmd.GetFilter());
                if (status.IsFail()) {
                    return status;
                }
                break;
            }
            case TId::kProjection: {
                auto status = programBuilder.ReadProjection(cmd.GetProjection());
                if (status.IsFail()) {
                    return status;
                }
                hasProjection = true;
                break;
            }
            case TId::kGroupBy: {
                auto status = programBuilder.ReadGroupBy(cmd.GetGroupBy());
                if (status.IsFail()) {
                    return status;
                }
                break;
            }
            case TId::kDistinct: {
                auto status = programBuilder.ReadDistinct(cmd.GetDistinct());
                if (status.IsFail()) {
                    return status;
                }
                break;
            }
            case TId::LINE_NOT_SET:
                return TConclusionStatus::Fail("incorrect SSA line case");
        }
    }
    if (!hasProjection) {
        return TConclusionStatus::Fail("program has no projections");
    }
    if (HasAppData() && AppData()->FeatureFlags.GetEnableCsIndexReadMemoryTracking()) {
        programBuilder.EnableIndexMemoryReserve();
    }
    auto programStatus = programBuilder.Finish();
    if (programStatus.IsFail()) {
        return programStatus;
    }
    Program = programStatus.DetachResult();
    return TConclusionStatus::Success();
}

const THashSet<ui32>& TProgramContainer::GetProcessingColumns() const {
    if (!Program) {
        if (OverrideProcessingColumnsSet) {
            return *OverrideProcessingColumnsSet;
        }
        return Default<THashSet<ui32>>();
    }
    return Program->GetSourceColumns();
}

TConclusion<std::unique_ptr<NArrow::NAccessor::TAccessorsCollection>> TProgramContainer::ApplyProgram(
    std::unique_ptr<NArrow::NAccessor::TAccessorsCollection>&& collection) const {
    if (Program) {
        NArrow::NSSA::TFakeDataSource fakeSource;
        return Program->Apply(fakeSource, std::move(collection));
    } else if (OverrideProcessingColumnsVector) {
        collection->RemainOnly(*OverrideProcessingColumnsVector, true);
    }
    return std::move(collection);
}

TConclusion<std::shared_ptr<arrow::RecordBatch>> TProgramContainer::ApplyProgram(
    const std::shared_ptr<arrow::RecordBatch>& batch, const NArrow::NSSA::IColumnResolver& resolver) const {
    auto resources = std::make_unique<NArrow::NAccessor::TAccessorsCollection>(batch, resolver);
    auto status = ApplyProgram(std::move(resources));
    if (status.IsFail()) {
        return status;
    }
    return status.GetResult()->ToBatch();
}

}   // namespace NKikimr::NOlap
