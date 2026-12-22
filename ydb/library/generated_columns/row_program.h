#pragma once

#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme/scheme_type_info.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/string.h>
#include <util/generic/ylimits.h>

#include <memory>

class IRandomProvider;
class ITimeProvider;

namespace Ydb {
class Value;
}

namespace NKikimr {
struct TAlignedPagePoolCounters;
}

namespace NKikimr::NMiniKQL {

class IFunctionRegistry;
struct TRuntimeNode;
class TTypeEnvironment;

}

namespace NKikimr::NGeneratedColumns {

inline constexpr ui64 ProgramMemoryLimit = 32 * 1024 * 1024;

struct TRowColumn {
    TString Name;
    NScheme::TTypeInfo Type;
    bool NotNull = false;
    TString TypeMod;
};

struct TRowProgramValue {
    TString Serialized;
    ui64 CellBytes;
};

class IRowProgram {
public:
    virtual ~IRowProgram() = default;

    // Input cells follow the supplied schema. The result is a single serialized cell.
    virtual TRowProgramValue Evaluate(TConstArrayRef<TCell> input, ui64 maxSerializedBytes = Max<ui64>()) = 0;
};

struct TRowProgramResult {
    std::unique_ptr<IRowProgram> Program;
    NYql::TIssues Issues;
};

// Serialize both nodes together so references to the row argument keep the same identity.
TString SerializeRowProgram(NMiniKQL::TRuntimeNode row, NMiniKQL::TRuntimeNode result,
    const NMiniKQL::TTypeEnvironment& env, ui32 langVersion = 0);

TRowProgramResult PrepareRowProgram(TStringBuf program, TConstArrayRef<TRowColumn> input, const TRowColumn& output,
    const NMiniKQL::IFunctionRegistry& registry, ui64 memoryLimit = ProgramMemoryLimit,
    const TAlignedPagePoolCounters* counters = nullptr);

Ydb::Value EvaluateDefaultProgram(TStringBuf program, const TRowColumn& output,
    const NMiniKQL::IFunctionRegistry& registry, IRandomProvider& random, ITimeProvider& time,
    ui64 memoryLimit, ui64 maxCellBytes);

}
