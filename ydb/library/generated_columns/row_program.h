#pragma once

#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme/scheme_type_info.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/ptr.h>
#include <util/generic/string.h>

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

class IRowProgram {
public:
    virtual ~IRowProgram() = default;

    // Input cells follow the supplied schema. The result is a single serialized cell.
    virtual TString Evaluate(TConstArrayRef<TCell> input) = 0;
};

struct TRowProgramResult {
    THolder<IRowProgram> Program;
    NYql::TIssues Issues;
};

// Keep the row argument and scalar result in the same graph so their identities survive serialization.
TString SerializeRowProgram(NMiniKQL::TRuntimeNode row, NMiniKQL::TRuntimeNode result,
    const NMiniKQL::TTypeEnvironment& env, ui32 langVersion = 0);

TRowProgramResult PrepareRowProgram(TStringBuf program, TConstArrayRef<TRowColumn> input, const TRowColumn& output,
    const NMiniKQL::IFunctionRegistry& registry, ui64 memoryLimit = ProgramMemoryLimit,
    const TAlignedPagePoolCounters* counters = nullptr);

}
