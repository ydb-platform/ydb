#pragma once

#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme/scheme_type_info.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NKikimr::NSqlRowProgram {

struct TSqlColumn {
    TString Name;
    NScheme::TTypeInfo Type;
    bool NotNull = false;
    TString TypeMod;
};

class ISqlProgram {
public:
    virtual ~ISqlProgram() = default;

    // Input and serialized output cells follow the order of the supplied schemas.
    // A program is owned by one scan and evaluates one row at a time.
    virtual TString Evaluate(TConstArrayRef<TCell> input) = 0;
};

struct TSqlProgramCompileResult {
    THolder<ISqlProgram> Program;
    NYql::TIssues Issues;
};

// Compile a row expression selecting from Input. The returned program owns its
// compiler and runtime state and can be reused for every row of a scan.
TSqlProgramCompileResult CompileSqlProgram(TString sql,
    TConstArrayRef<TSqlColumn> inputSchema, TConstArrayRef<TSqlColumn> outputSchema,
    bool ansiInForEmptyOrNullableItemsCollections = true);

}
