#pragma once

#include "column_expression_sql.h"

#include <util/generic/array_ref.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NMiniKQL {
class IFunctionRegistry;
}

namespace NYql {

struct TTypeAnnotationContext;

// One SQL definition to compile or validate against its declared column type.
struct TGeneratedColumnDefinition {
    TString Name;
    TString Expression; // Raw SQL between GENERATED ALWAYS AS (...).
    // If supplied, also check whether the expression can initialize this column.
    const TTypeAnnotationNode* DeclaredType = nullptr;
    ui32 ExprTextVersion = 1;
};

// Borrowed for the duration of validation. RowType describes all available inputs,
// including their nullability. RowType and DeclaredType may come from another expression
// context. GeneratedColumns also includes forward declarations.
struct TGeneratedColumnValidation {
    const TStructExprType& RowType;
    const THashSet<TString>& GeneratedColumns;
    // The YQL environment used with the destination TExprContext. UDF annotation
    // additionally requires Types.UdfResolver and Types.UserDataStorage.
    TTypeAnnotationContext& Types;
    // Without a registry, expressions invoking UDFs cannot establish a trusted binding.
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    bool DisablePgCompatibility;
    bool ForBackfill = false;
};

// The row lambda and the source columns needed to evaluate it.
struct TCompiledGeneratedColumn {
    TExprNode::TPtr Lambda; // Valid for the lifetime of the caller's TExprContext.
    TVector<TString> Dependencies; // Sorted before returning a validated expression.
};

// Validate one raw expression against a row schema, including the resolved overloads.
// Supply DeclaredType when validating a column definition, or omit it to infer the result type.
TMaybe<TCompiledGeneratedColumn> ValidateGeneratedColumn(const TGeneratedColumnDefinition& column,
    const TColumnExpressionSql& sql, const TGeneratedColumnValidation& validation, TExprContext& ctx);

// validate=true requires a schema and validates each definition independently.
// validate=false compiles one SELECT for the batch and returns unannotated row
// lambdas in input order. Both modes report diagnostics through ctx.
TMaybe<TVector<TCompiledGeneratedColumn>> CompileGeneratedColumns(TConstArrayRef<TGeneratedColumnDefinition> columns,
    const TColumnExpressionSql& sql, TExprContext& ctx, bool validate,
    const TGeneratedColumnValidation* schema = nullptr);

} // namespace NYql
