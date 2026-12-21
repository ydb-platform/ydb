#include "schema.h"

#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/library/ydb_issue/issue_helpers.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

namespace NKikimr::NGRpcService {
namespace {

using TColumnDescription = NKikimrSchemeOp::TColumnDescription;
using TTableDescription = NKikimrSchemeOp::TTableDescription;
using Ydb::StatusIds;

TAlterValidationError Error(StatusIds::StatusCode status, const TString& message) {
    return {status, NYql::TIssues{MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, message)}};
}

void CopyExistingType(TColumnDescription& description, const TSysTables::TTableColumnInfo& column) {
    description.SetName(column.Name);
    description.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
    if (auto type = NScheme::ProtoColumnTypeFromTypeInfoMod(column.PType, column.PTypeMod); type.TypeInfo) {
        *description.MutableTypeInfo() = *type.TypeInfo;
    }
}

} // namespace

TAlterValidationResult BuildAlterValidationInput(const NSchemeCache::TSchemeCacheNavigate::TEntry& snapshot,
    const TTableDescription& alterDelta)
{
    TAlterValidationInput input;
    THashMap<TStringBuf, const TColumnDescription*> expressions;
    THashMap<TStringBuf, bool> notNullOverrides;
    bool needsRowContext = false;
    for (const auto& column : alterDelta.GetColumns()) {
        const auto& name = column.GetName();
        if (!column.HasType() && column.HasNotNull()) {
            notNullOverrides[name] = column.GetNotNull();
        }
        if (!column.HasDefaultFromExpression()) {
            continue;
        }
        if (!expressions.emplace(name, &column).second) {
            return Error(StatusIds::BAD_REQUEST, TStringBuilder() << "Duplicate column: " << name);
        }
        input.ColumnsToValidate.insert(name);
        needsRowContext |= !column.GetDefaultFromExpression().GetWritable();
    }
    if (expressions.empty()) {
        return input;
    }

    for (const auto& [_, column] : snapshot.Columns) {
        const auto* change = expressions.Value(column.Name, nullptr);
        if (!change && !needsRowContext) {
            continue;
        }
        if (change && change->HasType()) {
            return Error(StatusIds::SCHEME_ERROR, TStringBuilder() << "Column already exists: " << column.Name);
        }
        auto& description = *input.Schema.AddColumns();
        CopyExistingType(description, column);
        description.SetNotNull(snapshot.NotNullColumns.contains(column.Name));

        if (!change) {
            if (column.IsDefaultFromExpression() && column.DefaultExpression->IsGenerated()) {
                description.MutableDefaultFromExpression()->SetWritable(false);
            }
            continue;
        }
        const auto& expression = change->GetDefaultFromExpression();
        // Generated expressions see the snapshot nullability. SET DEFAULT sees the requested nullability.
        if (expression.GetWritable()) {
            if (const auto* notNull = notNullOverrides.FindPtr(column.Name)) {
                description.SetNotNull(*notNull);
            }
        }
        *description.MutableDefaultFromExpression() = expression;
        expressions.erase(column.Name);
    }

    for (const auto& [name, column] : expressions) {
        if (!column->HasType()) {
            return Error(StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown column: " << name);
        }
        *input.Schema.AddColumns() = *column;
    }
    return input;
}

} // namespace NKikimr::NGRpcService
