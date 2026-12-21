#include "schema.h"

#include <ydb/core/protos/generated_column.pb.h>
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

void ApplyExpressionChange(TColumnDescription& description, const TColumnDescription& change,
    const THashMap<TStringBuf, bool>& notNullOverrides)
{
    const auto& expression = change.GetDefaultFromExpression();
    // Generated expressions see the snapshot nullability. SET DEFAULT sees the requested nullability.
    if (expression.GetWritable()) {
        if (const auto* notNull = notNullOverrides.FindPtr(change.GetName())) {
            description.SetNotNull(*notNull);
        }
    }
    *description.MutableDefaultFromExpression() = expression;
}

} // namespace

TAlterValidationResult BuildAlterValidationInput(const NSchemeCache::TSchemeCacheNavigate::TEntry& snapshot,
    const TTableDescription& alterDelta)
{
    TAlterValidationInput input;
    THashMap<TStringBuf, const TColumnDescription*> pendingExpressions;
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

        if (!pendingExpressions.emplace(name, &column).second) {
            return Error(StatusIds::BAD_REQUEST, TStringBuilder() << "Duplicate column: " << name);
        }
        input.ColumnsToValidate.insert(name);
        needsRowContext |= !column.GetDefaultFromExpression().GetWritable();
    }
    if (pendingExpressions.empty()) {
        return input;
    }

    for (const auto& [_, column] : snapshot.Columns) {
        const auto* change = pendingExpressions.Value(column.Name, nullptr);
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

        ApplyExpressionChange(description, *change, notNullOverrides);
        pendingExpressions.erase(column.Name);
    }

    for (const auto& [name, column] : pendingExpressions) {
        if (!column->HasType()) {
            return Error(StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown column: " << name);
        }
        *input.Schema.AddColumns() = *column;
    }
    return input;
}

} // namespace NKikimr::NGRpcService
