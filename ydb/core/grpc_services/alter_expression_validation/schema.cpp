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
    THashMap<TStringBuf, bool> notNullOverrides;
    bool needsRowContext = false;
    // Check names early only for expression validation targets. SchemeShard validates ordinary changes,
    // including nullability changes supplied separately for the same column.
    for (const auto& column : alterDelta.GetColumns()) {
        const auto& name = column.GetName();
        if (!column.HasType() && column.HasNotNull()) {
            notNullOverrides[name] = column.GetNotNull();
        }
        if (!column.HasDefaultFromExpression()) {
            continue;
        }

        if (!input.ColumnsToValidate.insert(name).second) {
            return Error(StatusIds::BAD_REQUEST, TStringBuilder() << "Duplicate column: " << name);
        }
        needsRowContext |= !column.GetDefaultFromExpression().GetWritable();
    }
    if (input.ColumnsToValidate.empty()) {
        return input;
    }

    const auto addExistingColumn = [&](const TSysTables::TTableColumnInfo& column) -> TColumnDescription& {
        auto& description = *input.Schema.AddColumns();
        CopyExistingType(description, column);
        description.SetNotNull(snapshot.NotNullColumns.contains(column.Name));
        return description;
    };

    THashMap<TStringBuf, const TSysTables::TTableColumnInfo*> existingTargets;
    for (const auto& [_, column] : snapshot.Columns) {
        if (input.ColumnsToValidate.contains(column.Name)) {
            existingTargets.emplace(column.Name, &column);
        } else if (needsRowContext) {
            auto& description = addExistingColumn(column);
            if (column.IsDefaultFromExpression()) {
                if (!column.DefaultExpression) {
                    return Error(StatusIds::INTERNAL_ERROR,
                        TStringBuilder() << "Missing default expression metadata for column: " << column.Name);
                }
                if (column.DefaultExpression->IsGenerated()) {
                    description.MutableDefaultFromExpression()->SetWritable(false);
                }
            }
        }
    }

    // KQP collects validation targets in the order they appear in the projected schema.
    for (const auto& change : alterDelta.GetColumns()) {
        if (!change.HasDefaultFromExpression()) {
            continue;
        }

        const auto& name = change.GetName();
        if (const auto* existing = existingTargets.Value(name, nullptr)) {
            if (change.HasType()) {
                return Error(StatusIds::SCHEME_ERROR, TStringBuilder() << "Column already exists: " << name);
            }
            ApplyExpressionChange(addExistingColumn(*existing), change, notNullOverrides);
        } else if (change.HasType()) {
            *input.Schema.AddColumns() = change;
        } else {
            return Error(StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown column: " << name);
        }
    }
    return input;
}

} // namespace NKikimr::NGRpcService
