#include "schema.h"

#include <ydb/core/tx/schemeshard/common/validation.h>
#include <ydb/core/tx/schemeshard/olap/ttl/validator.h>

namespace NKikimr::NSchemeShard {

namespace {

void AdvanceNextColumnIdPastIndexes(ui32& nextColumnId, const NKikimrSchemeOp::TColumnTableSchema& tableSchema) {
    for (const auto& indexProto : tableSchema.GetIndexes()) {
        // Preserve the allocation range for schemas containing a legacy maximum index id.
        if (indexProto.GetId() != Max<ui32>()) {
            nextColumnId = Max(nextColumnId, indexProto.GetId() + 1);
        }
    }
}

} // namespace

bool TOlapSchema::ValidateTtlSettings(
    const NKikimrSchemeOp::TColumnDataLifeCycle& ttl, const TOperationContext& context, IErrorCollector& errors) const {
    using TTtlProto = NKikimrSchemeOp::TColumnDataLifeCycle;
    switch (ttl.GetStatusCase()) {
        case TTtlProto::kEnabled: 
        {
            const auto* column = Columns.GetByName(ttl.GetEnabled().GetColumnName());
            if (!column) {
                errors.AddError("Incorrect ttl column - not found in scheme");
                return false;
            }
            return TTTLValidator::ValidateColumnTableTtl(ttl.GetEnabled(), Indexes, {}, Columns.GetColumns(), Columns.GetColumnsByName(), context, errors);
        }
        case TTtlProto::kDisabled:
        default:
            break;
    }

    return true;
}

bool TOlapSchema::Update(const TOlapSchemaUpdate& schemaUpdate, IErrorCollector& errors) {
    THashMap<ui32, TStringBuf> droppedColumns;
    for (const auto& name : schemaUpdate.GetColumns().GetDropColumns()) {
        if (const auto* column = Columns.GetByName(name)) {
            droppedColumns.emplace(column->GetId(), name);
        }
    }

    if (!Columns.ApplyUpdate(schemaUpdate.GetColumns(), errors, NextColumnId)) {
        return false;
    }

    // Upserts validate their own indexes; untouched legacy indexes must not block incremental cleanup.
    if (!Indexes.ApplyUpdate(*this, schemaUpdate.GetIndexes(), errors, NextColumnId)) {
        return false;
    }

    if (!droppedColumns.empty()) {
        for (const auto& [_, index] : Indexes.GetIndexes()) {
            const auto columnId = index.GetIndexMeta()->GetSingleColumnId();
            if (!columnId) {
                continue;
            }
            if (const auto* name = droppedColumns.FindPtr(*columnId)) {
                errors.AddError(NKikimrScheme::StatusSchemeError,
                    TStringBuilder() << "Cannot drop column '" << *name << "' used by index '" << index.GetName() << "'");
                return false;
            }
        }
    }

    if (!Options.ApplyUpdate(schemaUpdate.GetOptions(), errors)) {
        return false;
    }

    ++Version;
    return true;
}

bool TOlapSchema::ParseFromProto(const NKikimrSchemeOp::TColumnTableSchema& tableSchema, IErrorCollector& errors, bool allowNullKeys) {
    TOlapSchemaUpdate schemaDiff;
    if (!schemaDiff.Parse(tableSchema, errors, allowNullKeys)) {
        return false;
    }
    if (!Update(schemaDiff, errors)) {
        return false;
    }
    if (!ParseIndexesFromFullSchema(tableSchema, errors)) {
        return false;
    }
    if (!Indexes.ValidateNoDuplicateMinMaxAndBloomFilterIndexes(*this, errors)) {
        return false;
    }
    return true;
}

void TOlapSchema::ParseFromLocalDB(const NKikimrSchemeOp::TColumnTableSchema& tableSchema) {
    NextColumnId = tableSchema.GetNextColumnId();
    Version = tableSchema.GetVersion();

    Columns.Parse(tableSchema);
    TSimpleErrorCollector errors;
    Y_ABORT_UNLESS(Indexes.Parse(tableSchema, errors), "%s", errors->GetErrorMessage().c_str());
    Options.Parse(tableSchema);
    AdvanceNextColumnIdPastIndexes(NextColumnId, tableSchema);
}

bool TOlapSchema::ParseIndexesFromFullSchema(const NKikimrSchemeOp::TColumnTableSchema& tableSchema, IErrorCollector& errors) {
    if (!Indexes.Parse(tableSchema, errors) || !Indexes.ValidateForSchema(*this, errors)) {
        return false;
    }
    AdvanceNextColumnIdPastIndexes(NextColumnId, tableSchema);
    return true;
}

void TOlapSchema::Serialize(NKikimrSchemeOp::TColumnTableSchema& tableSchemaExt) const {
    NKikimrSchemeOp::TColumnTableSchema resultLocal;
    resultLocal.SetNextColumnId(NextColumnId);
    resultLocal.SetVersion(Version);

    Columns.Serialize(resultLocal);
    Indexes.Serialize(resultLocal);
    Options.Serialize(resultLocal);
    std::swap(resultLocal, tableSchemaExt);
}

bool TOlapSchema::ValidateForStore(const NKikimrSchemeOp::TColumnTableSchema& opSchema, IErrorCollector& errors) const {
    if (!Columns.ValidateForStore(opSchema, errors)) {
        return false;
    }

    if (!Indexes.ValidateForStore(opSchema, errors)) {
        return false;
    }

    if (!Options.ValidateForStore(opSchema, errors)) {
        return false;
    }

    return true;
}

void TOlapStoreSchemaPreset::ParseFromLocalDB(const NKikimrSchemeOp::TColumnTableSchemaPreset& presetProto) {
    Y_ABORT_UNLESS(presetProto.HasId());
    Y_ABORT_UNLESS(presetProto.HasName());
    Y_ABORT_UNLESS(presetProto.HasSchema());
    Id = presetProto.GetId();
    Name = presetProto.GetName();
    TOlapSchema::ParseFromLocalDB(presetProto.GetSchema());
}

void TOlapStoreSchemaPreset::Serialize(NKikimrSchemeOp::TColumnTableSchemaPreset& presetProto) const {
    presetProto.SetId(Id);
    presetProto.SetName(Name);
    TOlapSchema::Serialize(*presetProto.MutableSchema());
}

bool TOlapStoreSchemaPreset::ParseFromRequest(const NKikimrSchemeOp::TColumnTableSchemaPreset& presetProto, IErrorCollector& errors) {
    if (presetProto.HasId()) {
        errors.AddError("Schema preset id cannot be specified explicitly");
        return false;
    }
    if (!presetProto.GetName()) {
        errors.AddError("Schema preset name cannot be empty");
        return false;
    }
    Name = presetProto.GetName();
    return true;
}
}
