#include "update.h"
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/scheme_types/scheme_type_registry.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/protos/config.pb.h>

namespace NKikimr::NSchemeShard {

namespace {

bool IsValidColumnNameForColumnTable(const TString& name) {
    if (IsValidColumnName(name, false)) {
        return true;
    }

    if (!AppDataVerified().ColumnShardConfig.GetAllowExtraSymbolsForColumnTableColumns()) {
        return false;
    }

    return std::all_of(name.begin(), name.end(),
            [](char c) { return std::isalnum(c) || c == '_' || c == '-' || c == '@'; });
}

TConclusion<NOlap::TColumnDefaultScalarValue> ParseDefaultScalar(
    const NKikimrColumnShardColumnDefaults::TColumnDefault& proto, const NScheme::TTypeInfo& type, const TString& typeName) {
    NOlap::TColumnDefaultScalarValue result;
    if (const auto conclusion = result.DeserializeFromProto(proto); conclusion.IsFail()) {
        return conclusion;
    }
    if (!result.GetValue()) {
        return TConclusionStatus::Fail("Default value is not supported for type " + typeName + " in column tables");
    }
    const auto arrowType = NArrow::GetArrowType(type);
    if (!arrowType.ok()) {
        return TConclusionStatus::Fail(arrowType.status().ToString());
    }
    result.AlignToColumnType(*arrowType);
    if (!result.IsCompatibleType(*arrowType)) {
        return TConclusionStatus::Fail("Default value of type " + result.GetValue()->type->ToString() + " does not match column type " +
                                       typeName + " (" + (*arrowType)->ToString() + ")");
    }
    if (const auto validated = result.ValidateForType(type); validated.IsFail()) {
        return validated;
    }
    return result;
}

}

bool TOlapColumnDiff::ParseFromRequest(const NKikimrSchemeOp::TOlapColumnDiff& columnSchema, IErrorCollector& errors,
    bool allowConstraintChanges) {
    Name = columnSchema.GetName();
    if (!allowConstraintChanges && (columnSchema.GetNotNull() || columnSchema.HasSetNotNullInProgress())) {
        errors.AddError("SET NOT NULL for column tables requires the validated SetColumnConstraint operation");
        return false;
    }

    if (columnSchema.HasSetNotNullInProgress()) {
        SetNotNullInProgress = columnSchema.GetSetNotNullInProgress();
    }

    if (!!columnSchema.GetStorageId()) {
        StorageId = columnSchema.GetStorageId();
    }
    if (!Name) {
        errors.AddError("empty field name");
        return false;
    }
    if (columnSchema.HasDefaultValue()) {
        DefaultValue = columnSchema.GetDefaultValue();
    }
    if (columnSchema.HasDefaultScalar() && columnSchema.GetDropDefault()) {
        errors.AddError("Cannot set and drop default value of column '" + Name + "' in one request");
        return false;
    }
    if (columnSchema.HasDefaultScalar()) {
        NOlap::TColumnDefaultScalarValue scalar;
        auto conclusion = scalar.DeserializeFromProto(columnSchema.GetDefaultScalar());
        if (conclusion.IsFail()) {
            errors.AddError(conclusion.GetErrorMessage());
            return false;
        }
        DefaultScalar = std::move(scalar);
    }
    if (columnSchema.HasDropDefault()) {
        DropDefault = columnSchema.GetDropDefault();
    }
    if (columnSchema.HasDataAccessorConstructor()) {
        const auto& dacProto = columnSchema.GetDataAccessorConstructor();
        if (dacProto.GetClassName() == NArrow::NAccessor::TGlobalConst::UndefinedAccessorName) {
            AccessorConstructor.emplace();
        } else {
            NArrow::NAccessor::TRequestedConstructorContainer container;
            if (!container.DeserializeFromProto(dacProto)) {
                errors.AddError("cannot parse accessor constructor from proto");
                return false;
            }
            AccessorConstructor = std::move(container);
        }
    } else {
        AccessorConstructor = std::nullopt;
    }

    if (columnSchema.HasColumnFamilyName()) {
        ColumnFamilyName = columnSchema.GetColumnFamilyName();
    }

    if (columnSchema.HasNotNull()) {
        NotNull = columnSchema.GetNotNull();
    }

    if (columnSchema.HasSerializer()) {
        Serializer = NArrow::NSerialization::TSerializerContainer();
        if (columnSchema.GetSerializer().HasClassName()) {
            if (!Serializer->DeserializeFromProto(columnSchema.GetSerializer())) {
                errors.AddError("cannot parse serializer diff from proto");
                return false;
            }
        }
    }

    return true;
}

bool TOlapColumnBase::ParseFromRequest(const NKikimrSchemeOp::TOlapColumnDescription& columnSchema, IErrorCollector& errors) {
    if (columnSchema.HasSetNotNullInProgress()) {
        errors.AddError("SetNotNullInProgress is an internal column property");
        return false;
    }

    if (columnSchema.HasFilterNullsOnRead()) {
        errors.AddError("FilterNullsOnRead is an internal column property");
        return false;
    }

    if (!columnSchema.GetName()) {
        errors.AddError("Columns cannot have an empty name");
        return false;
    }
    Name = columnSchema.GetName();
    if (!IsValidColumnNameForColumnTable(Name)) {
        errors.AddError(Sprintf("Invalid name for column '%s'", Name.data()));
        return false;
    }
    NotNullFlag = columnSchema.GetNotNull();
    TypeName = columnSchema.GetType();
    StorageId = columnSchema.GetStorageId();
    if (columnSchema.HasColumnFamilyId()) {
        errors.AddError("Column FAMILY is not supported for column tables");
        return false;
    }
    if (columnSchema.HasSerializer()) {
        if (!AppData()->FeatureFlags.GetEnableOlapCompression()) {
            errors.AddError("Compression is disabled for OLAP tables");
            return false;
        }
        // Deserialize only non-empty serializers
        if (columnSchema.GetSerializer().HasClassName()) {
            NArrow::NSerialization::TSerializerContainer serializer;
            if (!serializer.DeserializeFromProto(columnSchema.GetSerializer())) {
                errors.AddError("Cannot parse serializer info");
                return false;
            }
            Serializer = serializer;
        }
    }

    if (columnSchema.HasTypeId()) {
        errors.AddError(TStringBuilder() << "Cannot set TypeId for column '" << Name << ", use Type");
        return false;
    }

    if (!columnSchema.HasType()) {
        errors.AddError(TStringBuilder() << "Missing Type for column '" << Name);
        return false;
    }

    TString errStr;
    Y_ABORT_UNLESS(AppData()->TypeRegistry);
    if (!GetTypeInfo(AppData()->TypeRegistry->GetType(TypeName), columnSchema.GetTypeInfo(), TypeName, Name, Type, errStr)) {
        errors.AddError(errStr);
        return false;
    }

    if (Type.GetTypeId() == NScheme::NTypeIds::Pg || !IsAllowedType(Type.GetTypeId())) {
        errors.AddError(TStringBuilder() << "Type '" << TypeName << "' specified for column '" << Name << "' is not supported for column tables");
        return false;
    }

    auto arrowTypeResult = NArrow::GetArrowType(Type);
    const auto arrowTypeStatus = arrowTypeResult.status();
    if (!arrowTypeStatus.ok()) {
        errors.AddError(TStringBuilder() << "Column '" << Name << "': " << arrowTypeStatus.ToString());
        return false;
    }

    if (columnSchema.HasDataAccessorConstructor()) {
        const auto& dacProto = columnSchema.GetDataAccessorConstructor();
        if (dacProto.GetClassName() != NArrow::NAccessor::TGlobalConst::UndefinedAccessorName) {
            if (dacProto.GetClassName() == NArrow::NAccessor::TGlobalConst::DictionaryAccessorName) {
                if (!IsAllowedDictionaryType(Type.GetTypeId())) {
                    errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder()
                        << "DICTIONARY encoding is not supported for type '" << TypeName << "' of column '" << Name << "'");
                    return false;
                }
            }
            if (!AccessorConstructor.DeserializeFromProto(dacProto)) {
                errors.AddError("cannot parse accessor constructor from proto");
                return false;
            }
        }
    }

    if (columnSchema.HasCreatedDefaultValue()) {
        errors.AddError("CreatedDefaultValue is not allowed to be set externally");
        return false;
    }
    if (columnSchema.HasDefaultValue()) {
        if (!AppData()->FeatureFlags.GetEnableCsDefaultValues() && !AppData()->FeatureFlags.GetEnableSparsedColumns()) {
            errors.AddError("Default values for column tables are disabled");
            return false;
        }
        auto parsed = ParseDefaultScalar(columnSchema.GetDefaultValue(), Type, TypeName);
        if (parsed.IsFail()) {
            errors.AddError(parsed.GetErrorMessage());
            return false;
        }
        DefaultValue = parsed.DetachResult();
        CreatedDefaultValue = DefaultValue;
    } else {
        CreatedDefaultValue = NOlap::TColumnDefaultScalarValue();
    }
    return true;
}

void TOlapColumnBase::ParseFromLocalDB(const NKikimrSchemeOp::TOlapColumnDescription& columnSchema) {
    SetNotNullInProgressFlag = columnSchema.GetSetNotNullInProgress();
    FilterNullsOnRead = columnSchema.GetFilterNullsOnRead();
    Name = columnSchema.GetName();
    TypeName = columnSchema.GetType();
    StorageId = columnSchema.GetStorageId();

    if (columnSchema.HasTypeInfo()) {
        Type = NScheme::TypeInfoModFromProtoColumnType(columnSchema.GetTypeId(), &columnSchema.GetTypeInfo()).TypeInfo;
    } else {
        Type = NScheme::TypeInfoModFromProtoColumnType(columnSchema.GetTypeId(), nullptr).TypeInfo;
    }
    auto arrowType = NArrow::TStatusValidator::GetValid(NArrow::GetArrowType(Type));
    if (columnSchema.HasDefaultValue()) {
        DefaultValue.DeserializeFromProto(columnSchema.GetDefaultValue()).Validate();
        DefaultValue.AlignToColumnType(arrowType);
        YDB_LOG_VERIFY(DefaultValue.IsCompatibleType(arrowType) || DefaultValue.IsEmpty());
    }
    if (columnSchema.HasCreatedDefaultValue()) {
        NOlap::TColumnDefaultScalarValue created;
        created.DeserializeFromProto(columnSchema.GetCreatedDefaultValue()).Validate();
        created.AlignToColumnType(arrowType);
        CreatedDefaultValue = std::move(created);
    } else if (DefaultValue.GetValue()) {
        CreatedDefaultValue = DefaultValue;
    }
    if (columnSchema.HasColumnFamilyId()) {
        // TODO: do something?
    }
    if (columnSchema.HasSerializer()) {
        NArrow::NSerialization::TSerializerContainer serializer;
        YDB_LOG_VERIFY(serializer.DeserializeFromProto(columnSchema.GetSerializer()));
        Serializer = serializer;
    } else if (columnSchema.HasCompression()) {
        NArrow::NSerialization::TSerializerContainer serializer;
        serializer.DeserializeFromProto(columnSchema.GetCompression()).Validate();
        Serializer = serializer;
    }
    if (columnSchema.HasDataAccessorConstructor()) {
        NArrow::NAccessor::TConstructorContainer container;
        YDB_LOG_VERIFY(container.DeserializeFromProto(columnSchema.GetDataAccessorConstructor()));
        AccessorConstructor = container;
    }
    if (columnSchema.HasNotNull()) {
        NotNullFlag = columnSchema.GetNotNull();
    } else {
        NotNullFlag = false;
    }
}

void TOlapColumnBase::Serialize(NKikimrSchemeOp::TOlapColumnDescription& columnSchema) const {
    columnSchema.SetName(Name);
    columnSchema.SetType(TypeName);
    columnSchema.SetNotNull(NotNullFlag);
    if (SetNotNullInProgressFlag) {
        columnSchema.SetSetNotNullInProgress(true);
    } else {
        columnSchema.ClearSetNotNullInProgress();
    }

    if (FilterNullsOnRead) {
        columnSchema.SetFilterNullsOnRead(true);
    } else {
        columnSchema.ClearFilterNullsOnRead();
    }

    columnSchema.SetStorageId(StorageId);
    if (DefaultValue.GetValue()) {
        *columnSchema.MutableDefaultValue() = DefaultValue.SerializeToProto();
    } else {
        columnSchema.ClearDefaultValue();
    }
    if (CreatedDefaultValue) {
        *columnSchema.MutableCreatedDefaultValue() = CreatedDefaultValue->SerializeToProto();
    } else {
        columnSchema.ClearCreatedDefaultValue();
    }

    if (Serializer) {
        Serializer.SerializeToProto(*columnSchema.MutableSerializer());
    }
    if (AccessorConstructor) {
        *columnSchema.MutableDataAccessorConstructor() = AccessorConstructor.SerializeToProto();
    } else {
        columnSchema.ClearDataAccessorConstructor();
    }

    auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(Type, "");
    columnSchema.SetTypeId(columnType.TypeId);
    if (columnType.TypeInfo) {
        *columnSchema.MutableTypeInfo() = *columnType.TypeInfo;
    }
}

bool TOlapColumnBase::ApplyDiff(const TOlapColumnDiff& diffColumn, IErrorCollector& errors) {
    Y_ABORT_UNLESS(GetName() == diffColumn.GetName());
    const bool sqlDefaultChange = diffColumn.GetDefaultScalar() || diffColumn.GetDropDefault().value_or(false);
    const bool currentSparsed = AccessorConstructor &&
        AccessorConstructor.GetClassName() == NArrow::NAccessor::TGlobalConst::SparsedDataAccessorName;
    bool targetSparsed = currentSparsed;
    if (diffColumn.GetAccessorConstructor()) {
        const auto& requested = *diffColumn.GetAccessorConstructor();
        if (!requested || !requested.GetObjectPtr()) {
            targetSparsed = false;
        } else {
            targetSparsed = requested.GetObjectPtr()->GetClassName() == NArrow::NAccessor::TGlobalConst::SparsedDataAccessorName;
        }
    }
    if (sqlDefaultChange && (currentSparsed || targetSparsed)) {
        errors.AddError("Changing default value of a sparsed column is not supported");
        return false;
    }
    if (diffColumn.GetDefaultValue() && IsKeyColumn()) {
        errors.AddError("Default value is not supported for primary key columns in column tables");
        return false;
    }
    if (diffColumn.GetDefaultValue() && !AppData()->FeatureFlags.GetEnableSparsedColumns()) {
        errors.AddError("DEFAULT_VALUE in ALTER OBJECT requires sparsed columns, but sparsed columns are disabled");
        return false;
    }
    if (sqlDefaultChange && !AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
        errors.AddError("Default values for column tables are disabled");
        return false;
    }
    if (diffColumn.GetDefaultScalar() && !CreatedDefaultValue) {
        CreatedDefaultValue = NOlap::TColumnDefaultScalarValue();
    }
    if (diffColumn.GetDropDefault().value_or(false)) {
        DefaultValue = NOlap::TColumnDefaultScalarValue();
    }
    if (diffColumn.GetDefaultScalar()) {
        auto parsed = ParseDefaultScalar(diffColumn.GetDefaultScalar()->SerializeToProto(), Type, TypeName);
        if (parsed.IsFail()) {
            errors.AddError(parsed.GetErrorMessage());
            return false;
        }
        DefaultValue = parsed.DetachResult();
    }
    if (diffColumn.GetDefaultValue()) {
        auto conclusion = DefaultValue.ParseFromString(*diffColumn.GetDefaultValue(), Type);
        if (conclusion.IsFail()) {
            errors.AddError(conclusion.GetErrorMessage());
            return false;
        }
        if (!CreatedDefaultValue) {
            CreatedDefaultValue = DefaultValue;
        }
    }
    if (diffColumn.GetAccessorConstructor()) {
        const auto& requested = *diffColumn.GetAccessorConstructor();
        if (!requested) {
            AccessorConstructor = NArrow::NAccessor::TConstructorContainer();
        } else {
            auto conclusion = requested.GetObjectPtr()->BuildConstructor();
            if (conclusion.IsFail()) {
                errors.AddError(conclusion.GetErrorMessage());
                return false;
            }
            AccessorConstructor = conclusion.DetachResult();
        }
    }
    if (diffColumn.GetStorageId()) {
        StorageId = *diffColumn.GetStorageId();
    }
    if (diffColumn.GetColumnFamilyName().has_value()) {
        errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder()
            << "Column FAMILY is not supported for column tables");
        return false;
    }
    if (diffColumn.GetNotNull().has_value()) {
        if (!*diffColumn.GetNotNull() && IsKeyColumn()) {
            errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder()
                << "Cannot drop NOT NULL from primary key column '" << Name << "'");
            return false;
        }

        if (NotNullFlag != *diffColumn.GetNotNull()) {
            NotNullFlag = *diffColumn.GetNotNull();
            FilterNullsOnRead = NotNullFlag;
        }
    }

    if (diffColumn.GetSetNotNullInProgress()) {
        SetNotNullInProgressFlag = *diffColumn.GetSetNotNullInProgress();
    }
    if (diffColumn.GetSerializer()) {
        if (*diffColumn.GetSerializer()) {
            Serializer = *diffColumn.GetSerializer();
        } else {
            Serializer = NArrow::NSerialization::TSerializerContainer();
        }
    }

    if (AccessorConstructor && AccessorConstructor.GetClassName() == NArrow::NAccessor::TGlobalConst::DictionaryAccessorName) {
        if (!IsAllowedDictionaryType(Type.GetTypeId())) {
            errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder()
                << "DICTIONARY encoding is not supported for type '" << TypeName << "' of column '" << Name << "'");
            return false;
        }
    }

    return true;
}

bool TOlapColumnBase::IsAllowedType(ui32 typeId) {
    if (!NScheme::NTypeIds::IsYqlType(typeId)) {
        return false;
    }

    return true;
}

bool TOlapColumnBase::IsAllowedPkType(ui32 typeId) {
    switch (typeId) {
        case NYql::NProto::Bool:
        case NYql::NProto::Int8:
        case NYql::NProto::Uint8:  // Byte
        case NYql::NProto::Int16:
        case NYql::NProto::Uint16:
        case NYql::NProto::Int32:
        case NYql::NProto::Uint32:
        case NYql::NProto::Int64:
        case NYql::NProto::Uint64:
        case NYql::NProto::String:
        case NYql::NProto::Utf8:
        case NYql::NProto::Date:
        case NYql::NProto::Datetime:
        case NYql::NProto::Timestamp:
        case NYql::NProto::Date32:
        case NYql::NProto::Datetime64:
        case NYql::NProto::Timestamp64:
        case NYql::NProto::Interval64:
        case NYql::NProto::Interval:
        case NYql::NProto::Decimal:
        case NYql::NProto::DyNumber:
        case NYql::NProto::Uuid:
            return true;
        default:
            return false;
    }
}

bool TOlapColumnBase::IsAllowedDictionaryType(ui32 typeId) {
    switch (typeId) {
        case NYql::NProto::Bool:
        case NYql::NProto::Int8:
        case NYql::NProto::Uint8:
        case NYql::NProto::Int16:
        case NYql::NProto::Uint16:
        case NYql::NProto::Int32:
        case NYql::NProto::Uint32:
        case NYql::NProto::Int64:
        case NYql::NProto::Uint64:
        case NYql::NProto::Float:
        case NYql::NProto::Double:
        case NYql::NProto::String:
        case NYql::NProto::Utf8:
        case NYql::NProto::Date:
        case NYql::NProto::Datetime:
        case NYql::NProto::Timestamp:
        case NYql::NProto::Interval:
        case NYql::NProto::Uuid:
        case NYql::NProto::DyNumber:
            return true;
        default:
            return false;
    }
}

bool TOlapColumnAdd::ParseFromRequest(const NKikimrSchemeOp::TOlapColumnDescription& columnSchema, IErrorCollector& errors) {
    if (columnSchema.HasColumnFamilyName()) {
        ColumnFamilyName = columnSchema.GetColumnFamilyName();
    }
    return TBase::ParseFromRequest(columnSchema, errors);
}

void TOlapColumnAdd::ParseFromLocalDB(const NKikimrSchemeOp::TOlapColumnDescription& columnSchema) {
    if (columnSchema.HasColumnFamilyName()) {
        ColumnFamilyName = columnSchema.GetColumnFamilyName();
    }
    TBase::ParseFromLocalDB(columnSchema);
}

    bool TOlapColumnsUpdate::Parse(const NKikimrSchemeOp::TAlterColumnTableSchema& alterRequest, IErrorCollector& errors,
        bool allowConstraintChanges) {
        for (const auto& column : alterRequest.GetDropColumns()) {
            if (!DropColumns.emplace(column.GetName()).second) {
                errors.AddError(NKikimrScheme::StatusInvalidParameter, "Duplicated column for drop");
                return false;
            }
        }
        TSet<TString> addColumnNames;
        for (auto& columnSchema : alterRequest.GetAddColumns()) {
            TOlapColumnAdd column({});
            if (!column.ParseFromRequest(columnSchema, errors)) {
                return false;
            }
            if (addColumnNames.contains(column.GetName())) {
                errors.AddError(NKikimrScheme::StatusAlreadyExists, TStringBuilder() << "column '" << column.GetName() << "' duplication for add");
                return false;
            }
            addColumnNames.emplace(column.GetName());
            AddColumns.emplace_back(std::move(column));
        }

        TSet<TString> alterColumnNames;
        for (auto& columnSchemaDiff : alterRequest.GetAlterColumns()) {
            TOlapColumnDiff columnDiff;
            if (!columnDiff.ParseFromRequest(columnSchemaDiff, errors, allowConstraintChanges)) {
                return false;
            }
            if (addColumnNames.contains(columnDiff.GetName())) {
                errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "column '" << columnDiff.GetName() << "' have to be either add or update");
                return false;
            }
            if (alterColumnNames.contains(columnDiff.GetName())) {
                errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "column '" << columnDiff.GetName() << "' duplication for update");
                return false;
            }
            alterColumnNames.emplace(columnDiff.GetName());
            AlterColumns.emplace_back(std::move(columnDiff));
        }
        return true;
    }

    bool TOlapColumnsUpdate::Parse(const NKikimrSchemeOp::TColumnTableSchema& tableSchema, IErrorCollector& errors, bool allowNullKeys) {
        TMap<TString, ui32> keyColumnNames;
        for (auto&& pkKey : tableSchema.GetKeyColumnNames()) {
            if (!keyColumnNames.emplace(pkKey, keyColumnNames.size()).second) {
                errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "Duplicate key column '" << pkKey << "'");
                return false;
            }
            PrimaryKeyColumnNames.emplace_back(pkKey);
        }

        TSet<TString> columnNames;
        for (auto& columnSchema : tableSchema.GetColumns()) {
            std::optional<ui32> keyOrder;
            {
                auto it = keyColumnNames.find(columnSchema.GetName());
                if (it != keyColumnNames.end()) {
                    keyOrder = it->second;
                }
            }

            TOlapColumnAdd column(keyOrder);
            if (!column.ParseFromRequest(columnSchema, errors)) {
                return false;
            }
            if (column.IsKeyColumn()) {
                if (!TOlapColumnAdd::IsAllowedPkType(column.GetType().GetTypeId())) {
                    errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder()
                        << "Type '" << column.GetTypeName() << "' specified for column '" << column.GetName()
                        << "' is not supported as primary key");
                    return false;
                }
            }
            if (columnNames.contains(column.GetName())) {
                errors.AddError(NKikimrScheme::StatusMultipleModifications, TStringBuilder() << "Duplicate column '" << column.GetName() << "'");
                return false;
            }
            if (!allowNullKeys) {
                if (keyColumnNames.contains(column.GetName()) && !column.IsNotNull()) {
                    errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "Nullable key column '" << column.GetName() << "'");
                    return false;
                }
            }
            columnNames.emplace(column.GetName());
            AddColumns.emplace_back(std::move(column));
        }

        return true;
    }

}
