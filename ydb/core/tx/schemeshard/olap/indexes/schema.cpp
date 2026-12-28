#include "schema.h"
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc/misc.h>
#include <ydb/library/accessor/validator.h>
#include <ydb/core/tx/columnshard/blobs_action/common/const.h>
#include <ydb/core/tx/schemeshard/olap/schema/schema.h>
#include <google/protobuf/util/message_differencer.h>
namespace NKikimr::NSchemeShard {

void TOlapIndexSchema::SerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& indexSchema) const {
    indexSchema.SetId(Id);
    indexSchema.SetName(Name);
    IndexMeta.SerializeToProto(indexSchema);
}

TConclusionStatus TOlapIndexSchema::DeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& indexSchema) {
    Id = indexSchema.GetId();
    Name = indexSchema.GetName();
    std::shared_ptr<NOlap::NIndexes::IIndexMeta> meta(
        NOlap::NIndexes::IIndexMeta::TFactory::Construct(indexSchema.GetClassName()));
    if (!meta) {
        return TConclusionStatus::Fail("Unknown index class: " + indexSchema.GetClassName());
    }
    if (auto status = meta->DeserializeFromProto(indexSchema); status.IsFail()) {
        return status;
    }
    IndexMeta = decltype(IndexMeta)(meta);
    return TConclusionStatus::Success();
}

bool TOlapIndexSchema::ApplyUpdate(const TOlapSchema& currentSchema, const TOlapIndexUpsert& upsert, IErrorCollector& errors) {
    YDB_LOG_VERIFY(upsert.GetName() == GetName());
    YDB_LOG_VERIFY(!!upsert.GetIndexConstructor());
    if (upsert.GetIndexConstructor().GetClassName() != IndexMeta.GetClassName()) {
        errors.AddError("different index classes: " + upsert.GetIndexConstructor().GetClassName() + " vs " + IndexMeta.GetClassName());
        return false;
    }
    auto object = upsert.GetIndexConstructor()->CreateOrPatchIndexMeta(GetId(), GetName(), currentSchema, errors, IndexMeta.GetObjectVerified());
    if (!object) {
        return false;
    }
    if (auto status = object->ValidateForSchema(currentSchema); status.IsFail()) {
        errors.AddError(NKikimrScheme::StatusInvalidParameter,
            TStringBuilder() << "Invalid index '" << GetName() << "': " << status.GetErrorMessage());
        return false;
    }
    NKikimrSchemeOp::TOlapIndexDescription currentMeta;
    NKikimrSchemeOp::TOlapIndexDescription requestedMeta;
    IndexMeta->SerializeToProto(currentMeta);
    object->SerializeToProto(requestedMeta);
    if (google::protobuf::util::MessageDifferencer::Equivalent(currentMeta, requestedMeta)) {
        return true;
    }
    auto conclusion = IndexMeta->CheckModificationCompatibility(object);
    if (conclusion.IsFail()) {
        errors.AddError("cannot modify index: " + conclusion.GetErrorMessage());
        return false;
    }
    IndexMeta = NBackgroundTasks::TInterfaceProtoContainer<NOlap::NIndexes::IIndexMeta>(object);
    return true;
}

bool TOlapIndexesDescription::ApplyUpdate(const TOlapSchema& currentSchema, const TOlapIndexesUpdate& schemaUpdate, IErrorCollector& errors, ui32& nextEntityId) {
    for (const auto& index : Indexes) {
        // Legacy maximum ids remain readable but must not wrap the allocation counter.
        if (index.first != Max<ui32>()) {
            nextEntityId = Max(nextEntityId, index.first + 1);
        }
    }

    for (auto&& rename : schemaUpdate.GetMoveIndexes()) {
        const auto* sourceIndex = GetByName(rename.GetSourceName());
        if (!sourceIndex) {
            errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "Unknown index for rename: " << rename.GetSourceName());
            return false;
        }

        const ui32 sourceIndexId = sourceIndex->GetId();
        if (auto&& destinationIndex = GetByName(rename.GetDestinationName())) {
            if (!rename.GetReplaceDestination()) {
                errors.AddError(NKikimrScheme::StatusAlreadyExists, TStringBuilder() << "Index already exists: " << rename.GetDestinationName());
                return false;
            }

            YDB_LOG_VERIFY(IndexesByName.erase(rename.GetDestinationName()));
            YDB_LOG_VERIFY(Indexes.erase(destinationIndex->GetId()));
        }

        NKikimrSchemeOp::TOlapIndexDescription renamedProto;
        sourceIndex->SerializeToProto(renamedProto);
        renamedProto.SetName(rename.GetDestinationName());

        TOlapIndexSchema renamedIndex;
        if (auto status = renamedIndex.DeserializeFromProto(renamedProto); status.IsFail()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::FLAT_TX_SCHEMESHARD, "",
                {"incorrectProto", renamedProto.DebugString()},
                {"indexParsing", status.GetErrorMessage()});
            errors.AddError(status.GetErrorMessage());
            return false;
        }

        YDB_LOG_VERIFY(IndexesByName.erase(rename.GetSourceName()));
        YDB_LOG_VERIFY(Indexes.erase(sourceIndexId));
        Y_ABORT_UNLESS(IndexesByName.emplace(rename.GetDestinationName(), sourceIndexId).second);
        Y_ABORT_UNLESS(Indexes.emplace(sourceIndexId, std::move(renamedIndex)).second);
    }

    for (auto&& index : schemaUpdate.GetUpsertIndexes()) {
        auto* currentIndex = MutableByName(index.GetName());
        if (currentIndex) {
            if (!currentIndex->ApplyUpdate(currentSchema, index, errors)) {
                return false;
            }
        } else {
            if (nextEntityId == Max<ui32>()) {
                errors.AddError("No free index ids");
                return false;
            }
            const ui32 id = nextEntityId++;
            auto meta = index.GetIndexConstructor()->CreateIndexMeta(id, index.GetName(), currentSchema, errors);
            if (!meta) {
                return false;
            }
            if (auto status = meta->ValidateForSchema(currentSchema); status.IsFail()) {
                errors.AddError(NKikimrScheme::StatusInvalidParameter,
                    TStringBuilder() << "Invalid index '" << index.GetName() << "': " << status.GetErrorMessage());
                return false;
            }
            // Forbid two min_max and bloom_filter indexes on the same column.
            if (const auto newColumnId = meta->GetSingleColumnId()) {
                for (const auto& indexPair : Indexes) {
                    const auto& existingIndex = indexPair.second;
                    const auto& existingMeta = existingIndex.GetIndexMeta();
                    if ((meta->GetClassName() == NKikimr::NOlap::NIndexes::NMinMax::kMinMaxClassName || meta->GetClassName() == "BLOOM_FILTER") &&
                        existingMeta->GetClassName() == meta->GetClassName() && existingMeta->GetSingleColumnId() == newColumnId) {
                        TString columnName = ToString(*newColumnId);
                        if (const auto* column = currentSchema.GetColumns().GetById(*newColumnId)) {
                            columnName = column->GetName();
                        }
                        errors.AddError(NKikimrScheme::StatusAlreadyExists,
                            TStringBuilder() << "cannot create " << meta->GetClassName() << " index '" << index.GetName() << "' on column '"
                                             << columnName << "': it already has " << meta->GetClassName() << " index '"
                                             << existingIndex.GetName() << "'");
                        return false;
                    }
                }
            }
            TOlapIndexSchema newIndex(id, index.GetName(), meta);
            Y_ABORT_UNLESS(IndexesByName.emplace(index.GetName(), id).second);
            Y_ABORT_UNLESS(Indexes.emplace(id, std::move(newIndex)).second);
        }
    }

    for (const auto& name : schemaUpdate.GetDropIndexes()) {
        auto info = GetByName(name);
        if (!info) {
            errors.AddError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "Unknown index for drop: " << name);
            return false;
        }
        YDB_LOG_VERIFY(IndexesByName.erase(name));
        YDB_LOG_VERIFY(Indexes.erase(info->GetId()));
    }

    return true;
}

bool TOlapIndexesDescription::Parse(const NKikimrSchemeOp::TColumnTableSchema& tableSchema, IErrorCollector& errors) {
    for (const auto& indexProto : tableSchema.GetIndexes()) {
        TOlapIndexSchema index;
        if (auto status = index.DeserializeFromProto(indexProto); status.IsFail()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::FLAT_TX_SCHEMESHARD, "",
                {"incorrectProto", indexProto.DebugString()},
                {"indexParsing", status.GetErrorMessage()});
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "Invalid index '" << indexProto.GetName() << "': " << status.GetErrorMessage());
            return false;
        }
        if (IndexesByName.contains(index.GetName())) {
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "Duplicate index name: '" << index.GetName() << "'");
            return false;
        }
        if (Indexes.contains(index.GetId())) {
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "Duplicate index id: " << index.GetId());
            return false;
        }
        IndexesByName.emplace(index.GetName(), index.GetId());
        Indexes.emplace(index.GetId(), std::move(index));
    }
    return true;
}

bool TOlapIndexesDescription::ValidateForSchema(const TOlapSchema& schema, IErrorCollector& errors) const {
    for (const auto& [id, index] : Indexes) {
        if (id == Max<ui32>()) {
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "Invalid index '" << index.GetName() << "': Index id is out of range");
            return false;
        }
        if (auto status = index.GetIndexMeta()->ValidateForSchema(schema); status.IsFail()) {
            errors.AddError(NKikimrScheme::StatusInvalidParameter,
                TStringBuilder() << "Invalid index '" << index.GetName() << "': " << status.GetErrorMessage());
            return false;
        }
    }
    return true;
}

bool TOlapIndexesDescription::ValidateNoDuplicateMinMaxAndBloomFilterIndexes(const TOlapSchema& currentSchema, IErrorCollector& errors) const {
    // Forbid two min_max and bloom_filter indexes on the same column.
    THashMap<std::pair<ui32, TString>, TString> indexNameByColumnId;   // (columnId, className) -> indexName
    for (const auto& indexPair : Indexes) {
        const auto& index = indexPair.second;
        const auto& meta = index.GetIndexMeta();
        const auto columnId = meta->GetSingleColumnId();
        if (!columnId) {
            continue;
        }
        if (meta.GetClassName() != NKikimr::NOlap::NIndexes::NMinMax::kMinMaxClassName
            && meta.GetClassName() != "BLOOM_FILTER") {
            continue;
        }
        const auto [it, ok] = indexNameByColumnId.emplace(std::pair{*columnId, meta.GetClassName()} , index.GetName());
        if (!ok) {
            TString columnName = ToString(*columnId);
            if (const auto* column = currentSchema.GetColumns().GetById(*columnId)) {
                columnName = column->GetName();
            }
            errors.AddError(NKikimrScheme::StatusSchemeError,
                TStringBuilder() << "creating 2 " << it->first.second << " indexes on one column is forbidden, tried to create both '" << index.GetName() << "' and '" << it->second <<
                "' on column " << columnName << ".");
            return false;
        }
    }
    return true;
}

void TOlapIndexesDescription::Serialize(NKikimrSchemeOp::TColumnTableSchema& tableSchema) const {
    for (const auto& index : Indexes) {
        index.second.SerializeToProto(*tableSchema.AddIndexes());
    }
}

bool TOlapIndexesDescription::ValidateForStore(const NKikimrSchemeOp::TColumnTableSchema& opSchema, IErrorCollector& errors) const {
    if (opSchema.GetIndexes().size() == 0) {
        return true;
    }
    THashSet<ui32> usedIndexes;
    ui32 lastIdx = 0;
    for (const auto& proto : opSchema.GetIndexes()) {
        if (proto.GetName().empty()) {
            errors.AddError("Index cannot have an empty name");
            return false;
        }
        const TString& name = proto.GetName();
        auto* index = GetByName(name);
        if (!index) {
            errors.AddError("Index '" + name + "' does not match schema preset");
            return false;
        }
        if (proto.HasId() && proto.GetId() != index->GetId()) {
            errors.AddError("Index '" + name + "' has id " + proto.GetId() + " that does not match schema preset");
            return false;
        }

        if (!usedIndexes.insert(index->GetId()).second) {
            errors.AddError("Column '" + name + "' is specified multiple times");
            return false;
        }
        if (index->GetId() < lastIdx) {
            errors.AddError("Index order does not match schema preset");
            return false;
        }
        lastIdx = index->GetId();

    }

    for (auto& pr : Indexes) {
        if (!usedIndexes.contains(pr.second.GetId())) {
            errors.AddError("Specified schema is missing some schema preset indexes");
            return false;
        }
    }
    return true;
}

const NKikimr::NSchemeShard::TOlapIndexSchema* TOlapIndexesDescription::GetByIdVerified(const ui32 id) const noexcept {
    return TValidator::CheckNotNull(GetById(id));
}

NKikimr::NSchemeShard::TOlapIndexSchema* TOlapIndexesDescription::MutableByIdVerified(const ui32 id) noexcept {
    return TValidator::CheckNotNull(MutableById(id));
}

}
