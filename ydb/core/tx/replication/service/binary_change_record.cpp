#include "binary_change_record.h"

#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/library/table_digest/aggregate.h>

#include <util/datetime/base.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NService {

namespace {

bool ParseChecksum(const Ydb::Cdc::ChangeRecord& record, NKikimrReplication::TSchemaChange& schema) {
    const auto& result = record.checksum_result();
    const auto& checkpoint = record.has_checksum_checkpoint() ? record.checksum_checkpoint() : result.checkpoint();
    const auto algorithm = NYql::NDigest::TryParseAlgorithm(checkpoint.algorithm());
    if (!record.step() || !record.tx_id() || !algorithm || checkpoint.algorithm_version() != 1) {
        return false;
    }

    schema.Clear();
    schema.MutableVersion()->SetStep(record.step());
    schema.MutableVersion()->SetTxId(record.tx_id());
    schema.SetSourceSchemaVersion(1);
    auto* meta = record.has_checksum_checkpoint()
        ? schema.MutableChecksumCheckpoint()->MutableMeta() : schema.MutableChecksumResult()->MutableMeta();
    meta->SetSnapshotStep(record.step());
    meta->SetSnapshotTxId(record.tx_id());
    meta->SetAlgorithm(checkpoint.algorithm());
    meta->SetAlgorithmVersion(checkpoint.algorithm_version());
    if (record.has_checksum_result()) {
        if (!Ydb::StatusIds::StatusCode_IsValid(result.status()) || result.status() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED
                || result.has_checksum() != (result.status() == Ydb::StatusIds::SUCCESS)) {
            return false;
        }
        auto* out = schema.MutableChecksumResult();
        out->SetStatus(result.status());
        out->MutableIssues()->CopyFrom(result.issues());
        if (result.has_checksum()) {
            if (!NYql::NDigest::IsValidHexDigest(*algorithm, result.checksum().hash())) {
                return false;
            }
            out->MutableChecksum()->SetRowCount(result.checksum().row_count());
            out->MutableChecksum()->SetHash(result.checksum().hash());
        }
    }
    return true;
}

bool CheckCells(const Ydb::Cdc::SerializedCells& input, const TLightweightSchema& schema,
        bool key, TVector<TCell>& cells, TString& error, bool reset = false)
{
    const size_t count = input.tags_size();
    if ((key && (!count || count != schema.KeyTags.size())) || count > schema.PhysicalColumns.size()
            || !TSerializedCellVec::TryParseCells(input.data(), cells) || cells.size() != count
            || input.data().size() != (count ? TSerializedCellVec::SerializedSize(cells) : 0)) {
        error = key ? "Invalid binary primary key" : "Invalid binary update vector";
        return false;
    }

    THashSet<ui32> seen;
    for (size_t i = 0; i < count; ++i) {
        const auto id = input.tags(i);
        const auto* column = schema.PhysicalColumns.FindPtr(id);
        if (!column || column->Key != key || (key ? schema.KeyTags[i] != id : !seen.insert(id).second)) {
            error = TStringBuilder() << "Unexpected or duplicate binary column id " << id;
            return false;
        }
        if ((column->NotNull && cells[i].IsNull()) || !NFormats::CheckNativeCellValue(cells[i], column->Type)) {
            error = TStringBuilder() << "Invalid native cell for column id " << id;
            return false;
        }
    }
    if (reset) {
        for (const auto& [id, column] : schema.PhysicalColumns) {
            if (!column.Key && column.NotNull && !seen.contains(id)) {
                error = TStringBuilder() << "Missing required column in binary reset: " << column.Name;
                return false;
            }
        }
    }
    return true;
}

} // namespace

TBinaryChangeRecord::TBinaryChangeRecord(const TString& source, ui64 offset, TString&& body,
        const TLightweightSchema& schema, bool requireVirtualTimestamps)
{
    SourceId = source;
    Order = offset;
    Body = std::move(body);
    if (!Record.ParseFromString(Body) || Record.has_step() != Record.has_tx_id()
            || (!Record.has_step() && (requireVirtualTimestamps || !Record.has_data_change()))
            || Record.step() > TInstant::Max().MilliSeconds()
            || Record.kind_case() == Ydb::Cdc::ChangeRecord::KIND_NOT_SET
            || Record.ByteSizeLong() != Body.size() || offset > Max<i64>()) {
        Error = "Invalid binary CDC envelope";
        return;
    }
    if (Record.has_data_change()) {
        const auto& row = Record.data_change();
        if (!row.has_key() || row.has_old_image() || row.has_new_image()
                || row.row_operation_case() == Ydb::Cdc::DataChange::ROW_OPERATION_NOT_SET) {
            Error = "Expected an UPDATES changefeed record";
            return;
        }
        if (!CheckCells(row.key(), schema, true, Key, Error)) {
            return;
        }
        if (!row.has_erase()) {
            TVector<TCell> values;
            CheckCells(row.has_reset() ? row.reset() : row.upsert(), schema, false, values, Error, row.has_reset());
        }
    }
}

TBinaryChangeRecord::EKind TBinaryChangeRecord::GetKind() const {
    if (Record.has_checksum_checkpoint()) {
        return EKind::CdcChecksumCheckpoint;
    }
    if (Record.has_checksum_result()) {
        return EKind::CdcChecksumResult;
    }
    if (Record.has_schema_change()) {
        return EKind::CdcSchemaChange;
    }
    return Record.has_heartbeat() ? EKind::CdcHeartbeat : EKind::CdcDataChange;
}

bool TBinaryChangeRecord::Validate(const TLightweightSchema& destination,
        NKikimrReplication::TSchemaChange& schema, TString& error) const {
    if (Error) {
        error = Error;
        return false;
    }
    if (Record.has_checksum_checkpoint() || Record.has_checksum_result()) {
        if (!ParseChecksum(Record, schema)) {
            error = "Invalid binary CDC checksum record";
            return false;
        }
        return true;
    }
    if (!Record.has_schema_change()) {
        return true;
    }
    if (!ParseSchema(schema)) {
        error = "Invalid binary schema change";
        return false;
    }
    if (schema.PrimaryKeyColumnNamesSize() != destination.KeyTags.size()) {
        error = "Binary CDC primary key size changed";
        return false;
    }
    for (size_t i = 0; i < destination.KeyTags.size(); ++i) {
        const auto* key = destination.PhysicalColumns.FindPtr(destination.KeyTags[i]);
        if (!key || schema.GetPrimaryKeyColumnNames(i) != key->Name) {
            error = "Binary CDC primary key changed";
            return false;
        }
    }
    THashMap<TStringBuf, ui32> ids;
    for (const auto& [id, column] : destination.PhysicalColumns) {
        ids.emplace(column.Name, id);
    }
    for (const auto& column : schema.GetColumns()) {
        const auto* current = destination.PhysicalColumns.FindPtr(column.GetId());
        const auto* id = ids.FindPtr(column.GetName());
        if ((id && *id != column.GetId()) || (current && (column.GetName() != current->Name
                || column.GetType() != current->TypeName || column.GetNotNull() != current->NotNull))) {
            error = "Binary CDC changed an existing column identity, type or nullability";
            return false;
        }
    }
    return true;
}

bool TBinaryChangeRecord::ParseSchema(NKikimrReplication::TSchemaChange& schema) const {
    const auto& in = Record.schema_change();
    if (!GetStep()) {
        return false;
    }
    schema.Clear();
    schema.MutableVersion()->SetStep(GetStep());
    schema.MutableVersion()->SetTxId(GetTxId());
    schema.SetSourceSchemaVersion(in.version());
    schema.MutablePrimaryKeyColumnNames()->CopyFrom(in.primary_key());
    for (const auto& column : in.columns()) {
        const auto& type = column.type();
        const auto& item = type.has_optional_type() ? type.optional_type().item() : type;
        NScheme::TTypeInfoMod parsed;
        TString error;
        if (!column.has_not_null() || (!type.has_pg_type() && type.has_optional_type() == column.not_null())
                || (item.has_type_id() && (!Ydb::Type::PrimitiveTypeId_IsValid(item.type_id()) || !item.type_id()))
                || !NScheme::TypeInfoFromProto(item, parsed, error)) {
            return false;
        }
        auto* out = schema.AddColumns();
        out->SetName(column.name());
        out->SetId(column.column_id());
        out->SetType(NScheme::TypeName(parsed.TypeInfo, parsed.TypeMod));
        out->SetNotNull(column.not_null());
        out->SetFamily(column.family());
    }
    for (const auto& family : in.families()) {
        using TFamily = NKikimrReplication::TSchemaChange::TFamily;
        if (!TFamily::ECompression_IsValid(family.compression()) || !TFamily::ECacheMode_IsValid(family.cache_mode())
                || family.keep_in_memory() || family.compression_level() < 0) {
            return false;
        }
        auto* out = schema.AddFamilies();
        out->SetName(family.name());
        if (family.has_data()) {
            out->SetMedia(family.data().media());
        }
        out->SetCompression(static_cast<TFamily::ECompression>(family.compression()));
        out->SetCacheMode(static_cast<TFamily::ECacheMode>(family.cache_mode()));
        if (family.has_compression_level()) {
            out->SetCompressionLevel(family.compression_level());
        }
    }
    auto* indexes = schema.MutableIndexes();
    for (const auto& index : in.indexes()) {
        auto* out = indexes->AddItems();
        out->SetName(index.name());
        out->SetType(index.type());
        out->MutableIndexColumns()->CopyFrom(index.index_columns());
        out->MutableDataColumns()->CopyFrom(index.data_columns());
    }
    return IsValidSchemaChange(schema, true);
}

void TBinaryChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& out) const {
    const auto& row = Record.data_change();
    out.SetSourceOffset(GetOrder());
    if (WriteTxId) {
        out.SetWriteTxId(WriteTxId);
    }
    out.SetKey(row.key().data());
    if (row.has_erase()) {
        out.MutableErase();
        return;
    }
    auto* updates = row.has_reset() ? out.MutableReset() : out.MutableUpsert();
    const auto& values = row.has_reset() ? row.reset() : row.upsert();
    updates->MutableTags()->CopyFrom(values.tags());
    updates->SetData(values.data());
}

} // namespace NKikimr::NReplication::NService
