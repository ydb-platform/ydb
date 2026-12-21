#include "binary_change_record.h"

#include <ydb/core/change_exchange/binary_cdc.h>
#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/replication/common/schema_change.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NService {

namespace {

bool CheckCells(const Ydb::Cdc::SerializedCells& input, const TLightweightSchema& schema,
        bool key, TVector<TCell>& cells, TString& error)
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
    return true;
}

} // namespace

TBinaryChangeRecord::TBinaryChangeRecord(const TString& source, ui64 offset, TString&& body,
        const TLightweightSchema& schema)
    : Layout(schema.Layout)
{
    SourceId = source;
    Order = offset;
    Body = std::move(body);
    if (!Record.ParseFromString(Body) || !Record.has_step() || !Record.has_tx_id() || !Record.has_checksum()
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
        RowChecksum = NBinaryCdc::RowChecksum(Layout, row);
    }
    if (Record.checksum() != NBinaryCdc::RecordChecksum(Record, RowChecksum)) {
        Error = "Binary CDC checksum or physical schema mismatch";
        return;
    }
    if (Record.has_schema_change()) {
        const auto& next = Record.schema_change();
        if (size_t(next.primary_key_size()) != schema.KeyTags.size()) {
            Error = "Binary CDC primary key size changed";
            return;
        }
        for (size_t i = 0; i < schema.KeyTags.size(); ++i) {
            const auto* key = schema.PhysicalColumns.FindPtr(schema.KeyTags[i]);
            if (!key || next.primary_key(i) != key->Name) {
                Error = "Binary CDC primary key changed";
                return;
            }
        }
        THashMap<TStringBuf, ui32> ids;
        for (const auto& [id, column] : schema.PhysicalColumns) {
            ids.emplace(column.Name, id);
        }
        for (const auto& column : next.columns()) {
            const auto* current = schema.PhysicalColumns.FindPtr(column.id());
            const auto* id = ids.FindPtr(column.name());
            if ((id && *id != column.id()) || (current && (column.name() != current->Name
                    || column.type() != current->TypeName || column.not_null() != current->NotNull))) {
                Error = "Binary CDC changed an existing column identity, type or nullability";
                return;
            }
        }
    }
    if (Record.has_data_change()) {
        const auto& row = Record.data_change();
        if (!CheckCells(row.key(), schema, true, Key, Error)) {
            return;
        }
        if (!row.has_erase()) {
            TVector<TCell> values;
            CheckCells(row.has_reset() ? row.reset() : row.upsert(), schema, false, values, Error);
        }
    }
}

TBinaryChangeRecord::EKind TBinaryChangeRecord::GetKind() const {
    if (Record.has_schema_change()) {
        return EKind::CdcSchemaChange;
    }
    return Record.has_heartbeat() ? EKind::CdcHeartbeat : EKind::CdcDataChange;
}

bool TBinaryChangeRecord::Validate(NKikimrReplication::TSchemaChange& schema, TString& error) const {
    if (Error) {
        error = Error;
        return false;
    }
    if (Record.has_schema_change() && !ParseSchema(schema)) {
        error = "Invalid binary schema change or missing predecessor";
        return false;
    }
    return true;
}

bool TBinaryChangeRecord::ParseSchema(NKikimrReplication::TSchemaChange& schema) const {
    const auto& in = Record.schema_change();
    if (!in.has_previous_layout() || !GetStep()) {
        return false;
    }
    schema.Clear();
    schema.MutableVersion()->SetStep(GetStep());
    schema.MutableVersion()->SetTxId(GetTxId());
    schema.SetSourceSchemaVersion(in.version());
    schema.SetPreviousLayout(in.previous_layout());
    schema.MutablePrimaryKeyColumnNames()->CopyFrom(in.primary_key());
    for (const auto& column : in.columns()) {
        auto* out = schema.AddColumns();
        out->SetName(column.name());
        out->SetId(column.id());
        out->SetType(column.type());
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
    schema.SetSnapshotChecksum(CityHash64(schema.SerializeAsString()));
    return IsValidSchemaChange(schema) && MatchesSchemaTransition(schema, Layout);
}

void TBinaryChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& out) const {
    const auto& row = Record.data_change();
    out.SetSourceOffset(GetOrder());
    out.SetBinaryChecksum(RowChecksum);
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
