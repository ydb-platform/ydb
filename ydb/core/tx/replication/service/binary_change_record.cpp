#include "binary_change_record.h"

#include <ydb/core/protos/base.pb.h>
#include <ydb/core/scheme/scheme_types_defs.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/public/api/protos/ydb_cdc.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/bitmap.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NService {

namespace {

bool ReadSchemaChange(const Ydb::Cdc::SchemaChange& in, NKikimrReplication::TSchemaChange& out) {
    out.SetSourceSchemaVersion(in.schema_version());
    out.MutablePrimaryKeyColumnNames()->CopyFrom(in.primary_key());
    for (const auto& column : in.columns()) {
        auto& value = *out.AddColumns();
        value.SetSourceId(column.id());
        value.SetName(column.name());
        value.SetType(column.type());
        value.SetFamily(column.family());
        value.SetNotNull(column.not_null());
    }
    for (const auto& family : in.families()) {
        auto& value = *out.AddFamilies();
        value.SetName(family.name());
        value.SetCompression(CompressionFromString(family.compression()));
        value.SetCacheMode(CacheModeFromString(family.cache_mode()));
        if (family.has_compression_level()) {
            value.SetCompressionLevel(family.compression_level());
        }
        if (!family.media().empty()) {
            value.SetMedia(family.media());
        }
    }
    auto& indexes = *out.MutableIndexes();
    for (const auto& index : in.indexes()) {
        auto& value = *indexes.AddItems();
        value.SetName(index.name());
        value.SetType(index.type());
        value.MutableIndexColumns()->CopyFrom(index.index_columns());
        value.MutableDataColumns()->CopyFrom(index.data_columns());
    }

    // The barrier compares snapshots from all partitions in serialized form.
    const auto byName = [](const auto& a, const auto& b) { return a.GetName() < b.GetName(); };
    Sort(*out.MutableColumns(), byName);
    Sort(*out.MutableFamilies(), byName);
    Sort(*indexes.MutableItems(), byName);
    return IsValidSchemaChange(out);
}

} // namespace

TBinaryChangeRecord::TBinaryChangeRecord(const TString& source, ui64 offset, TString&& body,
        const TLightweightSchema& schema, bool consistent)
    : BodySize(body.size())
{
    SourceId = source;
    Order = offset;
    Error = Parse(body, schema, consistent);
}

TString TBinaryChangeRecord::Parse(TStringBuf body, const TLightweightSchema& schema, bool consistent) {
    Ydb::Cdc::ChangeRecord record;
    if (!record.ParseFromArray(body.data(), body.size())) {
        return "cannot parse binary CDC record";
    }
    Step = record.step();
    TxId = record.tx_id();
    if (record.has_step() != record.has_tx_id()
        || ((consistent || !record.has_data_change()) && (!record.has_step() || (!Step && !TxId))))
    {
        return "invalid binary CDC timestamp";
    }

    switch (record.kind_case()) {
        case Ydb::Cdc::ChangeRecord::kHeartbeat:
            if (!consistent) {
                return "unexpected heartbeat in row replication";
            }
            Kind = EKind::CdcHeartbeat;
            return {};
        case Ydb::Cdc::ChangeRecord::kSchemaChange:
            Kind = EKind::CdcSchemaChange;
            SchemaChange = MakeHolder<NKikimrReplication::TSchemaChange>();
            SchemaChange->MutableVersion()->SetStep(Step);
            SchemaChange->MutableVersion()->SetTxId(TxId);
            if (!ReadSchemaChange(record.schema_change(), *SchemaChange)) {
                return "invalid binary CDC schema change";
            }
            return {};
        case Ydb::Cdc::ChangeRecord::kDataChange:
            break;
        default:
            return "missing binary CDC record kind";
    }

    auto& data = *record.mutable_data_change();
    if (!data.has_key() || data.has_old_image() || data.has_new_image()) {
        return "expected a binary CDC update with a key";
    }

    if (!schema.Mapping) {
        return "missing binary CDC column mapping";
    }
    const auto& mapping = *schema.Mapping;
    Change.SetSourceOffset(Order);
    Change.MutableKey()->swap(*data.mutable_key()->mutable_data());
    // TryParseCells accepts a prefix. Routing needs a complete key.
    if (data.key().tags_size() != static_cast<int>(mapping.KeyTags.size())
        || !TSerializedCellVec::TryParseCells(Change.GetKey(), Key)
        || Key.size() != mapping.KeyTags.size() || Key.size() != schema.KeyColumns.size()
        || TSerializedCellVec::SerializedSize(Key) != Change.GetKey().size())
    {
        return "invalid binary CDC key";
    }
    for (size_t i = 0; i < Key.size(); ++i) {
        if (data.key().tags(i) != mapping.KeyTags[i] || NScheme::HasUnexpectedValueSize(Key[i], schema.KeyColumns[i])) {
            return "invalid binary CDC key column";
        }
    }

    Ydb::Cdc::SerializedCells* values;
    NKikimrTxDataShard::TEvApplyReplicationChanges::TUpdates* updates;
    switch (data.operation_case()) {
        case Ydb::Cdc::DataChange::kUpsert:
            values = data.mutable_upsert();
            updates = Change.MutableUpsert();
            break;
        case Ydb::Cdc::DataChange::kReset:
            values = data.mutable_reset();
            updates = Change.MutableReset();
            break;
        case Ydb::Cdc::DataChange::kErase:
            Change.MutableErase();
            return {};
        default:
            return "missing binary CDC row operation";
    }

    // Keep the native value vector opaque. Only keys need decoding for routing.
    updates->MutableTags()->Swap(values->mutable_tags());
    TDynBitMap seen;
    for (auto& id : *updates->MutableTags()) {
        const auto* column = mapping.Values.FindPtr(id);
        if (!column || seen.Test(column->Ordinal)) {
            return TStringBuilder() << "unknown or duplicate CDC value column id " << id;
        }
        seen.Set(column->Ordinal);
        id = column->Tag;
    }
    updates->MutableData()->swap(*values->mutable_data());
    return {};
}

}
