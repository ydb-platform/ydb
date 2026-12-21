#include <ydb/core/change_exchange/binary_cdc.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/replication/service/binary_change_record.h>
#include <util/generic/hash_set.h>

using namespace NKikimr;
using namespace NKikimr::NReplication::NService;

extern "C" int LLVMFuzzerTestOneInput(const ui8* data, size_t size) {
    TLightweightSchema schema;
    schema.KeyTags = {1};
    const NScheme::TTypeInfo type(NScheme::NTypeIds::Uint32);
    schema.PhysicalColumns = {
        {1, {type, true, true, "key", "Uint32"}},
        {3, {type, false, false, "left", "Uint32"}},
        {7, {type, false, false, "right", "Uint32"}},
    };
    NBinaryCdc::TLayout layout;
    layout.AddColumn(1, "key", "Uint32", true);
    layout.AddColumn(3, "left", "Uint32", false);
    layout.AddColumn(7, "right", "Uint32", false);
    schema.Layout = layout.Fingerprint(schema.KeyTags);

    auto decode = [&](TString body, const Ydb::Cdc::DataChange* expected = nullptr) {
        TBinaryChangeRecord record("fuzz", 1, std::move(body), schema);
        NKikimrReplication::TSchemaChange change;
        TString error;
        if (!record.Validate(change, error) || record.GetKind() != TBinaryChangeRecord::EKind::CdcDataChange) {
            return false;
        }
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange out;
        record.Serialize(out);
        const auto& updates = out.HasReset() ? out.GetReset() : out.GetUpsert();
        if (expected) {
            const auto& cells = expected->has_reset() ? expected->reset() : expected->upsert();
            Y_ABORT_UNLESS(out.GetKey() == expected->key().data());
            Y_ABORT_UNLESS(out.HasReset() == expected->has_reset() && out.HasUpsert() == expected->has_upsert());
            Y_ABORT_UNLESS(updates.GetData() == cells.data() && int(updates.TagsSize()) == cells.tags_size());
            for (int i = 0; i < cells.tags_size(); ++i) {
                Y_ABORT_UNLESS(updates.GetTags(i) == cells.tags(i));
            }
        }
        THashSet<ui32> seen;
        for (auto tag : updates.GetTags()) {
            Y_ABORT_UNLESS((tag == 3 || tag == 7) && seen.insert(tag).second);
        }
        return true;
    };
    const TString input(reinterpret_cast<const char*>(data), size);
    decode(input);

    // Recompute the checksum for arbitrary payloads to reach semantic validation.
    Ydb::Cdc::ChangeRecord record;
    record.set_step(1);
    record.set_tx_id(2);
    if (record.mutable_schema_change()->ParseFromString(input)) {
        record.mutable_schema_change()->set_previous_layout(schema.Layout);
        record.set_checksum(NBinaryCdc::RecordChecksum(record, 0));
        decode(record.SerializeAsString());
    }
    // Also start with a real transition. Random protobufs rarely contain the
    // mandatory family, primary key and a valid predecessor simultaneously.
    auto& ddl = *record.mutable_schema_change();
    ddl.Clear();
    ddl.set_version(2);
    ddl.set_previous_layout(schema.Layout);
    ddl.add_primary_key("key");
    auto* family = ddl.add_families();
    family->set_name("default");
    family->set_compression(Ydb::Table::ColumnFamily::COMPRESSION_NONE);
    family->set_cache_mode(Ydb::Table::ColumnFamily::CACHE_MODE_REGULAR);
    auto addColumn = [&](ui32 id, TString name, bool key = false) {
        auto* column = ddl.add_columns();
        column->set_id(id);
        column->set_name(name);
        column->set_not_null(key);
        column->set_type("Uint32");
        column->set_family("default");
    };
    addColumn(1, "key", true);
    const ui32 left = size > 0 ? data[0] : 3;
    const ui32 right = size > 1 ? data[1] : 7;
    addColumn(left, "left");
    addColumn(right, "right");
    if (size > 2) {
        addColumn(data[2], "new");
    }
    record.set_checksum(NBinaryCdc::RecordChecksum(record, 0));
    TBinaryChangeRecord transition("fuzz", 2, record.SerializeAsString(), schema);
    NKikimrReplication::TSchemaChange change;
    TString error;
    if (transition.Validate(change, error)) {
        Y_ABORT_UNLESS(left == 3 && right == 7);
        Y_ABORT_UNLESS(change.GetColumns(1).GetId() == 3 && change.GetColumns(2).GetId() == 7);
    }

    auto& row = *record.mutable_data_change();
    if (!row.ParseFromString(input)) {
        row.Clear();
        row.mutable_upsert()->add_tags(3);
        row.mutable_upsert()->set_data(input);
    }
    if (!row.has_key()) {
        row.mutable_key()->add_tags(1);
        row.mutable_key()->set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
    }
    record.set_checksum(NBinaryCdc::RecordChecksum(record, NBinaryCdc::RowChecksum(schema.Layout, row)));
    decode(record.SerializeAsString(), &row);

    // Every input also exercises a valid row with distinct values. Check the
    // exact tag-to-cell association before injecting a lost or reordered DDL.
    row.Clear();
    row.mutable_key()->add_tags(1);
    row.mutable_key()->set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
    auto* values = (left & 1) ? row.mutable_upsert() : row.mutable_reset();
    values->add_tags((right & 1) ? 3 : 7);
    values->add_tags((right & 1) ? 7 : 3);
    const ui32 value = (left << 8) | right;
    values->set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(value), TCell::Make(~value)}));
    record.set_checksum(NBinaryCdc::RecordChecksum(record, NBinaryCdc::RowChecksum(schema.Layout, row)));
    const TString bytes = record.SerializeAsString();
    Y_ABORT_UNLESS(decode(bytes, &row));
    values->mutable_tags()->SwapElements(0, 1);
    Y_ABORT_UNLESS(!decode(record.SerializeAsString()));

    NBinaryCdc::TLayout changed;
    changed.AddColumn(1, "key", "Uint32", true);
    if (left & 2) {
        changed.AddColumn(3, "right", "Uint32", false);
        changed.AddColumn(7, "left", "Uint32", false);
    } else {
        changed.AddColumn(3, "left", "Uint32", false);
        changed.AddColumn(8 + right, "right", "Uint32", false);
    }
    schema.Layout = changed.Fingerprint(schema.KeyTags);
    Y_ABORT_UNLESS(!decode(bytes));
    return 0;
}
