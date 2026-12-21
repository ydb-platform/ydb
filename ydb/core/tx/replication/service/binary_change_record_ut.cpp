#include "binary_change_record.h"

#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tx/datashard/change_record.h>
#include <ydb/core/tx/datashard/change_record_cdc_serializer.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/public/api/protos/ydb_cdc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NService {

Y_UNIT_TEST_SUITE(BinaryChangeRecord) {
    using EKind = NDataShard::TChangeRecord::EKind;
    using TChange = NKikimrTxDataShard::TEvApplyReplicationChanges::TChange;

    const NScheme::TTypeInfo KeyType(NScheme::NTypeIds::Uint32);
    const NScheme::TTypeInfo ValueType(NScheme::NTypeIds::String);

    TString Serialize(EKind kind, const TString& body = {}) {
        auto schema = MakeIntrusive<NDataShard::TUserTable>();
        schema->KeyColumnIds = {8};
        schema->KeyColumnTypes = {KeyType};
        schema->Columns.emplace(8, NDataShard::TUserTable::TUserColumn(KeyType, "", "key", true));
        schema->Columns.emplace(21, NDataShard::TUserTable::TUserColumn(ValueType, "", "first"));
        schema->Columns.emplace(55, NDataShard::TUserTable::TUserColumn(ValueType, "", "second"));
        const auto source = NDataShard::TChangeRecordBuilder(kind)
            .WithOrder(101).WithStep(102).WithTxId(103).WithSchemaVersion(5)
            .WithSchema(schema).WithBody(body).Build();
        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatBinary,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
            .VirtualTimestamps = true,
        }));
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite cmd;
        serializer->Serialize(cmd, *source);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(kind == EKind::CdcHeartbeat ? cmd.GetHeartbeat().GetData()
            : kind == EKind::CdcSchemaChange ? cmd.GetSchemaChange().GetData() : cmd.GetData()));
        return chunk.GetData();
    }

    auto MakeSchema() {
        auto dest = MakeIntrusive<TLightweightSchema>();
        dest->KeyColumns = {KeyType};
        const TColumnSchema destination{
            .Version = 2,
            .Columns = {{1, "key", "Uint32"}, {3, "first", "String"}, {2, "second", "String"}},
            .PrimaryKey = {"key"},
        };
        const TBinaryChangeRecord record("source", 1, Serialize(EKind::CdcSchemaChange), *dest, true);
        UNIT_ASSERT_C(!record.GetError(), record.GetError());
        const auto& schema = record.GetSchemaChange();
        UNIT_ASSERT_VALUES_EQUAL(schema.GetSourceSchemaVersion(), 5);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetStep(), 102);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetFamilies(0).GetName(), "default");
        UNIT_ASSERT(schema.HasIndexes());
        auto mapping = BuildMapping(nullptr, GetSourceColumns(schema), destination);
        UNIT_ASSERT(std::holds_alternative<TColumnMapping>(mapping));
        dest->Mapping = MakeHolder<TColumnMapping>(std::get<TColumnMapping>(std::move(mapping)));
        return dest;
    }

    Y_UNIT_TEST(RoundTrip) {
        const auto schema = MakeSchema();
        const TString bytes("\x00\xff\x01", 3);
        const auto key = TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(100))});
        const auto values = TSerializedCellVec::Serialize(TVector<TCell>{TCell(), TCell(bytes.data(), bytes.size())});
        for (const auto op : {TChange::kUpsert, TChange::kReset, TChange::kErase}) {
            NKikimrChangeExchange::TDataChange body;
            body.MutableKey()->AddTags(8);
            body.MutableKey()->SetData(key);
            if (op == TChange::kErase) {
                body.MutableErase();
            } else {
                auto* updates = op == TChange::kReset ? body.MutableReset() : body.MutableUpsert();
                updates->AddTags(55);
                updates->AddTags(21);
                updates->SetData(values);
            }
            auto wire = Serialize(EKind::CdcDataChange, body.SerializeAsString());
            Ydb::Cdc::ChangeRecord proto;
            UNIT_ASSERT(proto.ParseFromString(wire));
            UNIT_ASSERT_VALUES_EQUAL(proto.data_change().SerializeAsString(), body.SerializeAsString());
            TBinaryChangeRecord record("source", 42, std::move(wire), *schema, true);
            UNIT_ASSERT_C(!record.GetError(), record.GetError());
            UNIT_ASSERT_VALUES_EQUAL(record.GetKey()[0].AsValue<ui32>(), 100);
            record.RewriteTxId(77);
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), 103);
            TChange change;
            record.Serialize(change);
            UNIT_ASSERT_VALUES_EQUAL(change.GetSourceOffset(), 42);
            UNIT_ASSERT_VALUES_EQUAL(change.GetWriteTxId(), 77);
            UNIT_ASSERT_VALUES_EQUAL(change.GetKey(), key);
            UNIT_ASSERT(change.GetRowOperationCase() == op);
            if (op != TChange::kErase) {
                const auto& updates = op == TChange::kReset ? change.GetReset() : change.GetUpsert();
                UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(0), 2);
                UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(1), 3);
                UNIT_ASSERT_VALUES_EQUAL(updates.GetData(), values);
            }
        }
        const TBinaryChangeRecord heartbeat("source", 43, Serialize(EKind::CdcHeartbeat), *schema, true);
        UNIT_ASSERT_C(!heartbeat.GetError(), heartbeat.GetError());
        UNIT_ASSERT_VALUES_EQUAL(heartbeat.GetKind(), EKind::CdcHeartbeat);
        UNIT_ASSERT_VALUES_EQUAL(heartbeat.GetStep(), 102);
        UNIT_ASSERT_VALUES_EQUAL(heartbeat.GetTxId(), 103);
    }

    Y_UNIT_TEST(InvalidRecords) {
        const auto schema = MakeSchema();
        Ydb::Cdc::ChangeRecord record;
        auto invalid = [&] {
            UNIT_ASSERT(TBinaryChangeRecord("source", 1, record.SerializeAsString(), *schema, false).GetError());
        };
        invalid();
        auto& row = *record.mutable_data_change();
        row.mutable_key()->add_tags(8);
        row.mutable_key()->set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
        invalid();
        auto& values = *row.mutable_upsert();
        values.add_tags(99);
        values.set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell()}));
        invalid();
        values.set_tags(0, 8);
        invalid();
        values.set_tags(0, 21);
        values.add_tags(21);
        values.set_data(TSerializedCellVec::Serialize(TVector<TCell>{TCell(), TCell()}));
        invalid();
        values.Clear();
        row.mutable_key()->set_tags(0, 55);
        invalid();
        row.mutable_key()->set_tags(0, 8);
        row.mutable_key()->set_data("broken");
        invalid();
        UNIT_ASSERT(record.ParseFromString(Serialize(EKind::CdcSchemaChange)));
        record.mutable_schema_change()->mutable_columns(1)->set_id(record.schema_change().columns(0).id());
        invalid();
    }
}

}
