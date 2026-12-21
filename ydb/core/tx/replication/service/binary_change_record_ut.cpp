#include "binary_change_record.h"

#include <ydb/core/change_exchange/binary_cdc.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/datashard/change_record.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/core/tx/datashard/change_record_cdc_serializer.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NService {
namespace {

using EKind = NChangeExchange::IChangeRecord::EKind;
using TChange = NKikimrTxDataShard::TEvApplyReplicationChanges::TChange;

struct TFixture {
    NDataShard::TUserTable::TPtr Source = MakeIntrusive<NDataShard::TUserTable>();
    TLightweightSchema Destination;
    THolder<NDataShard::IChangeRecordSerializer> Serializer{NDataShard::CreateChangeRecordSerializer({
        .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatBinary,
        .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
    })};

    TFixture() {
        const NScheme::TTypeInfo key(NScheme::NTypeIds::Uint32);
        const NScheme::TTypeInfo value(NScheme::NTypeIds::String);
        Source->KeyColumnIds = {2};
        Source->KeyColumnTypes = {key};
        Source->Columns.emplace(2, NDataShard::TUserTable::TUserColumn(key, "", "key", true));
        Source->Columns.emplace(5, NDataShard::TUserTable::TUserColumn(value, "", "left"));
        Source->Columns.emplace(9, NDataShard::TUserTable::TUserColumn(value, "", "right"));
        Source->SetSchema({});
        Destination.KeyTags = {2};
        Destination.PhysicalColumns = {
            {2, {key, true, false, "key", "Uint32"}},
            {5, {value, false, false, "left", "String"}},
            {9, {value, false, false, "right", "String"}},
        };
        Destination.Layout = Source->GetCdcLayout();
    }

    TString Encode(EKind kind, TString body = {}) {
        if (kind == EKind::CdcDataChange) {
            NKikimrChangeExchange::TDataChange row;
            UNIT_ASSERT(row.ParseFromString(body));
            row.SetBinaryChecksum(NBinaryCdc::RowChecksum(Source->GetCdcLayout(), row));
            body = row.SerializeAsString();
        }
        auto record = NDataShard::TChangeRecordBuilder(kind)
            .WithOrder(1).WithStep(10).WithTxId(20).WithSchemaVersion(42)
            .WithSchema(Source).WithBody(std::move(body)).Build();
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
        Serializer->Serialize(command, *record);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(kind == EKind::CdcDataChange ? command.GetData()
            : kind == EKind::CdcSchemaChange ? command.GetSchemaChange().GetData() : command.GetHeartbeat().GetData()));
        return chunk.GetData();
    }

    bool Accepts(TString bytes) const {
        TBinaryChangeRecord record("source", 1, std::move(bytes), Destination);
        NKikimrReplication::TSchemaChange schema;
        TString error;
        return record.Validate(schema, error);
    }

    static NKikimrChangeExchange::TDataChange MakeRow(bool reset = false) {
        NKikimrChangeExchange::TDataChange row;
        row.MutableKey()->AddTags(2);
        row.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(123))}));
        auto* values = reset ? row.MutableReset() : row.MutableUpsert();
        values->AddTags(9);
        values->AddTags(5);
        values->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell("a\0b", 3), TCell()}));
        return row;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(BinaryCdc) {
    Y_UNIT_TEST(NativeCellsRoundTrip) {
        TFixture f;
        for (bool reset : {false, true}) {
            auto row = f.MakeRow(reset);
            TBinaryChangeRecord record("source", 17, f.Encode(EKind::CdcDataChange, row.SerializeAsString()), f.Destination);
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record.Validate(schema, error), error);
            UNIT_ASSERT_VALUES_EQUAL(record.GetKey()[0].AsValue<ui32>(), 123);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStep(), 10);
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), 20);
            record.RewriteTxId(100);
            TChange out;
            record.Serialize(out);
            UNIT_ASSERT_VALUES_EQUAL(out.GetSourceOffset(), 17);
            UNIT_ASSERT_VALUES_EQUAL(out.GetWriteTxId(), 100);
            UNIT_ASSERT_VALUES_EQUAL(out.GetKey(), row.GetKey().GetData());
            UNIT_ASSERT_VALUES_EQUAL(out.HasReset(), reset);
            const auto& updates = reset ? out.GetReset() : out.GetUpsert();
            UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(0), 9);
            UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(1), 5);
            UNIT_ASSERT_VALUES_EQUAL(updates.GetData(), reset ? row.GetReset().GetData() : row.GetUpsert().GetData());
            UNIT_ASSERT(out.HasBinaryChecksum());
        }
        auto row = f.MakeRow();
        row.MutableErase();
        UNIT_ASSERT(f.Accepts(f.Encode(EKind::CdcDataChange, row.SerializeAsString())));
        UNIT_ASSERT(f.Accepts(f.Encode(EKind::CdcHeartbeat)));
    }

    Y_UNIT_TEST(RejectsCorruptRecordsAndWrongLayout) {
        TFixture f;
        const auto bytes = f.Encode(EKind::CdcDataChange, f.MakeRow().SerializeAsString());
        for (size_t size = 0; size < bytes.size(); ++size) {
            UNIT_ASSERT(!f.Accepts(bytes.substr(0, size)));
        }
        Ydb::Cdc::ChangeRecord proto;
        UNIT_ASSERT(proto.ParseFromString(bytes));
        auto* tags = proto.mutable_data_change()->mutable_upsert()->mutable_tags();
        tags->SwapElements(0, 1);
        UNIT_ASSERT(!f.Accepts(proto.SerializeAsString()));
        std::swap(f.Source->Columns.at(5).Name, f.Source->Columns.at(9).Name);
        f.Source->SetSchema({});
        f.Destination.Layout = f.Source->GetCdcLayout();
        UNIT_ASSERT(!f.Accepts(bytes));
    }

    Y_UNIT_TEST(RejectsInvalidInputEvenWithMatchingChecksum) {
        TFixture f;
        const auto check = [&](auto mutate) {
            auto row = f.MakeRow();
            mutate(row);
            UNIT_ASSERT(!f.Accepts(f.Encode(EKind::CdcDataChange, row.SerializeAsString())));
        };
        check([](auto& row) { row.MutableKey()->SetTags(0, 9); });
        check([](auto& row) { row.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui16(7))})); });
        check([](auto& row) { row.MutableUpsert()->SetTags(0, 5); });
        check([](auto& row) { row.MutableUpsert()->SetTags(0, 2); });
        check([](auto& row) { row.MutableUpsert()->SetTags(0, 6); });
        check([](auto& row) { row.MutableUpsert()->AddTags(7); });
        check([](auto& row) { row.MutableUpsert()->MutableData()->append("x"); });
        check([](auto& row) { row.MutableOldImage(); });
    }

    Y_UNIT_TEST(RejectsReassignedColumnsBeforeAlter) {
        TFixture f;
        NKikimrChangeExchange::TSchemaChange previous;
        previous.SetPreviousLayout(f.Source->GetCdcLayout());
        previous.SetNewLayout(f.Source->GetCdcLayout());
        const auto bytes = f.Encode(EKind::CdcSchemaChange, previous.SerializeAsString());
        UNIT_ASSERT(f.Accepts(bytes));
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(bytes));
        auto& next = *record.mutable_schema_change();
        next.mutable_columns(1)->set_id(9);
        next.mutable_columns(2)->set_id(5);
        record.set_checksum(NBinaryCdc::RecordChecksum(record, 0));
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
    }

    Y_UNIT_TEST(SchemaPredecessorAndReplay) {
        TFixture f;
        NKikimrChangeExchange::TSchemaChange previous;
        previous.SetPreviousLayout(f.Source->GetCdcLayout());
        f.Source->Columns.erase(5);
        f.Source->SetSchema({});
        previous.SetNewLayout(f.Source->GetCdcLayout());
        const auto bytes = f.Encode(EKind::CdcSchemaChange, previous.SerializeAsString());
        TBinaryChangeRecord record("source", 23, TString(bytes), f.Destination);
        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT_C(record.Validate(schema, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetId(), 9);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetName(), "right");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetSourceSchemaVersion(), 42);
        UNIT_ASSERT(schema.HasIndexes());
        UNIT_ASSERT(IsValidSchemaChange(schema));
        schema.MutableColumns(1)->SetName("different");
        UNIT_ASSERT(!IsValidSchemaChange(schema));
        f.Destination.Layout = f.Source->GetCdcLayout();
        UNIT_ASSERT(f.Accepts(bytes));
        f.Destination.Layout ^= 1;
        UNIT_ASSERT(!f.Accepts(bytes));

        Ydb::Cdc::ChangeRecord proto;
        UNIT_ASSERT(proto.ParseFromString(bytes));
        proto.mutable_schema_change()->mutable_columns(1)->set_id(2);
        proto.set_checksum(NBinaryCdc::RecordChecksum(proto, 0));
        f.Destination.Layout = previous.GetPreviousLayout();
        UNIT_ASSERT(!f.Accepts(proto.SerializeAsString()));
    }
}

} // namespace NKikimr::NReplication::NService
