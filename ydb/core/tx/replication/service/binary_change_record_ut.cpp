#include "binary_change_record.h"

#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/testlib/helpers.h>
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
    THolder<NDataShard::IChangeRecordSerializer> Serializer;

    explicit TFixture(bool virtualTimestamps = false)
        : Serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatBinary,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
            .VirtualTimestamps = virtualTimestamps,
        }))
    {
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
    }

    TString Encode(EKind kind, TString body = {}, TIntrusivePtr<NACLib::TUserContext> user = {}) {
        auto record = NDataShard::TChangeRecordBuilder(kind)
            .WithOrder(1).WithStep(10).WithTxId(20).WithSchemaVersion(42)
            .WithSchema(Source).WithUserCtx(user).WithBody(std::move(body)).Build();
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
        Serializer->Serialize(command, *record);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(command.HasSchemaChange() ? command.GetSchemaChange().GetData()
            : command.HasHeartbeat() ? command.GetHeartbeat().GetData() : command.GetData()));
        return chunk.GetData();
    }

    bool Accepts(TString bytes, bool requireVirtualTimestamps = false) const {
        TBinaryChangeRecord record("source", 1, std::move(bytes), Destination, requireVirtualTimestamps);
        NKikimrReplication::TSchemaChange schema;
        TString error;
        return record.Validate(Destination, schema, error);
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
        TFixture f(true);
        for (bool reset : {false, true}) {
            auto row = f.MakeRow(reset);
            TBinaryChangeRecord record("source", 17, f.Encode(EKind::CdcDataChange, row.SerializeAsString()), f.Destination, true);
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record.Validate(f.Destination, schema, error), error);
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
        }
        auto row = f.MakeRow();
        row.MutableErase();
        UNIT_ASSERT(f.Accepts(f.Encode(EKind::CdcDataChange, row.SerializeAsString())));
    }

    Y_UNIT_TEST_TWIN(RowVirtualTimestamps, Enabled) {
        TFixture f(Enabled);
        const auto bytes = f.Encode(EKind::CdcDataChange, f.MakeRow().SerializeAsString());
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(bytes));
        UNIT_ASSERT_VALUES_EQUAL(record.has_step(), Enabled);
        UNIT_ASSERT_VALUES_EQUAL(record.has_tx_id(), Enabled);
        UNIT_ASSERT(f.Accepts(bytes));
        UNIT_ASSERT_VALUES_EQUAL(f.Accepts(bytes, true), Enabled);

        record.set_step(10);
        record.clear_tx_id();
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
        record.clear_step();
        record.set_tx_id(0);
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
    }

    Y_UNIT_TEST(HeartbeatRequiresBothTimestampFields) {
        TFixture f;
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(f.Encode(EKind::CdcHeartbeat)));
        UNIT_ASSERT(record.has_heartbeat());
        UNIT_ASSERT_VALUES_EQUAL(record.step(), 10);
        UNIT_ASSERT_VALUES_EQUAL(record.tx_id(), 20);
        record.set_tx_id(0);
        UNIT_ASSERT(f.Accepts(record.SerializeAsString()));
        record.clear_tx_id();
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
        record.set_tx_id(0);
        record.clear_step();
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
        record.clear_tx_id();
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
    }

    Y_UNIT_TEST(TableChecksumUsesCheckpointVersion) {
        TFixture f;
        NKikimrChangeExchange::TCdcChecksumCheckpoint checkpoint;
        auto* meta = checkpoint.MutableMeta();
        meta->SetSnapshotStep(7);
        meta->SetSnapshotTxId(13);
        meta->SetAlgorithm("CityHash64");
        meta->SetAlgorithmVersion(1);
        const auto decode = [&](EKind kind, const auto& body) {
            TBinaryChangeRecord record("source", 1, f.Encode(kind, body.SerializeAsString()), f.Destination, false);
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record.Validate(f.Destination, schema, error), error);
            UNIT_ASSERT(record.GetKind() == kind);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetStep(), 7);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetTxId(), 13);
            return schema;
        };
        UNIT_ASSERT(decode(EKind::CdcChecksumCheckpoint, checkpoint).HasChecksumCheckpoint());

        NKikimrChangeExchange::TCdcChecksumResult result;
        result.MutableMeta()->CopyFrom(*meta);
        result.SetStatus(Ydb::StatusIds::SUCCESS);
        result.MutableChecksum()->SetRowCount(42);
        result.MutableChecksum()->SetHash("0123456789ABCDEF");
        auto schema = decode(EKind::CdcChecksumResult, result);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetChecksumResult().GetChecksum().GetRowCount(), 42);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetChecksumResult().GetChecksum().GetHash(), "0123456789ABCDEF");
        result.MutableChecksum()->SetHash("bad");
        UNIT_ASSERT(!f.Accepts(f.Encode(EKind::CdcChecksumResult, result.SerializeAsString())));
        result.ClearChecksum();
        UNIT_ASSERT(!f.Accepts(f.Encode(EKind::CdcChecksumResult, result.SerializeAsString())));
        result.SetStatus(Ydb::StatusIds::TIMEOUT);
        result.AddIssues()->set_message("timeout");
        schema = decode(EKind::CdcChecksumResult, result);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetChecksumResult().GetIssues(0).message(), "timeout");
        meta->SetAlgorithmVersion(2);
        UNIT_ASSERT(!f.Accepts(f.Encode(EKind::CdcChecksumCheckpoint, checkpoint.SerializeAsString())));
    }

    Y_UNIT_TEST_TWIN(UserContext, Enabled) {
        TFixture f;
        f.Serializer.Reset(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatBinary,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
            .UserSIDs = Enabled,
            .TraceIds = Enabled,
        }));
        const auto trace = NWilson::TTraceId::NewTraceId(15, 4095);
        auto user = MakeIntrusive<NACLib::TUserContext>("test-user", trace);
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(f.Encode(EKind::CdcDataChange, f.MakeRow().SerializeAsString(), user)));
        UNIT_ASSERT_VALUES_EQUAL(record.data_change().user_sid(), Enabled ? "test-user" : "");
        UNIT_ASSERT_VALUES_EQUAL(record.data_change().trace_id(), Enabled ? trace.GetHexTraceId() : TString());
    }

    Y_UNIT_TEST(RejectsTruncatedRecords) {
        TFixture f;
        const auto bytes = f.Encode(EKind::CdcDataChange, f.MakeRow().SerializeAsString());
        for (size_t size = 0; size < bytes.size(); ++size) {
            UNIT_ASSERT(!f.Accepts(bytes.substr(0, size)));
        }
    }

    Y_UNIT_TEST(RejectsInvalidCells) {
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

    Y_UNIT_TEST(ResetRequiresAllNotNullColumns) {
        TFixture f;
        f.Destination.PhysicalColumns.at(9).NotNull = true;
        auto row = f.MakeRow();
        row.MutableUpsert()->Clear();
        UNIT_ASSERT(f.Accepts(f.Encode(EKind::CdcDataChange, row.SerializeAsString())));
        row.MutableReset();
        UNIT_ASSERT(!f.Accepts(f.Encode(EKind::CdcDataChange, row.SerializeAsString())));
        UNIT_ASSERT(f.Accepts(f.Encode(EKind::CdcDataChange, f.MakeRow(true).SerializeAsString())));
    }

    Y_UNIT_TEST(RejectsInvalidPlanStep) {
        TFixture f(true);
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(f.Encode(EKind::CdcDataChange, f.MakeRow().SerializeAsString())));
        record.set_step(Max<ui64>());
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
    }

    Y_UNIT_TEST(RejectsReassignedColumnsBeforeAlter) {
        TFixture f;
        const auto bytes = f.Encode(EKind::CdcSchemaChange);
        UNIT_ASSERT(f.Accepts(bytes));
        Ydb::Cdc::ChangeRecord record;
        UNIT_ASSERT(record.ParseFromString(bytes));
        auto& next = *record.mutable_schema_change();
        next.mutable_columns(1)->set_column_id(9);
        next.mutable_columns(2)->set_column_id(5);
        UNIT_ASSERT(!f.Accepts(record.SerializeAsString()));
    }

    Y_UNIT_TEST(SchemaChangeAndReplay) {
        TFixture f;
        f.Source->Columns.erase(5);
        f.Source->SetSchema({});
        const auto bytes = f.Encode(EKind::CdcSchemaChange);
        TBinaryChangeRecord record("source", 23, TString(bytes), f.Destination, false);
        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT_C(record.Validate(f.Destination, schema, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetId(), 9);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetName(), "right");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetSourceSchemaVersion(), 42);
        UNIT_ASSERT(schema.HasIndexes());
        UNIT_ASSERT(IsValidSchemaChange(schema, true));
        f.Destination.PhysicalColumns.erase(5);
        UNIT_ASSERT(f.Accepts(bytes));

        Ydb::Cdc::ChangeRecord proto;
        UNIT_ASSERT(proto.ParseFromString(bytes));
        auto& column = *proto.mutable_schema_change()->mutable_columns(1);
        column.clear_column_id();
        UNIT_ASSERT(!f.Accepts(proto.SerializeAsString()));
        column.set_column_id(9);
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);
        UNIT_ASSERT(!f.Accepts(proto.SerializeAsString()));
        column.set_column_id(2);
        UNIT_ASSERT(!f.Accepts(proto.SerializeAsString()));
    }
}

} // namespace NKikimr::NReplication::NService
