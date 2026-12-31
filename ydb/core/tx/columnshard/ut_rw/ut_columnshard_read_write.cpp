#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/bg_tasks/events/local.h>
#include <ydb/core/tx/columnshard/blobs_action/transaction/tx_write_index.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>
#include <ydb/core/tx/columnshard/engines/changes/with_appended.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/normalizer/tablet/reset_subdomain_space_reasons.h>
#include <ydb/core/tx/columnshard/operations/batch_builder/builder.h>
#include <ydb/core/tx/columnshard/operations/write_data.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/tx/conveyor_composite/service/service.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/library/actors/protos/unittests.pb.h>
#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/formats/arrow/simple_builder/array.h>
#include <ydb/library/formats/arrow/simple_builder/batch.h>
#include <ydb/library/formats/arrow/simple_builder/filler.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <arrow/api.h>
#include <arrow/ipc/reader.h>
#include <util/generic/scope.h>
#include <util/string/join.h>
#include <util/string/printf.h>

#include <algorithm>

namespace NKikimr {

using namespace NColumnShard;
using namespace Tests;
using namespace NTxUT;

namespace {

namespace NTypeIds = NScheme::NTypeIds;
using TTypeId = NScheme::TTypeId;
using TTypeInfo = NScheme::TTypeInfo;

using TDefaultTestsController = NKikimr::NYDBTest::NColumnShard::TController;

template <typename TKey = ui64>
bool DataHas(const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches, std::pair<ui64, ui64> range, bool requireUniq = false,
    const std::string& columnName = "timestamp", const bool inverseCheck = false) {
    static constexpr const bool isStrKey = std::is_same_v<TKey, std::string>;

    THashMap<TKey, ui32> keys;
    for (size_t i = range.first; i < range.second; ++i) {
        if constexpr (isStrKey) {
            keys.emplace(ToString(i), 0);
        } else {
            keys.emplace(i, 0);
        }
    }

    for (auto& batch : batches) {
        UNIT_ASSERT(batch);
        std::shared_ptr<arrow::Array> array = batch->GetColumnByName(columnName);
        UNIT_ASSERT(array);

        for (int i = 0; i < array->length(); ++i) {
            TKey value{};

            NArrow::SwitchType(array->type_id(), [&](const auto& type) {
                using TWrap = std::decay_t<decltype(type)>;
                using TArray = typename arrow::TypeTraits<typename TWrap::T>::ArrayType;

                if constexpr (isStrKey && arrow::has_string_view<typename TWrap::T>()) {
                    value = static_cast<const TArray&>(*array).GetString(i);
                    return true;
                }
                if constexpr (!isStrKey && arrow::has_c_type<typename TWrap::T>()) {
                    auto& column = static_cast<const TArray&>(*array);
                    value = column.Value(i);
                    return true;
                }
                UNIT_ASSERT(false);
                return false;
            });

            ++keys[value];
        }
    }

    bool problems = false;
    for (auto& [key, count] : keys) {
        if (!count && !inverseCheck) {
            Cerr << "No key: " << key << "\n";
            problems = true;
        }
        if (requireUniq && count > 1) {
            Cerr << "Not unique key: " << key << " (count: " << count << ")\n";
            problems = true;
        }
    }

    return !problems;
}

template <typename TKey = ui64>
bool DataHas(const std::vector<TString>& blobs, const TString& srtSchema, std::pair<ui64, ui64> range, bool requireUniq = false,
    const std::string& columnName = "timestamp") {
    auto schema = NArrow::DeserializeSchema(srtSchema);
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    for (auto& blob : blobs) {
        batches.emplace_back(NArrow::DeserializeBatch(blob, schema));
    }

    return DataHas<TKey>(batches, range, requireUniq, columnName);
}

bool DataNotHas(const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches, std::pair<ui64, ui64> range, bool requireUniq = false,
    const std::string& columnName = "timestamp") {
    return DataHas<ui64>(batches, range, requireUniq, columnName, true);
}

template <typename TKey = ui64>
bool DataHasOnly(const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches, std::pair<ui64, ui64> range) {
    static constexpr const bool isStrKey = std::is_same_v<TKey, std::string>;

    THashSet<TKey> keys;
    for (size_t i = range.first; i < range.second; ++i) {
        if constexpr (isStrKey) {
            keys.emplace(ToString(i));
        } else {
            keys.emplace(i);
        }
    }

    for (auto& batch : batches) {
        UNIT_ASSERT(batch);

        std::shared_ptr<arrow::Array> array = batch->GetColumnByName("timestamp");
        UNIT_ASSERT(array);

        for (int i = 0; i < array->length(); ++i) {
            ui64 value{};

            NArrow::SwitchType(array->type_id(), [&](const auto& type) {
                using TWrap = std::decay_t<decltype(type)>;
                using TArray = typename arrow::TypeTraits<typename TWrap::T>::ArrayType;

                if constexpr (isStrKey && arrow::has_string_view<typename TWrap::T>()) {
                    value = static_cast<const TArray&>(*array).GetView(i);
                    return true;
                }
                if constexpr (!isStrKey && arrow::has_c_type<typename TWrap::T>()) {
                    auto& column = static_cast<const TArray&>(*array);
                    value = column.Value(i);
                    return true;
                }
                UNIT_ASSERT(false);
                return false;
            });

            if (!keys.contains(value)) {
                Cerr << "Unexpected key: " << value << "\n";
                return false;
            }
        }
    }

    return true;
}

template <typename TKey = ui64>
bool DataHasOnly(const std::vector<TString>& blobs, const TString& srtSchema, std::pair<ui64, ui64> range) {
    auto schema = NArrow::DeserializeSchema(srtSchema);
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    for (auto& blob : blobs) {
        batches.emplace_back(NArrow::DeserializeBatch(blob, schema));
    }

    return DataHasOnly(batches, range);
}

template <typename TArrowType>
bool CheckTypedIntValues(const std::shared_ptr<arrow::Array>& array, const std::vector<int64_t>& expected) {
    using TArray = typename arrow::TypeTraits<TArrowType>::ArrayType;

    UNIT_ASSERT(array);
    UNIT_ASSERT_VALUES_EQUAL(array->length(), (int)expected.size());

    auto& column = dynamic_cast<const TArray&>(*array);

    for (int i = 0; i < column.length(); ++i) {
        auto value = column.Value(i);
        UNIT_ASSERT_VALUES_EQUAL(value, expected[i]);
    }
    return true;
}

template <typename TArrowType>
bool CheckTypedStrValues(const std::shared_ptr<arrow::Array>& array, const std::vector<std::string>& expected) {
    using TArray = typename arrow::TypeTraits<TArrowType>::ArrayType;

    UNIT_ASSERT(array);
    UNIT_ASSERT_VALUES_EQUAL(array->length(), (int)expected.size());

    auto& column = dynamic_cast<const TArray&>(*array);

    for (int i = 0; i < column.length(); ++i) {
        auto value = column.GetString(i);
        UNIT_ASSERT_VALUES_EQUAL(value, expected[i]);
    }
    return true;
}

bool CheckIntValues(const std::shared_ptr<arrow::Array>& array, const std::vector<int64_t>& expected) {
    UNIT_ASSERT(array);

    std::vector<std::string> expectedStr;
    expectedStr.reserve(expected.size());
    for (auto& val : expected) {
        expectedStr.push_back(ToString(val));
    }

    switch (array->type()->id()) {
        case arrow::Type::UINT8:
            return CheckTypedIntValues<arrow::UInt8Type>(array, expected);
        case arrow::Type::UINT16:
            return CheckTypedIntValues<arrow::UInt16Type>(array, expected);
        case arrow::Type::UINT32:
            return CheckTypedIntValues<arrow::UInt32Type>(array, expected);
        case arrow::Type::UINT64:
            return CheckTypedIntValues<arrow::UInt64Type>(array, expected);
        case arrow::Type::INT8:
            return CheckTypedIntValues<arrow::Int8Type>(array, expected);
        case arrow::Type::INT16:
            return CheckTypedIntValues<arrow::Int16Type>(array, expected);
        case arrow::Type::INT32:
            return CheckTypedIntValues<arrow::Int32Type>(array, expected);
        case arrow::Type::INT64:
            return CheckTypedIntValues<arrow::Int64Type>(array, expected);

        case arrow::Type::TIMESTAMP:
            return CheckTypedIntValues<arrow::TimestampType>(array, expected);
        case arrow::Type::DURATION:
            return CheckTypedIntValues<arrow::DurationType>(array, expected);

        case arrow::Type::FLOAT:
            return CheckTypedIntValues<arrow::FloatType>(array, expected);
        case arrow::Type::DOUBLE:
            return CheckTypedIntValues<arrow::DoubleType>(array, expected);

        case arrow::Type::STRING:
            return CheckTypedStrValues<arrow::StringType>(array, expectedStr);
        case arrow::Type::BINARY:
            return CheckTypedStrValues<arrow::BinaryType>(array, expectedStr);
        case arrow::Type::FIXED_SIZE_BINARY:
            return CheckTypedStrValues<arrow::FixedSizeBinaryType>(array, expectedStr);

        default:
            Cerr << "type : " << array->type()->ToString() << "\n";
            UNIT_ASSERT(false);
            break;
    }
    return true;
}

bool CheckOrdered(const std::shared_ptr<arrow::RecordBatch>& batch) {
    UNIT_ASSERT(batch);

    std::shared_ptr<arrow::Array> array = batch->GetColumnByName("timestamp");
    UNIT_ASSERT(array);
    if (!array->length()) {
        return true;
    }

    ui64 prev{};
    TString strPrev;
    for (int i = 0; i < array->length(); ++i) {
        ui64 value{};
        TString strValue;

        NArrow::SwitchType(array->type_id(), [&](const auto& type) {
            using TWrap = std::decay_t<decltype(type)>;
            using TArray = typename arrow::TypeTraits<typename TWrap::T>::ArrayType;

            if constexpr (arrow::has_c_type<typename TWrap::T>()) {
                auto& column = static_cast<const TArray&>(*array);
                value = column.Value(i);
                return true;
            }
            if constexpr (arrow::is_base_binary_type<typename TWrap::T>()) {
                auto v = static_cast<const TArray&>(*array).GetView(i);
                strValue = TString(v.data(), v.size());
                return true;
            }

            Cerr << array->type()->ToString() << "\n";
            UNIT_ASSERT(false);
            return false;
        });

        if (arrow::is_base_binary_like(array->type_id())) {
            if (!i) {
                strPrev = strValue;
                continue;
            }

            if (strPrev > strValue) {
                Cerr << "Unordered: " << strPrev << " " << strValue << "\n";
                return false;
            }
        } else {
            if (!i) {
                prev = value;
                continue;
            }

            if (prev > value) {
                Cerr << "Unordered: " << prev << " " << value << "\n";
                return false;
            }
        }
    }
    return true;
}

bool CheckColumns(const std::shared_ptr<arrow::RecordBatch>& batch, const std::vector<TString>& colNames, std::optional<size_t> rowsCount) {
    UNIT_ASSERT(batch);
    UNIT_ASSERT_VALUES_EQUAL((ui64)batch->num_columns(), colNames.size());
    if (rowsCount) {
        UNIT_ASSERT_VALUES_EQUAL((ui64)batch->num_rows(), *rowsCount);
    }
    UNIT_ASSERT(batch->ValidateFull().ok());

    for (size_t i = 0; i < colNames.size(); ++i) {
        auto batchColName = batch->schema()->field(i)->name();
        if (batchColName != colNames[i]) {
            Cerr << "Incorrect order of columns. Expected: `" << colNames[i] << "` got: `" << batchColName << "`.\n";
            Cerr << "Batch schema: " << batch->schema()->ToString() << "\n";
            return false;
        }
    }

    return true;
}

void TestWrite(const TestTableDescription& table) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    //
    ui64 writeId = 0;
    ui64 tableId = 1;

    Y_UNUSED(SetupSchema(runtime, sender, tableId, table));

    const auto& ydbSchema = table.Schema;

    bool ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, ydbSchema), ydbSchema);
    UNIT_ASSERT(ok);

    auto schema = ydbSchema;

    // no data

    ok = WriteData(runtime, sender, writeId++, tableId, TString(), ydbSchema);
    UNIT_ASSERT(!ok);

    // null column in PK: the test schema does not mark its key columns NOT NULL, and the shard takes nullability
    // from the schema, so NULL key cells are accepted (a NOT NULL key column still rejects them)

    TTestBlobOptions optsNulls;
    optsNulls.NullColumns.emplace("timestamp");
    ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, ydbSchema, optsNulls), ydbSchema);
    UNIT_ASSERT(ok);

    // missing columns

    schema = NArrow::NTest::TTestColumn::CropSchema(schema, 4);
    ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
    UNIT_ASSERT(ok);

    // wrong first key column type (with supported layout: Int64 vs Timestamp)
    // It fails only if we specify source schema. No way to detect it from serialized batch data.

    schema = ydbSchema;
    schema[0].SetType(TTypeInfo(NTypeIds::Int64));
    ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
    UNIT_ASSERT(!ok);

    // wrong type (no additional schema - fails in case of wrong layout)

    for (size_t i = 0; i < ydbSchema.size(); ++i) {
        schema = ydbSchema;
        schema[i].SetType(TTypeInfo(NTypeIds::Int8));
        ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
        UNIT_ASSERT(!ok);
    }

    // wrong type (with additional schema)

    for (size_t i = 0; i < ydbSchema.size(); ++i) {
        schema = ydbSchema;
        schema[i].SetType(TTypeInfo(NTypeIds::Int64));
        ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
        UNIT_ASSERT(ok == (ydbSchema[i].GetType() == TTypeInfo(NTypeIds::Int64)));
    }

    schema = ydbSchema;
    schema[1].SetType(TTypeInfo(NTypeIds::Utf8));
    schema[5].SetType(TTypeInfo(NTypeIds::Int32));
    ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
    UNIT_ASSERT(!ok);

    // reordered columns

    THashMap<TString, TTypeInfo> remap = NArrow::NTest::TTestColumn::ConvertToHash(ydbSchema);

    schema.clear();
    for (auto& [name, typeInfo] : remap) {
        schema.push_back(NArrow::NTest::TTestColumn(name, typeInfo));
    }

    ok = WriteData(runtime, sender, writeId++, tableId, MakeTestBlob({ 0, 100 }, schema), schema);
    UNIT_ASSERT(ok);

    // too much data

    TString bigData = MakeTestBlob({ 0, 150 * 1000 }, ydbSchema);
    UNIT_ASSERT(bigData.size() > NColumnShard::TLimits::GetMaxBlobSize());
    UNIT_ASSERT(bigData.size() < NColumnShard::TLimits::GetMaxBlobSize() + 2 * 1024 * 1024);
    ok = WriteData(runtime, sender, writeId++, tableId, bigData, ydbSchema);
    UNIT_ASSERT(ok);
}

// Whether a key column takes NULL is a property of the table schema. AllowNullableColumnsInPK only tells the schemeshard
// whether such a table may be created, so the shard must behave the same with either value of it.
// The key here is (k1 NOT NULL, k2, k3).
void TestWriteNullKeyCells(const bool allowNullableKeys) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetAllowNullableColumnsInPK(allowNullableKeys);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    const ui64 tableId = 1;
    const std::vector<NArrow::NTest::TTestColumn> columns = {
        NArrow::NTest::TTestColumn("k1", TTypeInfo(NTypeIds::Int64)),
        NArrow::NTest::TTestColumn("k2", TTypeInfo(NTypeIds::Utf8)),
        NArrow::NTest::TTestColumn("k3", TTypeInfo(NTypeIds::Int64)),
        NArrow::NTest::TTestColumn("v", TTypeInfo(NTypeIds::Int32)),
    };
    const std::vector<NArrow::NTest::TTestColumn> pk(columns.begin(), columns.begin() + 3);

    // The test schema helpers leave every column nullable, so k1 is marked NOT NULL in the schema itself. The batches
    // below still declare the field nullable, as a client that sends a wrong batch would.
    NKikimrTxColumnShard::TSchemaTxBody schemaTx;
    UNIT_ASSERT(schemaTx.ParseFromString(TTestSchema::CreateStandaloneTableTxBody(tableId, columns, pk)));
    for (auto& column : *schemaTx.MutableInitShard()->MutableTables(0)->MutableSchema()->MutableColumns()) {
        if (column.GetName() == "k1") {
            column.SetNotNull(true);
        }
    }
    TString schemaTxBody;
    UNIT_ASSERT(schemaTx.SerializeToString(&schemaTxBody));
    auto planStep = SetupSchema(runtime, sender, schemaTxBody, 10);

    struct TRow {
        std::optional<i64> K1;
        std::optional<TString> K2;
        std::optional<i64> K3;
        i32 V = 0;

        bool operator<(const TRow& other) const {
            return std::tie(K1, K2, K3, V) < std::tie(other.K1, other.K2, other.K3, other.V);
        }

        bool operator==(const TRow& other) const {
            return std::tie(K1, K2, K3, V) == std::tie(other.K1, other.K2, other.K3, other.V);
        }
    };

    ui64 writeId = 0;
    ui64 txId = 100;
    // Writes the rows as one batch whose fields go in the given order of column indexes. An accepted batch is committed.
    const auto write = [&](const std::vector<TRow>& rows, const std::vector<ui32>& fieldsOrder) {
        arrow::Int64Builder k1;
        arrow::StringBuilder k2;
        arrow::Int64Builder k3;
        arrow::Int32Builder v;
        for (const TRow& row : rows) {
            UNIT_ASSERT((row.K1 ? k1.Append(*row.K1) : k1.AppendNull()).ok());
            UNIT_ASSERT((row.K2 ? k2.Append(row.K2->data(), row.K2->size()) : k2.AppendNull()).ok());
            UNIT_ASSERT((row.K3 ? k3.Append(*row.K3) : k3.AppendNull()).ok());
            UNIT_ASSERT(v.Append(row.V).ok());
        }
        std::vector<std::shared_ptr<arrow::Array>> arrays(columns.size());
        UNIT_ASSERT(k1.Finish(&arrays[0]).ok());
        UNIT_ASSERT(k2.Finish(&arrays[1]).ok());
        UNIT_ASSERT(k3.Finish(&arrays[2]).ok());
        UNIT_ASSERT(v.Finish(&arrays[3]).ok());
        std::vector<NArrow::NTest::TTestColumn> batchColumns;
        std::vector<std::shared_ptr<arrow::Array>> batchArrays;
        for (const ui32 index : fieldsOrder) {
            batchColumns.push_back(columns[index]);
            batchArrays.push_back(arrays[index]);
        }
        const TString blob =
            NArrow::SerializeBatchNoCompression(arrow::RecordBatch::Make(NArrow::MakeArrowSchema(batchColumns), rows.size(), batchArrays));

        const ui64 lockId = ++txId;
        std::vector<ui64> writeIds;
        const bool accepted =
            WriteData(runtime, sender, ++writeId, tableId, blob, batchColumns, true, &writeIds, NEvWrite::EModificationType::Upsert, lockId);
        if (accepted) {
            planStep = ProposeCommit(runtime, sender, lockId, writeIds, lockId);
            PlanCommit(runtime, sender, planStep, lockId);
        }
        return accepted;
    };

    const std::vector<ui32> schemaOrder = { 0, 1, 2, 3 };
    const std::vector<ui32> otherOrder = { 2, 3, 1, 0 };
    // NULL in the middle key column, in the last one, in both
    const std::vector<TRow> first = { { 1, "a", 1, 1 }, { 1, std::nullopt, 2, 2 }, { 1, "b", std::nullopt, 3 },
        { 2, std::nullopt, std::nullopt, 4 } };
    UNIT_ASSERT(write(first, schemaOrder));
    // one NULL in the NOT NULL column is enough to refuse the whole batch, its good rows included
    UNIT_ASSERT(!write({ { std::nullopt, "a", 1, 5 }, { 3, "a", 1, 6 } }, schemaOrder));
    UNIT_ASSERT(!write({ { 3, std::nullopt, std::nullopt, 6 }, { std::nullopt, std::nullopt, std::nullopt, 5 } }, schemaOrder));
    // the columns are found by name, not by position
    const std::vector<TRow> second = { { 2, std::nullopt, 5, 7 }, { 0, "z", std::nullopt, 8 }, { 1, "a", std::nullopt, 9 } };
    UNIT_ASSERT(write(second, otherOrder));
    UNIT_ASSERT(!write({ { 4, "a", 1, 10 }, { std::nullopt, std::nullopt, 5, 11 } }, otherOrder));

    const auto batch = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot(planStep, txId), columns);
    UNIT_ASSERT(batch);
    std::set<TRow> expected(first.begin(), first.end());
    expected.insert(second.begin(), second.end());
    std::set<TRow> read;
    const auto k1 = std::static_pointer_cast<arrow::Int64Array>(batch->GetColumnByName("k1"));
    const auto k2 = std::static_pointer_cast<arrow::StringArray>(batch->GetColumnByName("k2"));
    const auto k3 = std::static_pointer_cast<arrow::Int64Array>(batch->GetColumnByName("k3"));
    const auto v = std::static_pointer_cast<arrow::Int32Array>(batch->GetColumnByName("v"));
    UNIT_ASSERT(k1 && k2 && k3 && v);
    for (i64 i = 0; i < batch->num_rows(); ++i) {
        TRow row;
        if (!k1->IsNull(i)) {
            row.K1 = k1->Value(i);
        }
        if (!k2->IsNull(i)) {
            const auto value = k2->GetView(i);
            row.K2 = TString(value.data(), value.size());
        }
        if (!k3->IsNull(i)) {
            row.K3 = k3->Value(i);
        }
        row.V = v->Value(i);
        UNIT_ASSERT_C(read.insert(row).second, "row " << i << " is returned twice");
    }
    UNIT_ASSERT_VALUES_EQUAL(read.size(), expected.size());
    UNIT_ASSERT_C(read == expected, batch->ToString());
}

void TestWriteOverload(const TestTableDescription& table) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    const ui64 overloadSize = 20_MB;
    runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestBytesLimit(overloadSize);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csDefaultControllerGuard->SetOverrideBlobSplitSettings(std::nullopt);
    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    //
    ui64 writeId = 0;
    ui64 tableId = 1;

    Y_UNUSED(SetupSchema(runtime, sender, tableId, table));

    TString testBlob = MakeTestBlob({ 0, 100 * 1000 }, table.Schema);
    UNIT_ASSERT(testBlob.size() > NOlap::TCompactionLimits::MAX_BLOB_SIZE / 2);
    UNIT_ASSERT(testBlob.size() < NOlap::TCompactionLimits::MAX_BLOB_SIZE);

    ui32 toCatch = overloadSize / testBlob.size() + 1;
    TDeque<TAutoPtr<IEventHandle>> capturedWrites;

    auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
        if (toCatch) {
            TAutoPtr<IEventHandle> eventToCapture;
            if (auto* msg = TryGetPrivateEvent<NColumnShard::NPrivateEvents::NWrite::TEvWritePortionResult>(ev)) {
                Cerr << "CATCH TEvWritePortionResult, status " << msg->GetWriteStatus() << Endl;
                if (msg->GetWriteStatus() != NKikimrProto::EReplyStatus::UNKNOWN) {
                    eventToCapture = ev.Release();
                }
            }
            if (eventToCapture) {
                --toCatch;
                capturedWrites.push_back(std::move(eventToCapture));
                return true;
            }
        }
        return false;
    };
    runtime.SetEventFilter(captureEvents);

    const ui32 toSend = toCatch + 1;
    for (ui32 i = 0; i < toSend; ++i) {
        UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, testBlob, table.Schema, false));
    }

    UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);

    while (capturedWrites.size()) {
        runtime.Send(capturedWrites.front().Release());
        capturedWrites.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, testBlob, table.Schema));   // OK after overload
}

// The runtime destructor cleans up mailboxes on the test thread, which has no activation context,
// the same way TActorSystem::Stop does on a node. ~TWritesMonitor releases the in-flight write there.
void TestShutdownWithWriteInFlightWhileOverloaded(const TestTableDescription& table) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestsCountLimit(1);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    const ui64 tableId = 1;
    Y_UNUSED(SetupSchema(runtime, sender, tableId, table));

    ui32 capturedCount = 0;
    TDeque<TAutoPtr<IEventHandle>> capturedWrites;
    runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
        if (TryGetPrivateEvent<NColumnShard::NPrivateEvents::NWrite::TEvWritePortionResult>(ev)) {
            ++capturedCount;
            capturedWrites.push_back(ev.Release());
            return true;
        }
        return false;
    });

    UNIT_ASSERT(WriteData(runtime, sender, 1, tableId, MakeTestBlob({ 0, 100 }, table.Schema), table.Schema, false));
    TDispatchOptions writeOptions;
    writeOptions.CustomFinalCondition = [&]() {
        return capturedCount > 0;
    };
    runtime.DispatchEvents(writeOptions, TDuration::Seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(capturedCount, 1);
    UNIT_ASSERT_VALUES_EQUAL(NOverload::TOverloadManagerServiceOperator::GetShardWritesInFly(), 1);

    UNIT_ASSERT(!TlsActivationContext);
    capturedWrites.clear();
}

// TODO: Improve test. It does not catch KIKIMR-14890
void TestWriteReadDup(const TestTableDescription& table = {}) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    //

    ui64 writeId = 0;
    ui64 tableId = 1;

    auto ydbSchema = table.Schema;
    auto planStep = SetupSchema(runtime, sender, tableId);

    constexpr ui32 numRows = 10;
    std::pair<ui64, ui64> portion = { 10, 10 + numRows };
    auto testData = MakeTestBlob(portion, ydbSchema);
    TAutoPtr<IEventHandle> handle;

    ui64 txId = 0;
    for (auto count = 0; count != 50; ++count) {
        TSet<ui64> txIds;
        for (ui32 i = 0; i <= 5; ++i) {
            std::vector<ui64> writeIds;
            ++txId;
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Upsert, txId));
            planStep = ProposeCommit(runtime, sender, txId, writeIds, txId);
            txIds.insert(txId);
        }
        PlanCommit(runtime, sender, planStep, txIds);

        // read
        if (count != 0) {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep - 1, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(CheckOrdered(rb));
            UNIT_ASSERT(DataHas({ rb }, portion, true));
        }
    }
}

void TestWriteRead(bool reboots, const TestTableDescription& table = {}, TString codec = "") {
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
    csControllerGuard->SetOverrideMaxReadStaleness(TDuration::Max());
    csControllerGuard->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);

    runtime.SetLogPriority(NKikimrServices::BLOB_CACHE, NActors::NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    auto planCommit = [&](TTestBasicRuntime& runtime, TActorId& sender, TPlanStep planStep, ui64 txId) {
        PlanCommit(runtime, sender, planStep, txId);
        if (reboots) {
            // Pending locks break on restart; these read/compaction checks need committed data.
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }
    };

    //

    ui64 writeId = 0;
    ui64 tableId = 1;

    auto planStep = SetupSchema(runtime, sender, tableId, table, codec);
    const NOlap::TSnapshot preWriteSnapshot(planStep, Max<ui64>());

    const std::vector<NArrow::NTest::TTestColumn>& ydbSchema = table.Schema;
    const std::vector<NArrow::NTest::TTestColumn>& testYdbPk = table.Pk;

    // ----xx
    // -----xx..
    // xx----
    // -xxxxx
    std::vector<std::pair<ui64, ui64>> portion = { { 200, 300 }, { 250, 250 + 80 * 1000 },   // committed -> index
        { 0, 100 }, { 50, 300 } };

    // write 1: ins:1, cmt:0, idx:0

    std::vector<ui64> intWriteIds;
    UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, MakeTestBlob(portion[0], ydbSchema), ydbSchema, true, &intWriteIds));

    // read
    TAutoPtr<IEventHandle> handle;
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 1});

        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, preWriteSnapshot);
        reader.SetReplyColumnIds(table.GetColumnIds({ "resource_type" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_EQUAL(rb, nullptr);
    }
    // commit 1: ins:0, cmt:1, idx:0

    ui64 txId = 100;
    planStep = ProposeCommit(runtime, sender, txId, intWriteIds);
    planCommit(runtime, sender, planStep, txId);
    const auto firstWritePlanStep = planStep;

    // read 2 (committed, old snapshot)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 2});

        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, preWriteSnapshot);
        reader.SetReplyColumnIds(table.GetColumnIds({ "resource_type" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_EQUAL(rb, nullptr);
    }

    // read 3 (committed)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 3});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
    }

    // read 4 (column by id)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 4});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds({ 1 });
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, std::vector<TString>({ "timestamp" })));
        UNIT_ASSERT((ui32)rb->num_columns() == 1);
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
    }
    // read 5 (2 columns by name)

    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 5});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp", "message" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, std::vector<TString>({ "timestamp", "message" })));
        UNIT_ASSERT((ui32)rb->num_columns() == 2);
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
    }

    // write 2 (big portion of data): ins:1, cmt:1, idx:0

    ++writeId;
    intWriteIds.clear();
    {
        TString triggerData = MakeTestBlob(portion[1], ydbSchema);
        UNIT_ASSERT(triggerData.size() > NColumnShard::TLimits::MIN_BYTES_TO_INSERT);
        UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &intWriteIds));
    }

    // commit 2 (init indexation): ins:0, cmt:0, idx:1

    ++txId;
    planStep = ProposeCommit(runtime, sender, txId, intWriteIds);
    planCommit(runtime, sender, planStep, txId);

    // write 3: ins:1, cmt:0, idx:1

    ++writeId;
    intWriteIds.clear();
    UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, MakeTestBlob(portion[2], ydbSchema), ydbSchema, true, &intWriteIds));

    // read 6, planstep 0
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 6});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, preWriteSnapshot);
        reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp", "message" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(!rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
    }

    // read 7, first write snapshot
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 7});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(firstWritePlanStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
        UNIT_ASSERT(DataNotHas({ rb }, portion[1]));
        UNIT_ASSERT(DataNotHas({ rb }, portion[2]));
    }

    // read 8 (full index)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 8});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
        UNIT_ASSERT(DataHas({ rb }, portion[1]));
        UNIT_ASSERT(DataNotHas({ rb }, portion[2]));
    }

    // commit 3: ins:0, cmt:1, idx:1

    ++txId;
    planStep = ProposeCommit(runtime, sender, txId, intWriteIds);
    planCommit(runtime, sender, planStep, txId);

    // write 4: ins:1, cmt:1, idx:1

    ++writeId;
    intWriteIds.clear();
    UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, MakeTestBlob(portion[3], ydbSchema), ydbSchema, true, &intWriteIds));

    // read 9 (committed, indexed)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 9});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
        UNIT_ASSERT(DataHas({ rb }, portion[1]));
        UNIT_ASSERT(DataHas({ rb }, portion[2]));
        UNIT_ASSERT(DataNotHas({ rb }, portion[3]));
    }

    // commit 4: ins:0, cmt:2, idx:1 (with duplicates in PK)

    ++txId;
    planStep = ProposeCommit(runtime, sender, txId, intWriteIds);
    planCommit(runtime, sender, planStep, txId);

    // read 10
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 10});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, portion[0]));
        UNIT_ASSERT(DataHas({ rb }, portion[1]));
        UNIT_ASSERT(DataHas({ rb }, portion[2]));
        UNIT_ASSERT(DataHas({ rb }, portion[3]));
        UNIT_ASSERT(DataHas({ rb }, { 0, 500 }, false));

        const ui64 compactedBytes = reader.GetReadStat("compacted_bytes");
        const ui64 insertedBytes = reader.GetReadStat("inserted_bytes");
        const ui64 committedBytes = reader.GetReadStat("committed_bytes");
        Cerr << codec << "/" << compactedBytes << "/" << insertedBytes << "/" << committedBytes << Endl;
        if (insertedBytes) {
            UNIT_ASSERT_GE(insertedBytes / 100000, 20);
            UNIT_ASSERT_LE(insertedBytes / 100000, 70);
        }
        if (committedBytes) {
            UNIT_ASSERT_LE(committedBytes / 100000, 1);
        }
        if (compactedBytes) {
            if (codec == "" || codec == "lz4") {
                UNIT_ASSERT_GE(compactedBytes / 100000, 40);
                UNIT_ASSERT_LE(compactedBytes / 100000, 50);
            } else if (codec == "none") {
                UNIT_ASSERT_GE(compactedBytes / 100000, 65);
                UNIT_ASSERT_LE(compactedBytes / 100000, 78);
            } else if (codec == "zstd") {
                UNIT_ASSERT_GE(compactedBytes / 100000, 20);
                UNIT_ASSERT_LE(compactedBytes / 100000, 30);
            } else {
                UNIT_ASSERT(false);
            }
        }
    }

    // read 11 (range predicate: closed interval)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 11});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        reader.AddRange(MakeTestRange({ 10, 42 }, true, true, testYdbPk));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, { 10, 42 + 1 }));
        UNIT_ASSERT(DataHasOnly({ rb }, { 10, 42 + 1 }));
    }

    // read 12 (range predicate: open interval)
    {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"TESTSTEP", 11});
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(ydbSchema));
        reader.AddRange(MakeTestRange({ 10, 42 }, false, false, testYdbPk));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, TTestSchema::ExtractNames(ydbSchema)));
        UNIT_ASSERT((ui32)rb->num_columns() == TTestSchema::ExtractNames(ydbSchema).size());
        UNIT_ASSERT(rb->num_rows());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, { 10 + 1, 41 + 1 }));
        UNIT_ASSERT(DataHasOnly({ rb }, { 10 + 1, 41 + 1 }));
    }
}

void TestCompactionInGranuleImpl(bool reboots, const TestTableDescription& table) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::S3_WRAPPER, NActors::NLog::PRI_WARN);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    auto planCommit = [&](TTestBasicRuntime& runtime, TActorId& sender, TPlanStep planStep, ui64 txId) {
        PlanCommit(runtime, sender, planStep, txId);
        if (reboots) {
            // Pending locks break on restart; these read/compaction checks need committed data.
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }
    };

    //

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto planStep = SetupSchema(runtime, sender, tableId, table);
    TAutoPtr<IEventHandle> handle;
    const auto& ydbSchema = table.Schema;
    const auto& ydbPk = table.Pk;

    // Write same keys: merge on compaction

    static const ui32 triggerPortionSize = 75 * 1000;
    std::pair<ui64, ui64> triggerPortion = { 0, triggerPortionSize };
    TString triggerData = MakeTestBlob(triggerPortion, ydbSchema);
    UNIT_ASSERT(triggerData.size() > NColumnShard::TLimits::MIN_BYTES_TO_INSERT);
    UNIT_ASSERT(triggerData.size() < NColumnShard::TLimits::GetMaxBlobSize());

    static const ui32 portionSize = 1;

    ui32 numWrites = NColumnShard::TLimits::MIN_SMALL_BLOBS_TO_INSERT;   // trigger InsertTable -> Index

    // inserts triggered by count
    ui32 pos = triggerPortionSize;
    for (ui32 i = 0; i < 1; ++i, ++txId) {
        std::vector<ui64> ids;
        ids.reserve(numWrites);
        for (ui32 w = 0; w < numWrites; ++w, ++writeId, pos += portionSize) {
            std::pair<ui64, ui64> portion = { pos, pos + portionSize };
            TString data = MakeTestBlob(portion, ydbSchema);

            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, data, ydbSchema, true, &ids));
        }

        planStep = ProposeCommit(runtime, sender, txId, ids);
        planCommit(runtime, sender, planStep, txId);
    }
    std::pair<ui64, ui64> smallWrites = { triggerPortionSize, pos };

    // inserts triggered by size
    NOlap::TCompactionLimits engineLimits;
    ui32 numTxs = engineLimits.GranuleSizeForOverloadPrevent / triggerData.size() + 1;

    for (ui32 i = 0; i < numTxs; ++i, ++writeId, ++txId) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));

        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        planCommit(runtime, sender, planStep, txId);
    }

    // TODO: Move tablet's time to the future with mediator timecast instead
    --txId;

    for (ui32 i = 0; i < 2; ++i) {
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp", "message" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(rb);
        UNIT_ASSERT(reader.IsCorrectlyFinished());

        if (ydbPk[0].GetType() == TTypeInfo(NTypeIds::String) || ydbPk[0].GetType() == TTypeInfo(NTypeIds::Utf8)) {
            UNIT_ASSERT(DataHas<std::string>({ rb }, triggerPortion, true));
            UNIT_ASSERT(DataHas<std::string>({ rb }, smallWrites, true));
        } else {
            UNIT_ASSERT(DataHas({ rb }, triggerPortion, true));
            UNIT_ASSERT(DataHas({ rb }, smallWrites, true));
        }
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
    }
}

using TAssignment = NKikimrSSA::TProgram::TAssignment;
using TAggAssignment = NKikimrSSA::TProgram::TAggregateAssignment;

// SELECT level, timestamp FROM t WHERE timestamp <op> saved_at
static NKikimrSSA::TProgram MakeSelect(TAssignment::EFunction compareId = TAssignment::FUNC_CMP_EQUAL) {
    NKikimrSSA::TProgram ssa;

    std::vector<ui32> columnIds = { 1, 9, 5 };
    ui32 tmpColumnId = 100;
    const ui32 predicateId = tmpColumnId + 1;

    auto* line1 = ssa.AddCommand();
    auto* l1_assign = line1->MutableAssign();
    l1_assign->MutableColumn()->SetId(tmpColumnId);
    auto* l1_func = l1_assign->MutableFunction();
    l1_func->SetId(compareId);
    l1_func->AddArguments()->SetId(columnIds[0]);
    l1_func->AddArguments()->SetId(columnIds[1]);

    // Match KQP's conversion of Arrow Boolean predicates for SSA logical operations.
    auto* cast = ssa.AddCommand()->MutableAssign();
    cast->MutableColumn()->SetId(predicateId);
    cast->MutableFunction()->SetId(TAssignment::FUNC_CAST_TO_UINT8);
    cast->MutableFunction()->AddArguments()->SetId(tmpColumnId);

    auto* line2 = ssa.AddCommand();
    line2->MutableFilter()->MutablePredicate()->SetId(predicateId);

    auto* line3 = ssa.AddCommand();
    line3->MutableProjection()->AddColumns()->SetId(columnIds[2]);
    line3->MutableProjection()->AddColumns()->SetId(columnIds[0]);
    return ssa;
}

// SELECT level, timestamp FROM t WHERE likeFunc(timestamp, pattern)
static NKikimrSSA::TProgram MakeSelectLike(TAssignment::EFunction likeId, const TString& pattern) {
    NKikimrSSA::TProgram ssa;

    std::vector<ui32> columnIds = { 6 };   // message

    auto* line1 = ssa.AddCommand();
    auto* l1_assign = line1->MutableAssign();
    l1_assign->MutableColumn()->SetId(100);
    l1_assign->MutableConstant()->SetText(pattern);

    auto* line2 = ssa.AddCommand();
    auto* l2_assign = line2->MutableAssign();
    l2_assign->MutableColumn()->SetId(101);
    auto* l2_func = l2_assign->MutableFunction();
    l2_func->SetId(likeId);
    l2_func->AddArguments()->SetId(columnIds[0]);
    l2_func->AddArguments()->SetId(100);

    auto* cast = ssa.AddCommand()->MutableAssign();
    cast->MutableColumn()->SetId(102);
    cast->MutableFunction()->SetId(TAssignment::FUNC_CAST_TO_UINT8);
    cast->MutableFunction()->AddArguments()->SetId(101);

    auto* line3 = ssa.AddCommand();
    line3->MutableFilter()->MutablePredicate()->SetId(102);

    auto* line4 = ssa.AddCommand();
    line4->MutableProjection()->AddColumns()->SetId(columnIds[0]);
    return ssa;
}

// SELECT min(x), max(x), some(x), count(x) FROM t [GROUP BY key[0], key[1], ...]
NKikimrSSA::TProgram MakeSelectAggregates(ui32 columnId, const std::vector<ui32>& keys = {}, bool addProjection = true) {
    NKikimrSSA::TProgram ssa;

    auto* line1 = ssa.AddCommand();
    auto* groupBy = line1->MutableGroupBy();
    for (ui32 key : keys) {
        groupBy->AddKeyColumns()->SetId(key + 1);
    }
    //
    auto* l1_agg1 = groupBy->AddAggregates();
    l1_agg1->MutableColumn()->SetId(100);
    auto* l1_agg1_f = l1_agg1->MutableFunction();
    l1_agg1_f->SetId(TAggAssignment::AGG_MIN);
    l1_agg1_f->AddArguments()->SetId(columnId);
    //
    auto* l1_agg2 = groupBy->AddAggregates();
    l1_agg2->MutableColumn()->SetId(101);
    auto* l1_agg2_f = l1_agg2->MutableFunction();
    l1_agg2_f->SetId(TAggAssignment::AGG_MAX);
    l1_agg2_f->AddArguments()->SetId(columnId);
    //
    auto* l1_agg3 = groupBy->AddAggregates();
    l1_agg3->MutableColumn()->SetId(102);
    auto* l1_agg3_f = l1_agg3->MutableFunction();
    l1_agg3_f->SetId(TAggAssignment::AGG_SOME);
    l1_agg3_f->AddArguments()->SetId(columnId);
    //
    auto* l1_agg4 = groupBy->AddAggregates();
    l1_agg4->MutableColumn()->SetId(103);
    auto* l1_agg4_f = l1_agg4->MutableFunction();
    l1_agg4_f->SetId(TAggAssignment::AGG_COUNT);
    l1_agg4_f->AddArguments()->SetId(columnId);

    // Projection by ids
    if (addProjection) {
        auto* line2 = ssa.AddCommand();
        auto* proj = line2->MutableProjection();
        proj->AddColumns()->SetId(100);
        proj->AddColumns()->SetId(101);
        proj->AddColumns()->SetId(102);
        proj->AddColumns()->SetId(103);
    }
    return ssa;
}

// SELECT min(x), max(x), some(x), count(x) FROM t WHERE y = 1 [GROUP BY key[0], key[1], ...]
NKikimrSSA::TProgram MakeSelectAggregatesWithFilter(
    ui32 columnId, ui32 filterColumnId, const std::vector<ui32>& keys = {}, bool addProjection = true) {
    NKikimrSSA::TProgram ssa;

    auto* line1 = ssa.AddCommand();
    auto* l1_assign = line1->MutableAssign();
    l1_assign->MutableColumn()->SetId(50);
    l1_assign->MutableConstant()->SetInt32(1);

    auto* line2 = ssa.AddCommand();
    auto* l2_assign = line2->MutableAssign();
    l2_assign->MutableColumn()->SetId(51);
    auto* l2_func = l2_assign->MutableFunction();
    l2_func->SetId(TAssignment::FUNC_CMP_EQUAL);
    l2_func->AddArguments()->SetId(filterColumnId);
    l2_func->AddArguments()->SetId(50);

    auto* cast = ssa.AddCommand()->MutableAssign();
    cast->MutableColumn()->SetId(52);
    cast->MutableFunction()->SetId(TAssignment::FUNC_CAST_TO_UINT8);
    cast->MutableFunction()->AddArguments()->SetId(51);

    auto* line3 = ssa.AddCommand();
    line3->MutableFilter()->MutablePredicate()->SetId(52);

    auto* line4 = ssa.AddCommand();
    auto* groupBy = line4->MutableGroupBy();
    for (ui32 key : keys) {
        groupBy->AddKeyColumns()->SetId(key + 1);
    }
    //
    auto* l4_agg1 = groupBy->AddAggregates();
    l4_agg1->MutableColumn()->SetId(100);
    //l4_agg1->MutableColumn()->SetName("res_min");
    auto* l4_agg1_f = l4_agg1->MutableFunction();
    l4_agg1_f->SetId(TAggAssignment::AGG_MIN);
    l4_agg1_f->AddArguments()->SetId(columnId);
    //
    auto* l4_agg2 = groupBy->AddAggregates();
    l4_agg2->MutableColumn()->SetId(101);
    //l4_agg2->MutableColumn()->SetName("res_max");
    auto* l4_agg2_f = l4_agg2->MutableFunction();
    l4_agg2_f->SetId(TAggAssignment::AGG_MAX);
    l4_agg2_f->AddArguments()->SetId(columnId);
    //
    auto* l4_agg3 = groupBy->AddAggregates();
    l4_agg3->MutableColumn()->SetId(102);
    //l4_agg3->MutableColumn()->SetName("res_some");
    auto* l4_agg3_f = l4_agg3->MutableFunction();
    l4_agg3_f->SetId(TAggAssignment::AGG_SOME);
    l4_agg3_f->AddArguments()->SetId(columnId);
    //
    auto* l4_agg4 = groupBy->AddAggregates();
    l4_agg4->MutableColumn()->SetId(103);
    //l4_agg4->MutableColumn()->SetName("res_count");
    auto* l4_agg4_f = l4_agg4->MutableFunction();
    l4_agg4_f->SetId(TAggAssignment::AGG_COUNT);
    l4_agg4_f->AddArguments()->SetId(columnId);

    // Projection by names
    if (addProjection) {
        auto* line5 = ssa.AddCommand();
        auto* proj = line5->MutableProjection();
        proj->AddColumns()->SetId(/*"res_min"*/ 100);
        proj->AddColumns()->SetId(/*"res_max"*/ 101);
        proj->AddColumns()->SetId(/*"res_some"*/ 102);
        proj->AddColumns()->SetId(/*"res_count"*/ 103);
    }
    return ssa;
}

void TestReadWithProgram(const TestTableDescription& table = {}) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto planStep = SetupSchema(runtime, sender, tableId, table);

    {   // write some data
        std::vector<ui64> writeIds;
        bool ok = WriteData(runtime, sender, writeId, tableId, MakeTestBlob({ 0, 100 }, table.Schema), table.Schema, true, &writeIds);
        UNIT_ASSERT(ok);
        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }

    ui32 numWrong = 1;
    std::vector<TString> programs;
    programs.push_back("XXXYYYZZZ");

    {
        NKikimrSSA::TProgram ssa = MakeSelect(TAssignment::FUNC_CMP_EQUAL);
        TString serialized;
        UNIT_ASSERT(ssa.SerializeToString(&serialized));
        NKikimrSSA::TOlapProgram program;
        program.SetProgram(serialized);

        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));
    }

    {
        NKikimrSSA::TProgram ssa = MakeSelect(TAssignment::FUNC_CMP_NOT_EQUAL);
        TString serialized;
        UNIT_ASSERT(ssa.SerializeToString(&serialized));
        NKikimrSSA::TOlapProgram program;
        program.SetProgram(serialized);

        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));
    }

    ui32 i = 0;
    for (auto& programText : programs) {
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetProgram(programText);
        auto rb = reader.ReadAll();
        if (i < numWrong) {
            UNIT_ASSERT(reader.IsError());
            UNIT_ASSERT(reader.IsFinished());
        } else {
            UNIT_ASSERT(reader.IsCorrectlyFinished());

            switch (i) {
                case 1:
                    UNIT_ASSERT(rb);
                    UNIT_ASSERT(rb->num_rows());
                    Y_UNUSED(NArrow::TColumnOperator().VerifyIfAbsent().Extract(rb, std::vector<TString>({ "level", "timestamp" })));
                    UNIT_ASSERT(rb->num_columns() == 2);
                    UNIT_ASSERT(DataHas({ rb }, { 0, 100 }, true));
                    break;
                case 2:
                    UNIT_ASSERT(!rb || !rb->num_rows());
                    break;
                default:
                    break;
            }
        }
        ++i;
    }
}

void TestReadWithProgramLike(const TestTableDescription& table = {}) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto planStep = SetupSchema(runtime, sender, tableId, table);

    {   // write some data
        std::vector<ui64> writeIds;
        bool ok = WriteData(runtime, sender, writeId, tableId, MakeTestBlob({ 0, 100 }, table.Schema), table.Schema, true, &writeIds);
        UNIT_ASSERT(ok);

        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }

    TString pattern = "1";
    std::vector<NKikimrSSA::TProgram> ssas = { MakeSelectLike(TAssignment::FUNC_STR_MATCH, pattern),
        MakeSelectLike(TAssignment::FUNC_STR_MATCH_IGNORE_CASE, pattern), MakeSelectLike(TAssignment::FUNC_STR_STARTS_WITH, pattern),
        MakeSelectLike(TAssignment::FUNC_STR_STARTS_WITH_IGNORE_CASE, pattern), MakeSelectLike(TAssignment::FUNC_STR_ENDS_WITH, pattern),
        MakeSelectLike(TAssignment::FUNC_STR_ENDS_WITH_IGNORE_CASE, pattern) };

    ui32 i = 0;
    for (auto& ssa : ssas) {
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetProgram(ssa);
        auto rb = reader.ReadAll();

        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(rb);
        UNIT_ASSERT(rb->num_rows());

        switch (i) {
            case 0:
            case 1:
                UNIT_ASSERT(CheckColumns(rb, { "message" }, 19));
                break;
            case 2:
            case 3:
                UNIT_ASSERT(CheckColumns(rb, { "message" }, 11));
                break;
            case 4:
            case 5:
                UNIT_ASSERT(CheckColumns(rb, { "message" }, 10));
                break;
            default:
                break;
        }
        ++i;
    }
}

void TestSomePrograms(const TestTableDescription& table) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto planStep = SetupSchema(runtime, sender, tableId, table);

    {   // write some data
        std::vector<ui64> writeIds;
        bool ok = WriteData(runtime, sender, writeId, tableId, MakeTestBlob({ 0, 100 }, table.Schema), table.Schema, true, &writeIds);
        UNIT_ASSERT(ok);

        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }

    std::vector<TString> programs;
    // SELECT COUNT(*) FROM /Root/olapStore/olapTable WHERE level = 2 -- bug: "level = 2" appears two times
    programs.push_back(R"(
        Command { Assign { Column { Id: 6 } Constant { Int32: 2 } } }
        Command { Assign { Column { Id: 7 } Function { Id: 1 Arguments { Id: 4 } Arguments { Id: 6 } } } }
        Command { Filter { Predicate { Id: 7 } } }
        Command { Assign { Column { Id: 8 } Constant { Int32: 2 } } }
        Command { Assign { Column { Id: 9 } Function { Id: 1 Arguments { Id: 4 } Arguments { Id: 8 } } } }
        Command { Filter { Predicate { Id: 9 } } }
        Command { GroupBy { Aggregates { Column { Id: 10 } Function { Id: 2 } } } }
        Command { Projection { Columns { Id: 10 } } }
        Version: 1
    )");
    // TODO: add programs with bugs here

    for (auto& ssaText : programs) {
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetProgram(ssaText);
        auto rb = reader.ReadAll();
        UNIT_ASSERT(reader.IsError());
    }
}

void TestReadWithProgramNoProjection(const TestTableDescription& table = {}) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto planStep = SetupSchema(runtime, sender, tableId, table);

    {   // write some data
        std::vector<ui64> writeIds;
        bool ok = WriteData(runtime, sender, writeId, tableId, MakeTestBlob({ 0, 100 }, table.Schema), table.Schema, true, &writeIds);
        UNIT_ASSERT(ok);
        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }

    std::vector<TString> programs;
    programs.push_back("XXXYYYZZZ");
    {
        NKikimrSSA::TProgram ssa = MakeSelect(TAssignment::FUNC_CMP_EQUAL);
        TString serialized;
        UNIT_ASSERT(ssa.SerializeToString(&serialized));

        NKikimrSSA::TOlapProgram program;
        program.SetProgram(serialized);

        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));

        //remove projections
        auto* commands = ssa.MutableCommand();
        for (int i = commands->size() - 1; i >= 0; --i) {
            if ((*commands)[i].HasProjection()) {
                commands->DeleteSubrange(i, 1);
            }
        }

        UNIT_ASSERT(ssa.SerializeToString(&serialized));
        program.SetProgram(serialized);
        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));
    }

    ui32 i = 0;
    for (auto& programText : programs) {
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetProgram(programText);
        auto rb = reader.ReadAll();
        switch (i) {
            case 0:
                UNIT_ASSERT(reader.IsError());
                break;

            case 1:
                UNIT_ASSERT(!reader.IsError());
                break;

            case 2:
                UNIT_ASSERT(reader.IsError());
                UNIT_ASSERT(reader.GetErrors().back().Getmessage().Contains("program has no projections"));
                break;
        }
        UNIT_ASSERT(reader.IsFinished());
        ++i;
    }
}

struct TReadAggregateResult {
    ui32 NumRows = 1;

    std::vector<int64_t> MinValues = { 0 };
    std::vector<int64_t> MaxValues = { 99 };
    std::vector<int64_t> Counts = { 100 };
};

void TestReadAggregate(const std::vector<NArrow::NTest::TTestColumn>& ydbSchema, const TString& testDataBlob, bool addProjection,
    const bool simpleReader, const std::vector<ui32>& aggKeys = {}, const TReadAggregateResult& expectedResult = {},
    const TReadAggregateResult& expectedFiltered = { 1, { 1 }, { 1 }, { 1 } }) {
    addProjection = true;
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    if (simpleReader) {
        runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName("SIMPLE");
        runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
    }
    auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    ui64 writeId = 0;
    ui64 tableId = 1;
    ui64 txId = 100;

    auto pk = NArrow::NTest::TTestColumn::CropSchema(ydbSchema, 4);
    TestTableDescription table{ .Schema = ydbSchema, .Pk = pk };
    auto planStep = SetupSchema(runtime, sender, tableId, table);

    {   // write some data
        std::vector<ui64> writeIds;
        bool ok = WriteData(runtime, sender, writeId, tableId, testDataBlob, table.Schema, true, &writeIds);
        UNIT_ASSERT(ok);

        planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }

    // TODO: write some into index

    std::vector<TString> programs;
    THashSet<ui32> isFiltered;
    THashSet<ui32> checkResult;
    THashSet<NScheme::TTypeId> intTypes = { NTypeIds::Int8, NTypeIds::Int16, NTypeIds::Int32, NTypeIds::Int64, NTypeIds::Uint8, NTypeIds::Uint16,
        NTypeIds::Uint32, NTypeIds::Uint64, NTypeIds::Timestamp, NTypeIds::Date32, NTypeIds::Datetime64, NTypeIds::Timestamp64,
        NTypeIds::Interval64 };
    THashSet<NScheme::TTypeId> strTypes = {
        NTypeIds::Utf8, NTypeIds::String
        //NTypeIds::Yson, NTypeIds::Json, NTypeIds::JsonDocument
    };

    ui32 prog = 0;
    for (ui32 i = 0; i < ydbSchema.size(); ++i, ++prog) {
        if (intTypes.contains(ydbSchema[i].GetType().GetTypeId()) || strTypes.contains(ydbSchema[i].GetType().GetTypeId())) {
            checkResult.insert(prog);
        }

        NKikimrSSA::TProgram ssa = MakeSelectAggregates(i + 1, aggKeys, addProjection);
        TString serialized;
        UNIT_ASSERT(ssa.SerializeToString(&serialized));
        NKikimrSSA::TOlapProgram program;
        program.SetProgram(serialized);

        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));
    }

    for (ui32 i = 0; i < ydbSchema.size(); ++i, ++prog) {
        isFiltered.insert(prog);
        if (intTypes.contains(ydbSchema[i].GetType().GetTypeId()) || strTypes.contains(ydbSchema[i].GetType().GetTypeId())) {
            checkResult.insert(prog);
        }

        NKikimrSSA::TProgram ssa = MakeSelectAggregatesWithFilter(i + 1, 4, aggKeys, addProjection);
        TString serialized;
        UNIT_ASSERT(ssa.SerializeToString(&serialized));
        NKikimrSSA::TOlapProgram program;
        program.SetProgram(serialized);

        programs.push_back("");
        UNIT_ASSERT(program.SerializeToString(&programs.back()));
    }

    std::vector<TString> namedColumns = { "res_min", "res_max", "res_some", "res_count" };
    std::vector<TString> unnamedColumns = { "100", "101", "102", "103" };
    if (!addProjection) {
        for (auto& key : aggKeys) {
            namedColumns.push_back(ydbSchema[key].GetName());
            unnamedColumns.push_back(ydbSchema[key].GetName());
        }
    }

    prog = 0;
    for (auto& programText : programs) {
        Cerr << "-- select program: " << prog << " is filtered: " << (int)isFiltered.count(prog) << "\n";

        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
        reader.SetProgram(programText);
        auto batch = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());

        if (checkResult.contains(prog)) {
            if (isFiltered.contains(prog)) {
                UNIT_ASSERT(CheckColumns(batch, unnamedColumns, expectedFiltered.NumRows));
                if (aggKeys.empty()) {   // TODO: ORDER BY for compare
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("100"), expectedFiltered.MinValues));
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("101"), expectedFiltered.MaxValues));
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("102"), expectedFiltered.MinValues));
                }
                UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("103"), expectedFiltered.Counts));
            } else {
                UNIT_ASSERT(CheckColumns(batch, unnamedColumns, expectedResult.NumRows));
                if (aggKeys.empty()) {   // TODO: ORDER BY for compare
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("100"), expectedResult.MinValues));
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("101"), expectedResult.MaxValues));
                    UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("102"), expectedResult.MinValues));
                }
                UNIT_ASSERT(CheckIntValues(batch->GetColumnByName("103"), expectedResult.Counts));
            }
        }

        ++prog;
    }
}

// A scan that is resumed from a cursor skips every portion it has already read. Those portions
// still have to reach the duplicate filter, otherwise the surviving portions deduplicate among
// themselves and a key whose winning version lived in a skipped portion is emitted a second time.
void TestScanResumedByCursorDeduplicates(const TString& readerClassName) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(readerClassName);
    runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
    }

    const TestTableDescription table;
    const ui64 tableId = 1;
    const auto ydbSchema = table.Schema;
    auto planStep = SetupSchema(runtime, sender, tableId);

    constexpr ui64 portionsCount = 10;
    constexpr ui64 duplicatedKey = 300;
    constexpr ui32 portionsBeforeInterruption = 5;

    // Portion i holds keys {i, duplicatedKey}, so all of them intersect. Writing them from the last
    // one to the first one puts the newest version of duplicatedKey into the portion that sorts
    // first, which is the one a resumed scan drops. That is required for the duplicate to show up:
    // if the winning version survived the cursor it would win among the survivors too, and the
    // interrupted scan would not have emitted duplicatedKey at all.
    ui64 writeId = 0;
    ui64 txId = 100;
    for (ui64 i = portionsCount; i >= 1; --i) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(
            WriteData(runtime, sender, ++writeId, tableId, MakeTestBlobValues({ i, duplicatedKey }, ydbSchema), ydbSchema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(csControllerGuard->GetCompactionStartedCounter().Val(), 0);

    const NOlap::TSnapshot snapshot(planStep, Max<ui64>());

    // One chunk per ack, so this reads exactly portionsBeforeInterruption portions, then drops the scan
    // and keeps the last cursor.
    TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    interrupted.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    UNIT_ASSERT(interrupted.InitializeScanner());
    for (ui32 i = 0; i < portionsBeforeInterruption; ++i) {
        interrupted.Ack();
        UNIT_ASSERT_C(interrupted.Receive(), "scan finished after " << i << " chunks, too early to resume it from a cursor");
    }

    TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    resumed.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    resumed.SetScanCursor(interrupted.GetLastCursor());
    resumed.ReadAll();
    UNIT_ASSERT(resumed.IsCorrectlyFinished());

    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = interrupted.GetReceivedBatches();
    batches.insert(batches.end(), resumed.GetReceivedBatches().begin(), resumed.GetReceivedBatches().end());

    UNIT_ASSERT(DataHas(batches, { duplicatedKey, duplicatedKey + 1 }, true));
    UNIT_ASSERT(DataHas(batches, { 1, portionsCount + 1 }, true));

    ui64 rowsCount = 0;
    for (const auto& batch : batches) {
        rowsCount += batch->num_rows();
    }
    UNIT_ASSERT_VALUES_EQUAL(rowsCount, portionsCount + 1);
}

// The same with NULL cells in the key: portion i holds the keys (NULL, i) and (duplicatedKey, NULL), so the scan is
// resumed among portions whose bounds have a NULL cell at either place, and every key has to come out once.
void TestScanResumedByCursorWithNullKeyCells(const TString& readerClassName) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(readerClassName);
    runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
    }

    // the test schema helpers leave every column nullable, the key columns too
    TestTableDescription table;
    table.Schema = {
        NArrow::NTest::TTestColumn("k1", TTypeInfo(NTypeIds::Int64)),
        NArrow::NTest::TTestColumn("k2", TTypeInfo(NTypeIds::Int64)),
        NArrow::NTest::TTestColumn("v", TTypeInfo(NTypeIds::Int32)),
    };
    table.Pk = { table.Schema[0], table.Schema[1] };
    const ui64 tableId = 1;
    auto planStep = SetupSchema(runtime, sender, tableId, table);

    constexpr i64 portionsCount = 10;
    constexpr i64 duplicatedKey = 300;
    constexpr ui32 portionsBeforeInterruption = 5;

    using TKey = std::pair<std::optional<i64>, std::optional<i64>>;
    const auto makeBlob = [&](const std::vector<TKey>& keys, const i32 value) {
        arrow::Int64Builder k1;
        arrow::Int64Builder k2;
        arrow::Int32Builder v;
        for (const TKey& key : keys) {
            UNIT_ASSERT((key.first ? k1.Append(*key.first) : k1.AppendNull()).ok());
            UNIT_ASSERT((key.second ? k2.Append(*key.second) : k2.AppendNull()).ok());
            UNIT_ASSERT(v.Append(value).ok());
        }
        std::vector<std::shared_ptr<arrow::Array>> arrays(3);
        UNIT_ASSERT(k1.Finish(&arrays[0]).ok());
        UNIT_ASSERT(k2.Finish(&arrays[1]).ok());
        UNIT_ASSERT(v.Finish(&arrays[2]).ok());
        return NArrow::SerializeBatchNoCompression(arrow::RecordBatch::Make(NArrow::MakeArrowSchema(table.Schema), keys.size(), arrays));
    };

    // As in TestScanResumedByCursorDeduplicates, the portions are written from the last one to the first one: the
    // newest version of the duplicated key is in the portion that sorts first.
    ui64 writeId = 0;
    ui64 txId = 100;
    for (i64 i = portionsCount; i >= 1; --i) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId,
            makeBlob({ { std::nullopt, i }, { duplicatedKey, std::nullopt } }, static_cast<i32>(i)), table.Schema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(csControllerGuard->GetCompactionStartedCounter().Val(), 0);

    const NOlap::TSnapshot snapshot(planStep, Max<ui64>());
    const std::vector<ui32> columnIds = table.GetColumnIds({ "k1", "k2", "v" });

    TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    interrupted.SetReplyColumnIds(columnIds);
    UNIT_ASSERT(interrupted.InitializeScanner());
    for (ui32 i = 0; i < portionsBeforeInterruption; ++i) {
        interrupted.Ack();
        UNIT_ASSERT_C(interrupted.Receive(), "scan finished after " << i << " chunks, too early to resume it from a cursor");
    }

    TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    resumed.SetReplyColumnIds(columnIds);
    resumed.SetScanCursor(interrupted.GetLastCursor());
    resumed.ReadAll();
    UNIT_ASSERT_C(
        resumed.IsCorrectlyFinished(), resumed.GetErrors().empty() ? "resumed scan did not finish" : resumed.GetErrors().front().message());

    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = interrupted.GetReceivedBatches();
    batches.insert(batches.end(), resumed.GetReceivedBatches().begin(), resumed.GetReceivedBatches().end());

    std::map<TKey, std::vector<i32>> read;
    for (const auto& batch : batches) {
        const auto k1 = std::static_pointer_cast<arrow::Int64Array>(batch->GetColumnByName("k1"));
        const auto k2 = std::static_pointer_cast<arrow::Int64Array>(batch->GetColumnByName("k2"));
        const auto v = std::static_pointer_cast<arrow::Int32Array>(batch->GetColumnByName("v"));
        UNIT_ASSERT(k1 && k2 && v);
        for (i64 i = 0; i < batch->num_rows(); ++i) {
            TKey key;
            if (!k1->IsNull(i)) {
                key.first = k1->Value(i);
            }
            if (!k2->IsNull(i)) {
                key.second = k2->Value(i);
            }
            read[key].push_back(v->Value(i));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(read.size(), static_cast<size_t>(portionsCount) + 1);
    for (i64 i = 1; i <= portionsCount; ++i) {
        const auto it = read.find(TKey(std::nullopt, i));
        UNIT_ASSERT_C(it != read.end(), "the key (NULL, " << i << ") is lost");
        UNIT_ASSERT_VALUES_EQUAL_C(it->second.size(), 1u, "the key (NULL, " << i << ") is returned more than once");
        UNIT_ASSERT_VALUES_EQUAL(it->second.front(), static_cast<i32>(i));
    }
    const auto it = read.find(TKey(duplicatedKey, std::nullopt));
    UNIT_ASSERT_C(it != read.end(), "the key (" << duplicatedKey << ", NULL) is lost");
    UNIT_ASSERT_VALUES_EQUAL_C(it->second.size(), 1u, "the key (" << duplicatedKey << ", NULL) is returned more than once");
    // its newest version is the one written last
    UNIT_ASSERT_VALUES_EQUAL(it->second.front(), 1);
}

// Two rows per portion: {1,20}, {2,19} ... {10,11}. Every key once. Sorted by first key the portions
// go 1,2..10; sorted by last key they go 10..2,1 -- so slot 3 is a different portion in each order.
NOlap::TSnapshot WriteOverlappingPortions(
    TTestBasicRuntime& runtime, TActorId& sender, const ui64 tableId, const TestTableDescription& table, const ui64 portionsCount) {
    auto planStep = SetupSchema(runtime, sender, tableId);
    ui64 writeId = 0;
    ui64 txId = 100;
    for (ui64 i = 1; i <= portionsCount; ++i) {
        std::vector<ui64> writeIds;
        const std::vector<ui64> keys = { i, 2 * portionsCount + 1 - i };
        UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, MakeTestBlobValues(keys, table.Schema), table.Schema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }
    runtime.SimulateSleep(TDuration::Seconds(2));
    return NOlap::TSnapshot(planStep, Max<ui64>());
}

void AssertResumedScanReadsEveryKeyOnce(TShardReader& interrupted, TShardReader& resumed, const ui64 portionsCount) {
    UNIT_ASSERT_C(
        resumed.IsCorrectlyFinished(), resumed.GetErrors().empty() ? "resumed scan did not finish" : resumed.GetErrors().front().message());

    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = interrupted.GetReceivedBatches();
    batches.insert(batches.end(), resumed.GetReceivedBatches().begin(), resumed.GetReceivedBatches().end());
    UNIT_ASSERT(DataHas(batches, { 1, 2 * portionsCount + 1 }, true));

    ui64 rowsCount = 0;
    for (const auto& batch : batches) {
        rowsCount += batch->num_rows();
    }
    UNIT_ASSERT_VALUES_EQUAL(rowsCount, 2 * portionsCount);
}

// No ORDER BY, but deduplication is on: the rows come out unordered while the portions are still read
// in key order. Resuming must ask about the portion order, not about the row order.
void TestScanResumedByCursorWithoutSorting(const TString& readerClassName) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(readerClassName);
    runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
    }

    const TestTableDescription table;
    const ui64 tableId = 1;

    constexpr ui64 portionsCount = 10;
    constexpr ui32 portionsBeforeInterruption = 5;
    const NOlap::TSnapshot snapshot = WriteOverlappingPortions(runtime, sender, tableId, table, portionsCount);

    TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    interrupted.SetReverse(std::nullopt);
    interrupted.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    UNIT_ASSERT(interrupted.InitializeScanner());
    for (ui32 i = 0; i < portionsBeforeInterruption; ++i) {
        interrupted.Ack();
        UNIT_ASSERT_C(interrupted.Receive(), "scan finished after " << i << " chunks, too early to resume it from a cursor");
    }

    TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    resumed.SetReverse(std::nullopt);
    resumed.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    resumed.SetScanCursor(interrupted.GetLastCursor());
    resumed.ReadAll();

    AssertResumedScanReadsEveryKeyOnce(interrupted, resumed, portionsCount);
}

// The two readers sort portions differently: trivial by last key, simple by first. So slot 3 is a
// different portion in each, and a scan resumed on the other reader must reuse its cursor's order.
void TestScanResumedByCursorOnOtherReader(const TString& interruptedReader, const TString& resumedReader) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(interruptedReader);
    runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
    }

    const TestTableDescription table;
    const ui64 tableId = 1;

    constexpr ui64 portionsCount = 10;
    constexpr ui32 portionsBeforeInterruption = 5;
    const NOlap::TSnapshot snapshot = WriteOverlappingPortions(runtime, sender, tableId, table, portionsCount);

    TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    interrupted.SetReverse(std::nullopt);
    interrupted.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    UNIT_ASSERT(interrupted.InitializeScanner());
    for (ui32 i = 0; i < portionsBeforeInterruption; ++i) {
        interrupted.Ack();
        UNIT_ASSERT_C(interrupted.Receive(), "scan finished after " << i << " chunks, too early to resume it from a cursor");
    }

    // The shard the scan comes back to is running the other reader, as during a rolling restart.
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(resumedReader);

    TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    resumed.SetReverse(std::nullopt);
    resumed.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
    resumed.SetScanCursor(interrupted.GetLastCursor());
    resumed.ReadAll();

    AssertResumedScanReadsEveryKeyOnce(interrupted, resumed, portionsCount);
}

ui64 GetDictionaryOnlyOptimizationCount(TTestBasicRuntime& runtime) {
    auto scanCounters =
        GetServiceCounters(runtime.GetAppData(0).Counters, "tablets")->FindSubgroup("subsystem", "columnshard")->FindSubgroup("module_id",
            "Scan");
    auto dictionaryOnlyCount = scanCounters->FindCounter("Deriviative/Dictionary/OnlyOptimization/Count");
    UNIT_ASSERT_C(dictionaryOnlyCount, "dictionary-only optimization counter is absent");
    return dictionaryOnlyCount->Val();
}

template <class TCheck>
void WithDictionaryDistinctPortion(
    const TString& readerClassName, const ui64 rowsPerPortion, const TTestBlobOptions& blobOptions, TCheck&& check) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(readerClassName);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    TestTableDescription table;
    for (auto& column : table.Schema) {
        if (column.GetName() == "message") {
            column.SetStorageId({});
            column.SetAccessorClassName("DICTIONARY");
        }
    }
    const ui64 tableId = 1;
    auto planStep = SetupSchema(runtime, sender, tableId, table);
    std::vector<ui64> writeIds;
    UNIT_ASSERT(
        WriteData(runtime, sender, 1, tableId, MakeTestBlob({ 0, rowsPerPortion }, table.Schema, blobOptions), table.Schema, true, &writeIds));
    const ui64 txId = 100;
    planStep = ProposeCommit(runtime, sender, txId, writeIds);
    PlanCommit(runtime, sender, planStep, txId);

    const NOlap::TSnapshot snapshot(planStep, Max<ui64>());
    check(runtime, table, tableId, snapshot);
}

// Program with filter not eligible for dictionary-only
NKikimrSSA::TProgram BuildDictionaryDistinctFilterProgram(const TestTableDescription& table) {
    const ui32 messageId = table.GetColumnIds({ "message" }).front();
    const ui32 requestId = table.GetColumnIds({ "request_id" }).front();
    NKikimrSSA::TProgram program;
    const ui32 comparisonId = table.Schema.size() + 1;
    const ui32 predicateId = comparisonId + 1;
    auto* assignment = program.AddCommand()->MutableAssign();
    assignment->MutableColumn()->SetId(comparisonId);
    auto* function = assignment->MutableFunction();
    function->SetId(NKikimrSSA::TProgram::TAssignment::FUNC_CMP_EQUAL);
    function->AddArguments()->SetId(messageId);
    function->AddArguments()->SetId(requestId);
    // Match KQP's explicit conversion of Arrow Boolean predicates for SSA logical operations.
    auto* cast = program.AddCommand()->MutableAssign();
    cast->MutableColumn()->SetId(predicateId);
    cast->MutableFunction()->SetId(NKikimrSSA::TProgram::TAssignment::FUNC_CAST_TO_UINT8);
    cast->MutableFunction()->AddArguments()->SetId(comparisonId);
    program.AddCommand()->MutableFilter()->MutablePredicate()->SetId(predicateId);
    program.AddCommand()->MutableProjection()->AddColumns()->SetId(messageId);
    program.AddCommand()->MutableDistinct()->MutableKeyColumn()->SetId(messageId);
    return program;
}

// The newer version fails WHERE. Its keys must still suppress the older
// version, including when SSA skips the newer portion's deduplication request.
void TestDeduplicationInSSA(const TString& readerClassName) {
    for (const ui64 updatedRows : { 30u, 60u }) {
        TTestBlobOptions oldOptions;
        oldOptions.SameValueColumns = { "message", "request_id" };
        WithDictionaryDistinctPortion(readerClassName, 60, oldOptions,
            [&](TTestBasicRuntime& runtime, const TestTableDescription& table, const ui64 tableId, const NOlap::TSnapshot&) {
                runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
                auto sender = runtime.AllocateEdgeActor();
                TTestBlobOptions newOptions = oldOptions;
                newOptions.SameValueColumns.erase("request_id");
                // request_id follows the key (0..59), so the new version never passes WHERE.
                newOptions.SameValue = 999;
                std::vector<ui64> writeIds;
                UNIT_ASSERT(WriteData(
                    runtime, sender, 2, tableId, MakeTestBlob({ 0, updatedRows }, table.Schema, newOptions), table.Schema, true, &writeIds));
                const ui64 txId = 101;
                const auto planStep = ProposeCommit(runtime, sender, txId, writeIds);
                PlanCommit(runtime, sender, planStep, txId);
                const NOlap::TSnapshot snapshot(planStep, Max<ui64>());
                const ui32 messageId = table.GetColumnIds({ "message" }).front();

                ui32 deduplicationRequests = 0;
                auto observer = runtime.AddObserver([&](TAutoPtr<IEventHandle>& event) {
                    if (event->GetTypeRewrite() == NColumnShard::TEvPrivate::EvRequestFilter) {
                        ++deduplicationRequests;
                    }
                });
                for (const bool enabled : { false, true }) {
                    runtime.GetAppData(0).FeatureFlags.SetEnableCsDeduplicationInSsa(enabled);
                    for (const bool where : { false, true }) {
                        for (const bool distinct : { false, true }) {
                            for (const ui32 limit : { 0u, 3u }) {
                                if (limit && !distinct) {
                                    continue;
                                }
                                TShardReader scan(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
                                scan.SetReverse(std::nullopt);
                                scan.SetLimit(limit);
                                if (where) {
                                    auto program = BuildDictionaryDistinctFilterProgram(table);
                                    if (!distinct) {
                                        program.MutableCommand()->RemoveLast();
                                    }
                                    scan.SetProgram(program);
                                } else if (distinct) {
                                    NKikimrSSA::TProgram program;
                                    program.AddCommand()->MutableProjection()->AddColumns()->SetId(messageId);
                                    program.AddCommand()->MutableDistinct()->MutableKeyColumn()->SetId(messageId);
                                    scan.SetProgram(program);
                                } else {
                                    // A projection-only program has no user filter to attach to.
                                    scan.SetReplyColumnIds({ messageId });
                                }
                                const auto requestsBefore = deduplicationRequests;
                                scan.ReadAll();
                                UNIT_ASSERT_C(scan.IsCorrectlyFinished(), readerClassName << ", flag=" << enabled);
                                const ui64 expectedRows =
                                    limit ? (where ? (updatedRows < 60 ? 1 : 0) : (updatedRows < 60 ? 2 : 1)) : (where ? 60 - updatedRows : 60);
                                UNIT_ASSERT_VALUES_EQUAL_C(scan.GetRecordsCount(), expectedRows,
                                    readerClassName << ", flag=" << enabled << ", where=" << where << ", distinct=" << distinct
                                                    << ", limit=" << limit);
                                UNIT_ASSERT_VALUES_EQUAL_C(deduplicationRequests - requestsBefore, enabled && where ? 1 : 2,
                                    readerClassName << ", flag=" << enabled << ", where=" << where);
                            }
                        }
                    }
                }
            });
    }
}

void TestDictionaryDistinctWithSSADeduplication(const TString& readerClassName) {
    TTestBlobOptions options;
    options.SameValueColumns.emplace("message");
    WithDictionaryDistinctPortion(readerClassName, 60, options,
        [&](TTestBasicRuntime& runtime, const TestTableDescription& table, const ui64 tableId, const NOlap::TSnapshot& snapshot) {
            runtime.GetAppData(0).ColumnShardConfig.SetDeduplicationEnabled(true);
            runtime.GetAppData(0).FeatureFlags.SetEnableCsDeduplicationInSsa(true);
            const ui32 messageId = table.GetColumnIds({ "message" }).front();
            NKikimrSSA::TProgram program;
            program.AddCommand()->MutableProjection()->AddColumns()->SetId(messageId);
            program.AddCommand()->MutableDistinct()->MutableKeyColumn()->SetId(messageId);
            TShardReader scan(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            scan.SetReverse(std::nullopt);
            scan.SetProgram(program);
            scan.ReadAll();
            UNIT_ASSERT(scan.IsCorrectlyFinished());
            UNIT_ASSERT_VALUES_EQUAL(scan.GetRecordsCount(), 1);
            UNIT_ASSERT_C(GetDictionaryOnlyOptimizationCount(runtime) > 0, "deduplication disabled dictionary-only DISTINCT");

            TShardReader rangeScan(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            rangeScan.SetReverse(std::nullopt);
            rangeScan.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            rangeScan.AddRange(MakeTestRange({ 10, 20 }, true, false, table.Pk));
            rangeScan.ReadAll();
            UNIT_ASSERT(rangeScan.IsCorrectlyFinished());
            UNIT_ASSERT_VALUES_EQUAL(rangeScan.GetRecordsCount(), 10);

            NKikimrSSA::TProgram countProgram;
            auto* count = countProgram.AddCommand()->MutableGroupBy()->AddAggregates();
            count->MutableColumn()->SetId(100);
            count->MutableFunction()->SetId(NKikimrSSA::TProgram::TAggregateAssignment::AGG_COUNT);
            countProgram.AddCommand()->MutableProjection()->AddColumns()->SetId(100);
            TShardReader aggregate(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            aggregate.SetReverse(std::nullopt);
            aggregate.SetProgram(countProgram);
            aggregate.SetLimit(1);
            const auto result = aggregate.ReadAll();
            UNIT_ASSERT(aggregate.IsCorrectlyFinished());
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->num_rows(), 1);
            UNIT_ASSERT(CheckIntValues(result->GetColumnByName("100"), { 60 }));
        });
}

// One portion contains 60 rows but only one dictionary value.
// DISTINCT fetches that value without reading its row indices.
// The first scan returns the value with a cursor at the portion's end.
// New readers resume from that cursor with either fetching mode.
// Both must skip the consumed source and return no duplicates.
void TestDictionaryDistinctResumedByCursor(const TString& readerClassName) {
    constexpr ui64 rowsPerPortion = 60;
    TTestBlobOptions blobOptions;
    blobOptions.SameValueColumns.emplace("message");
    blobOptions.SameValueColumns.emplace("request_id");
    WithDictionaryDistinctPortion(readerClassName, rowsPerPortion, blobOptions,
        [&](TTestBasicRuntime& runtime, const TestTableDescription& table, const ui64 tableId, const NOlap::TSnapshot& snapshot) {
            const ui32 messageId = table.GetColumnIds({ "message" }).front();
            NKikimrSSA::TProgram program;
            program.AddCommand()->MutableProjection()->AddColumns()->SetId(messageId);
            program.AddCommand()->MutableDistinct()->MutableKeyColumn()->SetId(messageId);
            TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            interrupted.SetReverse(std::nullopt);
            interrupted.SetProgram(program);
            interrupted.SetReplyColumnIds({ messageId });
            UNIT_ASSERT(interrupted.InitializeScanner());
            interrupted.Ack();
            UNIT_ASSERT_C(interrupted.Receive(), "scan finished before the cursor could be resumed");
            UNIT_ASSERT_VALUES_EQUAL(interrupted.GetReceivedBatches().front()->num_rows(), 1);
            UNIT_ASSERT_C(GetDictionaryOnlyOptimizationCount(runtime) > 0, "dictionary-only optimization was not used");
            const auto& cursor = interrupted.GetLastCursor();
            UNIT_ASSERT_C(cursor.HasColumnShardSimple(), cursor.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(cursor.GetColumnShardSimple().GetStartRecordIndex(), rowsPerPortion);

            TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            resumed.SetReverse(std::nullopt);
            resumed.SetProgram(program);
            resumed.SetReplyColumnIds({ messageId });
            resumed.SetScanCursor(cursor);
            resumed.ReadAll();
            UNIT_ASSERT(resumed.IsCorrectlyFinished());
            UNIT_ASSERT(
                DataHas<std::string>(interrupted.GetReceivedBatches(), { blobOptions.SameValue, blobOptions.SameValue + 1 }, true, "message"));
            UNIT_ASSERT_VALUES_EQUAL(resumed.GetRecordsCount(), 0);

            auto programWithFilter = BuildDictionaryDistinctFilterProgram(table);

            const auto dictionaryOnlyCountBeforeResume = GetDictionaryOnlyOptimizationCount(runtime);
            TShardReader resumedWithoutOptimization(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            resumedWithoutOptimization.SetReverse(std::nullopt);
            resumedWithoutOptimization.SetProgram(programWithFilter);
            resumedWithoutOptimization.SetReplyColumnIds({ messageId });
            resumedWithoutOptimization.SetScanCursor(cursor);
            resumedWithoutOptimization.ReadAll();
            UNIT_ASSERT(resumedWithoutOptimization.IsCorrectlyFinished());
            UNIT_ASSERT_VALUES_EQUAL(resumedWithoutOptimization.GetRecordsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(GetDictionaryOnlyOptimizationCount(runtime), dictionaryOnlyCountBeforeResume);
        });
}

// The first scan is non-dictionary-only - we need it to get a valid mid-portion cursor
// The resumed scan would be dictionary-only-eligible if not for the cursor position.
void TestDictionaryDistinctResumedInsidePortion(const TString& readerClassName) {
    // More than one stored chunk is needed for an ordinary scan to emit an interior page cursor.
    constexpr ui64 rowsPerPortion = 30'000;
    TTestBlobOptions blobOptions;
    WithDictionaryDistinctPortion(readerClassName, rowsPerPortion, blobOptions,
        [&](TTestBasicRuntime& runtime, const TestTableDescription& table, const ui64 tableId, const NOlap::TSnapshot& snapshot) {
            const ui32 messageId = table.GetColumnIds({ "message" }).front();
            auto programWithFilter = BuildDictionaryDistinctFilterProgram(table);
            TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            interrupted.SetReverse(std::nullopt);
            interrupted.SetProgram(programWithFilter);
            interrupted.SetReplyColumnIds({ messageId });
            UNIT_ASSERT(interrupted.InitializeScanner());
            interrupted.Ack();
            UNIT_ASSERT_C(interrupted.Receive(), "scan finished before an interior cursor was emitted");
            const auto& cursor = interrupted.GetLastCursor();
            UNIT_ASSERT_C(cursor.HasColumnShardSimple(), cursor.ShortDebugString());
            const ui64 firstPageRows = interrupted.GetReceivedBatches().front()->num_rows();
            UNIT_ASSERT_C(firstPageRows > 0 && firstPageRows < rowsPerPortion, firstPageRows);
            UNIT_ASSERT_VALUES_EQUAL(cursor.GetColumnShardSimple().GetStartRecordIndex(), firstPageRows);

            NKikimrSSA::TProgram program;
            program.AddCommand()->MutableProjection()->AddColumns()->SetId(messageId);
            program.AddCommand()->MutableDistinct()->MutableKeyColumn()->SetId(messageId);
            const auto dictionaryOnlyCountBeforeResume = GetDictionaryOnlyOptimizationCount(runtime);
            TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
            resumed.SetReverse(std::nullopt);
            resumed.SetProgram(program);
            resumed.SetReplyColumnIds({ messageId });
            resumed.SetScanCursor(cursor);
            resumed.ReadAll();
            UNIT_ASSERT(resumed.IsCorrectlyFinished());
            UNIT_ASSERT_VALUES_EQUAL(resumed.GetRecordsCount(), rowsPerPortion - firstPageRows);
            UNIT_ASSERT_VALUES_EQUAL(GetDictionaryOnlyOptimizationCount(runtime), dictionaryOnlyCountBeforeResume);

            std::vector<std::shared_ptr<arrow::RecordBatch>> batches = interrupted.GetReceivedBatches();
            batches.insert(batches.end(), resumed.GetReceivedBatches().begin(), resumed.GetReceivedBatches().end());
            UNIT_ASSERT(DataHas<std::string>(batches, { 0, rowsPerPortion }, true, "message"));
        });
}

template <class TCheck>
void WithSysViewPortions(const TString& readerClassName, TCheck&& check, ui64 portionsCount = 25,
    const std::function<void(NKikimrSchemeOp::TColumnTableSchema&)>& configureSchema = {}, bool overlapPortions = false) {
    TTestBasicRuntime runtime;
    TTester::Setup(runtime);
    runtime.GetAppData(0).ColumnShardConfig.SetReaderClassName(readerClassName);
    auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

    TActorId sender = runtime.AllocateEdgeActor();
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
    {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
    }

    const TestTableDescription table;
    const ui64 tableId = 1;
    const auto ydbSchema = table.Schema;
    NKikimrTxColumnShard::TSchemaTxBody schemaTx;
    UNIT_ASSERT(schemaTx.ParseFromString(TTestSchema::CreateStandaloneTableTxBody(tableId, table.Schema, table.Pk)));
    if (configureSchema) {
        configureSchema(*schemaTx.MutableInitShard()->MutableTables(0)->MutableSchema());
    }
    runtime.GetAppData(0).ColumnShardConfig.SetSmallPortionDetectSizeLimit(0);
    auto planStep = SetupSchema(runtime, sender, schemaTx.SerializeAsString(), 10);

    // Sys-view sources hold up to 10 portions each: the default 25 make groups of 10, 10, and 5.

    ui64 writeId = 0;
    ui64 txId = 100;
    for (ui64 i = 1; i <= portionsCount; ++i) {
        std::vector<ui64> writeIds;
        const ui64 key = overlapPortions ? 10 : (portionsCount - i + 1) * 10;
        UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, MakeTestBlobValues({ key, key + 1 }, ydbSchema), ydbSchema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
    }
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(csControllerGuard->GetCompactionStartedCounter().Val(), 0);

    const NOlap::TSnapshot snapshot(planStep, Max<ui64>());
    check(runtime, tableId, snapshot, portionsCount);
}

std::shared_ptr<arrow::RecordBatch> ReadSysView(TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, const TString& view,
    const std::vector<ui32>& columns, ui32 limit) {
    TShardReader scan(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    scan.SetTablePath("/.sys/" + view);
    scan.SetReplyColumnIds(columns);
    scan.SetLimit(limit);
    scan.ReadAll();
    UNIT_ASSERT(scan.IsCorrectlyFinished());
    auto result = scan.GetResult();
    UNIT_ASSERT(result);
    return result;
}

// DESC source order must survive resuming from a cursor without gaps or repeats.
void TestSysViewScanResumedByCursorDesc(const TString& readerClassName) {
    WithSysViewPortions(readerClassName, [](TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, ui64 portionsCount) {
        using TStats = NKikimr::NSysView::Schema::PrimaryIndexPortionStats;
        const std::vector<ui32> columnIds = { TStats::PathId::ColumnId, TStats::TabletId::ColumnId, TStats::PortionId::ColumnId };
        const TString sysViewPath = "/.sys/store_primary_index_portion_stats";

        const auto getPortionIds = [](const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches) {
            std::vector<ui64> result;
            for (const auto& batch : batches) {
                auto array = std::dynamic_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("PortionId"));
                UNIT_ASSERT_C(array, batch->schema()->ToString());
                for (i64 i = 0; i < array->length(); ++i) {
                    result.push_back(array->Value(i));
                }
            }
            return result;
        };

        TShardReader reference(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
        reference.SetTablePath(sysViewPath);
        reference.SetReverse(true);
        reference.SetReplyColumnIds(columnIds);
        reference.ReadAll();
        UNIT_ASSERT(reference.IsCorrectlyFinished());
        const std::vector<ui64> expected = getPortionIds(reference.GetReceivedBatches());
        UNIT_ASSERT_VALUES_EQUAL(expected.size(), portionsCount);
        // rows keep source-local key order, so DESC shows up as the last source being extracted first
        UNIT_ASSERT_C(expected.front() > expected.back(), JoinSeq(",", expected));

        TShardReader interrupted(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
        interrupted.SetTablePath(sysViewPath);
        interrupted.SetReverse(true);
        interrupted.SetReplyColumnIds(columnIds);
        UNIT_ASSERT(interrupted.InitializeScanner());
        interrupted.Ack();
        UNIT_ASSERT_C(interrupted.Receive(), "scan finished too early to resume it from a cursor");

        TShardReader resumed(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
        resumed.SetTablePath(sysViewPath);
        resumed.SetReverse(true);
        resumed.SetReplyColumnIds(columnIds);
        resumed.SetScanCursor(interrupted.GetLastCursor());
        resumed.ReadAll();
        UNIT_ASSERT(resumed.IsCorrectlyFinished());

        std::vector<ui64> actual = getPortionIds(interrupted.GetReceivedBatches());
        const std::vector<ui64> tail = getPortionIds(resumed.GetReceivedBatches());
        UNIT_ASSERT_C(!tail.empty(), "resumed scan returned nothing");
        actual.insert(actual.end(), tail.begin(), tail.end());
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", actual), JoinSeq(",", expected));
    });
}

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardInit) {
    // Regression test for the "Unhandled StateInit event" crash: while a columnshard is
    // still booting (StateInit), the scheme cache may answer the subdomain watch with
    // TEvWatchNotifyUnavailable (e.g. the subdomain can't be resolved during a cluster
    // version change). Before the fix this event was unhandled and fell through to
    // TTabletExecutedFlat::Enqueue, which had Y_DEBUG_ABORT. So it crashed in debug mode
    // and ran with a possibly inconsistent state in release.
    // The current fix is to die and restart in loop until a proper init happens.
    //
    // Note: TTabletExecutedFlat::Enqueue only Y_DEBUG_ABORTs, which is a no-op in release
    // builds, so without the fix the unhandled event is silently dropped there and the
    // shard boots to StateWork as if nothing happened. Asserting "the tablet eventually
    // becomes active" is therefore not enough - it holds with or without the fix in release.
    // What the fix actually changes is that the shard's user part *dies and is re-created*:
    // the bootstrapper boots a brand new user actor with a different TActorId. We assert on
    // that. (We can't count TEvRestored events: the test tablet framework delivers two per
    // physical boot, to the same user actor, so the count is 2 even with no restart.)
    Y_UNIT_TEST(SubDomainUnavailableDuringInit) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        auto controller = NKikimr::NYDBTest::TControllers::GetControllerAs<NKikimr::NYDBTest::NColumnShard::TController>();

        const ui64 tabletId = TTestTxConfig::TxTablet0;

        // Inject the unavailable notification exactly once, the moment the shard's user
        // actor first appears (it is in StateInit until TTxInit finishes), reproducing the
        // production ordering where the reply lands before the switch to StateWork. Track
        // the set of distinct user actors that boot for this tablet: a real restart of the
        // user part shows up as a second, different TActorId.
        bool injected = false;
        THashSet<TActorId> userActors;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::TEvRestored::EventType) {
                const auto* msg = ev->Get<TEvTablet::TEvRestored>();
                if (msg->TabletID == tabletId && !msg->Follower) {
                    userActors.insert(msg->UserTabletActor);
                    if (!injected) {
                        injected = true;
                        runtime.Send(
                            IEventHandle::Create(msg->UserTabletActor, TActorId(),
                                NActors::NewEvent<TEvTxProxySchemeCache::TEvWatchNotifyUnavailable>(0, "/Root", TPathId(1, 1))), 0, true);
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(tabletId, TTabletTypes::ColumnShard), &CreateColumnShard);

        // With the fix the shard dies on the injected event and the bootstrapper restarts
        // it; the restart is not re-injected (guarded by `injected`) and reaches StateWork.
        while (!controller->IsActiveTablet(tabletId)) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT(injected);

        // The fix's contract: the shard's user part must have died on the injected event and
        // been re-created by the bootstrapper, so a second distinct user actor exists.
        // Without the fix the event is dropped and the original user actor reaches StateWork
        // untouched, so there is only ever one - and this fails.
        UNIT_ASSERT_GE_C(userActors.size(), 2, "shard did not restart after TEvWatchNotifyUnavailable (only one user actor booted)");

        // The recovered shard is fully functional.
        TActorId sender = runtime.AllocateEdgeActor();
        Y_UNUSED(SetupSchema(runtime, sender, 1, TestTableDescription{}));
    }

    Y_UNIT_TEST(ConfigSubscriptionUndeliveredDuringInit) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        auto controller = NKikimr::NYDBTest::TControllers::GetControllerAs<NKikimr::NYDBTest::NColumnShard::TController>();

        const ui64 tabletId = TTestTxConfig::TxTablet0;

        bool injected = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::TEvRestored::EventType) {
                const auto* msg = ev->Get<TEvTablet::TEvRestored>();
                if (msg->TabletID == tabletId && !msg->Follower && !injected) {
                    injected = true;
                    runtime.Send(new IEventHandle(msg->UserTabletActor, TActorId(),
                                     new TEvents::TEvUndelivered(NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest,
                                         TEvents::TEvUndelivered::ReasonActorUnknown)), 0, true);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(tabletId, TTabletTypes::ColumnShard), &CreateColumnShard);

        while (!controller->IsActiveTablet(tabletId)) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT(injected);

        TActorId sender = runtime.AllocateEdgeActor();
        Y_UNUSED(SetupSchema(runtime, sender, 1, TestTableDescription{}));
    }

    Y_UNIT_TEST(CompactsPortionsLoadedOnStart) {
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        const ui64 tableId = 1;
        const TestTableDescription table;
        Y_UNUSED(SetupSchema(runtime, sender, tableId, table));
        const TString data = MakeTestBlob({ 0, 75 * 1000 }, table.Schema);
        for (ui64 writeId = 0, txId = 100; writeId < 3; ++writeId, ++txId) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, data, table.Schema, true, &writeIds));
            PlanCommit(runtime, sender, ProposeCommit(runtime, sender, txId, writeIds), txId);
        }

        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        csControllerGuard->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(
            CompactTable(runtime, sender, tableId, /*forcedCompactionTxId=*/1), NKikimrTxDataShard::TEvCompactTableResult::OK);
        UNIT_ASSERT_GT(csControllerGuard->GetCompactionFinishedCounter().Val(), 0);
    }

    TActorId StartShard(TTestBasicRuntime & runtime, const ui64 tableId, const TestTableDescription& table) {
        TTester::Setup(runtime);
        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);
        Y_UNUSED(SetupSchema(runtime, sender, tableId, table));
        return sender;
    }

    void AlterSchema(TTestBasicRuntime & runtime, TActorId & sender, const ui64 tableId, const TestTableDescription& table, const ui32 version,
        const ui64 txId) {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(tableId, true, version, table.Schema, table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(version);
        Y_UNUSED(SetupSchema(runtime, sender, tx.SerializeAsString(), txId));
    }

    void AddColumns(TestTableDescription & table, const ui32 count) {
        for (ui32 i = 0; i < count; ++i) {
            table.Schema.emplace_back("added_" + ::ToString(table.Schema.size()), NScheme::TTypeInfo(NTypeIds::Int32));
        }
    }

    std::map<ui64, std::vector<TString>> ColumnsByVersion(
        TTestBasicRuntime & runtime, NKikimr::NYDBTest::TControllers::TGuard<TDefaultTestsController> & csControllerGuard) {
        for (ui32 i = 0; i < 10 && !csControllerGuard->GetShardActualsCount(); ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        std::map<ui64, std::vector<TString>> result;
        for (auto&& [version, info] : csControllerGuard->GetTheOnlyShard()->GetIndexVerified().GetVersionedIndex().GetSchemaByVersion()) {
            result.emplace(version, info.GetSchema()->GetIndexInfo().GetColumnNames());
        }
        return result;
    }

    // one more change than the writer allows in a stored diff
    constexpr ui32 MoreChangesThanDiffLimit = 101;

    Y_UNIT_TEST(LoadsSchemaVersionsOnStart) {
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TTestBasicRuntime runtime;
        const ui64 tableId = 1;
        TestTableDescription table;
        TActorId sender = StartShard(runtime, tableId, table);
        for (ui32 version = 2, txId = 100; version <= 4; ++version, ++txId) {
            // the drop makes a field of one version's diff wrong in the next one, if it leaked there
            if (version == 3) {
                table.Schema.pop_back();
            } else {
                table.Schema.emplace_back("added_" + ::ToString(version), NScheme::TTypeInfo(NTypeIds::Int32));
            }
            AlterSchema(runtime, sender, tableId, table, version, txId);
        }

        const auto beforeReboot = ColumnsByVersion(runtime, csControllerGuard);
        UNIT_ASSERT_VALUES_EQUAL(beforeReboot.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(beforeReboot.rbegin()->second.size(), beforeReboot.begin()->second.size() + 1);

        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        UNIT_ASSERT(ColumnsByVersion(runtime, csControllerGuard) == beforeReboot);
    }

    Y_UNIT_TEST(WritesSchemaDiffAfterStart) {
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TTestBasicRuntime runtime;
        const ui64 tableId = 1;
        TestTableDescription table;
        TActorId sender = StartShard(runtime, tableId, table);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        AddColumns(table, 1);
        const ui32 version = 2;
        const ui64 txId = 100;
        AlterSchema(runtime, sender, tableId, table, version, txId);

        const auto versions = ReadSchemaPresetVersions(runtime, TTestTxConfig::TxTablet0);
        UNIT_ASSERT_VALUES_EQUAL(versions.size(), 2);
        UNIT_ASSERT(versions[1].HasDiff());
        // the diff is made against the schema filled on start, so a reboot checks that schema is right
        const auto beforeReboot = ColumnsByVersion(runtime, csControllerGuard);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        UNIT_ASSERT(ColumnsByVersion(runtime, csControllerGuard) == beforeReboot);
    }

    Y_UNIT_TEST(WritesNoSchemaDiffOverHundredChanges) {
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TTestBasicRuntime runtime;
        const ui64 tableId = 1;
        TestTableDescription table;
        TActorId sender = StartShard(runtime, tableId, table);
        AddColumns(table, MoreChangesThanDiffLimit);
        const ui32 version = 2;
        const ui64 txId = 100;
        AlterSchema(runtime, sender, tableId, table, version, txId);

        const auto versions = ReadSchemaPresetVersions(runtime, TTestTxConfig::TxTablet0);
        UNIT_ASSERT_VALUES_EQUAL(versions.size(), 2);
        UNIT_ASSERT(!versions[1].HasDiff());
        UNIT_ASSERT(versions[1].HasSchema());
    }

    Y_UNIT_TEST(LoadsSchemaVersionWithoutDiff) {
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TTestBasicRuntime runtime;
        const ui64 tableId = 1;
        TestTableDescription table;
        TActorId sender = StartShard(runtime, tableId, table);
        AddColumns(table, MoreChangesThanDiffLimit);
        const ui32 version = 2;
        const ui64 txId = 100;
        AlterSchema(runtime, sender, tableId, table, version, txId);

        const auto beforeReboot = ColumnsByVersion(runtime, csControllerGuard);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        UNIT_ASSERT(ColumnsByVersion(runtime, csControllerGuard) == beforeReboot);
    }
}

Y_UNIT_TEST_SUITE(EvWrite) {
    Y_UNIT_TEST(WriteInTransaction) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        const std::vector<ui32> columnsIds = { 1, 2 };
        auto planStep = PrepareTablet(runtime, tableId, schema);
        const auto schemaPlanStep = planStep;
        const ui64 txId = 111;

        NConstruction::IArrayBuilder::TPtr keyColumn =
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
        NConstruction::IArrayBuilder::TPtr column = std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
            "field", NConstruction::TStringPoolFiller(8, 100));

        auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);

        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        YDB_LOG_VERIFY(writer.Write(batch, {1, 2}, txId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        planStep = writer.StartCommit(txId);

        {
            NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 444);
            writer.StartCommitFail(444);
        }
        {
            auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot(schemaPlanStep, txId), schema);
            UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 0);
            PlanWriteTx(runtime, writer.GetSender(), NOlap::TSnapshot(planStep, txId));
        }

        auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot::MaxForPlanStep(planStep), schema);
        UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 2048);
    }

    Y_UNIT_TEST(AbortInTransaction) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        const std::vector<ui32> columnsIds = { 1, 2 };
        auto planStep = PrepareTablet(runtime, tableId, schema);
        const ui64 txId = 111;

        NConstruction::IArrayBuilder::TPtr keyColumn =
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
        NConstruction::IArrayBuilder::TPtr column = std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
            "field", NConstruction::TStringPoolFiller(8, 100));

        auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);
        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        YDB_LOG_VERIFY(writer.Write(batch, {1, 2}, txId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        YDB_LOG_VERIFY(writer.Abort() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        PlanWriteTx(runtime, writer.GetSender(), NOlap::TSnapshot(planStep, txId + 1), false);

        auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot::MaxForPlanStep(planStep), schema);
        UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 0);
    }

    Y_UNIT_TEST(WriteWithSplit) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        auto planStep = PrepareTablet(runtime, tableId, schema);
        const ui64 txId = 111;

        NConstruction::IArrayBuilder::TPtr keyColumn =
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
        NConstruction::IArrayBuilder::TPtr column = std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
            "field", NConstruction::TStringPoolFiller(8, TLimits::GetMaxBlobSize() / 1024));

        auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);
        TString blobData = NArrow::SerializeBatchNoCompression(batch);
        UNIT_ASSERT(blobData.size() > TLimits::GetMaxBlobSize());

        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        YDB_LOG_VERIFY(writer.Write(batch, {1, 2}, txId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        planStep = writer.StartCommit(txId);

        PlanWriteTx(runtime, writer.GetSender(), NOlap::TSnapshot(planStep, txId));

        auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot::MaxForPlanStep(planStep), schema);
        UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 2048);
    }

    std::vector<NArrow::NTest::TTestColumn> RowSizeTestColumns() {
        return { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)), NArrow::NTest::TTestColumn("field1", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("field2", TTypeInfo(NTypeIds::Utf8)) };
    }

    // A row is a key and the lengths of its string values, so a row takes 8 bytes and the sum of the lengths.
    // The values are the same letter repeated, or a random text that does not compress.
    std::shared_ptr<arrow::RecordBatch> MakeRowsBatch(
        const std::vector<NArrow::NTest::TTestColumn>& columns, const std::vector<std::vector<ui64>>& rows, const bool compressible = true) {
        arrow::UInt64Builder keys;
        std::vector<std::unique_ptr<arrow::StringBuilder>> values;
        for (ui32 i = 1; i < columns.size(); ++i) {
            values.emplace_back(std::make_unique<arrow::StringBuilder>());
        }
        for (auto&& row : rows) {
            UNIT_ASSERT_VALUES_EQUAL(row.size(), columns.size());
            UNIT_ASSERT(keys.Append(row[0]).ok());
            for (ui32 i = 1; i < row.size(); ++i) {
                const TString value = compressible ? TString(row[i], 'a') : NUnitTest::RandomString(row[i], row[0] * columns.size() + i);
                UNIT_ASSERT(values[i - 1]->Append(value.data(), value.size()).ok());
            }
        }
        std::vector<std::shared_ptr<arrow::Array>> arrays(columns.size());
        UNIT_ASSERT(keys.Finish(&arrays[0]).ok());
        for (ui32 i = 1; i < columns.size(); ++i) {
            UNIT_ASSERT(values[i - 1]->Finish(&arrays[i]).ok());
        }
        return arrow::RecordBatch::Make(NArrow::MakeArrowSchema(columns), rows.size(), arrays);
    }

    // Sends the batch in one write under the lock 1 and returns the reply of the shard.
    NKikimrDataEvents::TEvWriteResult WriteBatch(TTestBasicRuntime & runtime, TActorId & sender, const ui64 writeId, const ui64 tableId,
        const std::shared_ptr<arrow::RecordBatch>& batch, const std::vector<NArrow::NTest::TTestColumn>& columns,
        const NEvWrite::EModificationType mType) {
        UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, NArrow::SerializeBatchNoCompression(batch), columns, false, nullptr, mType));
        TAutoPtr<IEventHandle> handle;
        auto event = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle);
        UNIT_ASSERT(event);
        return event->Record;
    }

    void CheckWriteCompleted(const NKikimrDataEvents::TEvWriteResult& result) {
        UNIT_ASSERT_VALUES_EQUAL_C(
            NKikimrDataEvents::TEvWriteResult::EStatus_Name(result.GetStatus()), "STATUS_COMPLETED", result.DebugString());
    }

    void CheckWriteRejected(const NKikimrDataEvents::TEvWriteResult& result, const TString& reason) {
        UNIT_ASSERT_VALUES_EQUAL_C(
            NKikimrDataEvents::TEvWriteResult::EStatus_Name(result.GetStatus()), "STATUS_BAD_REQUEST", result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(result.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), reason);
    }

    // Commits the writes of the lock 1 and returns the snapshot to read them.
    NOlap::TSnapshot CommitWrites(TTestBasicRuntime & runtime, TActorId & sender, const ui64 txId) {
        const std::vector<ui64> writeIds;
        const auto planStep = ProposeCommit(runtime, sender, txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);
        return NOlap::TSnapshot(planStep, Max<ui64>());
    }

    // The rows of RowSizeTestColumns in the key order as "key:length of field1+length of field2".
    TString ReadRowSizes(TTestBasicRuntime & runtime, const ui64 tableId, const NOlap::TSnapshot& snapshot) {
        const auto batch = ReadAllAsBatch(runtime, tableId, snapshot, RowSizeTestColumns());
        const auto keys = std::static_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("key"));
        const auto values1 = std::static_pointer_cast<arrow::StringArray>(batch->GetColumnByName("field1"));
        const auto values2 = std::static_pointer_cast<arrow::StringArray>(batch->GetColumnByName("field2"));
        UNIT_ASSERT(keys && values1 && values2);
        std::map<ui64, TString> rows;
        for (i64 i = 0; i < batch->num_rows(); ++i) {
            UNIT_ASSERT(rows.emplace(keys->Value(i),
                                TStringBuilder() << keys->Value(i) << ":" << values1->GetView(i).size() << "+" << values2->GetView(i).size())
                            .second);
        }
        TStringBuilder result;
        for (auto&& [_, row] : rows) {
            result << (result.empty() ? "" : ",") << row;
        }
        return result;
    }

    Y_UNIT_TEST(CheckRowsSize) {
        const auto checkFail = [](const std::shared_ptr<arrow::RecordBatch>& batch, const ui64 limit, const TString& message) {
            const TConclusionStatus status = NOlap::CheckRowsSize(batch, limit);
            UNIT_ASSERT(status.IsFail());
            UNIT_ASSERT_VALUES_EQUAL(status.GetErrorMessage(), message);
        };
        {
            // rows of 108, 1000 and 9 bytes
            const auto batch = MakeRowsBatch(RowSizeTestColumns(), { { 1, 50, 50 }, { 2, 492, 500 }, { 3, 0, 1 } });
            UNIT_ASSERT(NOlap::CheckRowsSize(batch, 1000).IsSuccess());
            UNIT_ASSERT(NOlap::CheckRowsSize(batch, 0).IsSuccess());
            checkFail(batch, 999, "row size of 1000 bytes exceeds the limit of 999 bytes");
            // only the rows of the slice are counted
            UNIT_ASSERT(NOlap::CheckRowsSize(batch->Slice(0, 1), 108).IsSuccess());
            checkFail(batch->Slice(0, 1), 107, "row size of 108 bytes exceeds the limit of 107 bytes");
            UNIT_ASSERT(NOlap::CheckRowsSize(batch->Slice(2, 1), 9).IsSuccess());
            checkFail(batch->Slice(2, 1), 8, "row size of 9 bytes exceeds the limit of 8 bytes");
        }
        {
            // 8 bytes of the key, a byte of the flag, nothing for the null string, 100 bytes with the 8 bytes offset of the large string
            arrow::UInt64Builder keys;
            arrow::BooleanBuilder flags;
            arrow::StringBuilder strings;
            arrow::LargeStringBuilder largeStrings;
            UNIT_ASSERT(keys.Append(1).ok());
            UNIT_ASSERT(flags.Append(true).ok());
            UNIT_ASSERT(strings.AppendNull().ok());
            UNIT_ASSERT(largeStrings.Append(std::string(100, 'a')).ok());
            std::vector<std::shared_ptr<arrow::Array>> arrays(4);
            UNIT_ASSERT(keys.Finish(&arrays[0]).ok());
            UNIT_ASSERT(flags.Finish(&arrays[1]).ok());
            UNIT_ASSERT(strings.Finish(&arrays[2]).ok());
            UNIT_ASSERT(largeStrings.Finish(&arrays[3]).ok());
            const auto schema = arrow::schema({ arrow::field("key", arrow::uint64()), arrow::field("flag", arrow::boolean()),
                arrow::field("string", arrow::utf8()), arrow::field("large", arrow::large_utf8()) });
            const auto batch = arrow::RecordBatch::Make(schema, 1, arrays);
            UNIT_ASSERT(NOlap::CheckRowsSize(batch, 117).IsSuccess());
            checkFail(batch, 116, "row size of 117 bytes exceeds the limit of 116 bytes");
        }
        {
            // a NULL that holds 100 bytes in the buffer: they are written to the blob, so they are counted
            arrow::UInt64Builder keys;
            UNIT_ASSERT(keys.Append(1).ok());
            std::shared_ptr<arrow::Array> keysArray;
            UNIT_ASSERT(keys.Finish(&keysArray).ok());
            const std::vector<i32> offsets = { 0, 100 };
            const ui8 validity = 0;
            const std::shared_ptr<arrow::Array> strings = std::make_shared<arrow::StringArray>(1, arrow::Buffer::Wrap(offsets),
                arrow::Buffer::FromString(std::string(100, 'a')), std::make_shared<arrow::Buffer>(&validity, 1), 1);
            UNIT_ASSERT(strings->IsNull(0));
            const auto schema = arrow::schema({ arrow::field("key", arrow::uint64()), arrow::field("string", arrow::utf8()) });
            const std::vector<std::shared_ptr<arrow::Array>> arrays = { keysArray, strings };
            const auto batch = arrow::RecordBatch::Make(schema, 1, arrays);
            UNIT_ASSERT(NOlap::CheckRowsSize(batch, 108).IsSuccess());
            checkFail(batch, 107, "row size of 108 bytes exceeds the limit of 107 bytes");
        }
    }

    Y_UNIT_TEST(RowSizeLimit) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        runtime.GetAppData().ColumnShardConfig.SetMaxRowSizeBytes(1000);

        const ui64 tableId = 1;
        const auto columns = RowSizeTestColumns();
        Y_UNUSED(PrepareTablet(runtime, tableId, columns));
        TActorId sender = runtime.AllocateEdgeActor();
        ui64 writeId = 0;

        // the row 2 is exactly at the limit
        CheckWriteCompleted(WriteBatch(runtime, sender, ++writeId, tableId,
            MakeRowsBatch(columns, { { 1, 400, 400 }, { 2, 492, 500 }, { 3, 0, 1 } }), columns, NEvWrite::EModificationType::Upsert));
        // one row over the limit rejects the whole write
        CheckWriteRejected(WriteBatch(runtime, sender, ++writeId, tableId, MakeRowsBatch(columns, { { 4, 1, 1 }, { 5, 493, 500 }, { 6, 1, 1 } }),
                               columns, NEvWrite::EModificationType::Upsert), "row size of 1001 bytes exceeds the limit of 1000 bytes");
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 100)), "1:400+400,2:492+500,3:0+1");

        runtime.GetAppData().ColumnShardConfig.SetMaxRowSizeBytes(0);
        CheckWriteCompleted(WriteBatch(runtime, sender, ++writeId, tableId,
            MakeRowsBatch(columns, { { 4, 1, 1 }, { 5, 493, 500 }, { 6, 1, 1 } }), columns, NEvWrite::EModificationType::Upsert));
        UNIT_ASSERT_VALUES_EQUAL(
            ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 101)), "1:400+400,2:492+500,3:0+1,4:1+1,5:493+500,6:1+1");
    }

    Y_UNIT_TEST(RowSizeLimitOnUpdate) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        runtime.GetAppData().ColumnShardConfig.SetMaxRowSizeBytes(1000);

        const ui64 tableId = 1;
        const auto columns = RowSizeTestColumns();
        const std::vector<NArrow::NTest::TTestColumn> updateColumns = { columns[0], columns[2] };
        Y_UNUSED(PrepareTablet(runtime, tableId, columns));
        TActorId sender = runtime.AllocateEdgeActor();
        ui64 writeId = 0;

        CheckWriteCompleted(WriteBatch(
            runtime, sender, ++writeId, tableId, MakeRowsBatch(columns, { { 1, 600, 100 } }), columns, NEvWrite::EModificationType::Insert));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 100)), "1:600+100");

        // 908 bytes with the stored field1
        CheckWriteCompleted(WriteBatch(runtime, sender, ++writeId, tableId, MakeRowsBatch(updateColumns, { { 1, 300 } }), updateColumns,
            NEvWrite::EModificationType::Update));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 101)), "1:600+300");

        // the written part of the row is 508 bytes, with the stored field1 the row is 1108 bytes
        for (auto&& mType : { NEvWrite::EModificationType::Update, NEvWrite::EModificationType::Upsert }) {
            CheckWriteRejected(WriteBatch(runtime, sender, ++writeId, tableId, MakeRowsBatch(updateColumns, { { 1, 500 } }), updateColumns,
                                   mType), "row size of 1108 bytes exceeds the limit of 1000 bytes");
        }
        // the lock is committed, the rejected writes are not in it
        CheckWriteCompleted(WriteBatch(
            runtime, sender, ++writeId, tableId, MakeRowsBatch(columns, { { 2, 10, 10 } }), columns, NEvWrite::EModificationType::Insert));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 102)), "1:600+300,2:10+10");

        // exactly at the limit with the stored field1
        CheckWriteCompleted(WriteBatch(runtime, sender, ++writeId, tableId, MakeRowsBatch(updateColumns, { { 1, 392 } }), updateColumns,
            NEvWrite::EModificationType::Update));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 103)), "1:600+392,2:10+10");

        // a write of the whole row is not added to the stored one
        CheckWriteCompleted(WriteBatch(
            runtime, sender, ++writeId, tableId, MakeRowsBatch(columns, { { 1, 500, 492 } }), columns, NEvWrite::EModificationType::Replace));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 104)), "1:500+492,2:10+10");
    }

    // What the row size limit does not stop: a value that does not fit into a blob even alone. Such a write aborted the shard in the splitter.
    Y_UNIT_TEST(RowOverBlobSize) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        // a blob is under 10 KiB with the settings of this controller
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        runtime.GetAppData().ColumnShardConfig.SetMaxRowSizeBytes(0);

        const ui64 tableId = 1;
        const auto columns = RowSizeTestColumns();
        Y_UNUSED(PrepareTablet(runtime, tableId, columns));
        TActorId sender = runtime.AllocateEdgeActor();
        ui64 writeId = 0;
        const auto write = [&](const std::vector<std::vector<ui64>>& rows) {
            return WriteBatch(
                runtime, sender, ++writeId, tableId, MakeRowsBatch(columns, rows, false), columns, NEvWrite::EModificationType::Upsert);
        };
        const TString reason = "cannot split data for appropriate blobs size";

        // a chunk of one row is not split, the error tells the sizes
        {
            const auto result = write({ { 1, 20000, 1 } });
            CheckWriteRejected(result, reason);
            CheckWriteRejected(result, "in 1 row(s) cannot be split into parts under 10240 bytes");
        }
        // a chunk of two rows is to be split into more parts than it has rows
        CheckWriteRejected(write({ { 1, 20000, 1 }, { 2, 20000, 1 } }), reason);
        // the chunk is split by rows, the part with the row 3 is too big still
        CheckWriteRejected(write({ { 1, 10, 1 }, { 2, 10, 1 }, { 3, 20000, 1 }, { 4, 10, 1 } }), reason);
        // every row fits into a blob of its own
        CheckWriteCompleted(write({ { 5, 6000, 1 }, { 6, 6000, 1 }, { 7, 6000, 1 } }));
        UNIT_ASSERT_VALUES_EQUAL(ReadRowSizes(runtime, tableId, CommitWrites(runtime, sender, 100)), "5:6000+1,6:6000+1,7:6000+1");
    }

    // Writes rows with a value of valueSize bytes each, the row size limit and the blob size are the default ones. The values do not compress.
    NKikimrDataEvents::TEvWriteResult WriteRowsWithDefaultSizeLimit(const ui32 rowsCount, const ui32 valueSize) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csDefaultControllerGuard->SetOverrideBlobSplitSettings(std::nullopt);

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        Y_UNUSED(PrepareTablet(runtime, tableId, schema));
        const ui64 txId = 111;

        NConstruction::IArrayBuilder::TPtr keyColumn =
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
        NConstruction::IArrayBuilder::TPtr column = std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
            "field", NConstruction::TStringPoolFiller(rowsCount, valueSize));

        auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(rowsCount);

        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        return writer.WriteWithResult(batch, { 1, 2 }, txId);
    }

    // Before the limit such a write aborted the shard: no split by rows fits a value of 9 MiB into a blob.
    Y_UNIT_TEST(WriteRowOverDefaultSizeLimit) {
        CheckWriteRejected(WriteRowsWithDefaultSizeLimit(1, 9 * 1024 * 1024), "row size of 9437192 bytes exceeds the limit of 8192000 bytes");
    }

    Y_UNIT_TEST(WriteTwoRowsOverDefaultSizeLimit) {
        CheckWriteRejected(WriteRowsWithDefaultSizeLimit(2, 9 * 1024 * 1024), "row size of 9437192 bytes exceeds the limit of 8192000 bytes");
    }

    // A row at the limit, 8 bytes of the key and the value, fits into a blob with what the serialization adds.
    Y_UNIT_TEST(WriteRowAtDefaultSizeLimit) {
        CheckWriteCompleted(WriteRowsWithDefaultSizeLimit(1, 8192000 - 8));
    }

    Y_UNIT_TEST(WriteTwoRowsAtDefaultSizeLimit) {
        CheckWriteCompleted(WriteRowsWithDefaultSizeLimit(2, 8192000 - 8));
    }

    Y_UNIT_TEST(WriteWithLock) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        const std::vector<ui32> columnIds = { 1, 2 };
        auto planStep = PrepareTablet(runtime, tableId, schema);
        const ui64 txId = 111;

        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        {
            NConstruction::IArrayBuilder::TPtr keyColumn =
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
            NConstruction::IArrayBuilder::TPtr column =
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
                    "field", NConstruction::TStringPoolFiller(8, 100));
            auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);
            YDB_LOG_VERIFY(writer.Write(batch, columnIds, txId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            {
                auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot(planStep, txId), schema);
                UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 0);
            }
        }
        {
            NConstruction::IArrayBuilder::TPtr keyColumn =
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key", 2049);
            NConstruction::IArrayBuilder::TPtr column =
                std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
                    "field", NConstruction::TStringPoolFiller(8, 100));
            auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);
            YDB_LOG_VERIFY(writer.Write(batch, columnIds, txId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

            {
                auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot(planStep, txId), schema);
                UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 0);
            }
        }
        {
            planStep = writer.StartCommit(txId);
            PlanWriteTx(runtime, writer.GetSender(), NOlap::TSnapshot(planStep, txId));
        }

        auto readResult = ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot(planStep, txId), schema);
        UNIT_ASSERT_VALUES_EQUAL(readResult->num_rows(), 2 * 2048);
    }

    Y_UNIT_TEST(UncommittedPortionsAreLoadedOnStart) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        const ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)) };
        Y_UNUSED(PrepareTablet(runtime, tableId, schema));
        const ui64 txId = 111;

        NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, 222);
        YDB_LOG_VERIFY(writer.Write(MakeTestBatch<arrow::UInt64Type>({ "key" }, std::vector<ui64>{ 1, 2, 3 }), { 1 }, txId) ==
                   NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        // a transaction that is not proposed is aborted on start
        Y_UNUSED(writer.StartCommit(txId));

        RebootTablet(runtime, TTestTxConfig::TxTablet0, runtime.AllocateEdgeActor());

        const TColumnShard& shard = *controller->GetTheOnlyShard();
        const auto& index = shard.GetIndexAs<NOlap::TColumnEngineForLogs>();
        const auto uncommittedPortions = shard.GetOperationsManager().GetUncommittedPortionAddresses();
        UNIT_ASSERT(!uncommittedPortions.empty());
        for (const auto& address : uncommittedPortions) {
            const auto portion = index.GetGranuleVerified(address.GetPathId()).GetPortionOptional(address.GetPortionId(), false);
            UNIT_ASSERT_C(portion, address.DebugString());
            UNIT_ASSERT(!portion->IsCommitted());
        }
    }

    Y_UNIT_TEST(WriteIntoReadOnlyTableFails) {
        using namespace NArrow;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        const ui64 dstPathId = 2;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
            NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
        const std::vector<ui32> columnIds = { 1, 2 };

        auto planStep = PrepareTablet(runtime, srcPathId, schema);

        NConstruction::IArrayBuilder::TPtr keyColumn =
            std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TIntSeqFiller<arrow::UInt64Type>>>("key");
        NConstruction::IArrayBuilder::TPtr column = std::make_shared<NConstruction::TSimpleArrayConstructor<NConstruction::TStringPoolFiller>>(
            "field", NConstruction::TStringPoolFiller(8, 100));
        auto batch = NConstruction::TRecordBatchConstructor({ keyColumn, column }).BuildBatch(2048);

        // Sanity check: writing into the source table works before any copy is made.
        {
            const ui64 lockId = 111;
            NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, srcPathId, lockId);
            YDB_LOG_VERIFY(writer.Write(batch, columnIds, lockId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            YDB_LOG_VERIFY(writer.Abort() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        // Create a read-only copy of the source table at dstPathId.
        ui64 schemaTxId = 10;
        {
            const auto copyPlanStep = ProposeSchemaTx(runtime, sender, TTestSchema::CopyTableTxBody(srcPathId, dstPathId, 1), ++schemaTxId);
            PlanSchemaTx(runtime, sender, NOlap::TSnapshot(copyPlanStep, schemaTxId));
            planStep = copyPlanStep;
        }

        // Writing into the read-only destination table must fail with STATUS_BAD_REQUEST
        // and the response must contain a "table is read only" error issue.
        {
            const ui64 lockId = 222;
            TActorId roSender = runtime.AllocateEdgeActor();
            TString blobData = NArrow::SerializeBatchNoCompression(batch);

            auto evWrite = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            evWrite->SetTxId(lockId);
            evWrite->SetLockId(lockId, 1);
            const ui64 payloadIndex = NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite>(*evWrite).AddDataToPayload(std::move(blobData));
            evWrite->AddOperation(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE, { 0, dstPathId, 1 /*schemaVersion*/ }, columnIds,
                payloadIndex, NKikimrDataEvents::FORMAT_ARROW);

            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, roSender, evWrite.release());

            TAutoPtr<NActors::IEventHandle> handle;
            auto event = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle);
            UNIT_ASSERT(event);

            const auto& record = event->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetOrigin(), TTestTxConfig::TxTablet0);
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST,
                NKikimrDataEvents::TEvWriteResult::EStatus_Name(record.GetStatus()));

            const TString issuesText = NYql::IssuesFromMessageAsString(record.GetIssues());
            UNIT_ASSERT_C(issuesText.Contains("table is read only"), "expected 'table is read only' in error issues, got: " << issuesText);
        }

        // The original source table must remain writable.
        {
            const ui64 lockId = 333;
            NTxUT::TShardWriter writer(runtime, TTestTxConfig::TxTablet0, srcPathId, lockId);
            YDB_LOG_VERIFY(writer.Write(batch, columnIds, lockId) == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            YDB_LOG_VERIFY(writer.Abort() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }
    }
}

Y_UNIT_TEST_SUITE(WritingBuffer) {
    const std::vector<NArrow::NTest::TTestColumn> Schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)),
        NArrow::NTest::TTestColumn("field", TTypeInfo(NTypeIds::Utf8)) };
    constexpr ui64 TableId = 1;
    constexpr ui32 Completed = NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;

    void SendImmediateWrite(TTestBasicRuntime & runtime, const TActorId& sender, const std::pair<ui64, ui64> keys, const bool isBulk,
        const TString& database = {}, const TString& pool = {}, const std::optional<ui64> lockId = std::nullopt) {
        auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        auto& operation = write->AddOperation(
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE, TTableId(0, TableId, 1), {}, 0, NKikimrDataEvents::FORMAT_ARROW);
        *operation.MutablePayloadSchema() = NArrow::SerializeSchema(*NArrow::MakeArrowSchema(Schema));
        operation.SetIsBulk(isBulk);
        if (lockId) {
            write->SetLockId(*lockId, 1);
        }
        if (database) {
            write->Record.SetDatabaseId(database);
        }
        if (pool) {
            write->Record.SetPoolId(pool);
        }
        NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> writer(*write);
        writer.AddDataToPayload(MakeTestBlob(keys, Schema));
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, write.release());
    }

    ui32 NoTxWrite(TTestBasicRuntime & runtime, const TActorId& sender, const std::pair<ui64, ui64> keys, const bool isBulk) {
        SendImmediateWrite(runtime, sender, keys, isBulk);
        return WaitWriteResult(runtime, TTestTxConfig::TxTablet0);
    }

    class TFlushCounter {
    public:
        TTestBasicRuntime Runtime;
        TActorId Sender;
        ui32 Flushes = 0;

    private:
        TTestActorRuntimeBase::TEventObserverHolder Observer;
        NKikimr::NYDBTest::TControllers::TGuard<TDefaultTestsController> Controller;

    public:
        TFlushCounter()
            : Controller(NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>())
        {
            TTester::Setup(Runtime);
            Runtime.GetAppData().ColumnShardConfig.SetWritingBufferDurationMs(100);
            // The buffer actor is not a tablet actor, so the default filter drops its scheduled flushes.
            auto previous = Runtime.SetScheduledEventFilter(&TTestActorRuntimeBase::NopFilterFunc);
            Runtime.SetScheduledEventFilter(
                [previous](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event, TDuration delay, TInstant& deadline) {
                    if (event->GetTypeRewrite() == NOlap::NWritingPortions::TEvFlushBuffer::EventType) {
                        deadline = runtime.GetTimeProvider()->Now() + delay;
                        return false;
                    }
                    return previous(runtime, event, delay, deadline);
                });
            Observer = Runtime.AddObserver<NOlap::NWritingPortions::TEvFlushBuffer>([this](auto&) {
                ++Flushes;
            });
            Y_UNUSED(PrepareTablet(Runtime, TableId, Schema));
            Sender = Runtime.AllocateEdgeActor();
        }
    };

    Y_UNIT_TEST(BulkUpsertProcessPerWriteAndPackPerPool) {
        using namespace NConveyorComposite;
        // CreateService changes the process-wide flag, while the distributor belongs to this runtime.
        auto previousProto = NConveyorComposite::NConfig::TConfig::BuildDefaultProto();
        previousProto.SetEnabled(TServiceOperator::IsEnabled());
        auto previousConfig = NConveyorComposite::NConfig::TConfig::BuildFromProto(previousProto);
        UNIT_ASSERT_C(previousConfig.IsSuccess(), previousConfig.GetErrorMessage());
        Y_DEFER {
            TServiceOperator::Register(previousConfig.GetResult());
        };

        TFlushCounter test;
        auto& runtime = test.Runtime;
        runtime.GetAppData().FeatureFlags.SetEnableCompositeConveyorScheduling(false);
        auto proto = NConveyorComposite::NConfig::TConfig::BuildDefaultProto();
        proto.SetEnabled(true);
        for (auto& pool : *proto.MutableWorkerPools()) {
            pool.SetWorkersCount(1);
            pool.ClearDefaultFractionOfThreadsCount();
        }
        auto config = NConveyorComposite::NConfig::TConfig::BuildFromProto(proto);
        UNIT_ASSERT_C(config.IsSuccess(), config.GetErrorMessage());
        const auto distributor =
            runtime.Register(NConveyorComposite::CreateService(config.DetachResult(), MakeIntrusive<NMonitoring::TDynamicCounters>()));
        runtime.RegisterService(TServiceOperator::MakeServiceId(runtime.GetNodeId(0)), distributor);
        runtime.EnableScheduleForActor(distributor, true);

        THashMap<ui64, TString> active;
        THashSet<ui64> processIds;
        THashSet<TString> registeredPools;
        THashMap<TString, ui32> packs;
        auto registrations = runtime.AddObserver<TEvExecution::TEvRegisterProcess>([&](auto& ev) {
            const auto& process = *ev->Get();
            UNIT_ASSERT(process.GetCategory() == ESpecialTaskCategory::Insert);
            UNIT_ASSERT(process.GetSchedulerPool());
            UNIT_ASSERT(!process.GetTxId().has_value());
            UNIT_ASSERT(process.GetInternalProcessId() && processIds.insert(process.GetInternalProcessId()).second);
            const auto& pool = *process.GetSchedulerPool();
            const TString poolKey = pool.DatabaseId + "/" + pool.PoolId;
            registeredPools.insert(poolKey);
            UNIT_ASSERT_VALUES_EQUAL(process.GetScopeId(), poolKey);
            UNIT_ASSERT_VALUES_EQUAL(process.GetCPULimits().GetCPUGroupThreadsLimitDef(0), 1000);
            UNIT_ASSERT(active.emplace(process.GetInternalProcessId(), poolKey).second);
        });
        auto tasks = runtime.AddObserver<TEvExecution::TEvNewTask>([&](auto& ev) {
            const auto& task = *ev->Get();
            if (task.GetCategory() != ESpecialTaskCategory::Insert) {
                return;
            }
            const auto id = task.GetInternalProcessId();
            UNIT_ASSERT(!id || active.contains(id));
            if (task.GetTask()->GetTaskClassIdentifier() == "Write::ConstructBlobs::PackSlices") {
                ++packs[id ? active.at(id) : TString{}];
            }
        });
        auto removals = runtime.AddObserver<TEvExecution::TEvUnregisterProcess>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(active.erase(ev->Get()->GetInternalProcessId()), 1);
        });
        SendImmediateWrite(runtime, test.Sender, { 0, 100 }, true, "db", "A");
        SendImmediateWrite(runtime, test.Sender, { 100, 200 }, true, "db", "B");
        SendImmediateWrite(runtime, test.Sender, { 200, 300 }, true, "db", "A");
        SendImmediateWrite(runtime, test.Sender, { 300, 400 }, true, "other", "A");
        SendImmediateWrite(runtime, test.Sender, { 400, 500 }, true);
        SendImmediateWrite(runtime, test.Sender, { 500, 600 }, true, "", "A");
        SendImmediateWrite(runtime, test.Sender, { 600, 700 }, true, "db", "");
        for (ui32 i = 0; i < 7; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), Completed);
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 1);
        UNIT_ASSERT_VALUES_EQUAL(processIds.size(), 4);
        UNIT_ASSERT(active.empty());
        UNIT_ASSERT_VALUES_EQUAL(packs.size(), 4);
        for (const auto* pool : { "db/A", "db/B", "other/A", "" }) {
            UNIT_ASSERT_VALUES_EQUAL(packs.at(pool), 1);
        }

        // Non-bulk writes use the supplied pool both with and without a lock.
        SendImmediateWrite(runtime, test.Sender, { 700, 800 }, false, "db", "C");
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), Completed);
        UNIT_ASSERT_VALUES_EQUAL(packs.at("db/C"), 1);
        UNIT_ASSERT_VALUES_EQUAL(processIds.size(), 5);

        SendImmediateWrite(runtime, test.Sender, { 800, 900 }, false, "db", "D", 42);
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), Completed);
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(processIds.size(), 6);
        UNIT_ASSERT(active.empty());
        UNIT_ASSERT(registeredPools.contains("db/D"));
        UNIT_ASSERT(!packs.contains("db/D"));
    }

    Y_UNIT_TEST(IdleShardDoesNotFlush) {
        TFlushCounter test;
        test.Runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 0);
    }

    Y_UNIT_TEST(ImmediateWritesDoNotScheduleFlush) {
        TFlushCounter test;
        for (ui64 i = 0; i < 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(NoTxWrite(test.Runtime, test.Sender, { i * 100, (i + 1) * 100 }, /*isBulk=*/false), Completed);
        }
        test.Runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 0);
    }

    Y_UNIT_TEST(BufferedWriteFlushesOnce) {
        TFlushCounter test;
        UNIT_ASSERT_VALUES_EQUAL(NoTxWrite(test.Runtime, test.Sender, { 0, 100 }, /*isBulk=*/true), Completed);
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 1);

        test.Runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 1);

        UNIT_ASSERT_VALUES_EQUAL(NoTxWrite(test.Runtime, test.Sender, { 100, 200 }, /*isBulk=*/true), Completed);
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 2);
    }

    Y_UNIT_TEST(BufferedAndImmediateWritesFlushOnce) {
        TFlushCounter test;
        SendImmediateWrite(test.Runtime, test.Sender, { 0, 100 }, /*isBulk=*/true);
        SendImmediateWrite(test.Runtime, test.Sender, { 100, 200 }, /*isBulk=*/false);
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(test.Runtime, TTestTxConfig::TxTablet0), Completed);
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(test.Runtime, TTestTxConfig::TxTablet0), Completed);
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 1);

        test.Runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(test.Flushes, 1);
    }
}

Y_UNIT_TEST_SUITE(TColumnShardTestReadWrite) {
    Y_UNIT_TEST(Write) {
        TestTableDescription table;
        TestWrite(table);
    }

    Y_UNIT_TEST(WriteStandalone) {
        TestTableDescription table;
        TestWrite(table);
    }

    Y_UNIT_TEST(WriteExoticTypes) {
        TestTableDescription table;
        table.Schema = TTestSchema::YdbExoticSchema();
        TestWrite(table);
    }

    Y_UNIT_TEST(WriteStandaloneExoticTypes) {
        TestTableDescription table;
        table.Schema = TTestSchema::YdbExoticSchema();
        TestWrite(table);
    }

    Y_UNIT_TEST_TWIN(WriteNullKeyCells, AllowNullableKeys) {
        TestWriteNullKeyCells(AllowNullableKeys);
    }

    Y_UNIT_TEST_DUO(WriteOverload, Standalone) {
        TestTableDescription table{ .Standalone = Standalone };
        TestWriteOverload(table);
    }

    Y_UNIT_TEST(ShutdownWithWriteInFlightWhileOverloaded) {
        TestTableDescription table;
        TestShutdownWithWriteInFlightWhileOverloaded(table);
    }

    Y_UNIT_TEST(DatabaseSpaceErrors) {
        using TResult = NKikimrDataEvents::TEvWriteResult;
        using TModification = NEvWrite::EModificationType;
        constexpr ui32 quotaCode = NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED;
        constexpr ui32 storageCode = NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED;

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        auto sender = runtime.AllocateEdgeActor();
        constexpr ui64 tableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn("key", TTypeInfo(NTypeIds::Uint64)) };
        Y_UNUSED(PrepareTablet(runtime, tableId, schema));
        const auto data = MakeTestBlob({ 0, 10 }, schema);
        ui64 writeId = 0;
        const auto write = [&](TModification type = TModification::Upsert) {
            UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, data, schema, false, nullptr, type, 0));
            const auto response = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            return response->Get()->Record;
        };
        const auto notify = [&](bool quota, bool storage, bool separate) {
            auto description = MakeIntrusive<NSchemeCache::TDescribeResult>();
            auto* state = description->MutablePathDescription()->MutableDomainDescription()->MutableDomainState();
            if (quota) {
                state->SetDiskQuotaExceeded(true);
            }
            if (storage) {
                state->SetStorageSpaceExhausted(true);
            }
            if (separate) {
                state->SetSeparateStorageSpaceErrors(true);
            }
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender,
                new TEvTxProxySchemeCache::TEvWatchNotifyUpdated(0, "/dc-1", TPathId(TTester::FAKE_SCHEMESHARD_TABLET_ID, 1), description));
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        };
        const auto checkQuota = [&] {
            const auto result = write();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), TResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED);
            UNIT_ASSERT_VALUES_EQUAL(result.IssuesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues(0).issue_code(), quotaCode);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "Database disk space quota exceeded");
        };
        const auto rebootAfterRollback = [&] {
            // An older binary updates the quota flag without touching the storage flag.
            const auto key = static_cast<ui32>(NColumnShard::Schema::EValueIds::LastNormalizerSequentialId);
            const auto previous = static_cast<ui64>(NOlap::ENormalizerSequentialId::PrepareDeferredPortionLoading);
            UpdateLocalDbTableRow(runtime, TTestTxConfig::TxTablet0, "Value", TStringBuilder() << "'('('Id (Uint32 '" << key << ")))",
                TStringBuilder() << "'('('Digit (Uint64 '" << previous << ")))");
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        };

        notify(true, true, false);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        checkQuota();

        notify(false, true, true);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        const auto storage = write();
        UNIT_ASSERT_VALUES_EQUAL(storage.GetStatus(), TResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED);
        UNIT_ASSERT_VALUES_EQUAL(storage.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetIssues(0).issue_code(), storageCode);
        UNIT_ASSERT_STRING_CONTAINS(storage.GetIssues(0).message(), "Database storage space exhausted");

        const auto checkBoth = [&] {
            const auto both = write();
            UNIT_ASSERT_VALUES_EQUAL(both.GetStatus(), TResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED);
            UNIT_ASSERT_VALUES_EQUAL(both.IssuesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(both.GetIssues(0).issue_code(), quotaCode);
            UNIT_ASSERT_VALUES_EQUAL(both.GetIssues(1).issue_code(), storageCode);
        };
        notify(true, true, true);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        checkBoth();
        {
            auto* repairs = runtime.GetAppData().ColumnShardConfig.MutableRepairs();
            auto* repair = repairs->Add();
            repair->SetClassName(NOlap::TResetSubDomainSpaceReasonsNormalizer::GetClassNameStatic());
            repair->SetDescription("Dry run of the database space reset");
            repair->SetDryRun(true);
            ui32 results = 0;
            const auto observer = runtime.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
                if (TryGetPrivateEvent<NColumnShard::TEvPrivate::TEvNormalizerResult>(ev)) {
                    ++results;
                }
            });
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
            checkBoth();
            UNIT_ASSERT_VALUES_EQUAL(results, 1);
            repairs->RemoveLast();
        }
        UNIT_ASSERT_VALUES_EQUAL(write(TModification::Delete).GetStatus(), TResult::STATUS_COMPLETED);

        rebootAfterRollback();
        checkQuota();

        notify(false, true, true);
        UNIT_ASSERT_VALUES_EQUAL(write().GetStatus(), TResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED);

        rebootAfterRollback();
        UNIT_ASSERT_VALUES_EQUAL(write().GetStatus(), TResult::STATUS_COMPLETED);

        notify(false, true, true);
        UNIT_ASSERT_VALUES_EQUAL(write().GetStatus(), TResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED);
        notify(false, false, false);
        UNIT_ASSERT_VALUES_EQUAL(write().GetStatus(), TResult::STATUS_COMPLETED);

        notify(true, false, false);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        checkQuota();
    }

    // A shard with one standalone table on the given planner; the test sends the schemeshard's TEvCompactTable requests
    // itself, see TColumnShard::Handle(TEvDataShard::TEvCompactTable::TPtr&).
    class TForcedCompactionTest {
    public:
        using TResult = NKikimrTxDataShard::TEvCompactTableResult;
        using EBackground = NKikimr::NYDBTest::ICSController::EBackground;

        // first: the observer and the controller below register with the runtime and must be destroyed before it
        TTestBasicRuntime Runtime;

    private:
        static constexpr ui64 TableId = 1;
        const std::vector<NArrow::NTest::TTestColumn> Pk = TTestSchema::YdbPkSchema();
        std::vector<NArrow::NTest::TTestColumn> Schema = TTestSchema::YdbSchema();   // of the current version
        ui32 SchemaVersion = 1;
        TTestSchema::TTableSpecials Specials;
        ui64 WriteId = 0;
        ui64 TxId = 100;
        TTestActorRuntimeBase::TEventObserverHolder ReplyObserver;

    public:
        NKikimr::NYDBTest::TControllers::TGuard<TDefaultTestsController> Controller;
        TActorId Sender;
        TActorId OtherSender;   // a second requester: tells a replaced held request from a kept one
        // the live portions' schema versions at the shard's last reply (background compaction may go on afterwards)
        std::optional<std::set<ui64>> VersionsOnReply;

        // defaultStorageOnly: no column is kept in another storage, as in a table created by a user. Only then a rewrite
        // may run several tasks at once (TController::GetLimitForAddress).
        explicit TForcedCompactionTest(const TString& planner, const bool defaultStorageOnly = false, const TString& features = "{}")
            : Specials(TTestSchema::TTableSpecials().WithCompactionPlanner(planner, features))
            , Controller(NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>())
        {
            if (defaultStorageOnly) {
                for (auto& column : Schema) {
                    column.SetStorageId("");
                }
            }
            TTester::Setup(Runtime);
            Controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
            Controller->SetOverrideTasksActualizationLag(TDuration::Zero());
            Sender = Runtime.AllocateEdgeActor();
            OtherSender = Runtime.AllocateEdgeActor();
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            Runtime.DispatchEvents(options);
            Y_UNUSED(SetupSchema(Runtime, Sender, TTestSchema::CreateStandaloneTableTxBody(TableId, Schema, Pk, Specials), /*txId=*/10));
            ReplyObserver = Runtime.AddObserver<TEvDataShard::TEvCompactTableResult>([this](TEvDataShard::TEvCompactTableResult::TPtr&) {
                VersionsOnReply = PortionSchemaVersions();
            });
        }

        void DisableBackground(const EBackground id) {
            Controller->DisableBackground(id);
        }

        void EnableBackground(const EBackground id) {
            Controller->EnableBackground(id);
        }

        // a batch of the given key range, written with the current schema
        void WriteBatch(const std::pair<ui64, ui64>& keys) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(Runtime, Sender, WriteId++, TableId, MakeTestBlob(keys, Schema), Schema, true, &writeIds,
                NEvWrite::EModificationType::Upsert, /*lockId=*/1, SchemaVersion));
            const ui64 txId = ++TxId;
            const auto planStep = ProposeCommit(Runtime, Sender, txId, writeIds);
            PlanCommit(Runtime, Sender, planStep, txId);
        }

        // a batch written without a transaction: the shard commits it by itself, with a snapshot of its own choice
        void WriteBatchWithoutTx(const std::pair<ui64, ui64>& keys) {
            UNIT_ASSERT(WriteData(Runtime, Sender, WriteId++, TableId, MakeTestBlob(keys, Schema), Schema, true, nullptr,
                NEvWrite::EModificationType::Upsert, /*lockId=*/0, SchemaVersion));
        }

        // `count` batches of one and the same key range: with tiling++ they intersect until compaction merges them
        void WriteOverlappingBatches(const ui32 count) {
            for (ui32 i = 0; i < count; ++i) {
                WriteBatch({ 0, 75 * 1000 });
            }
            Runtime.SimulateSleep(TDuration::Seconds(3));   // the writes become portions
        }

        // the next schema version: one more column, SCHEME_NEED_ACTUALIZATION off (the portions keep their version)
        void AlterSchema() {
            ++SchemaVersion;
            Schema.emplace_back("extra" + ToString(SchemaVersion), TTypeInfo(NTypeIds::Uint64));
            NKikimrTxColumnShard::TSchemaTxBody tx;
            UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, /*standalone=*/true, SchemaVersion, Schema, Pk, Specials)));
            tx.MutableAlterTable()->MutableSchema()->SetVersion(SchemaVersion);
            tx.MutableAlterTable()->MutableSchema()->MutableOptions()->SetSchemeNeedActualization(false);
            Y_UNUSED(SetupSchema(Runtime, Sender, tx.SerializeAsString(), ++TxId));
        }

        // the schemeshard's request; `cascade` unset leaves the flag out of the message
        void SendCompact(const ui64 forcedCompactionTxId, const std::optional<bool> cascade, const std::optional<TActorId>& from = {}) {
            auto request = std::make_unique<TEvDataShard::TEvCompactTable>(/*ownerId=*/1, TableId);
            request->Record.SetTxId(forcedCompactionTxId);
            if (cascade) {
                request->Record.SetCascade(*cascade);
            }
            Send(request.release(), from);
        }

        void SendCompactWithoutId(const std::optional<TActorId>& from = {}) {
            Send(new TEvDataShard::TEvCompactTable(/*ownerId=*/1, TableId), from);
        }

        // drives the background loop (wakeup = EnqueueBackgroundActivities, sleep = async work) until the shard replies
        TResult::EStatus WaitResult(const std::optional<TActorId>& to = {}) {
            const TActorId requester = to.value_or(Sender);
            TEvDataShard::TEvCompactTableResult::TPtr ev;
            for (ui32 i = 0; i < 120 && !ev; ++i) {
                RunBackground(1);
                ev = GrabReply(requester);
            }
            UNIT_ASSERT_C(ev, "no reply");
            UNIT_ASSERT(VersionsOnReply);
            return ev->Get()->Record.GetStatus();
        }

        // a couple of background rounds without a reply: the request is held (or nobody is waiting)
        void AssertNoReply(const TString& why) {
            RunBackground(2);
            for (const auto& requester : { Sender, OtherSender }) {
                UNIT_ASSERT_C(!GrabReply(requester), why);
            }
        }

        // tiling++: drives the background loop until every portion has settled into the last level
        void WaitSettled() {
            for (ui32 i = 0; i < 120; ++i) {
                bool settled = true;
                for (const auto& [_, granule] : Engine().GetTables()) {
                    settled &= !granule->GetOptimizerPlanner().NeedCompaction();
                }
                if (settled) {
                    return;
                }
                RunBackground(1);
            }
            UNIT_ASSERT_C(false, "the portions did not settle");
        }

        void Reboot() {
            RebootTablet(Runtime, TTestTxConfig::TxTablet0, Sender);
        }

        // EnableCSSchemasCollapsing: drives the background loop until the shard has erased the schema version
        void WaitSchemaVersionCollapsed(const ui64 version) {
            for (ui32 i = 0; i < 30; ++i) {
                if (!Engine().GetVersionedIndex().GetSchemaByVersion().contains(version)) {
                    return;
                }
                RunBackground(1);
            }
            UNIT_ASSERT_C(false, "schema version " << version << " was not collapsed");
        }

        // portions queued for the schema rewrite (counted by the test controller)
        i64 QueuedForActualization() {
            return Controller->GetNeedActualizationCount().Val();
        }

        // live portions by schema version
        std::map<ui64, i64> PortionsByVersion() {
            std::map<ui64, i64> counts;
            for (const auto& [_, granule] : Engine().GetTables()) {
                for (const auto& [_, portion] : granule->GetPortions()) {
                    if (!portion->HasRemoveSnapshot()) {
                        ++counts[portion->GetSchemaVersion()];
                    }
                }
            }
            return counts;
        }

        std::set<ui64> PortionSchemaVersions() {
            std::set<ui64> versions;
            for (const auto& [version, _] : PortionsByVersion()) {
                versions.emplace(version);
            }
            return versions;
        }

        void AssertVersions(const std::set<ui64>& expected) {
            UNIT_ASSERT_EQUAL_C(PortionSchemaVersions(), expected, PortionVersionsString());
        }

        void AssertVersionsOnReply(const std::set<ui64>& expected) {
            UNIT_ASSERT(VersionsOnReply);
            UNIT_ASSERT_EQUAL_C(
                *VersionsOnReply, expected, "on reply: " << JoinSeq(",", *VersionsOnReply) << "; now: " << PortionVersionsString());
        }

    private:
        void Send(TEvDataShard::TEvCompactTable* request, const std::optional<TActorId>& from) {
            VersionsOnReply.reset();
            ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, from.value_or(Sender), request);
        }

        TEvDataShard::TEvCompactTableResult::TPtr GrabReply(const TActorId& requester) {
            return Runtime.GrabEdgeEvent<TEvDataShard::TEvCompactTableResult>(requester, TDuration::MilliSeconds(1));
        }

        void RunBackground(const ui32 rounds) {
            for (ui32 i = 0; i < rounds; ++i) {
                ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, NActors::NewEvent<NColumnShard::TEvPrivate::TEvPeriodicWakeup>(true));
                Runtime.SimulateSleep(TDuration::Seconds(1));
            }
        }

        const NOlap::TColumnEngineForLogs& Engine() {
            return Controller->GetTheOnlyShard()->GetTablesManager().GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
        }

        // "version:count,..." for the assertion messages
        TString PortionVersionsString() {
            TStringBuilder sb;
            for (const auto& [version, count] : PortionsByVersion()) {
                sb << (sb.empty() ? "" : ",") << version << ":" << count;
            }
            return TString(sb);
        }
    };

    Y_UNIT_TEST(CompactionPublishesAfterScanSnapshot) {
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.DisableBackground(TForcedCompactionTest::EBackground::Cleanup);
        t.WriteBatch({ 0, 10 });
        t.WriteBatch({ 0, 10 });
        const auto scanSnapshot = NOlap::TSnapshot::MaxForPlanStep(t.Controller->GetTheOnlyShard()->GetSnapshotOrdering().GetMaxObservedStep());
        const auto visiblePortions = [&](const NOlap::TSnapshot& snapshot) {
            std::set<ui64> ids;
            const auto& tables = t.Controller->GetTheOnlyShard()->GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
            UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1);
            for (const auto& [id, portion] : tables.begin()->second->GetPortions()) {
                if (portion->IsVisible(snapshot)) {
                    ids.insert(id);
                }
            }
            return ids;
        };
        const auto inputs = visiblePortions(scanSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(inputs.size(), 2);

        TBlockEvents<NColumnShard::TEvPrivate::TEvWriteIndex> publication(t.Runtime, [](const auto& ev) {
            return ev->Get()->GetPutStatus() == NKikimrProto::OK &&
                   dynamic_cast<const NOlap::TCompactColumnEngineChanges*>(ev->Get()->IndexChanges.get());
        });
        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.SendCompact(1, false);
        t.Runtime.WaitFor("compaction ready to publish", [&] {
            return !publication.empty();
        }, TDuration::Seconds(10));
        publication.Stop();
        const auto shardId = t.Controller->GetTheOnlyShard()->SelfId();
        auto* shard = dynamic_cast<TColumnShard*>(t.Runtime.FindActor(shardId));
        UNIT_ASSERT(shard);
        UNIT_ASSERT(shard->GetSnapshotOrdering().GetSnapshotForInternalModification(shard->GetProgressTxController()) <= scanSnapshot);
        auto compactTx = std::make_unique<TTxWriteIndex>(shard, publication.front());
        publication.pop_front();

        const auto read = [&] {
            TShardReader reader(t.Runtime, TTestTxConfig::TxTablet0, /*tableId=*/1, scanSnapshot);
            reader.SetReplyColumnIds(TTestSchema::GetColumnIds(TTestSchema::YdbSchema(), { "timestamp" }));
            reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 10);
        };
        read();
        t.Runtime.Send(shardId, t.Sender, new NOlap::NBackground::TEvExecuteGeneralLocalTransaction(std::move(compactTx)));
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        UNIT_ASSERT(visiblePortions(scanSnapshot) == inputs);
        t.Reboot();
        read();
        UNIT_ASSERT(visiblePortions(scanSnapshot) == inputs);
        const auto replacements = visiblePortions({ scanSnapshot.GetPlanStep() + 1, 1 });
        UNIT_ASSERT(!replacements.empty());
        for (const auto id : inputs) {
            UNIT_ASSERT(!replacements.contains(id));
        }
    }

    Y_UNIT_TEST(RestartDoesNotReuseCompactionSnapshotForNoTxWrite) {
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.WriteBatch({ 0, 10 });
        t.WriteBatch({ 0, 10 });
        t.Reboot();

        const auto step = t.Controller->GetTheOnlyShard()->GetSnapshotOrdering().GetMaxObservedStep();
        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.SendCompact(1, false);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        t.Reboot();

        const auto* shard = t.Controller->GetTheOnlyShard();
        const auto next = shard->GetSnapshotOrdering().GetSnapshotForNoTxWrite(shard->GetProgressTxController());
        UNIT_ASSERT_VALUES_EQUAL(next, NOlap::TSnapshot(step + 1, 2));
    }

    Y_UNIT_TEST(ForcedCompactionWaitsForMediatorTime) {
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.WriteOverlappingBatches(2);
        t.AlterSchema();
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(t.Runtime);
        t.Reboot();
        t.Runtime.WaitFor("blocked coordinator reply", [&] {
            return !coordinatorReplies.empty();
        }, TDuration::Seconds(10));

        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.SendCompact(1, true);
        t.AssertNoReply("forced compaction waits for mediator time");
        UNIT_ASSERT_VALUES_EQUAL(t.Controller->GetCompactionStartedCounter().Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(t.Controller->GetTTLStartedCounter().Val(), 0);

        TBlockEvents<NColumnShard::TEvPrivate::TEvPeriodicWakeup> periodicWakeups(t.Runtime);
        coordinatorReplies.Unblock();
        t.Runtime.WaitFor("mediator readiness starts maintenance", [&] {
            return t.Controller->GetCompactionStartedCounter().Val() || t.Controller->GetTTLStartedCounter().Val();
        }, TDuration::Seconds(10));
        periodicWakeups.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        t.AssertVersionsOnReply({ 2 });
    }

    Y_UNIT_TEST(ForcedCompactionWaitsForPortionsToLoad) {
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.WriteOverlappingBatches(2);
        t.Runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetEnabled(true);
        t.Controller->SetPortionBatchesLimit(0);
        t.Reboot();

        t.SendCompact(1, false);
        t.AssertNoReply("unloaded portions can still need compaction");

        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.Controller->SetPortionBatchesLimit(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
    }

    Y_UNIT_TEST(ForcedCompactionColumnStoreRejected) {
        // Forced compaction (ALTER TABLE ... COMPACT) is not supported for tables that belong to a column
        // store: the shard answers NOT_NEEDED even though the request is well-formed.
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);
        }

        const ui64 tableId = 1;
        TestTableDescription table{ .Standalone = false };
        Y_UNUSED(SetupSchema(runtime, sender, tableId, table));

        auto request = std::make_unique<TEvDataShard::TEvCompactTable>(/*ownerId=*/1, tableId);
        request->Record.SetTxId(1);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, request.release());
        auto ev = runtime.GrabEdgeEvent<TEvDataShard::TEvCompactTableResult>(sender);
        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
    }

    Y_UNIT_TEST(ForcedCompactionCascadeRewritesPortionsToCurrentSchema) {
        // A plain request is answered once the planner has nothing to do: tiling++ holds it until compaction has
        // settled every portion into the last level (OK), the other planners answer NOT_NEEDED at once; a request
        // without an operation id is a plain one. Older portions are left alone by a plain request and rewritten by
        // CASCADE (OK once no live portion is older, NOT_NEEDED when there was nothing to rewrite).
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        for (const TString planner : { "tiling++", "lc-buckets" }) {
            TForcedCompactionTest t(planner);
            // the batches stay as written (a compaction would rewrite the merged portions with the current schema)
            t.DisableBackground(EBackground::Compaction);
            t.WriteOverlappingBatches(2);

            t.SendCompactWithoutId();
            if (planner == "tiling++") {
                t.AssertNoReply("held while the portions intersect");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::NOT_NEEDED);
            }

            t.SendCompact(1, false, t.OtherSender);   // an id on top of the id-less operation: another one
            if (planner == "tiling++") {
                t.AssertNoReply("held while the portions intersect");
                t.EnableBackground(EBackground::Compaction);
                UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(t.OtherSender), TResult::OK);
                t.AssertNoReply("the superseded request is not answered");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(t.OtherSender), TResult::NOT_NEEDED);
            }
            t.AssertVersionsOnReply({ 1 });

            t.AlterSchema();   // version 2
            t.SendCompact(2, false);
            UNIT_ASSERT_VALUES_EQUAL_C(t.WaitResult(), TResult::NOT_NEEDED, planner);
            t.AssertVersions({ 1 });
            UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), 0);

            t.SendCompact(3, true);
            UNIT_ASSERT_VALUES_EQUAL_C(t.WaitResult(), TResult::OK, planner);
            t.AssertVersionsOnReply({ 2 });

            t.SendCompact(4, true);
            UNIT_ASSERT_VALUES_EQUAL_C(t.WaitResult(), TResult::NOT_NEEDED, planner);
        }
    }

    Y_UNIT_TEST(ForcedCompactionCascadeRewritesCollapsedVersion) {
        // With EnableCSSchemasCollapsing the shard erases a version whose successor only added nullable columns, and
        // the lookup of that version gives the successor: its portions look current. The rewrite goes by the stored
        // version.
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        TForcedCompactionTest t("lc-buckets");
        t.Runtime.GetAppData().FeatureFlags.SetEnableCSSchemasCollapsing(true);
        t.DisableBackground(EBackground::Compaction);
        t.WriteOverlappingBatches(1);

        t.AlterSchema();   // version 2, version 1 collapses into it
        t.WaitSchemaVersionCollapsed(1);
        t.AssertVersions({ 1 });   // the portion keeps its stored version
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), 0);

        t.SendCompact(1, true);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);
        t.AssertVersionsOnReply({ 2 });

        t.SendCompact(2, true);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::NOT_NEEDED);
    }

    Y_UNIT_TEST(ForcedCompactionCascadeRetryNewOperationRestart) {
        // The schemeshard repeats its request until answered and tells the shards nothing on cancel. A request with the
        // id being served is a retry: it changes nothing. A plain request of another operation turns the rewrite of a
        // cancelled CASCADE off: NOT_NEEDED at once, the superseded request gets no reply. A restart forgets the
        // operation and its rewrite; the retry that follows starts it anew.
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(EBackground::Compaction);
        t.WriteOverlappingBatches(2);
        t.EnableBackground(EBackground::Compaction);
        t.SendCompact(1, false);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);   // settled, every portion at version 1
        t.AlterSchema();   // version 2
        t.DisableBackground(EBackground::TTL);   // the rewrite tasks: the queue stays as it is

        t.SendCompact(2, true);
        t.AssertNoReply("held until the portions are rewritten");
        const i64 queued = t.QueuedForActualization();
        UNIT_ASSERT_VALUES_EQUAL(queued, t.PortionsByVersion().at(1));

        t.SendCompact(2, true);   // a retry
        t.AssertNoReply("a retry is held like the request it repeats");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), queued);

        t.SendCompact(3, false);   // another operation: the CASCADE one has been cancelled on the schemeshard
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::NOT_NEEDED);
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), 0);
        t.AssertNoReply("the superseded request is not answered");
        t.AssertVersions({ 1 });

        t.SendCompact(4, true);
        t.AssertNoReply("held until the portions are rewritten");
        t.Reboot();
        t.EnableBackground(EBackground::TTL);
        t.AssertNoReply("the operation is forgotten with the restart: nothing is rewritten, nobody is answered");
        t.AssertVersions({ 1 });
        t.SendCompact(4, true);   // the schemeshard's retry
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);
        t.AssertVersionsOnReply({ 2 });
    }

    Y_UNIT_TEST(ForcedCompactionRequestWithoutId) {
        // A pre-upgrade schemeshard sends no operation id. Its request is a plain compaction: a new operation when none
        // is being served, a retry of the one being served otherwise (a CASCADE goes on). An id on top of an id-less
        // operation is another operation. The latest request replaces the held one and gets the reply.
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(EBackground::Compaction);
        t.WriteOverlappingBatches(2);

        t.SendCompactWithoutId();   // nothing is being served: a plain operation starts
        t.AssertNoReply("held while the portions intersect");
        t.SendCompactWithoutId(t.OtherSender);   // the operation being served: a retry
        t.AssertNoReply("a retry is held like the request it repeats");
        t.EnableBackground(EBackground::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(t.OtherSender), TResult::OK);
        t.AssertVersionsOnReply({ 1 });
        t.AssertNoReply("the superseded request is not answered");

        t.AlterSchema();   // version 2
        t.DisableBackground(EBackground::TTL);   // the rewrite tasks: the queue stays as it is
        t.SendCompact(1, true);
        t.AssertNoReply("held until the portions are rewritten");
        const i64 queued = t.QueuedForActualization();
        UNIT_ASSERT_VALUES_EQUAL(queued, t.PortionsByVersion().at(1));
        t.SendCompactWithoutId(t.OtherSender);   // on top of the CASCADE being served: its retry, the rewrite goes on
        t.AssertNoReply("a retry is held like the request it repeats");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), queued);
        t.EnableBackground(EBackground::TTL);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(t.OtherSender), TResult::OK);
        t.AssertVersionsOnReply({ 2 });
        t.AssertNoReply("the superseded request is not answered");

        t.AlterSchema();   // version 3
        t.DisableBackground(EBackground::Compaction);
        t.DisableBackground(EBackground::TTL);
        t.WriteOverlappingBatches(2);
        t.SendCompactWithoutId();   // nothing is being served: a plain operation, the version 2 portions are left alone
        t.AssertNoReply("held while the portions intersect");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), 0);
        t.SendCompact(1, true, t.OtherSender);   // the finished operation's id again: not a retry, another operation
        t.AssertNoReply("held until the portions are compacted and rewritten");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), t.PortionsByVersion().at(2));
        t.EnableBackground(EBackground::Compaction);
        t.EnableBackground(EBackground::TTL);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(t.OtherSender), TResult::OK);
        t.AssertVersionsOnReply({ 3 });
        t.AssertNoReply("the superseded request is not answered");
    }

    Y_UNIT_TEST(ForcedCompactionCascadeThresholdIsSchemaAtRequest) {
        // CASCADE queues the portions older than the schema current at the request and rewrites them with the newest
        // schema at the time of the rewrite. A schema change meanwhile neither drops nor extends the queue, and a retry
        // keeps the threshold.
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        TForcedCompactionTest t("tiling++");
        t.DisableBackground(EBackground::Compaction);
        t.WriteOverlappingBatches(2);
        t.EnableBackground(EBackground::Compaction);
        t.SendCompact(1, false);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);   // settled, every portion at version 1

        t.AlterSchema();   // version 2
        t.AlterSchema();   // version 3
        t.WriteBatch({ 100 * 1000, 175 * 1000 });   // another key range, written with schema 3
        t.WaitSettled();   // into the last level, through the accumulator if it was small enough for it
        t.AssertVersions({ 1, 3 });

        t.DisableBackground(EBackground::TTL);
        t.SendCompact(2, true);
        t.AssertNoReply("held until the portions older than schema 3 are rewritten");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), t.PortionsByVersion().at(1));   // only those
        t.AlterSchema();   // version 4
        t.AssertNoReply("still held");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), t.PortionsByVersion().at(1));
        t.SendCompact(2, true);   // a retry after the schema change keeps the threshold at 3 (a new operation would take 4)
        t.AssertNoReply("still held");
        UNIT_ASSERT_VALUES_EQUAL(t.QueuedForActualization(), t.PortionsByVersion().at(1));

        t.EnableBackground(EBackground::TTL);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);
        t.AssertVersionsOnReply({ 3, 4 });

        t.AlterSchema();   // version 5
        t.SendCompact(3, true);   // a new operation: its threshold is the new current schema
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);
        t.AssertVersionsOnReply({ 5 });
    }

    Y_UNIT_TEST(ForcedCompactionCascadeRewritesInSeveralTasks) {
        // A rewrite task takes 999 portions. The portions beyond that go to the next tasks of the same round, and all
        // of the tasks complete.
        using TResult = TForcedCompactionTest::TResult;
        using EBackground = TForcedCompactionTest::EBackground;
        const ui32 portionsCount = 1001;
        TForcedCompactionTest t("lc-buckets", /*defaultStorageOnly=*/true);
        t.DisableBackground(EBackground::Compaction);   // the portions stay as written
        for (ui32 i = 0; i < portionsCount; ++i) {
            t.WriteBatch({ i * 10, i * 10 + 10 });
        }
        t.Runtime.SimulateSleep(TDuration::Seconds(3));   // the writes become portions
        UNIT_ASSERT_EQUAL(t.PortionsByVersion(), (std::map<ui64, i64>{ { 1, portionsCount } }));
        t.AlterSchema();   // version 2

        // the queue sizes seen between the events: every portion leaves the queue in one round
        std::set<i64> queued;
        const auto observer = t.Runtime.AddObserver([&](IEventHandle::TPtr&) {
            queued.emplace(t.QueuedForActualization());
        });
        t.SendCompact(1, true);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TResult::OK);
        t.AssertVersionsOnReply({ 2 });
        UNIT_ASSERT_EQUAL_C(queued, (std::set<i64>{ 0, portionsCount }), JoinSeq(",", queued));
    }

    Y_UNIT_TEST(TilingSCompactsMovesAndSurvivesRestart) {
        // A standalone column table on the tiling-s planner without a delay trigger, so that only a forced
        // compaction (ALTER TABLE ... COMPACT) takes data to the line: it compacts up to the request and stops there.
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csControllerGuard->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);
        }

        const ui64 tableId = 1;
        auto schema = TTestSchema::YdbSchema();
        auto pk = TTestSchema::YdbPkSchema();
        // Height 2 triggers a level task, the settle time is one second, and test portions never count as small. The
        // overload edges stay far away: at an edge the planner reports overload and the shard queues writes until
        // compaction catches up, which with compaction disabled would stall the writes below.
        auto specials = TTestSchema::TTableSpecials().WithCompactionPlanner("tiling-s",
            R"({"trigger_height": 2, "overload_height": 100, "settle_time_seconds": 1, "accumulator_portion_size_limit": 1024,)"
            R"( "delay_trigger_seconds": null})");
        TString txBody = TTestSchema::CreateStandaloneTableTxBody(tableId, schema, pk, specials);
        Y_UNUSED(SetupSchema(runtime, sender, txBody, /*txId=*/10));

        ui64 writeId = 0;
        ui64 txId = 100;
        std::optional<NTxUT::TPlanStep> lastPlanStep;
        const auto writeAndCommit = [&](const TString& data) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId++, tableId, data, schema, true, &writeIds));
            const auto planStep = ProposeCommit(runtime, sender, txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
            ++txId;
            lastPlanStep = planStep;
        };
        const auto rows = [&]() {
            return ReadAllAsBatch(runtime, tableId, NOlap::TSnapshot::MaxForPlanStep(*lastPlanStep), schema)->num_rows();
        };
        // Every wakeup lets the shard start compaction tasks.
        const auto wakeup = [&]() {
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, new NColumnShard::TEvPrivate::TEvPeriodicWakeup(true));
            runtime.SimulateSleep(TDuration::Seconds(1));
        };
        const auto tasksStarted = [&]() {
            return csControllerGuard->GetCompactionStartedCounter().Val();
        };
        // The schemeshard's request carries the id of the forced compaction: the same id again is a retry, another one
        // a new forced compaction. The shard holds the request while there is work for it.
        const auto compactAndWait = [&](const ui64 forcedCompactionTxId) {
            return CompactTable(runtime, sender, tableId, forcedCompactionTxId);
        };
        // The live portions, or those of them that are marked as optimized. Only such a portion may leave for an
        // external tier, and the planner marks the portions of the line: the rest is still to be merged.
        const auto portionsCount = [&](const bool optimizedOnly) {
            ui32 count = 0;
            const auto& tables = csControllerGuard->GetTheOnlyShard()->GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
            for (const auto& [_, granule] : tables) {
                for (const auto& [_, portion] : granule->GetPortions()) {
                    if (!portion->HasRemoveSnapshot() &&
                        (!optimizedOnly || portion->HasRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized))) {
                        ++count;
                    }
                }
            }
            return count;
        };

        // Five overlapping writes form a stack on level 2.
        const TString data = MakeTestBlob({ 0, 75 * 1000 }, schema);
        for (ui32 i = 0; i < 5; ++i) {
            writeAndCommit(data);
        }
        runtime.SimulateSleep(TDuration::Seconds(3));
        const auto rowsBefore = rows();
        UNIT_ASSERT_VALUES_EQUAL(rowsBefore, 75 * 1000);
        // The first write of a new table is the planner's first batch and takes the empty line; the rest intersect it.
        UNIT_ASSERT_GT(portionsCount(false), 1);
        UNIT_ASSERT_VALUES_EQUAL(portionsCount(true), 1);

        // Compaction enabled: the stack is merged and taken to the line, and the request is answered OK once nothing
        // written before it is left outside the line.
        csControllerGuard->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(compactAndWait(1), NKikimrTxDataShard::TEvCompactTableResult::OK);
        UNIT_ASSERT_GE(tasksStarted(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rows(), rowsBefore);
        UNIT_ASSERT_VALUES_EQUAL(portionsCount(true), portionsCount(false));

        // After a restart the planner is rebuilt from the portions: everything is in the line, a new request has
        // nothing to wait for and is answered NOT_NEEDED at once, and the data is intact.
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        UNIT_ASSERT_VALUES_EQUAL(rows(), rowsBefore);
        UNIT_ASSERT_VALUES_EQUAL(compactAndWait(2), NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        // The mark is not stored: the planner puts it again when it is rebuilt.
        UNIT_ASSERT_GT(portionsCount(true), 0);
        UNIT_ASSERT_VALUES_EQUAL(portionsCount(true), portionsCount(false));

        // A fresh portion with a key range of its own waits on level 2: there is no delay trigger, and the request
        // that was answered does not work for it.
        writeAndCommit(MakeTestBlob({ 100 * 1000, 110 * 1000 }, schema));
        const auto startedBeforeMove = tasksStarted();
        for (ui32 i = 0; i < 5; ++i) {
            wakeup();
        }
        UNIT_ASSERT_VALUES_EQUAL(tasksStarted(), startedBeforeMove);
        UNIT_ASSERT_VALUES_EQUAL(portionsCount(true) + 1, portionsCount(false));
        // A new request does: the advance moves the portion into the line by metadata, a task that reads no blobs, and
        // the request is answered after exactly that one task. Its retry finds nothing to do.
        UNIT_ASSERT_VALUES_EQUAL(compactAndWait(3), NKikimrTxDataShard::TEvCompactTableResult::OK);
        UNIT_ASSERT_VALUES_EQUAL(tasksStarted(), startedBeforeMove + 1);
        UNIT_ASSERT_VALUES_EQUAL(compactAndWait(3), NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        UNIT_ASSERT_VALUES_EQUAL(tasksStarted(), startedBeforeMove + 1);
        UNIT_ASSERT_VALUES_EQUAL(rows(), rowsBefore + 10 * 1000);
        // The portion that was moved by metadata is marked as well.
        UNIT_ASSERT_VALUES_EQUAL(portionsCount(true), portionsCount(false));
    }

    Y_UNIT_TEST(TilingSForcedCompactionCoversWritesWithoutTx) {
        // A restarted shard has observed only its last planned step until its mediator time is ready, while the writes
        // without a transaction were committed past that step. The snapshot of a forced compaction that comes at such a
        // moment has to cover them all the same, or the request is answered with the writes left unmerged. Without a
        // delay trigger only the request merges anything; the settle time is one second, and test portions never count
        // as small.
        TForcedCompactionTest t("tiling-s", /*defaultStorageOnly=*/false,
            R"({"settle_time_seconds": 1, "accumulator_portion_size_limit": 1024, "delay_trigger_seconds": null})");
        const auto livePortions = [&] {
            i64 count = 0;
            for (const auto& [_, portions] : t.PortionsByVersion()) {
                count += portions;
            }
            return count;
        };
        // A shard that has just started counts the step it has observed as read to its end, so the writes below are
        // committed at the next one, past the plan step of the schema.
        t.Reboot();
        t.WriteBatchWithoutTx({ 0, 1000 });
        t.WriteBatchWithoutTx({ 0, 1000 });
        t.Runtime.SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(livePortions(), 2);

        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(t.Runtime);
        t.Reboot();
        t.Runtime.WaitFor("blocked coordinator reply", [&] {
            return !coordinatorReplies.empty();
        }, TDuration::Seconds(10));
        {
            const auto& ordering = t.Controller->GetTheOnlyShard()->GetSnapshotOrdering();
            UNIT_ASSERT_GT(ordering.GetMaxCommittedNoTxSnapshot().GetPlanStep(), ordering.GetMaxObservedStep());
        }
        t.SendCompact(1, false);
        t.AssertNoReply("the writes are the request's to merge, and nothing is merged before mediator time is ready");
        UNIT_ASSERT_VALUES_EQUAL(livePortions(), 2);
        coordinatorReplies.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        UNIT_ASSERT_VALUES_EQUAL(livePortions(), 1);
    }

    Y_UNIT_TEST(WriteReadDuplicate) {
        TestWriteReadDup();
    }

    Y_UNIT_TEST(WriteReadModifications) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        const TestTableDescription table = {};
        //

        ui64 writeId = 0;
        ui64 tableId = 1;

        auto ydbSchema = table.Schema;
        auto planStep = SetupSchema(runtime, sender, tableId);

        const auto getTableStats = [&]() {
            NKikimrTableStats::TTableStats stats;
            csDefaultControllerGuard->GetTheOnlyShard()->GetTabletCounters().FillStats(stats);
            return stats;
        };

        constexpr ui32 numRows = 10;
        std::pair<ui64, ui64> portion = { 10, 10 + numRows };
        auto testData = MakeTestBlob(portion, ydbSchema);
        TAutoPtr<IEventHandle> handle;

        ui64 txId = 0;
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Update));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            txIds.insert(txId);
            PlanCommit(runtime, sender, planStep, txIds);

            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(!rb || rb->num_rows() == 0);
        }
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Insert));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            txIds.insert(txId);
            PlanCommit(runtime, sender, planStep, txIds);

            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(CheckOrdered(rb));
            UNIT_ASSERT(DataHas({ rb }, portion, true));
        }
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Upsert));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            txIds.insert(txId);
            PlanCommit(runtime, sender, planStep, txIds);

            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(CheckOrdered(rb));
            UNIT_ASSERT(DataHas({ rb }, portion, true));
        }
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Update));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            txIds.insert(txId);
            PlanCommit(runtime, sender, planStep, txIds);

            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(CheckOrdered(rb));
            UNIT_ASSERT(DataHas({ rb }, portion, true));
        }
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(
                !WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Insert));
        }
        {
            TSet<ui64> txIds;
            std::vector<ui64> writeIds;
            const auto statsBeforeDelete = getTableStats();
            UNIT_ASSERT_VALUES_EQUAL(statsBeforeDelete.GetRowDeletes(), 0);
            UNIT_ASSERT(
                WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Delete));
            // Count delete writes before commit, separately from updates.
            UNIT_ASSERT_VALUES_EQUAL(getTableStats().GetRowDeletes(), numRows);
            UNIT_ASSERT_VALUES_EQUAL(getTableStats().GetRowUpdates(), statsBeforeDelete.GetRowUpdates());
            auto planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            txIds.insert(txId);
            PlanCommit(runtime, sender, planStep, txIds);

            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
            reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            YDB_LOG_VERIFY(!rb || rb->num_rows() == 0,
                {"count", rb->num_rows()});
            UNIT_ASSERT_VALUES_EQUAL(getTableStats().GetRowDeletes(), numRows);
        }
        {
            // Erasing missing keys is still delete work, even if the transaction is later aborted.
            constexpr ui64 lockId = 2;
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(
                runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Delete, lockId));
            UNIT_ASSERT_VALUES_EQUAL(getTableStats().GetRowDeletes(), 2 * numRows);
            TShardWriter writer(runtime, TTestTxConfig::TxTablet0, tableId, lockId);
            UNIT_ASSERT_VALUES_EQUAL(writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(getTableStats().GetRowDeletes(), 2 * numRows);
        }
    }

    Y_UNIT_TEST(UpdateWithOverlappingPortionsNoCompaction) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);
        }

        const TestTableDescription table;
        const ui64 tableId = 1;
        auto ydbSchema = table.Schema;
        auto planStep = SetupSchema(runtime, sender, tableId);

        constexpr ui64 numRows = 1000;
        std::vector<ui64> odds;
        std::vector<ui64> evens;
        odds.reserve(numRows / 2);
        evens.reserve(numRows / 2);
        for (ui64 i = 0; i < numRows; ++i) {
            (i % 2 ? odds : evens).push_back(i);
        }

        ui64 writeId = 0;
        ui64 txId = 100;
        {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, MakeTestBlobValues(odds, ydbSchema), ydbSchema, true, &writeIds));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }
        {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, MakeTestBlobValues(evens, ydbSchema), ydbSchema, true, &writeIds));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }
        runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(csControllerGuard->GetCompactionStartedCounter().Val(), 0);

        {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, MakeTestBlob({ 0, numRows }, ydbSchema), ydbSchema, true, &writeIds,
                NEvWrite::EModificationType::Update));
            planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }

        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, Max<ui64>()));
        reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(DataHas({ rb }, { 0, numRows }, true));
    }

    Y_UNIT_TEST(ScanResumedByCursorDeduplicates) {
        TestScanResumedByCursorDeduplicates("TRIVIAL");
    }

    Y_UNIT_TEST(ScanResumedByCursorDeduplicatesSimpleReader) {
        TestScanResumedByCursorDeduplicates("SIMPLE");
    }

    Y_UNIT_TEST(ScanResumedByCursorWithNullKeyCells) {
        TestScanResumedByCursorWithNullKeyCells("TRIVIAL");
    }

    Y_UNIT_TEST(ScanResumedByCursorWithNullKeyCellsSimpleReader) {
        TestScanResumedByCursorWithNullKeyCells("SIMPLE");
    }

    Y_UNIT_TEST(ScanResumedByCursorWithoutSorting) {
        TestScanResumedByCursorWithoutSorting("TRIVIAL");
    }

    Y_UNIT_TEST(ScanResumedByCursorWithoutSortingSimpleReader) {
        TestScanResumedByCursorWithoutSorting("SIMPLE");
    }

    Y_UNIT_TEST(ScanResumedByCursorOnSimpleReader) {
        TestScanResumedByCursorOnOtherReader("TRIVIAL", "SIMPLE");
    }

    Y_UNIT_TEST(ScanResumedByCursorOnTrivialReader) {
        TestScanResumedByCursorOnOtherReader("SIMPLE", "TRIVIAL");
    }

    Y_UNIT_TEST(SysViewScanResumedByCursorDesc) {
        for (const TString reader : { "SIMPLE", "TRIVIAL" }) {
            TestSysViewScanResumedByCursorDesc(reader);
        }
    }

    Y_UNIT_TEST(DeduplicationInSSATrivialReader) {
        TestDeduplicationInSSA("TRIVIAL");
        TestDictionaryDistinctWithSSADeduplication("TRIVIAL");
    }

    Y_UNIT_TEST(DictionaryDistinctResumedByCursor) {
        TestDictionaryDistinctResumedByCursor("TRIVIAL");
    }

    Y_UNIT_TEST(DictionaryDistinctResumedByCursorSimpleReader) {
        TestDictionaryDistinctResumedByCursor("SIMPLE");
    }

    Y_UNIT_TEST(DictionaryDistinctResumedInsidePortion) {
        TestDictionaryDistinctResumedInsidePortion("TRIVIAL");
    }

    Y_UNIT_TEST(DictionaryDistinctResumedInsidePortionSimpleReader) {
        TestDictionaryDistinctResumedInsidePortion("SIMPLE");
    }

    Y_UNIT_TEST(SysViewLimitDrainsEqualPrefixes) {
        using TStats = NKikimr::NSysView::Schema::PrimaryIndexPortionStats;
        for (const TString reader : { "SIMPLE", "TRIVIAL" }) {
            WithSysViewPortions(reader, [&](TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, ui64 portionsCount) {
                for (const bool reverse : { false, true }) {
                    for (const ui32 limit : { 0u, 3u }) {
                        TShardReader scan(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
                        scan.SetTablePath("/.sys/store_primary_index_portion_stats");
                        scan.SetReverse(reverse);
                        // Equal (PathId, TabletId) prefixes require <= in DrainToLimit; using < returns more than the limit.
                        scan.SetReplyColumnIds({ TStats::PathId::ColumnId, TStats::TabletId::ColumnId });
                        scan.SetLimit(limit);
                        scan.ReadAll();
                        UNIT_ASSERT_C(scan.IsCorrectlyFinished(), reader);
                        UNIT_ASSERT_VALUES_EQUAL_C(
                            scan.GetRecordsCount(), limit ? limit : portionsCount, reader << ", reverse=" << reverse << ", limit=" << limit);
                    }
                }
            });
        }
    }

    Y_UNIT_TEST(SysViewChunksPKPermutation) {
        constexpr ui32 indexId = 1000;
        constexpr ui32 trailingColumnId = indexId + 1;
        using TStats = NSysView::Schema::PrimaryIndexStats;
        for (const TString reader : { "SIMPLE", "TRIVIAL" }) {
            WithSysViewPortions(
                reader,
                [](TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, ui64) {
                    // Two overlapping writes require a real merge, which builds column and index chunks.
                    auto controller = NYDBTest::TControllers::GetControllerAs<TDefaultTestsController>();
                    controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
                    const auto sender = runtime.AllocateEdgeActor();
                    auto compactRequest = std::make_unique<TEvDataShard::TEvCompactTable>(1, tableId);
                    compactRequest->Record.SetTxId(1);
                    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, compactRequest.release());
                    TEvDataShard::TEvCompactTableResult::TPtr compacted;
                    for (ui32 attempt = 0; attempt < 30 && !compacted; ++attempt) {
                        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvPrivate::TEvPeriodicWakeup>(true));
                        runtime.SimulateSleep(TDuration::Seconds(1));
                        compacted = runtime.GrabEdgeEvent<TEvDataShard::TEvCompactTableResult>(sender, TDuration::MilliSeconds(1));
                    }
                    UNIT_ASSERT(compacted);
                    UNIT_ASSERT_VALUES_EQUAL(compacted->Get()->Record.GetStatus(), NKikimrTxDataShard::TEvCompactTableResult::OK);
                    controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
                    const std::vector<ui32> columns = { TStats::PathId::ColumnId, TStats::TabletId::ColumnId, TStats::PortionId::ColumnId,
                        TStats::InternalEntityId::ColumnId, TStats::ChunkIdx::ColumnId, TStats::EntityName::ColumnId };
                    const auto getRows = [](const auto& batch) {
                        std::vector<std::tuple<ui64, ui32, ui64, std::string>> rows;
                        auto portions = std::static_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("PortionId"));
                        auto ids = std::static_pointer_cast<arrow::UInt32Array>(batch->GetColumnByName("InternalEntityId"));
                        auto chunks = std::static_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("ChunkIdx"));
                        auto names = std::static_pointer_cast<arrow::StringArray>(batch->GetColumnByName("EntityName"));
                        for (i64 i = 0; i < batch->num_rows(); ++i) {
                            rows.emplace_back(portions->Value(i), ids->Value(i), chunks->Value(i), names->GetString(i));
                        }
                        return rows;
                    };
                    const auto stored = ReadSysView(runtime, tableId, snapshot, "primary_index_stats", columns, 0);
                    auto expected = getRows(stored);
                    const auto sorted = ReadSysView(runtime, tableId, snapshot, "primary_index_stats", columns, expected.size());
                    const auto actual = getRows(sorted);
                    // The trailing column precedes the lower-ID index in storage: permute keys and names together.
                    UNIT_ASSERT_C(actual != expected, stored->ToString());
                    std::sort(expected.begin(), expected.end());
                    UNIT_ASSERT_C(actual == expected, "stored: " << stored->ToString() << "sorted: " << sorted->ToString());
                }, 2,
                [](auto& schema) {
                    schema.MutableColumns(schema.ColumnsSize() - 1)->SetId(trailingColumnId);
                    auto* index = schema.AddIndexes();
                    index->SetId(indexId);
                    index->SetName("timestamp_min_max");
                    index->SetClassName("MIN_MAX");
                    index->SetStorageId("__LOCAL_METADATA");
                    auto* minMax = index->MutableMinMaxIndex();
                    minMax->SetColumnId(schema.GetColumns(0).GetId());
                    minMax->MutableDataExtractor()->SetClassName("DEFAULT");
                    minMax->MutableDataExtractor()->MutableDefault();
                }, /*overlapPortions=*/true);
        }
    }

    Y_UNIT_TEST(SysViewOptimizerTasksOrder) {
        constexpr ui64 portionsCount = 3;
        using TStats = NSysView::Schema::PrimaryIndexOptimizerStats;
        for (const TString reader : { "SIMPLE", "TRIVIAL" }) {
            WithSysViewPortions(
                reader,
                [](TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, ui64 portionsCount) {
                    const std::vector<ui32> columns = { TStats::PathId::ColumnId, TStats::TabletId::ColumnId, TStats::TaskId::ColumnId,
                        TStats::Start::ColumnId };
                    const auto getRows = [](const auto& batch) {
                        std::vector<std::pair<ui64, std::string>> rows;
                        auto ids = std::static_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("TaskId"));
                        auto starts = std::static_pointer_cast<arrow::StringArray>(batch->GetColumnByName("Start"));
                        for (i64 i = 0; i < batch->num_rows(); ++i) {
                            rows.emplace_back(ids->Value(i), starts->GetString(i));
                        }
                        return rows;
                    };
                    auto expected = getRows(ReadSysView(runtime, tableId, snapshot, "primary_index_optimizer_stats", columns, 0));
                    // Portions were written in descending key order; bucket order therefore differs from TaskId order.
                    UNIT_ASSERT_VALUES_EQUAL(expected.size(), portionsCount);
                    UNIT_ASSERT(!std::is_sorted(expected.begin(), expected.end()));
                    std::sort(expected.begin(), expected.end());
                    const auto actual =
                        getRows(ReadSysView(runtime, tableId, snapshot, "primary_index_optimizer_stats", columns, expected.size()));
                    UNIT_ASSERT(actual == expected);
                }, portionsCount,
                [](auto& schema) {
                    auto* planner = schema.MutableOptions()->MutableCompactionPlannerConstructor();
                    planner->SetClassName("DEPRICATED");
                    planner->MutableLBuckets();
                });
        }
    }

    Y_UNIT_TEST(SysViewDescRangePruning) {
        using TStats = NSysView::Schema::PrimaryIndexPortionStats;
        for (const TString reader : { "SIMPLE", "TRIVIAL" }) {
            WithSysViewPortions(reader, [](TTestBasicRuntime& runtime, ui64 tableId, const NOlap::TSnapshot& snapshot, ui64) {
                constexpr ui64 portionsPerSource = 10;
                constexpr ui64 middleSourceBegin = portionsPerSource;
                constexpr ui64 rangeBegin = middleSourceBegin + 1;
                constexpr ui64 rangeEnd = rangeBegin + 2;
                const std::vector<ui32> columns = { TStats::PathId::ColumnId, TStats::TabletId::ColumnId, TStats::PortionId::ColumnId };
                auto all = ReadSysView(runtime, tableId, snapshot, "primary_index_portion_stats", columns, 0);
                auto ids = std::static_pointer_cast<arrow::UInt64Array>(all->GetColumnByName("PortionId"));
                const ui64 pathId = std::static_pointer_cast<arrow::UInt64Array>(all->GetColumnByName("PathId"))->Value(0);
                const ui64 tabletId = TTestTxConfig::TxTablet0;
                const ui64 from = ids->Value(rangeBegin), to = ids->Value(rangeEnd);
                const std::vector<TCell> lower = { TCell::Make(pathId), TCell::Make(tabletId), TCell::Make(from) };
                const std::vector<TCell> upper = { TCell::Make(pathId), TCell::Make(tabletId), TCell::Make(to) };
                TShardReader scan(runtime, tabletId, tableId, snapshot);
                scan.SetTablePath("/.sys/primary_index_portion_stats");
                scan.SetReplyColumnIds(columns);
                scan.SetReverse(true);
                // The range lies inside the middle source; DESC bounds must be unswapped before pruning.
                scan.AddRange(TSerializedTableRange(lower, true, upper, true));
                scan.ReadAll();
                UNIT_ASSERT(scan.IsCorrectlyFinished());
                // This range prunes sources; row filtering would be a separate scan program.
                UNIT_ASSERT_VALUES_EQUAL(scan.GetRecordsCount(), portionsPerSource);
                UNIT_ASSERT(scan.GetResult()->Equals(*all->Slice(middleSourceBegin, portionsPerSource)));
            });
        }
    }

    Y_UNIT_TEST(WriteRead) {
        TestTableDescription table;
        TestWriteRead(false, table);
    }

    Y_UNIT_TEST(WriteReadStandalone) {
        TestTableDescription table;
        TestWriteRead(false, table);
    }

    Y_UNIT_TEST(WriteReadExoticTypes) {
        TestTableDescription table;
        table.Schema = TTestSchema::YdbExoticSchema();
        TestWriteRead(false, table);
    }

    Y_UNIT_TEST(WriteReadStandaloneExoticTypes) {
        TestTableDescription table;
        table.Schema = TTestSchema::YdbExoticSchema();
        TestWriteRead(false, table);
    }

    Y_UNIT_TEST(RebootWriteRead) {
        TestWriteRead(true);
    }

    Y_UNIT_TEST(RebootWriteReadStandalone) {
        TestTableDescription table;
        TestWriteRead(true, table);
    }

    Y_UNIT_TEST(WriteReadNoCompression) {
        TestWriteRead(true, {}, "none");
    }

    Y_UNIT_TEST(WriteReadZSTD) {
        TestWriteRead(true, {}, "zstd");
    }

    void TestCompactionInGranule(const bool reboot, const NScheme::TTypeId typeId) {
        auto schema = TTestSchema::YdbSchema();
        auto pk = TTestSchema::YdbPkSchema();

        schema[0].SetType(TTypeInfo(typeId));
        pk[0].SetType(TTypeInfo(typeId));
        TestTableDescription table{ .Schema = schema, .Pk = pk };
        TestCompactionInGranuleImpl(reboot, table);
    }

    Y_UNIT_TEST(CompactionInGranule_PKString) {
        TestCompactionInGranule(false, NTypeIds::String);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUtf8) {
        TestCompactionInGranule(false, NTypeIds::Utf8);
    }

    Y_UNIT_TEST(CompactionInGranule_PKTimestamp) {
        TestCompactionInGranule(false, NTypeIds::Timestamp);
    }

    Y_UNIT_TEST(CompactionInGranule_PKInt32) {
        TestCompactionInGranule(false, NTypeIds::Int32);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUInt32) {
        TestCompactionInGranule(false, NTypeIds::Uint32);
    }

    Y_UNIT_TEST(CompactionInGranule_PKInt64) {
        TestCompactionInGranule(false, NTypeIds::Int64);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUInt64) {
        TestCompactionInGranule(false, NTypeIds::Uint64);
    }

    Y_UNIT_TEST(CompactionInGranule_PKDatetime) {
        TestCompactionInGranule(false, NTypeIds::Datetime);
    }

    Y_UNIT_TEST(CompactionInGranule_PKString_Reboot) {
        TestCompactionInGranule(true, NTypeIds::String);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUtf8_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Utf8);
    }

    Y_UNIT_TEST(CompactionInGranule_PKTimestamp_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Timestamp);
    }

    Y_UNIT_TEST(CompactionInGranule_PKInt32_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Int32);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUInt32_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Uint32);
    }

    Y_UNIT_TEST(CompactionInGranule_PKInt64_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Int64);
    }

    Y_UNIT_TEST(CompactionInGranule_PKUInt64_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Uint64);
    }

    Y_UNIT_TEST(CompactionInGranule_PKDatetime_Reboot) {
        TestCompactionInGranule(true, NTypeIds::Datetime);
    }

    Y_UNIT_TEST(ReadWithProgram) {
        TestReadWithProgram();
    }

    Y_UNIT_TEST(ReadWithProgramLike) {
        TestReadWithProgramLike();
    }

    Y_UNIT_TEST(ReadSomePrograms) {
        TestTableDescription table;
        table.Schema = { NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)),
            NArrow::NTest::TTestColumn("resource_id", TTypeInfo(NTypeIds::Utf8)), NArrow::NTest::TTestColumn("uid", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("level", TTypeInfo(NTypeIds::Int32)), NArrow::NTest::TTestColumn("message", TTypeInfo(NTypeIds::Utf8)) };
        table.Pk = { NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)) };

        TestSomePrograms(table);
    }

    Y_UNIT_TEST(ReadWithProgramNoProjection) {
        TestReadWithProgramNoProjection();
    }

    Y_UNIT_TEST_DUO(ReadAggregate, SimpleReader) {
        auto schema = TTestSchema::YdbAllTypesSchema();
        auto testBlob = MakeTestBlob({ 0, 100 }, schema);

        TestReadAggregate(schema, testBlob, false, SimpleReader);
        TestReadAggregate(schema, testBlob, true, SimpleReader);
    }

    Y_UNIT_TEST_DUO(ReadGroupBy, SimpleReader) {
        auto schema = TTestSchema::YdbAllTypesSchema();
        auto testBlob = MakeTestBlob({ 0, 100 }, schema);

        std::vector<int64_t> counts;
        counts.reserve(100);
        for (int i = 0; i < 100; ++i) {
            counts.push_back(1);
        }

        THashSet<NScheme::TTypeId> sameValTypes = { NTypeIds::Yson, NTypeIds::Json, NTypeIds::JsonDocument };

        // TODO: query needs normalization to compare with expected
        TReadAggregateResult resDefault = { 100, {}, {}, counts };
        TReadAggregateResult resFiltered = { 1, {}, {}, { 1 } };
        TReadAggregateResult resGrouped = { 1, {}, {}, { 100 } };

        for (ui32 key = 0; key < schema.size(); ++key) {
            Cerr << "-- group by key: " << key << "\n";

            // the type has the same values in test batch so result would be grouped in one row
            if (sameValTypes.contains(schema[key].GetType().GetTypeId())) {
                TestReadAggregate(schema, testBlob, (key % 2), SimpleReader, { key }, resGrouped, resFiltered);
            } else {
                TestReadAggregate(schema, testBlob, (key % 2), SimpleReader, { key }, resDefault, resFiltered);
            }
        }
        for (ui32 key = 0; key < schema.size() - 1; ++key) {
            Cerr << "-- group by key: " << key << ", " << key + 1 << "\n";
            if (sameValTypes.contains(schema[key].GetType().GetTypeId()) && sameValTypes.contains(schema[key + 1].GetType().GetTypeId())) {
                TestReadAggregate(schema, testBlob, SimpleReader, (key % 2), { key, key + 1 }, resGrouped, resFiltered);
            } else {
                TestReadAggregate(schema, testBlob, SimpleReader, (key % 2), { key, key + 1 }, resDefault, resFiltered);
            }
        }
        for (ui32 key = 0; key < schema.size() - 2; ++key) {
            Cerr << "-- group by key: " << key << ", " << key + 1 << ", " << key + 2 << "\n";
            if (sameValTypes.contains(schema[key].GetType().GetTypeId()) && sameValTypes.contains(schema[key + 1].GetType().GetTypeId()) &&
                sameValTypes.contains(schema[key + 1].GetType().GetTypeId())) {
                TestReadAggregate(schema, testBlob, (key % 2), SimpleReader, { key, key + 1, key + 2 }, resGrouped, resFiltered);
            } else {
                TestReadAggregate(schema, testBlob, (key % 2), SimpleReader, { key, key + 1, key + 2 }, resDefault, resFiltered);
            }
        }
    }

    class TTabletReadPredicateTest {
    private:
        TTestBasicRuntime& Runtime;
        const TPlanStep PlanStep;
        const ui64 TxId;
        const std::vector<NArrow::NTest::TTestColumn> YdbPk;

    public:
        TTabletReadPredicateTest(
            TTestBasicRuntime& runtime, const TPlanStep planStep, const ui64 txId, const std::vector<NArrow::NTest::TTestColumn>& ydbPk)
            : Runtime(runtime)
            , PlanStep(planStep)
            , TxId(txId)
            , YdbPk(ydbPk)
        {
        }

        class TBorder {
        private:
            std::vector<ui32> Border;
            bool Include;

        public:
            TBorder(const std::vector<ui32>& values, const bool include = false)
                : Border(values)
                , Include(include)
            {
            }

            bool GetInclude() const noexcept {
                return Include;
            }

            std::vector<TCell> GetCellVec(
                const std::vector<NArrow::NTest::TTestColumn>& pk, std::vector<TString>& mem, bool trailingNulls = false) const {
                UNIT_ASSERT(Border.size() <= pk.size());
                std::vector<TCell> cells;
                size_t i = 0;
                for (; i < Border.size(); ++i) {
                    cells.push_back(MakeTestCell(pk[i].GetType(), Border[i], mem));
                }
                for (; trailingNulls && i < pk.size(); ++i) {
                    cells.push_back(TCell());
                }
                return cells;
            }
        };

        struct TTestCaseOptions {
            std::optional<TBorder> From;
            std::optional<TBorder> To;
            std::optional<ui32> ExpectedCount;

            TTestCaseOptions() = default;

            TTestCaseOptions& SetFrom(const TBorder& border) {
                From = border;
                return *this;
            }

            TTestCaseOptions& SetTo(const TBorder& border) {
                To = border;
                return *this;
            }

            TTestCaseOptions& SetExpectedCount(ui32 count) {
                ExpectedCount = count;
                return *this;
            }

            TSerializedTableRange MakeRange(const std::vector<NArrow::NTest::TTestColumn>& pk) const {
                std::vector<TString> mem;
                auto cellsFrom = From ? From->GetCellVec(pk, mem, false) : std::vector<TCell>();
                auto cellsTo = To ? To->GetCellVec(pk, mem) : std::vector<TCell>();
                return TSerializedTableRange(TConstArrayRef<TCell>(cellsFrom), (From ? From->GetInclude() : false),
                    TConstArrayRef<TCell>(cellsTo), (To ? To->GetInclude() : false));
            }
        };

        class TTestCase: public TTestCaseOptions, TNonCopyable {
        private:
            const TTabletReadPredicateTest& Owner;
            const TString TestCaseName;

            void Execute() {
                const ui64 tableId = 1;
                std::set<TString> useFields = { "timestamp", "message" };
                {   // read with predicate (FROM)
                    TShardReader reader(Owner.Runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(Owner.PlanStep, Owner.TxId));
                    reader.SetReplyColumnIds(TTestSchema::GetColumnIds(TTestSchema::YdbSchema(), { "timestamp", "message" }));
                    reader.AddRange(MakeRange(Owner.YdbPk));
                    auto rb = reader.ReadAll();
                    UNIT_ASSERT(reader.IsCorrectlyFinished());
                    if (ExpectedCount) {
                        if (*ExpectedCount) {
                            UNIT_ASSERT(CheckOrdered(rb));
                            UNIT_ASSERT(CheckColumns(rb, { "timestamp", "message" }, ExpectedCount));
                        } else {
                            UNIT_ASSERT(!rb || !rb->num_rows());
                        }
                    }
                }
            }

        public:
            TTestCase(TTabletReadPredicateTest& owner, const TString& testCaseName, const TTestCaseOptions& opts = {})
                : TTestCaseOptions(opts)
                , Owner(owner)
                , TestCaseName(testCaseName)
            {
                Cerr << "TEST CASE " << TestCaseName << " START..." << Endl;
            }

            ~TTestCase() {
                try {
                    Execute();
                    Cerr << "TEST CASE " << TestCaseName << " FINISHED" << Endl;
                } catch (...) {
                    Cerr << "TEST CASE " << TestCaseName << " FAILED" << Endl;
                    throw;
                }
            }
        };

        TTestCase Test(const TString& testCaseName, const TTestCaseOptions& options = {}) {
            return TTestCase(*this, testCaseName, options);
        }
    };

    void TestCompactionSplitGranuleImpl(const TestTableDescription& table, const TTestBlobOptions& testBlobOptions = {}) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
        csDefaultControllerGuard->SetSmallSizeDetector(1LLU << 20);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        const ui64 tableId = 1;
        ui64 txId = 100;

        auto planStep = SetupSchema(runtime, sender, tableId, table, "lz4");
        TAutoPtr<IEventHandle> handle;

        bool isStrPk0 = table.Pk[0].GetType() == TTypeInfo(NTypeIds::String) || table.Pk[0].GetType() == TTypeInfo(NTypeIds::Utf8);
        if (isStrPk0) {
            csDefaultControllerGuard->SetOverrideBlobSplitSettings(
                NOlap::NSplitter::TSplitSettings().SetMaxBlobSize(1024 * 1000).SetMinBlobSize(256 * 10));
        } else {
            csDefaultControllerGuard->SetOverrideBlobSplitSettings(
                NOlap::NSplitter::TSplitSettings().SetMaxBlobSize(1024 * 100).SetMinBlobSize(256 * 10));
        }

        // Write different keys: grow on compaction

        static const ui32 triggerPortionSize = 85 * 1000;
        static const ui32 overlapSize = 5 * 1000;

        const ui32 numWrites = 23;
        {
            ui64 writeId = 0;
            for (ui32 i = 0; i < numWrites; ++i, ++writeId, ++txId) {
                ui64 start = i * (triggerPortionSize - overlapSize);
                std::pair<ui64, ui64> triggerPortion = { start, start + triggerPortionSize };
                TString triggerData = MakeTestBlob(triggerPortion, table.Schema, testBlobOptions);
                UNIT_ASSERT(triggerData.size() > NColumnShard::TLimits::MIN_BYTES_TO_INSERT);
                UNIT_ASSERT(triggerData.size() < NColumnShard::TLimits::GetMaxBlobSize());

                std::vector<ui64> writeIds;
                UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, table.Schema, true, &writeIds));

                planStep = ProposeCommit(runtime, sender, txId, writeIds);
                PlanCommit(runtime, sender, planStep, txId);
            }
        }

        // TODO: Move tablet's time to the future with mediator timecast instead
        --txId;

        const ui32 fullNumRows = numWrites * (triggerPortionSize - overlapSize) + overlapSize;

        for (ui32 i = 0; i < 2; ++i) {
            {
                TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep, txId));
                reader.SetReplyColumnIds(table.GetColumnIds({ "timestamp", "message" }));
                auto rb = reader.ReadAll();
                UNIT_ASSERT(reader.IsCorrectlyFinished());
                UNIT_ASSERT(CheckOrdered(rb));

                if (testBlobOptions.SameValueColumns.contains("timestamp")) {
                    UNIT_ASSERT(!testBlobOptions.SameValueColumns.contains("message"));
                    UNIT_ASSERT(DataHas<std::string>({ rb }, { 0, fullNumRows }, true, "message"));
                } else {
                    UNIT_ASSERT(isStrPk0 ? DataHas<std::string>({ rb }, { 0, fullNumRows }, true, "timestamp")
                                         : DataHas({ rb }, { 0, fullNumRows }, true, "timestamp"));
                }
            }
            std::vector<ui32> val0 = { 0 };
            std::vector<ui32> val1 = { 1 };
            std::vector<ui32> val9990 = { 99990 };
            std::vector<ui32> val9999 = { 99999 };
            std::vector<ui32> val1M = { 1000000000 };
            std::vector<ui32> val1M_1 = { 1000000001 };
            std::vector<ui32> valNumRows = { fullNumRows };
            std::vector<ui32> valNumRows_1 = { fullNumRows - 1 };
            std::vector<ui32> valNumRows_2 = { fullNumRows - 2 };

            {
                UNIT_ASSERT(table.Pk.size() >= 2);

                ui32 sameValue = testBlobOptions.SameValue;
                val0 = { sameValue, 0 };
                val1 = { sameValue, 1 };
                val9990 = { sameValue, 99990 };
                val9999 = { sameValue, 99999 };
                val1M = { sameValue, 1000000000 };
                val1M_1 = { sameValue, 1000000001 };
                valNumRows = { sameValue, fullNumRows };
                valNumRows_1 = { sameValue, fullNumRows - 1 };
                valNumRows_2 = { sameValue, fullNumRows - 2 };
            }

            using TBorder = TTabletReadPredicateTest::TBorder;

            TTabletReadPredicateTest testAgent(runtime, planStep, txId, table.Pk);
            testAgent.Test(":1)").SetTo(TBorder(val1, false)).SetExpectedCount(1);
            testAgent.Test(":1]").SetTo(TBorder(val1, true)).SetExpectedCount(2);
            testAgent.Test(":0)").SetTo(TBorder(val0, false)).SetExpectedCount(0);
            testAgent.Test(":0]").SetTo(TBorder(val0, true)).SetExpectedCount(1);

            testAgent.Test("[0:0]").SetFrom(TBorder(val0, true)).SetTo(TBorder(val0, true)).SetExpectedCount(1);
            testAgent.Test("[0:1)").SetFrom(TBorder(val0, true)).SetTo(TBorder(val1, false)).SetExpectedCount(1);
            testAgent.Test("(0:1)").SetFrom(TBorder(val0, false)).SetTo(TBorder(val1, false)).SetExpectedCount(0);
            testAgent.Test("outscope1").SetFrom(TBorder(val1M, true)).SetTo(TBorder(val1M_1, true)).SetExpectedCount(0);
            //            VERIFIED AS INCORRECT INTERVAL (its good)
            //            testAgent.Test("[0-0)").SetFrom(TTabletReadPredicateTest::TBorder(0, true)).SetTo(TBorder(0, false)).SetExpectedCount(0);

            if (isStrPk0) {
                testAgent.Test("(99990:").SetFrom(TBorder(val9990, false)).SetExpectedCount(109);
                testAgent.Test("(99990:99999)").SetFrom(TBorder(val9990, false)).SetTo(TBorder(val9999, false)).SetExpectedCount(98);
                testAgent.Test("(99990:99999]").SetFrom(TBorder(val9990, false)).SetTo(TBorder(val9999, true)).SetExpectedCount(99);
                testAgent.Test("[99990:99999]").SetFrom(TBorder(val9990, true)).SetTo(TBorder(val9999, true)).SetExpectedCount(100);
            } else {
                testAgent.Test("(numRows:").SetFrom(TBorder(valNumRows, false)).SetExpectedCount(0);
                testAgent.Test("(numRows-1:").SetFrom(TBorder(valNumRows_1, false)).SetExpectedCount(0);
                testAgent.Test("(numRows-2:").SetFrom(TBorder(valNumRows_2, false)).SetExpectedCount(1);
                testAgent.Test("[numRows-1:").SetFrom(TBorder(valNumRows_1, true)).SetExpectedCount(1);
            }

            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }
        const TInstant start = TInstant::Now();
        bool success = false;
        while (!success && TInstant::Now() - start < TDuration::Seconds(30)) {   // Get index stats
            ScanIndexStats(runtime, sender, { tableId, 42 }, NOlap::TSnapshot(planStep, txId), 0);
            auto scanInited = runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanInitActor>(handle);
            auto& msg = scanInited->Record;
            auto scanActorId = ActorIdFromProto(msg.GetScanActorId());

            ui64 sumCompactedBytes = 0;
            ui64 sumCompactedRows = 0;
            ui64 sumInsertedBytes = 0;
            ui64 sumInsertedRows = 0;
            while (true) {
                ui32 resultLimit = 1024 * 1024;
                runtime.Send(
                    IEventHandle::Create(scanActorId, sender, NActors::NewEvent<NKqp::TEvKqpCompute::TEvScanDataAck>(resultLimit, 0, 1)));
                auto scan = runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanData>(handle);
                if (scan->Finished) {
                    YDB_LOG_VERIFY(!scan->ArrowBatch || !scan->ArrowBatch->num_rows());
                    break;
                }
                UNIT_ASSERT(scan->ArrowBatch);
                auto batchStats = NArrow::ToBatch(scan->ArrowBatch);
                for (ui32 i = 0; i < batchStats->num_rows(); ++i) {
                    auto paths = batchStats->GetColumnByName("PathId");
                    auto kinds = batchStats->GetColumnByName("Kind");
                    auto rows = batchStats->GetColumnByName("Rows");
                    auto bytes = batchStats->GetColumnByName("ColumnBlobBytes");
                    auto rawBytes = batchStats->GetColumnByName("ColumnRawBytes");
                    auto activities = batchStats->GetColumnByName("Activity");
                    YDB_LOG_VERIFY(activities);

                    const auto pathId = TInternalPathId::FromRawValue(static_cast<arrow::UInt64Array&>(*paths).Value(i));
                    auto kind = static_cast<arrow::StringArray&>(*kinds).Value(i);
                    const TString kindStr(kind.data(), kind.size());
                    ui64 numRows = static_cast<arrow::UInt64Array&>(*rows).Value(i);
                    ui64 numBytes = static_cast<arrow::UInt64Array&>(*bytes).Value(i);
                    ui64 numRawBytes = static_cast<arrow::UInt64Array&>(*rawBytes).Value(i);
                    bool activity = static_cast<arrow::UInt8Array&>(*activities).Value(i);
                    if (!activity) {
                        continue;
                    }
                    Cerr << "[" << __LINE__ << "] " << activity << " " << table.Pk[0].GetType().GetTypeId() << " " << pathId << " " << kindStr
                         << " " << numRows << " " << numBytes << " " << numRawBytes << "\n";

                    if (pathId.GetRawValue() == tableId) {
                        if (kindStr == ::ToString(NOlap::NPortion::EProduced::COMPACTED) ||
                            kindStr == ::ToString(NOlap::NPortion::EProduced::SPLIT_COMPACTED) || numBytes > (4LLU << 20)) {
                            sumCompactedBytes += numBytes;
                            sumCompactedRows += numRows;
                            //UNIT_ASSERT(numRawBytes > numBytes);
                        } else if (kindStr == ::ToString(NOlap::NPortion::EProduced::INSERTED)) {
                            sumInsertedBytes += numBytes;
                            sumInsertedRows += numRows;
                            //UNIT_ASSERT(numRawBytes > numBytes);
                        }
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(numRows, 0);
                        UNIT_ASSERT_VALUES_EQUAL(numBytes, 0);
                        UNIT_ASSERT_VALUES_EQUAL(numRawBytes, 0);
                    }
                }
            }
            Cerr << "compacted=" << sumCompactedRows << ";inserted=" << sumInsertedRows << ";expected=" << fullNumRows << ";" << Endl;
            if (sumCompactedRows && sumInsertedRows + sumCompactedRows >= fullNumRows) {
                success = true;
                RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
                UNIT_ASSERT(sumCompactedRows < sumCompactedBytes);
                UNIT_ASSERT(sumInsertedRows <= sumInsertedBytes);
            } else {
                Wakeup(runtime, sender, TTestTxConfig::TxTablet0);
            }
        }
        YDB_LOG_VERIFY(success);
    }

    void TestCompactionSplitGranule(const TTypeId typeId) {
        auto schema = TTestSchema::YdbSchema();
        auto pk = TTestSchema::YdbPkSchema();
        TTestBlobOptions opts;
        opts.SameValueColumns.emplace(pk[0].GetName());

        schema[0].SetType(TTypeInfo(typeId));
        pk[0].SetType(TTypeInfo(typeId));
        schema[1].SetType(TTypeInfo(typeId));
        pk[1].SetType(TTypeInfo(typeId));
        TestTableDescription table{ .Schema = schema, .Pk = pk };
        TestCompactionSplitGranuleImpl(table, opts);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKTimestamp) {
        TestCompactionSplitGranule(NTypeIds::Timestamp);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKInt32) {
        TestCompactionSplitGranule(NTypeIds::Int32);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKUInt32) {
        TestCompactionSplitGranule(NTypeIds::Uint32);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKInt64) {
        TestCompactionSplitGranule(NTypeIds::Int64);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKUInt64) {
        TestCompactionSplitGranule(NTypeIds::Uint64);
    }

    Y_UNIT_TEST(CompactionSplitGranule_PKDatetime) {
        TestCompactionSplitGranule(NTypeIds::Datetime);
    }

    Y_UNIT_TEST(CompactionSplitGranuleStrKey_PKString) {
        TestCompactionSplitGranule(NTypeIds::String);
    }

    Y_UNIT_TEST(CompactionSplitGranuleStrKey_PKUtf8) {
        TestCompactionSplitGranule(NTypeIds::Utf8);
    }

    Y_UNIT_TEST(ReadStale) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csDefaultControllerGuard->SetOverrideMaxReadStaleness(TDuration::Minutes(5));

        TActorId sender = runtime.AllocateEdgeActor();

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        ui64 tableId = 1;
        ui64 txId = 100;

        auto ydbSchema = TTestSchema::YdbSchema();
        auto planStep = SetupSchema(runtime, sender, tableId);
        TAutoPtr<IEventHandle> handle;

        // Write some test data to advance the time
        {
            std::pair<ui64, ui64> triggerPortion = { 1, 1000 };
            TString triggerData = MakeTestBlob(triggerPortion, ydbSchema);

            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));

            planStep = ProposeCommit(runtime, sender, txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }

        TDuration staleness = TDuration::Minutes(6);

        // Try to scan snapshot that is too old
        {
            {
                auto request = std::make_unique<TEvDataShard::TEvKqpScan>();
                request->Record.SetTxId(Max<ui64>());
                request->Record.SetScanId(1);
                request->Record.SetLocalPathId(tableId);
                request->Record.SetTablePath("test_olap_table");
                request->Record.MutableSnapshot()->SetStep(planStep.Val() - staleness.MilliSeconds());
                request->Record.MutableSnapshot()->SetTxId(Max<ui64>());

                ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, request.release());
            }

            auto event = runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(handle);
            UNIT_ASSERT(event);

            auto& response = event->Record;
            // Cerr << response << Endl;
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(response.IssuesSize(), 1);
            UNIT_ASSERT_STRING_CONTAINS(
                response.GetIssues(0).message(), TStringBuilder() << "Snapshot too old: {" << planStep - staleness.MilliSeconds() << ":max}");
        }

        // Try to read snapshot that is too old
        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep - staleness.MilliSeconds(), Max<ui64>()));
            reader.SetReplyColumnIds(TTestSchema::GetColumnIds(ydbSchema, { "timestamp", "message" }));
            reader.ReadAll();
            UNIT_ASSERT(reader.IsError());
        }
    }

    template <typename Controller>
    void TestCompactionGC() {
        TTestBasicRuntime runtime;
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<Controller>();
        csDefaultControllerGuard->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csDefaultControllerGuard->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        TTester::Setup(runtime);
        runtime.GetAppData(0).FeatureFlags.SetEnableSnapshotsLocking(true);
        runtime.GetAppData(0).ColumnShardConfig.SetDefaultCompactionPreset("tiling");

        runtime.SetLogPriority(NKikimrServices::BLOB_CACHE, NActors::NLog::PRI_INFO);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        ui64 tableId = 1;

        auto ydbSchema = TTestSchema::YdbSchema();
        auto planStep = SetupSchema(runtime, sender, tableId);
        TAutoPtr<IEventHandle> handle;

        bool blockReadFinished = true;
        THashSet<ui64> inFlightReads;
        ui64 addedPortions = 0;
        THashSet<ui64> oldPortions;
        THashSet<ui64> deletedPortions;
        THashSet<TString> deletedBlobs;
        THashSet<TString> delayedBlobs;
        ui64 compactionsHappened = 0;
        ui64 cleanupsHappened = 0;

        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (auto* msg = TryGetPrivateEvent<NColumnShard::TEvPrivate::TEvReadFinished>(ev)) {
                Cerr << (TStringBuilder() << "EvReadFinished " << msg->RequestCookie << Endl);
                inFlightReads.insert(msg->RequestCookie);
                if (blockReadFinished) {
                    return true;
                }
            } else if (auto* msg = TryGetPrivateEvent<NColumnShard::TEvPrivate::TEvWriteIndex>(ev)) {
                // Cerr <<  "EvWriteIndex" << Endl << *msg->IndexChanges << Endl;

                if (auto append = dynamic_pointer_cast<NOlap::TChangesWithAppend>(msg->IndexChanges)) {
                    Y_ABORT_UNLESS(append->GetAppendedPortions().size());
                    TStringBuilder sb;
                    sb << "Added portions:";
                    for (const auto& portion : append->GetAppendedPortions()) {
                        Y_UNUSED(portion);
                        ++addedPortions;
                        sb << " " << addedPortions;
                    }
                    sb << Endl;
                    Cerr << sb;
                }
                if (auto compact = dynamic_pointer_cast<NOlap::TCompactColumnEngineChanges>(msg->IndexChanges)) {
                    Y_ABORT_UNLESS(compact->GetSwitchedPortions().size());
                    ++compactionsHappened;
                    TStringBuilder sb;
                    sb << "Compaction old portions:";
                    std::optional<TInternalPathId> srcPathId;
                    for (const auto& portionInfo : compact->GetSwitchedPortions()) {
                        const TInternalPathId pathId = portionInfo->GetPathId();
                        UNIT_ASSERT(!srcPathId || *srcPathId == pathId);
                        srcPathId = pathId;
                        oldPortions.insert(portionInfo->GetPortionId());
                        sb << portionInfo->GetPortionId() << ",";
                    }
                    sb << Endl;
                    Cerr << sb;
                }
                if (auto cleanup = dynamic_pointer_cast<NOlap::TCleanupPortionsColumnEngineChanges>(msg->IndexChanges)) {
                    Y_ABORT_UNLESS(cleanup->GetPortionsToDrop().size());
                    ++cleanupsHappened;
                    TStringBuilder sb;
                    sb << "Cleanup old portions:";
                    for (const auto& portion : cleanup->GetPortionsToDrop()) {
                        if (portion->IsAborted()) {
                            continue;
                        }
                        sb << " " << portion->GetPortionId();
                        deletedPortions.insert(portion->GetPortionId());
                    }
                    sb << Endl;
                    Cerr << sb;
                }
            } else if (auto* msg = TryGetPrivateEvent<NActors::NLog::TEvLog>(ev)) {
                {
                    const std::vector<TString> prefixes = { "Delay Delete Blob " };
                    for (TString prefix : prefixes) {
                        size_t pos = msg->Line.find(prefix);
                        if (pos != TString::npos) {
                            TString blobId = msg->Line.substr(pos + prefix.size());
                            Cerr << (TStringBuilder() << "Delayed delete: " << blobId << Endl);
                            delayedBlobs.insert(blobId);
                            break;
                        }
                    }
                }
            } else if (auto* msg = TryGetPrivateEvent<NKikimr::TEvBlobStorage::TEvCollectGarbage>(ev)) {
                // Extract and save all DoNotKeep blobIds
                TStringBuilder sb;
                sb << "GC for channel " << msg->Channel;
                if (msg->DoNotKeep) {
                    sb << " deletes blobs: " << JoinStrings(msg->DoNotKeep->begin(), msg->DoNotKeep->end(), " ");
                    for (const auto& blobId : *msg->DoNotKeep) {
                        deletedBlobs.insert(blobId.ToString());
                        delayedBlobs.erase(NOlap::TUnifiedBlobId(0, blobId).ToStringNew());
                    }
                }
                sb << Endl;
                Cerr << sb;
            }
            return false;
        };
        runtime.SetEventFilter(captureEvents);

        // Write different keys: grow on compaction

        static const ui32 triggerPortionSize = 75 * 1000;
        std::pair<ui64, ui64> triggerPortion = { 0, triggerPortionSize };
        TString triggerData = MakeTestBlob(triggerPortion, ydbSchema);
        UNIT_ASSERT(triggerData.size() > NColumnShard::TLimits::MIN_BYTES_TO_INSERT);
        UNIT_ASSERT(triggerData.size() < NColumnShard::TLimits::GetMaxBlobSize());

        ui64 txId = 1000;

        // a restart between a write and its propose aborts the write; redo it under a new lock, as KQP does
        const auto writeAndCommit = [&](const TString& data) {
            while (true) {
                const ui64 lockId = writeId + 1;
                std::vector<ui64> writeIds;
                UNIT_ASSERT(
                    WriteData(runtime, sender, writeId, tableId, data, ydbSchema, true, &writeIds, NEvWrite::EModificationType::Upsert, lockId));
                if (const auto proposed = TryProposeCommit(runtime, sender, txId, writeIds, lockId)) {
                    planStep = *proposed;
                    PlanCommit(runtime, sender, planStep, txId);
                    return;
                }
                ++writeId;
            }
        };

        // Overwrite the same data multiple times to produce multiple portions at different timestamps
        ui32 numWrites = 14;
        for (ui32 i = 0; i < numWrites; ++i, ++writeId, ++txId) {
            writeAndCommit(triggerData);
        }

        // Do a small write that is not indexed so that we will get a committed blob in read request
        {
            TString smallData = MakeTestBlob({ 0, 2 }, ydbSchema);
            UNIT_ASSERT(smallData.size() < 100 * 1024);
            writeAndCommit(smallData);
            ++writeId;
            ++txId;
        }

        --txId;
        Cerr << compactionsHappened << Endl;
        //        UNIT_ASSERT_GE(compactionsHappened, 3); // we catch it three times per action

        ui64 previousCompactionsHappened = compactionsHappened;
        ui64 previousCleanupsHappened = cleanupsHappened;

        // Send a request that reads the latest version
        // This request is expected to read at least 1 committed blob and several index portions
        // These committed blob and portions must not be deleted by the BlobManager until the read request finishes
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(planStep - 1, Max<ui64>()));
        reader.SetReplyColumnIds(TTestSchema::GetColumnIds(ydbSchema, { "timestamp", "message" }));
        auto rb = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(CheckOrdered(rb));
        UNIT_ASSERT(reader.GetIterationsCount() < 10);

        // We captured EvReadFinished event and dropped is so the columnshard still thinks that
        // read request is in progress and keeps the portions

        // Advance the time in order to trigger GC
        numWrites = 10;
        for (ui32 i = 0; i < numWrites; ++i, ++writeId, ++txId) {
            writeAndCommit(triggerData);
        }
        { ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<NColumnShard::TEvPrivate::TEvPingSnapshotsUsage>()); }

        Cerr << "Compactions happened: " << csDefaultControllerGuard->GetCompactionStartedCounter().Val() << Endl;
        Cerr << "Cleanups happened: " << csDefaultControllerGuard->GetCleaningStartedCounter().Val() << Endl;
        Cerr << "Old portions: " << JoinStrings(oldPortions.begin(), oldPortions.end(), " ") << Endl;
        Cerr << "Cleaned up portions: " << JoinStrings(deletedPortions.begin(), deletedPortions.end(), " ") << Endl;
        Cerr << "delayedBlobs: " << JoinStrings(delayedBlobs.begin(), delayedBlobs.end(), " ") << Endl;

        // Check that GC happened but it didn't collect some old portions
        UNIT_ASSERT_GT(compactionsHappened, previousCompactionsHappened);
        UNIT_ASSERT_EQUAL(cleanupsHappened, 0);
        UNIT_ASSERT_GT_C(oldPortions.size(), deletedPortions.size(), "Some old portions must not be deleted because the are in use by read");
        //UNIT_ASSERT_GT_C(delayedBlobs.size(), 0, "Read request is expected to have at least one committed blob, which deletion must be delayed");
        previousCompactionsHappened = compactionsHappened;
        previousCleanupsHappened = cleanupsHappened;

        // Send EvReadFinished to release kept portions
        blockReadFinished = false;
        UNIT_ASSERT_VALUES_EQUAL(inFlightReads.size(), 1);
        {
            ForwardToTablet(
                runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<NColumnShard::TEvPrivate::TEvReadFinished>(*inFlightReads.begin()));
        }

        // Advance the time and trigger some more cleanups withno compactions
        csDefaultControllerGuard->SetOverrideUsedSnapshotLivetime(
            csDefaultControllerGuard->GetMaxReadStalenessInMem() - TDuration::MilliSeconds(1));
        csDefaultControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        { ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<NColumnShard::TEvPrivate::TEvPingSnapshotsUsage>()); }
        for (ui32 i = 0; i < numWrites; ++i, ++writeId, ++txId) {
            writeAndCommit(triggerData);
        }
        //        UNIT_ASSERT_EQUAL(cleanupsHappened, 0);
        csDefaultControllerGuard->SetOverrideStalenessLivetimePing(TDuration::Zero());
        csDefaultControllerGuard->SetOverrideUsedSnapshotLivetime(TDuration::Zero());
        { ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<NColumnShard::TEvPrivate::TEvPingSnapshotsUsage>()); }
        for (ui32 i = 0; i < numWrites; ++i, ++writeId, ++txId) {
            writeAndCommit(triggerData);
        }
        YDB_LOG_VERIFY(csDefaultControllerGuard->GetRequestTracingSnapshotsSave().Val() == 1);
        YDB_LOG_VERIFY(csDefaultControllerGuard->GetRequestTracingSnapshotsRemove().Val() == 1);
        // With the registry guard (delay = 1+1+1+10 = 13s per phase), cleanup requires two
        // plan-step advances of 13s each (phase-1 marking, then phase-2 deletion). In this test
        // runtime plan step follows simulated time, so advance it explicitly to avoid relying on
        // wall-clock processing speed of writes.
        for (ui32 i = 0; i < 60 && deletedPortions.size() < oldPortions.size(); ++i, ++writeId, ++txId) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));
            planStep = ProposeCommit(runtime, sender, txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }
        csDefaultControllerGuard->WaitCleaning(TDuration::Seconds(5), &runtime);
        Cerr << "Compactions happened: " << csDefaultControllerGuard->GetCompactionStartedCounter().Val() << Endl;
        Cerr << "Cleanups happened: " << csDefaultControllerGuard->GetCleaningStartedCounter().Val() << Endl;
        Cerr << "Old portions: " << JoinStrings(oldPortions.begin(), oldPortions.end(), " ") << Endl;
        Cerr << "Cleaned up portions: " << JoinStrings(deletedPortions.begin(), deletedPortions.end(), " ") << Endl;

        // Check that previously kept portions are collected
        UNIT_ASSERT_GE(compactionsHappened, previousCompactionsHappened);
        UNIT_ASSERT_GT(cleanupsHappened, previousCleanupsHappened);
        UNIT_ASSERT_VALUES_EQUAL_C(oldPortions.size(), deletedPortions.size(), "All old portions must be deleted after read has finished");

        // Compaction cleanup removes physical rows without deleting logical rows.
        const auto& counters = csDefaultControllerGuard->GetTheOnlyShard()->GetTabletCounters();
        UNIT_ASSERT_GT(counters.GetValue(COUNTER_ROWS_ERASED), 0);
        NKikimrTableStats::TTableStats stats;
        counters.FillStats(stats);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetRowDeletes(), 0);
    }

    void TestCleanupSnapshotPersistenceAfterReboot() {
        TTestBasicRuntime runtime;
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csDefaultControllerGuard->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csDefaultControllerGuard->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        TTester::Setup(runtime);
        runtime.GetAppData(0).FeatureFlags.SetEnableSnapshotsLocking(true);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        ui64 tableId = 1;
        ui64 txId = 1000;
        auto ydbSchema = TTestSchema::YdbSchema();
        const auto schemaSnapshotPlanStep = SetupSchema(runtime, sender, tableId);

        ui64 cleanupDropsHappened = 0;
        runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (auto* msg = TryGetPrivateEvent<NColumnShard::TEvPrivate::TEvWriteIndex>(ev)) {
                if (auto cleanup = dynamic_pointer_cast<NOlap::TCleanupPortionsColumnEngineChanges>(msg->IndexChanges)) {
                    if (!cleanup->GetPortionsToDrop().empty()) {
                        ++cleanupDropsHappened;
                    }
                }
            }
            return false;
        });

        const TString triggerData = MakeTestBlob({ 0, 75 * 1000 }, ydbSchema);
        auto planStep = schemaSnapshotPlanStep;

        // Produce multiple versions of the same data to create removable portions.
        for (ui32 i = 0; i < 20; ++i, ++writeId, ++txId) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));
            planStep = ProposeCommit(runtime, sender, txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }

        // Cleanup with registry guard needs enough logical-time advancement for mark+delete phases.
        for (ui32 i = 0; i < 80 && cleanupDropsHappened == 0; ++i, ++writeId, ++txId) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));
            planStep = ProposeCommit(runtime, sender, txId, writeIds);
            PlanCommit(runtime, sender, planStep, txId);
        }
        UNIT_ASSERT_GT(cleanupDropsHappened, 0);

        // Make service delay very large; after reboot this would allow very old snapshots unless
        // persisted cleanup watermark is restored and applied.
        auto& longTxConfig = runtime.GetAppData(0).LongTxServiceConfig;
        longTxConfig.SetLocalSnapshotPromotionTimeSeconds(24 * 60 * 60);
        longTxConfig.SetSnapshotsExchangeIntervalSeconds(24 * 60 * 60);
        longTxConfig.SetSnapshotsRegistryUpdateIntervalSeconds(24 * 60 * 60);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);

        TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, NOlap::TSnapshot(schemaSnapshotPlanStep, Max<ui64>()));
        reader.SetReplyColumnIds(TTestSchema::GetColumnIds(ydbSchema, { "timestamp", "message" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsError());
    }

    Y_UNIT_TEST(CompactionGC) {
        TestCompactionGC<TDefaultTestsController>();
    }

    Y_UNIT_TEST(CompactionGCFailingBs) {
        TestCompactionGC<NOlap::TFailingBSController>();
    }

    Y_UNIT_TEST(CleanupSnapshotPersistenceAfterReboot) {
        TestCleanupSnapshotPersistenceAfterReboot();
    }

    Y_UNIT_TEST(CleanupRetriesAbortedBatch) {
        TForcedCompactionTest t("tiling++");
        t.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        t.Controller->SetOverrideMaxReadStaleness(TDuration::Zero());
        t.DisableBackground(TForcedCompactionTest::EBackground::Cleanup);
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.WriteBatch({ 0, 10 });
        t.WriteBatch({ 0, 10 });
        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.SendCompact(1, false);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);

        const auto* shard = t.Controller->GetTheOnlyShard();
        const auto& granule = *shard->GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables().begin()->second;
        TBlockEvents<TEvPrivate::TEvWriteIndex> cleanup(t.Runtime, [](const auto& ev) {
            return dynamic_cast<const NOlap::TCleanupPortionsColumnEngineChanges*>(ev->Get()->IndexChanges.get());
        });
        t.EnableBackground(TForcedCompactionTest::EBackground::Cleanup);
        AdvanceMediatorTime(t.Runtime, t.Sender, shard->GetSnapshotOrdering().GetMaxObservedStep() + 1);
        Wakeup(t.Runtime, t.Sender, TTestTxConfig::TxTablet0);
        t.Runtime.WaitFor("cleanup batch", [&] {
            return !cleanup.empty();
        }, TDuration::Seconds(10));

        auto* event = cleanup.front()->Get();
        const auto batch = std::static_pointer_cast<NOlap::TCleanupPortionsColumnEngineChanges>(event->IndexChanges);
        UNIT_ASSERT(!batch->GetPortionsToDrop().empty());
        event->SetPutStatus(NKikimrProto::ERROR);
        cleanup.Stop().Unblock();
        t.Runtime.WaitFor("retried cleanup to erase the aborted batch", [&] {
            return std::ranges::all_of(batch->GetPortionsToDrop(), [&](const auto& portion) {
                return !granule.GetPortionOptional(portion->GetPortionId());
            });
        }, TDuration::Seconds(10));
        UNIT_ASSERT(batch->IsAborted());
    }

    // YDBBUGS-1375: cleanup has erased LocalDB metadata, but the portion is still in the granule.
    Y_UNIT_TEST(PortionMetadataRequestBetweenCleanupExecuteAndComplete) {
        class TAccessorsProbe: public NOlap::NDataAccessorControl::IAccessorCallback {
            void OnAccessorsFetched(std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>&& accessors) override {
                Result = std::move(accessors);
            }

        public:
            std::optional<std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>> Result;
        };

        class TObservedCleanup: public NOlap::TCleanupPortionsColumnEngineChanges {
            void DoWriteIndexOnExecute(TColumnShard* self, NOlap::TWriteIndexContext& context) override {
                TCleanupPortionsColumnEngineChanges::DoWriteIndexOnExecute(self, context);
                Executed = true;
            }

        public:
            using TCleanupPortionsColumnEngineChanges::TCleanupPortionsColumnEngineChanges;
            bool Executed = false;
        };

        class TTxRunOnComplete: public NTabletFlatExecutor::ITransaction {
            std::function<void(const TActorContext&)> Action;

        public:
            explicit TTxRunOnComplete(std::function<void(const TActorContext&)> action)
                : Action(std::move(action))
            {
            }

            bool Execute(NTabletFlatExecutor::TTransactionContext&, const TActorContext&) override {
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                Action(ctx);
            }
        };

        TForcedCompactionTest t("tiling++");
        t.DisableBackground(TForcedCompactionTest::EBackground::Cleanup);
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.WriteBatch({ 0, 10 });
        t.WriteBatch({ 0, 10 });
        t.EnableBackground(TForcedCompactionTest::EBackground::Compaction);
        t.SendCompact(1, false);
        UNIT_ASSERT_VALUES_EQUAL(t.WaitResult(), TForcedCompactionTest::TResult::OK);
        t.DisableBackground(TForcedCompactionTest::EBackground::Compaction);

        auto* shard = dynamic_cast<TColumnShard*>(t.Runtime.FindActor(t.Controller->GetTheOnlyShard()->SelfId()));
        UNIT_ASSERT(shard);
        const auto& tables = shard->GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1);
        const auto pathId = tables.begin()->first;
        const auto& granule = *tables.begin()->second;
        ui64 portionToDrop = 0;
        ui64 portionToKeep = 0;
        for (const auto& [id, portion] : granule.GetPortions()) {
            if (portion->HasRemoveSnapshot()) {
                portionToDrop = id;
            } else {
                portionToKeep = id;
            }
        }
        UNIT_ASSERT(portionToDrop && portionToKeep);

        const auto askAccessors = [&] {
            auto probe = std::make_shared<TAccessorsProbe>();
            THashMap<TInternalPathId, NOlap::NDataAccessorControl::TPortionsByConsumer> portions;
            auto& consumer = portions[pathId].UpsertConsumer(NOlap::NGeneralCache::TPortionsMetadataCachePolicy::EConsumer::FETCH_ON_LOAD);
            consumer.AddPortion(portionToDrop);
            consumer.AddPortion(portionToKeep);
            t.Runtime.Send(shard->SelfId(), t.Sender, new TEvPrivate::TEvAskTabletDataAccessors(std::move(portions), probe));
            t.Runtime.WaitFor("portion metadata fetched", [&] {
                return probe->Result.has_value();
            }, TDuration::Seconds(10));
            return std::move(*probe->Result);
        };

        auto beforeCleanup = askAccessors();
        UNIT_ASSERT_VALUES_EQUAL(beforeCleanup.size(), 2);
        auto cleanup = std::make_shared<TObservedCleanup>(shard->GetStoragesManager());
        cleanup->AddPortionToDrop(granule.GetPortionVerifiedPtr(portionToDrop));
        cleanup->SetFetchedDataAccessors(NOlap::TDataAccessorsResult(std::move(beforeCleanup)),
            NOlap::TDataAccessorsInitializationContext(shard->MutableIndexAs<NOlap::TColumnEngineForLogs>().GetVersionedIndexReadonlyCopy()));

        TBlockEvents<TEvTablet::TEvCommitResult> commits(t.Runtime, [](const auto& ev) {
            return ev->Get()->TabletID == TTestTxConfig::TxTablet0;
        });
        t.Runtime.Send(shard->SelfId(), t.Sender,
            new NOlap::NBackground::TEvExecuteGeneralLocalTransaction(std::make_unique<TTxRunOnComplete>([&](const TActorContext& ctx) {
                cleanup->Start(*shard);
                auto event = std::make_unique<TEvPrivate::TEvWriteIndex>(cleanup, false);
                event->SetPutStatus(NKikimrProto::OK);
                ctx.Send(shard->SelfId(), event.release());
            })));
        t.Runtime.WaitFor("cleanup Execute", [&] {
            return cleanup->Executed;
        }, TDuration::Seconds(10));
        UNIT_ASSERT(granule.GetPortionOptional(portionToDrop));

        const auto afterCleanup = askAccessors();
        UNIT_ASSERT_VALUES_EQUAL(afterCleanup.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(afterCleanup.front()->GetPortionInfo().GetPortionId(), portionToKeep);
        UNIT_ASSERT(granule.GetPortionOptional(portionToDrop));

        commits.Stop().Unblock();
        t.Runtime.WaitFor("cleanup Complete", [&] {
            return !granule.GetPortionOptional(portionToDrop);
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(CleanupDroppedTableRespectsBatchLimits) {
        TTestBasicRuntime runtime;
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        csDefaultControllerGuard->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csDefaultControllerGuard->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        csDefaultControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csDefaultControllerGuard->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Cleanup);
        TTester::Setup(runtime);
        // Keep each write in indexed-portions path and prevent merges during setup.
        TControlBoard::SetValue(1024, runtime.GetAppData(0).Icb->ColumnShardControls.MinBytesToIndex);
        runtime.GetAppData(0).FeatureFlags.SetEnableWritePortionsOnInsert(true);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        ui64 tableId = 1;
        ui64 txId = 1000;
        auto ydbSchema = TTestSchema::YdbSchema();
        auto planStep = SetupSchema(runtime, sender, tableId);

        ui64 maxCleanupBatchSize = 0;
        ui64 droppedPathCleanupBatches = 0;
        THashSet<ui64> uniqueDroppedPortionsSeen;
        runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (auto* msg = TryGetPrivateEvent<NColumnShard::TEvPrivate::TEvWriteIndex>(ev)) {
                if (auto cleanup = dynamic_pointer_cast<NOlap::TCleanupPortionsColumnEngineChanges>(msg->IndexChanges)) {
                    if (cleanup->GetPortionsToDrop().empty() && !cleanup->GetPortionsToAccess().empty()) {
                        ++droppedPathCleanupBatches;
                        maxCleanupBatchSize = std::max<ui64>(maxCleanupBatchSize, cleanup->GetPortionsToAccess().size());
                        for (const auto& portion : cleanup->GetPortionsToAccess()) {
                            uniqueDroppedPortionsSeen.insert(portion->GetPortionId());
                        }
                    }
                }
            }
            return false;
        });

        // Build many active portions so dropped-table cleanup path has to batch.
        constexpr ui32 writesCount = 1300;
        constexpr ui32 writesPerTx = 25;
        constexpr ui32 rowsPerWrite = 256;
        std::vector<ui64> pendingWriteIds;
        pendingWriteIds.reserve(writesPerTx);
        for (ui32 i = 0; i < writesCount; ++i, ++writeId) {
            const ui64 start = (ui64)i * rowsPerWrite;
            const TString triggerData = MakeTestBlob({ start, start + rowsPerWrite }, ydbSchema);
            UNIT_ASSERT_C(triggerData.size() > 1024, TStringBuilder() << "payload too small: " << triggerData.size());
            UNIT_ASSERT_C(triggerData.size() < NColumnShard::TLimits::GetMaxBlobSize(), "payload is too large");
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(runtime, sender, writeId, tableId, triggerData, ydbSchema, true, &writeIds));
            pendingWriteIds.insert(pendingWriteIds.end(), writeIds.begin(), writeIds.end());
            if (pendingWriteIds.size() >= writesPerTx || i + 1 == writesCount) {
                planStep = ProposeCommit(runtime, sender, txId, pendingWriteIds);
                PlanCommit(runtime, sender, planStep, txId);
                pendingWriteIds.clear();
                ++txId;
            }
        }
        csDefaultControllerGuard->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Cleanup);

        // Drop the table and let cleanup process dropped-path portions.
        const auto dropTxBody = TTestSchema::DropTableTxBody(tableId, 100500);
        const auto dropPlanStep = ProposeSchemaTx(runtime, sender, dropTxBody, ++txId);
        PlanSchemaTx(runtime, sender, NOlap::TSnapshot(dropPlanStep, txId));

        for (ui32 i = 0; i < 10; ++i) {
            AdvanceMediatorTime(runtime, sender, dropPlanStep.Val() + i + 1);
            Wakeup(runtime, sender, TTestTxConfig::TxTablet0);
            runtime.SimulateSleep(TDuration::Seconds(1));
        }

        for (ui32 i = 0; i < 120 && droppedPathCleanupBatches < 2; ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            Wakeup(runtime, sender, TTestTxConfig::TxTablet0);
        }

        UNIT_ASSERT_C(droppedPathCleanupBatches >= 2,
            TStringBuilder() << "expected at least 2 dropped-table cleanup batches, got " << droppedPathCleanupBatches);
        UNIT_ASSERT_C(uniqueDroppedPortionsSeen.size() > 1000,
            TStringBuilder() << "expected >1000 unique dropped-table portions to cleanup, got " << uniqueDroppedPortionsSeen.size());
        UNIT_ASSERT_C(maxCleanupBatchSize <= 1000, TStringBuilder()
                                                       << "Cleanup batch exceeded portions limit (batches=" << droppedPathCleanupBatches
                                                       << "), max batch size: " << maxCleanupBatchSize);
    }

    Y_UNIT_TEST(PortionInfoSize) {
        Cerr << sizeof(NOlap::TPortionInfo) << Endl;
        Cerr << sizeof(NOlap::TPortionMeta) << Endl;
        Cerr << sizeof(NOlap::TColumnRecord) << Endl;
        Cerr << sizeof(NOlap::TIndexChunk) << Endl;
        Cerr << sizeof(std::optional<NArrow::TReplaceKey>) << Endl;
        Cerr << sizeof(std::optional<NOlap::TSnapshot>) << Endl;
        Cerr << sizeof(NOlap::TSnapshot) << Endl;
        Cerr << sizeof(NArrow::TReplaceKey) << Endl;
        Cerr << sizeof(NArrow::NMerger::TSortableBatchPosition) << Endl;
    }

    Y_UNIT_TEST(DefaultFilledColumnCountRejected) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        const ui64 tableId = 1;
        ui64 txId = 100;
        const auto ydbSchema = TTestSchema::YdbSchema();
        const auto ydbPk = TTestSchema::YdbPkSchema();
        Y_UNUSED(SetupSchema(runtime, sender, TTestSchema::CreateInitShardTxBody(tableId, true, ydbSchema, ydbPk), ++txId));

        const auto writeWithDefaultCount = [&](const ui32 defaultFilledColumnCount) {
            auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(++writeId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            auto& operation = write->AddOperation(
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, TTableId(0, tableId, 1), {}, 0, NKikimrDataEvents::FORMAT_ARROW);
            *operation.MutablePayloadSchema() = NArrow::SerializeSchema(*NArrow::MakeArrowSchema(ydbSchema));
            operation.SetDefaultFilledColumnCount(defaultFilledColumnCount);
            NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> writer(*write);
            writer.AddDataToPayload(MakeTestBlob({ 0, 100 }, ydbSchema));
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, write.release());
            return WaitWriteResult(runtime, TTestTxConfig::TxTablet0);
        };

        UNIT_ASSERT_VALUES_EQUAL(writeWithDefaultCount(1), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(writeWithDefaultCount(0), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST_DUO(InternalScanAfterDropColumn, Standalone) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        ui64 writeId = 0;
        ui64 tableId = 1;
        ui64 txId = 100;

        const std::vector<NArrow::NTest::TTestColumn> ydbSchema = {
            NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)),
            NArrow::NTest::TTestColumn("resource_type", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("resource_id", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("uid", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("level", TTypeInfo(NTypeIds::Int32)),
            NArrow::NTest::TTestColumn("message", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("extra", TTypeInfo(NTypeIds::Int32)),
        };

        const std::vector<NArrow::NTest::TTestColumn> ydbPk = {
            NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)),
            NArrow::NTest::TTestColumn("resource_type", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("resource_id", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("uid", TTypeInfo(NTypeIds::Utf8)),
        };

        const std::vector<NArrow::NTest::TTestColumn> ydbSchemaV2 = {
            NArrow::NTest::TTestColumn("timestamp", TTypeInfo(NTypeIds::Timestamp)),
            NArrow::NTest::TTestColumn("resource_type", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("resource_id", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("uid", TTypeInfo(NTypeIds::Utf8)),
            NArrow::NTest::TTestColumn("level", TTypeInfo(NTypeIds::Int32)),
            NArrow::NTest::TTestColumn("message", TTypeInfo(NTypeIds::Utf8)),
        };

        auto planStep = SetupSchema(runtime, sender, TTestSchema::CreateInitShardTxBody(tableId, Standalone, ydbSchema, ydbPk), ++txId);

        const auto testData = MakeTestBlob({ 0, 100 }, ydbSchema);
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(runtime, sender, ++writeId, tableId, testData, ydbSchema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);

        TDeque<TAutoPtr<IEventHandle>> capturedInternalScans;
        const auto captureInternalScan = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (!capturedInternalScans.empty()) {
                return false;
            }

            if (TryGetPrivateEvent<TEvColumnShard::TEvInternalScan>(ev)) {
                capturedInternalScans.push_back(ev.Release());
                return true;
            }

            return false;
        };

        runtime.SetEventFilter(captureInternalScan);

        {
            auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(++writeId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            auto& operation = write->AddOperation(
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE, TTableId(0, tableId, 1), {}, 0, NKikimrDataEvents::FORMAT_ARROW);
            *operation.MutablePayloadSchema() = NArrow::SerializeSchema(*NArrow::MakeArrowSchema(ydbSchema));
            NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> writer(*write);
            auto dataCopy = testData;
            writer.AddDataToPayload(std::move(dataCopy));
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, write.release());
        }

        const TInstant waitStart = TInstant::Now();
        while (capturedInternalScans.empty() && TInstant::Now() - waitStart < TDuration::Seconds(30)) {
            runtime.DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
        }

        UNIT_ASSERT_C(!capturedInternalScans.empty(), "Update write without MvccSnapshot should trigger restore internal scan");

        runtime.SetEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&) {
            return false;
        });

        Y_UNUSED(SetupSchema(runtime, sender, TTestSchema::AlterTableTxBody(tableId, Standalone, 2, ydbSchemaV2, ydbPk, {}), ++txId));

        // The restore scan was captured before the schema change and carries the write's schema
        // version (1). Observe (but don't drop) any scan error so we can assert the scan does not fail.
        bool scanFailed = false;
        runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (TryGetPrivateEvent<NKqp::TEvKqpCompute::TEvScanError>(ev)) {
                scanFailed = true;
            }
            return false;
        });

        while (!capturedInternalScans.empty()) {
            runtime.Send(capturedInternalScans.front().Release());
            capturedInternalScans.pop_front();
        }

        // The write's read is pinned to its own schema epoch (version 1), so even though a newer schema
        // (version 2, with the column dropped) is already committed, the scan resolves schema 1 and the
        // write completes normally instead of failing with a schema-version mismatch.
        UNIT_ASSERT_VALUES_EQUAL(WaitWriteResult(runtime, TTestTxConfig::TxTablet0), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_C(!scanFailed, "internal scan must not fail: read is pinned to the write's schema version");
    }
}

Y_UNIT_TEST_SUITE(TColumnShardConfigRuntime) {
    void NotifyColumnShardConfig(
        TTestBasicRuntime & runtime, const TActorId& edge, const TActorId& shardActor, const std::optional<ui64>& nodePortionsCountLimit) {
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto* columnShardConfig = request->Record.MutableConfig()->MutableColumnShardConfig();
        if (nodePortionsCountLimit) {
            columnShardConfig->SetNodePortionsCountLimit(*nodePortionsCountLimit);
        }
        runtime.Send(new IEventHandle(shardActor, edge, request.Release()));
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(handle);
        UNIT_ASSERT(handle);
    }

    Y_UNIT_TEST(NodePortionsCountLimitAppliesViaConfigNotification) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();

        constexpr ui64 tableId = 1;
        constexpr ui64 configLimit = 12345;
        constexpr ui64 updatedConfigLimit = 54321;

        Y_UNUSED(PrepareTablet(runtime, tableId, TTestSchema::YdbSchema(), 1));

        const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
        while (controller->GetShardActualsCount() == 0 && TInstant::Now() < deadline) {
            runtime.SimulateSleep(TDuration::MilliSeconds(50));
        }
        UNIT_ASSERT_VALUES_EQUAL(controller->GetShardActualsCount(), 1);

        const TActorId edge = runtime.AllocateEdgeActor();
        const TActorId shardActor = ResolveTablet(runtime, TTestTxConfig::TxTablet0);
        const ui64 initialLimit = controller->GetNodePortionsCountLimitVerified();
        UNIT_ASSERT_VALUES_UNEQUAL(initialLimit, configLimit);
        UNIT_ASSERT_VALUES_UNEQUAL(initialLimit, updatedConfigLimit);

        NotifyColumnShardConfig(runtime, edge, shardActor, configLimit);
        UNIT_ASSERT_VALUES_EQUAL(controller->GetNodePortionsCountLimitVerified(), configLimit);

        NotifyColumnShardConfig(runtime, edge, shardActor, updatedConfigLimit);
        UNIT_ASSERT_VALUES_EQUAL(controller->GetNodePortionsCountLimitVerified(), updatedConfigLimit);

        NotifyColumnShardConfig(runtime, edge, shardActor, std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(controller->GetNodePortionsCountLimitVerified(), initialLimit);
    }
}

}   // namespace NKikimr
