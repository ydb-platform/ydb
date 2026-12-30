#include "sub_columns_scenarios.h"

#include <ydb/core/kqp/ut/olap/combinatory/variator.h>
#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/typed_local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/source.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/limiter/grouped_memory/service/process.h>
#include <ydb/core/wrappers/fake_storage.h>

#include <ydb/library/signals/object_counter.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/string/strip.h>

#include <yql/essentials/minikql/jsonpath/parser/parser.h>
#include <yql/essentials/types/binary_json/format.h>
#include <yql/essentials/types/binary_json/write.h>


namespace NKikimr::NKqp {

namespace {

class TUnsupportedDenseEncodingVersionController final : public NYDBTest::NColumnShard::TController {
private:
    using TBase = NYDBTest::NColumnShard::TController;

    TAtomicCounter Enabled = 0;
    TAtomicCounter VersionChanged = 0;

    void OnAfterLocalTxCommitted(
        const NActors::TActorContext& ctx, const ::NKikimr::NColumnShard::TColumnShard& shard, const TString& txInfo) override
    {
        if (Enabled.Val() && !VersionChanged.Val()) {
            const auto& index = shard.GetIndexAs<NOlap::TColumnEngineForLogs>();
            const auto schema = index.GetVersionedSchemas().GetDefaultVersionedIndex().GetLastSchema();
            const auto& constructor = schema->GetColumnLoaderVerified("Col2")->GetAccessorConstructor();
            const auto settings = constructor.GetObjectPtrVerifiedAs<NArrow::NAccessor::NSubColumns::TConstructor>();
            const_cast<NArrow::NAccessor::NSubColumns::TSettings&>(settings->GetSettings())
                .SetDenseEncodingVersion(NArrow::NAccessor::NSubColumns::GetMaxDenseEncodingVersion() + 1);
            VersionChanged.Inc();
        }
        TBase::OnAfterLocalTxCommitted(ctx, shard, txInfo);
    }

public:
    void Enable() {
        Enabled.Inc();
    }

    bool IsVersionChanged() const {
        return VersionChanged.Val();
    }

};

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapJson) {

    TString scriptEmptyVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES (1u), (2u), (3u), (4u)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES (11u), (12u), (13u), (14u)
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;#];[2u;#];[3u;#];[4u;#];[11u;#];[12u;#];[13u;#];[14u;#]]
        ------
        READ: SELECT ChunkDetails FROM `/Root/ColumnTable/.sys/primary_index_stats` ORDER BY InternalEntityId, ChunkIdx;

    )";
    Y_UNIT_TEST_STRING_VARIATOR(EmptyVariants, scriptEmptyVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptEmptyStringVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `FORCE_SIMD_PARSING`=`$$true|false$$`, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5|1$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a" : "", "b" : "", "c" : ""}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"\",\"b\":\"\",\"c\":\"\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(EmptyStringVariants, scriptEmptyStringVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptQuotedFilterVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1", "b.c.d" : "b1", "c.d.e" : "c1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3", "d.e.f" : "d3"}')), (4u, JsonDocument('{"b.c.d" : "b4asdsasdaa", "a.b.c" : "a4"}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a2" ORDER BY Col1;
        EXPECTED: [[2u;["{\"a.b.c\":\"a2\"}"]]]
        ------
        READ: SELECT ChunkDetails FROM `/Root/ColumnTable/.sys/primary_index_stats` ORDER BY InternalEntityId, ChunkIdx;

    )";
    Y_UNIT_TEST_STRING_VARIATOR(QuotedFilterVariants, scriptQuotedFilterVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptQuotedKeyLiteralPath = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES
            (1u, JsonDocument('{"a":"x"}')),
            (2u, JsonDocument('{"b":"y"}'));
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_EXISTS(Col2, '"a".type()') ORDER BY Col1;
        EXPECTED: [[1u];[2u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, '"a" ? (@ == "a")') = "a" ORDER BY Col1;
        EXPECTED: [[1u];[2u]]
    )";
    Y_UNIT_TEST_STRING_VARIATOR(QuotedKeyLiteralPath, scriptQuotedKeyLiteralPath) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    // Complex JSON paths are processed on compaction and query. The second portion encodes `a`
    // and `slash/key` differently to verify both decode to the first portion's keys.
    TString scriptComplexPathVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$0|1|1024$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES
            (1u, JsonDocument(@@{"a":{"b":"nested"},"a.b":"flat","a[0]":{"b":"literal"},"a":[{"b":"array"}],"":{"x":"empty"},
                "q\"u":{"b":"quote"},"slash/key":{"b":"slash"},"?":{"x":"question"}}@@));
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES
            (1u, JsonDocument(@@{"\u0061":{"b":"merged_nested"},"a.b":"merged_flat","a[0]":{"b":"merged_literal"},"\u0061":[{"b":"merged_array"}],"":{"x":"merged_empty"},
                "q\"u":{"b":"merged_quote"},"slash\/key":{"b":"merged_slash"},"?":{"x":"merged_question"}}@@));
        ------
        ONE_COMPACTION:
        ALTER TABLE `/Root/ColumnTable` COMPACT
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b") = "merged_nested";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\".\"b\"") = "merged_nested";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.'a'.'b'") = "merged_nested";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b\"") = "merged_flat";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a[0]\".b") = "merged_literal";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a[0].b") = "merged_array";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"\".x") = "merged_empty";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, @@$."q\"u".b@@) = "merged_quote";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, @@$."slash/key".b@@) = "merged_slash";
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"?\".x") = "merged_question";
        EXPECTED: [[1u]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(ComplexPathVariants, scriptComplexPathVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(FilterVariants, NSubColumnsScenarios::Filter(false)) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(RestoreFirstLevelVariants, NSubColumnsScenarios::RestoreFirstLevel(false)) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(RestoreFullJsonVariants, NSubColumnsScenarios::RestoreFullJson(false)) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBrokenJsonWriting= R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`0`,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`,
                    `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        %s
    )";
    Y_UNIT_TEST_STRING_VARIATOR(BrokenJsonWriting, scriptBrokenJsonWriting) {
        NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
            { { "Col1", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) }, { "Col2", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } }));
        updates.AddRow().Add<int64_t>(1).Add("{\"a\" : \"c}");
        auto arrowString = Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        TString injection = Sprintf(R"(
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:BAD_REQUEST
        )",
            arrowString.data());
        Variator::ToExecutor(Variator::SingleScript(Sprintf(__SCRIPT_CONTENT.c_str(), injection.c_str()))).Execute();
    }

#ifdef NDEBUG
    TString scriptUtf8JsonWriting= R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`0`,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`,
                    `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        %s
    )";
    Y_UNIT_TEST_STRING_VARIATOR(Utf8JsonWriting, scriptUtf8JsonWriting) {
        NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
            { { "Col1", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) }, { "Col2", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } }));
        updates.AddRow().Add<int64_t>(1).Add("{\"a\" : \"c\"}");
        auto arrowString = Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        TString injection = Sprintf(R"(
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:SUCCESS
            ------
            READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
            EXPECTED: [[1u;["{\"a\":\"c\"}"]]]
        )",
            arrowString.data());
        Variator::ToExecutor(Variator::SingleScript(Sprintf(__SCRIPT_CONTENT.c_str(), injection.c_str()))).Execute();
    }

    TString scriptUncommonUtf8JsonWriting= R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`$$1|0$$`,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0$$`,
                    `SPARSED_DETECTOR_KFF`=`$$0|10$$`, `MEM_LIMIT_CHUNK`=`$$0|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5|1$$`)
        ------
        %s
    )";
    Y_UNIT_TEST_STRING_VARIATOR(ZeroInJsonKey, scriptUncommonUtf8JsonWriting) {
        std::string row("{\"ho1111\": 1}");
        auto res = NBinaryJson::SerializeToBinaryJson(row, false);
        if (std::holds_alternative<TString>(res)) {
            UNIT_ASSERT_C(false, arrow::Status::SerializationError("Cannot serialize json (", std::get<TString>(res), "): ", row).message());
        }

        std::string Col2Val(std::get<NBinaryJson::TBinaryJson>(res).Data(), std::get<NBinaryJson::TBinaryJson>(res).Size());
        // 0x00 is invalid JSON character;
        // Change '1' in place where we have ho1111 sequence: 0x68 0x6F 0x31 0x31 0x31 0x31 -> 0x68 0x6F 0x00 0x00 0x00 0x00
        auto pos = Col2Val.find("ho1111");
        UNIT_ASSERT(pos != std::string::npos && pos < Col2Val.size() - 6);
        pos += 2;
        Col2Val[pos++] = 0x00;
        Col2Val[pos++] = 0x00;
        Col2Val[pos++] = 0x00;
        Col2Val[pos++] = 0x00;

        NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
            { { "Col1", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) }, { "Col2", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } }));
        updates.AddRow().Add<int64_t>(1).Add(std::string(Col2Val.data(), Col2Val.size()));
        auto arrowString = Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        TString injection = Sprintf(R"(
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:BAD_REQUEST
        )",
            arrowString.data());
        Variator::ToExecutor(Variator::SingleScript(Sprintf(__SCRIPT_CONTENT.c_str(), injection.c_str()))).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(BadUtf8SymbolInJsonKey, scriptUncommonUtf8JsonWriting) {
        std::string row("{\"ho1111\": 1}");
        auto res = NBinaryJson::SerializeToBinaryJson(row, false);
        if (std::holds_alternative<TString>(res)) {
            UNIT_ASSERT_C(false, arrow::Status::SerializationError("Cannot serialize json (", std::get<TString>(res), "): ", row).message());
        }

        std::string Col2Val(std::get<NBinaryJson::TBinaryJson>(res).Data(), std::get<NBinaryJson::TBinaryJson>(res).Size());
        // 0xF0 0x80 0x80 0x80 is invalid UTF8 sequence;
        // Change '1' in place where we have ho1111 sequence: 0x68 0x6F 0x31 0x31 0x31 0x31 -> 0x68 0x6F 0xF0 0x80 0x80 0x80
        auto pos = Col2Val.find("ho1111");
        UNIT_ASSERT(pos != std::string::npos && pos < Col2Val.size() - 6);
        pos += 2;
        Col2Val[pos++] = 0xF0;
        Col2Val[pos++] = 0x80;
        Col2Val[pos++] = 0x80;
        Col2Val[pos++] = 0x80;

        NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
            { { "Col1", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) }, { "Col2", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } }));
        updates.AddRow().Add<int64_t>(1).Add(std::string(Col2Val.data(), Col2Val.size()));
        auto arrowString = Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        TString injection = Sprintf(R"(
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:BAD_REQUEST
        )",
            arrowString.data());
        Variator::ToExecutor(Variator::SingleScript(Sprintf(__SCRIPT_CONTENT.c_str(), injection.c_str()))).Execute();
    }
#endif

// TODO: fix if top-level arrays are needed
#if 0
    TString scriptRestoreJsonArrayVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`0`,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`,
                    `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('["a", {"v" : 4}, 1,2,3,4,5,6,7,8,9,10,11,12]'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["[\"a\",{\"v\":4},1,2,3,4,5,6,7,8,9,10,11,12]"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(RestoreJsonArrayVariants, scriptRestoreJsonArrayVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }
#endif

    // TODO: Remove if top-level arrays and scalars are needed
    TString scriptNonObjectTopLevelVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`$$1|0$$`,
        `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`1`,
        `SPARSED_DETECTOR_KFF`=`1000`, `MEM_LIMIT_CHUNK`=`1000000`, `OTHERS_ALLOWED_FRACTION`=`0.5`)
        ------
        %s
    )";
    Y_UNIT_TEST_STRING_VARIATOR(NonObjectTopLevelVariants, scriptNonObjectTopLevelVariants) {
        auto buildArrowString = [](auto&& data){
            NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
                { { "Col1", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) }, { "Col2", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } }));
            updates.AddRow().Add<int64_t>(1).Add(std::forward<decltype(data)>(data));
            return Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        };

        auto arrowString1 = buildArrowString(R"([1, 2])");
        auto arrowString2 = buildArrowString(R"("hello")");

        TString injection = Sprintf(R"(
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:BAD_REQUEST
            ------
            BULK_UPSERT:
                /Root/ColumnTable
                %s
                EXPECT_STATUS:BAD_REQUEST
            )",
            arrowString1.data(),
            arrowString2.data());
        Variator::ToExecutor(Variator::SingleScript(Sprintf(__SCRIPT_CONTENT.c_str(), injection.c_str()))).Execute();
    }

    TString scriptDoubleFilterVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1", "b" : "b1", "c" : "c1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3", "d" : "d3"}')), (4u, JsonDocument('{"b" : "b4asdsasdaa", "a" : "a4"}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.b") = "b3" AND JSON_VALUE(Col2, "$.d") = "d3" ORDER BY Col1;
        EXPECTED: [[3u;["{\"b\":\"b3\",\"d\":\"d3\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"a1\",\"b\":\"b1\",\"c\":\"c1\"}"]];[2u;["{\"a\":\"a2\"}"]];[3u;["{\"b\":\"b3\",\"d\":\"d3\"}"]];[4u;["{\"a\":\"a4\",\"b\":\"b4asdsasdaa\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(DoubleFilterVariants, scriptDoubleFilterVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptOrFilterVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1", "b" : "b1", "c" : "c1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3", "d" : "d3"}')), (4u, JsonDocument('{"b" : "b4asdsasdaa", "a" : "a4"}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE (JSON_VALUE(Col2, "$.b") = "b3" AND JSON_VALUE(Col2, "$.d") = "d3") OR (JSON_VALUE(Col2, "$.b") = "b1" AND JSON_VALUE(Col2, "$.c") = "c1") ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"a1\",\"b\":\"b1\",\"c\":\"c1\"}"]];[3u;["{\"b\":\"b3\",\"d\":\"d3\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(OrFilterVariants, scriptOrFilterVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptDoubleFilterReduceScopeVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            Col3 UTF8,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3) VALUES(1u, JsonDocument('{"a" : "value_a", "b" : "b1", "c" : "c1"}'), "value1"), (2u, JsonDocument('{"a" : "value_a"}'), "value1"),
                                                                (3u, JsonDocument('{"a" : "value_a", "b" : "value_b"}'), "value2"), (4u, JsonDocument('{"b" : "value_b", "a" : "a4"}'), "value4")
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "value_a" AND Col3 = "value2" ORDER BY Col1;
        EXPECTED: [[3u;["{\"a\":\"value_a\",\"b\":\"value_b\"}"];["value2"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(DoubleFilterReduceScopeVariants, scriptDoubleFilterReduceScopeVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptDoubleFilterReduceScopeWithPredicateVariants = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            Col3 UTF8,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3) VALUES(1u, JsonDocument('{"a" : "value_a", "b" : "b1", "c" : "c1"}'), "value1"), (2u, JsonDocument('{"a" : "value_a"}'), "value1"),
                                                                (3u, JsonDocument('{"a" : "value_a", "b" : "value_b"}'), "value2"), (4u, JsonDocument('{"b" : "value_b", "a" : "a4"}'), "value4")
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "value_a" AND Col3 = "value2" AND Col1 > 1 ORDER BY Col1;
        EXPECTED: [[3u;["{\"a\":\"value_a\",\"b\":\"value_b\"}"];["value2"]]]

    )";

    Y_UNIT_TEST_STRING_VARIATOR(DoubleFilterReduceScopeWithPredicateVariants, scriptDoubleFilterReduceScopeWithPredicateVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptDoubleFilterReduceScopeWithPredicateVariantsWithSeparatedColumnAtFirst = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            Col3 UTF8,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3) VALUES(1u, JsonDocument('{"a" : "value_a", "b" : "b1", "c" : "c1"}'), "value1"), (2u, JsonDocument('{"a" : "value_a"}'), "value1"),
                                                                (3u, JsonDocument('{"a" : "value_a", "b" : "value_b"}'), "value2"), (4u, JsonDocument('{"b" : "value_b", "a" : "a4dsadasdasdasdsdasdasdas"}'), "value4")
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "value_a" AND JSON_VALUE(Col2, "$.b") = "value_b" AND Col1 > 1 ORDER BY Col1;
        EXPECTED: [[3u;["{\"a\":\"value_a\",\"b\":\"value_b\"}"];["value2"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(DoubleFilterReduceScopeWithPredicateVariantsWithSeparatedColumnAtFirst, scriptDoubleFilterReduceScopeWithPredicateVariantsWithSeparatedColumnAtFirst) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptFilterVariantsCount = R"(
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$1024|0|1$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1", "b" : "b1", "c" : "c1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3", "d" : "d3"}')), (4u, JsonDocument('{"b" : "b4asdsasdaa", "a" : "a4"}'))
        ------
        READ: SELECT COUNT(*) FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a2";
        EXPECTED: [[1u]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(FilterVariantsCount, scriptFilterVariantsCount) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(SimpleVariants, NSubColumnsScenarios::Simple(false)) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST_STRING_VARIATOR(SimpleExistsVariants, NSubColumnsScenarios::SimpleExists(false)) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptCompactionVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3"}')), (4u, JsonDocument('{"b" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a" : "1a1"}')), (12u, JsonDocument('{"a" : "1a2"}')),
                                                                (13u, JsonDocument('{"b" : "1b3"}')), (14u, JsonDocument('{"b" : "1b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"a1\"}"]];[2u;["{\"a\":\"a2\"}"]];[3u;["{\"b\":\"b3\"}"]];[4u;["{\"a\":\"a4\",\"b\":\"b4\"}"]];[10u;#];
                                [11u;["{\"a\":\"1a1\"}"]];[12u;["{\"a\":\"1a2\"}"]];[13u;["{\"b\":\"1b3\"}"]];[14u;["{\"a\":\"a4\",\"b\":\"1b4\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(CompactionVariants, scriptCompactionVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBloomMixIndexesVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `SCAN_DEPTH`=`$$1|0$$`,
                    `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10$$`,
                    `MEM_LIMIT_CHUNK`=`$$0|1000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3"}')), (4u, JsonDocument('{"b.c.d" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a.b.c" : "1a1"}')), (12u, JsonDocument('{"a.b.c" : "1a2"}')),
                                                                (13u, JsonDocument('{"b.c.d" : "1b3"}')), (14u, JsonDocument('{"b.c.d" : "1b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=a_index, TYPE=$$CATEGORY_BLOOM_FILTER|BLOOM_FILTER$$,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_b, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : false, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_a, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"'}}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=a_index)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "1a1" ORDER BY Col1;
        EXPECTED: [[11u;["{\"a.b.c\":\"1a1\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=b_index, TYPE=CATEGORY_BLOOM_FILTER,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1B4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 3, 2
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 3, 2
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b3" ORDER BY Col1;
        EXPECTED: [[13u;["{\"b.c.d\":\"1b3\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0

    )";
    Y_UNIT_TEST_STRING_VARIATOR(BloomMixIndexesVariants, scriptBloomMixIndexesVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBloomMixIndexesOldSyntaxVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `SCAN_DEPTH`=`$$1|0$$`,
                    `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10$$`,
                    `MEM_LIMIT_CHUNK`=`$$0|1000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3"}')), (4u, JsonDocument('{"b.c.d" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a.b.c" : "1a1"}')), (12u, JsonDocument('{"a.b.c" : "1a2"}')),
                                                                (13u, JsonDocument('{"b.c.d" : "1b3"}')), (14u, JsonDocument('{"b.c.d" : "1b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=a_index, TYPE=$$CATEGORY_BLOOM_FILTER|BLOOM_FILTER$$,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_b, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : false, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_a, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"'}}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=a_index)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "1a1" ORDER BY Col1;
        EXPECTED: [[11u;["{\"a.b.c\":\"1a1\"}"]]]
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=b_index, TYPE=CATEGORY_BLOOM_FILTER,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1B4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b3" ORDER BY Col1;
        EXPECTED: [[13u;["{\"b.c.d\":\"1b3\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b5" ORDER BY Col1;
        EXPECTED: []

    )";

    Y_UNIT_TEST_STRING_VARIATOR(BloomMixIndexesOldSyntaxVariants, scriptBloomMixIndexesOldSyntaxVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBloomCategoryIndexesVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `SCAN_DEPTH`=`$$1|0$$`,
                    `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10$$`,
                    `MEM_LIMIT_CHUNK`=`$$0|1000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3"}')), (4u, JsonDocument('{"b.c.d" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a.b.c" : "1a1"}')), (12u, JsonDocument('{"a.b.c" : "1a2"}')),
                                                                (13u, JsonDocument('{"b.c.d" : "1b3"}')), (14u, JsonDocument('{"b.c.d" : "1b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=a_index, TYPE=$$CATEGORY_BLOOM_FILTER|BLOOM_FILTER$$,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=DROP_INDEX, NAME=a_index)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "1a1" ORDER BY Col1;
        EXPECTED: [[11u;["{\"a.b.c\":\"1a1\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=b_index, TYPE=CATEGORY_BLOOM_FILTER,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`)
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 3, 2
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0

    )";
    Y_UNIT_TEST_STRING_VARIATOR(BloomCategoryIndexesVariants, scriptBloomCategoryIndexesVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBloomNGrammIndexesVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `SCAN_DEPTH`=`$$1|0$$`,
                    `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10$$`,
                    `MEM_LIMIT_CHUNK`=`$$0|1000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3"}')), (4u, JsonDocument('{"b.c.d" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a.b.c" : "1a1"}')), (12u, JsonDocument('{"a.b.c" : "1a2"}')),
                                                                (13u, JsonDocument('{"b.c.d" : "1b3"}')), (14u, JsonDocument('{"b.c.d" : "1b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_b, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : false, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_a, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"'}}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]];[2u;["{\"a.b.c\":\"a2\"}"]];[3u;["{\"b.c.d\":\"b3\"}"]];[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[10u;#];[11u;["{\"a.b.c\":\"1a1\"}"]];[12u;["{\"a.b.c\":\"1a2\"}"]];[13u;["{\"b.c.d\":\"1b3\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]]]
        IDX_ND_SKIP_APPROVE: 5, 0, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1B4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 5, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 3, 2
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 5, 0, 0
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b3" ORDER BY Col1;
        EXPECTED: [[13u;["{\"b.c.d\":\"1b3\"}"]]]
        IDX_ND_SKIP_APPROVE: 0, 4, 1
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1B3" ORDER BY Col1;
        EXPECTED: []
        IDX_ND_SKIP_APPROVE: 0, 4, 1
    )";
    Y_UNIT_TEST_STRING_VARIATOR(BloomNGrammIndexesVariants, scriptBloomNGrammIndexesVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptBloomNGrammIndexesOldSyntaxVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`$$true|false$$`, `SCAN_DEPTH`=`$$1|0$$`,
                    `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10$$`,
                    `MEM_LIMIT_CHUNK`=`$$0|1000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a.b.c" : "a1"}')), (2u, JsonDocument('{"a.b.c" : "a2"}')),
                                                                (3u, JsonDocument('{"b.c.d" : "b3"}')), (4u, JsonDocument('{"b.c.d" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a.b.c" : "1a1"}')), (12u, JsonDocument('{"a.b.c" : "1a2"}')),
                                                                (13u, JsonDocument('{"b.c.d" : "1b3"}')), (14u, JsonDocument('{"b.c.d" : "1b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_b, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : false, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_a, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"'}}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]];[2u;["{\"a.b.c\":\"a2\"}"]];[3u;["{\"b.c.d\":\"b3\"}"]];[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[10u;#];[11u;["{\"a.b.c\":\"1a1\"}"]];[12u;["{\"a.b.c\":\"1a2\"}"]];[13u;["{\"b.c.d\":\"1b3\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1;
        EXPECTED: [[1u;["{\"a.b.c\":\"a1\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1b4%" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1B4" ORDER BY Col1;
        EXPECTED: [[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1;
        EXPECTED: [[4u;["{\"a\":\"a4\",\"b.c.d\":\"b4\"}"]];[14u;["{\"a\":\"a4\",\"b.c.d\":\"1b4\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1;
        EXPECTED: []
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b3" ORDER BY Col1;
        EXPECTED: [[13u;["{\"b.c.d\":\"1b3\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1B3" ORDER BY Col1;
        EXPECTED: []

    )";

    Y_UNIT_TEST_STRING_VARIATOR(BloomNGrammIndexesOldSyntaxVariants, scriptBloomNGrammIndexesOldSyntaxVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptSwitchAccessorCompactionVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3"}')), (4u, JsonDocument('{"b" : "b4", "a" : "a4"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(11u, JsonDocument('{"a" : "1a1"}')), (12u, JsonDocument('{"a" : "1a2"}')),
                                                                (13u, JsonDocument('{"b" : "1b3"}')), (14u, JsonDocument('{"b" : "1b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(10u)
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"a1\"}"]];[2u;["{\"a\":\"a2\"}"]];[3u;["{\"b\":\"b3\"}"]];[4u;["{\"a\":\"a4\",\"b\":\"b4\"}"]];[10u;#];
                                [11u;["{\"a\":\"1a1\"}"]];[12u;["{\"a\":\"1a2\"}"]];[13u;["{\"b\":\"1b3\"}"]];[14u;["{\"a\":\"a4\",\"b\":\"1b4\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(SwitchAccessorCompactionVariants, scriptSwitchAccessorCompactionVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString scriptDuplicationCompactionVariants = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1|2|10$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `FORCE_SIMD_PARSING`=`$$true|false$$`, `COLUMNS_LIMIT`=`$$0|1|1024$$`, `SPARSED_DETECTOR_KFF`=`$$0|10|1000$$`, `MEM_LIMIT_CHUNK`=`$$0|100|1000000$$`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5$$`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "a1"}')), (2u, JsonDocument('{"a" : "a2"}')),
                                                                (3u, JsonDocument('{"b" : "b3"}')), (4u, JsonDocument('{"b" : "b4", "a" : "a4"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES(1u, JsonDocument('{"a" : "1a1"}')), (2u, JsonDocument('{"a" : "1a2"}')),
                                                                (3u, JsonDocument('{"b" : "1b3"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES(2u)
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"1a1\"}"]];[2u;#];[3u;["{\"b\":\"1b3\"}"]];[4u;["{\"a\":\"a4\",\"b\":\"b4\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(DuplicationCompactionVariants, scriptDuplicationCompactionVariants) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST(CommonJsonScenarios) {
        auto settings = TKikimrSettings();
        settings.AppConfig.MutableColumnShardConfig()->SetAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                CREATE TABLE `/Root/olapTable` (
                    id Int32 NOT NULL,
                    json_payload JsonDocument,
                    PRIMARY KEY (id)
                )
                WITH (
                    STORE = COLUMN,
                    PARTITION_COUNT = 1
                );

                ALTER OBJECT `/Root/olapTable`
                (TYPE TABLE)
                SET (ACTION=ALTER_COLUMN, NAME=json_payload,
                `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`0`,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`false`, `COLUMNS_LIMIT`=`1024`,
                `SPARSED_DETECTOR_KFF`=`20`, `MEM_LIMIT_CHUNK`=`52428800`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `SERIALIZER.CLASS_NAME`=`ARROW_SERIALIZER`, `COMPRESSION.TYPE`=`zstd`, `COMPRESSION.LEVEL`=`4`);
                )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                UPSERT INTO `/Root/olapTable` (id, json_payload)
                VALUES (1, JsonDocument(@@{"a": "b\"b\"", "c": 1, "d": 1.2, "e": true, "f": {"g": {"h": "i"}}, "j": [1, 2]}@@));
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.f.g.h") FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[["i"]]])", result);
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT json_payload FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[["{\"a\":\"b\\\"b\\\"\",\"c\":1,\"d\":1.2,\"e\":true,\"f\":{\"g\":{\"h\":\"i\"}},\"j\":[1,2]}"]]])", result);
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.j") FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[#]])", result);
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                PRAGMA kikimr.OptEnableOlapPushdown="false";
                SELECT JSON_VALUE(json_payload, "$.j[0]") FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[["1"]]])", result);
        }


        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.c") FROM `/Root/olapTable` WHERE JSON_VALUE(json_payload, "$.a") = 'b"b"';
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[["1"]]])", result);
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT CAST(JSON_VALUE(json_payload, "$.c") AS Int32) FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[[1]]])", result);
        }

        // ok
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "d $.c") FROM `/Root/olapTable` WHERE id = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT(!status.IsSuccess());
        }

        return;

        // TODO: Fix returning

        // returns 0
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.c" RETURNING Int32) FROM `/Root/olapTable` WHERE JSON_VALUE(json_payload, "$.a") = 'b';
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[[1]]])", result);
        }

        // array[int32] expected, array[string] got
        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT json_payload FROM `/Root/olapTable` WHERE JSON_VALUE(json_payload, "$.c" RETURNING Int32) = 1;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(R"([[[1]]])", result);
        }
    }

    Y_UNIT_TEST(RandomJsonCharacters) {
        auto settings = TKikimrSettings();
        settings.AppConfig.MutableColumnShardConfig()->SetAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                CREATE TABLE `/Root/olapTable` (
                    id Uint32 NOT NULL,
                    json_payload JsonDocument,
                    PRIMARY KEY (id)
                )
                WITH (
                    STORE = COLUMN,
                    PARTITION_COUNT = 1
                );

                ALTER OBJECT `/Root/olapTable`
                (TYPE TABLE)
                SET (ACTION=ALTER_COLUMN, NAME=json_payload,
                `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`1`,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`false`, `COLUMNS_LIMIT`=`1024`,
                `SPARSED_DETECTOR_KFF`=`20`, `MEM_LIMIT_CHUNK`=`52428800`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `SERIALIZER.CLASS_NAME`=`ARROW_SERIALIZER`, `COMPRESSION.TYPE`=`zstd`, `COMPRESSION.LEVEL`=`4`);
                )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                UPSERT INTO `/Root/olapTable` (id, json_payload)
                VALUES (1, JsonDocument(@@{"":     11}@@)),
                       (2, JsonDocument(@@{"'":    22}@@)),
                       (3, JsonDocument(@@{"\"":   33}@@)),
                       (4, JsonDocument(@@{".":    44}@@)),
                       (5, JsonDocument(@@{"\\\"": 55}@@)),
                       (6, JsonDocument(@@{"\\'":  66}@@)),
                       (7, JsonDocument(@@{" ":    77}@@)),
                       (8, JsonDocument(@@{"\\n":  88}@@));
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT id, json_payload FROM  `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[1u;["{\"\":11}"]];[2u;["{\"'\":22}"]];[3u;["{\"\\\"\":33}"]];[4u;["{\".\":44}"]];[5u;["{\"\\\\\\\"\":55}"]];[6u;["{\"\\\\'\":66}"]];[7u;["{\" \":77}"]];[8u;["{\"\\\\n\":88}"]]])");
        }

        for (auto i : std::vector<std::tuple<TString,TString,TString,TString>>({//{"1", R"()", "11", R"()"}, // TODO: Fix quotes for normal input
                                                                        {"2", R"(')", "22", R"(')"},
                                                                        {"3", R"(\")", "33", R"(\\\")"},
                                                                        {"4", R"(.)", "44", R"(.)"},
                                                                        {"5", R"(\\\")", "55", R"(\\\\\\\")"},
                                                                        {"6", R"(\\')", "66", R"(\\\\')"},
                                                                        {"7", R"( )", "77", R"( )"},
                                                                        {"8", R"(\\n)", "88", R"(\\\\n)"}})) {
            TString query = R"(SELECT id, json_payload FROM  `/Root/olapTable` WHERE JSON_VALUE(json_payload, @@$.")" + std::get<1>(i) + R"("@@) = ')" + std::get<2>(i) + "';";
            Cerr << "Query: " << query << Endl;
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[)" + std::get<0>(i) + R"(u;["{\")" + std::get<3>(i) + R"(\":)" + std::get<2>(i) + R"(}"]]])");
        }
    }

    void CheckScanDepth(const ui32 scanDepth) {
        auto settings = TKikimrSettings();
        settings.AppConfig.MutableColumnShardConfig()->SetAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                CREATE TABLE `/Root/olapTable` (
                    id Uint32 NOT NULL,
                    json_payload JsonDocument,
                    PRIMARY KEY (id)
                )
                WITH (
                    STORE = COLUMN,
                    PARTITION_COUNT = 1
                );

                ALTER OBJECT `/Root/olapTable`
                (TYPE TABLE)
                SET (ACTION=ALTER_COLUMN, NAME=json_payload,
                `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`)" + ToString(scanDepth) + R"(`,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `FORCE_SIMD_PARSING`=`false`, `COLUMNS_LIMIT`=`1024`,
                `SPARSED_DETECTOR_KFF`=`20`, `MEM_LIMIT_CHUNK`=`52428800`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `SERIALIZER.CLASS_NAME`=`ARROW_SERIALIZER`, `COMPRESSION.TYPE`=`zstd`, `COMPRESSION.LEVEL`=`4`);
                )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                UPSERT INTO `/Root/olapTable` (id, json_payload)
                VALUES (1, JsonDocument(@@{"a": {"b": {"c": 1}, "d": "e"}, "f": 3, "g": [1, 2, {"b": 3}], "h": null, "i": {}}@@));
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT id, json_payload FROM  `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[1u;["{\"a\":{\"b\":{\"c\":1},\"d\":\"e\"},\"f\":3,\"g\":[1,2,{\"b\":3}],\"h\":null,\"i\":{}}"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.a") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[#]])");
        }

        Cerr << "Next test" << Endl;

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.a.d") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[["e"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.a.b.c") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[["1"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.g[0]") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[["1"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.\"g\"[0]") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[["1"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.'g'[2].\"b\"") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[["3"]]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.h") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[#]])");
        }

        {
            auto status = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                SELECT JSON_VALUE(json_payload, "$.i") FROM `/Root/olapTable`;
                )",NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToOneLineString());

            TString result = FormatResultSetYson(status.GetResultSet(0));

            CompareYson(result, R"([[#]])");
        }
    }

    Y_UNIT_TEST(ScanDepth) {
        for (const ui32 scanDepth : { 0, 1, 2 }) {
            CheckScanDepth(scanDepth);
        }
    }

    Y_UNIT_TEST(InvalidScanDepth) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true));
        const auto execute = [&](const TString& query) {
            return kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        };
        const auto alter = [&](const TString& option) {
            return execute(R"(
                ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, )" + option + ");");
        };

        auto result = execute(R"(
            CREATE TABLE `/Root/ColumnTable` (
                Col1 Uint64 NOT NULL,
                Col2 JsonDocument,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());

        for (const TString option : { "`SCAN_DEPTH`=`-1`", "`SCAN_DEPTH`=`true`", "`SCAN_FIRST_LEVEL_ONLY`=`true`" }) {
            result = alter(option);
            UNIT_ASSERT_C(!result.IsSuccess(), option);
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToOneLineString(), "there are undefined parameters", option);
        }

        result = alter("`SCAN_DEPTH`=`2`");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
    }

    // YDBBUGS-787: after compaction one chunk keeps "a", "a"."b" and "a"."b"."c" written with different SCAN_DEPTH.
    TString scriptMixedScanDepth = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`$$SIMPLE|TRIVIAL$$`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`1`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5|1$$`,
                    `DICTIONARY_UNIQUE_FRACTION`=`1`, `SPARSED_DETECTOR_KFF`=`0`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=b_index, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"."b"'}}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=bloom_index, TYPE=BLOOM_FILTER,
            FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01,
                        "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"."b"'}}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a":{"b":"first"}}')), (2u, JsonDocument('{"a":"scalar"}')),
                                                                (5u, JsonDocument('{"a":{"b":12345678912}}')), (7u, JsonDocument('{"a":{"b":{"c":"depth1"}}}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`2`, `OTHERS_ALLOWED_FRACTION`=`0.5`,
                    `DICTIONARY_UNIQUE_FRACTION`=`1`, `SPARSED_DETECTOR_KFF`=`0`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (8u, JsonDocument('{"a":{"b":{"c":"depth2"}}}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `SCAN_DEPTH`=`0`, `OTHERS_ALLOWED_FRACTION`=`$$0|0.5|1$$`,
                    `DICTIONARY_UNIQUE_FRACTION`=`1`, `SPARSED_DETECTOR_KFF`=`0`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"a":{"b":"second"}}')), (4u, JsonDocument('{"c":1}')),
                                                                (6u, JsonDocument('{"a":{"b":12345678912}}')), (9u, JsonDocument('{"a":{"b":{"c":"depth0"}}}'))
        ------
        ONE_COMPACTION
        ------
        READ: SELECT COUNT(*) FROM `/Root/ColumnTable/.sys/primary_index_portion_stats` WHERE Activity == 1;
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1, JSON_VALUE(Col2, "$.a.b.c") FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;#];[2u;#];[3u;#];[4u;#];[5u;#];[6u;#];[7u;["depth1"]];[8u;["depth2"]];[9u;["depth0"]]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b.c") = "depth1" ORDER BY Col1;
        EXPECTED: [[7u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b.c") = "depth2" ORDER BY Col1;
        EXPECTED: [[8u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b.c") = "depth0" ORDER BY Col1;
        EXPECTED: [[9u]]
        ------
        READ: SELECT Col1, JSON_VALUE(Col2, "$.a.b") FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["first"]];[2u;#];[3u;["second"]];[4u;#];[5u;["12345678912"]];[6u;["12345678912"]];[7u;#];[8u;#];[9u;#]]
        ------
        READ: SELECT Col1, JSON_VALUE(Col2, "$.a"), JSON_VALUE(Col2, "$.a.b") FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;#;["first"]];[2u;["scalar"];#];[3u;#;["second"]];[4u;#;#];[5u;#;["12345678912"]];[6u;#;["12345678912"]];[7u;#;#];[8u;#;#];[9u;#;#]]
        ------
        READ: SELECT Col1, JSON_VALUE(Col2, "$.a.b") FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "scalar" OR Col1 = 1u ORDER BY Col1;
        EXPECTED: [[1u;["first"]];[2u;#]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b") = "first" ORDER BY Col1;
        EXPECTED: [[1u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b") = "second" ORDER BY Col1;
        EXPECTED: [[3u]]
        ------
        READ: SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b") = "12345678912" ORDER BY Col1;
        EXPECTED: [[5u];[6u]]
        ------
        READ: SELECT DISTINCT JSON_VALUE(Col2, "$.a.b") AS b FROM `/Root/ColumnTable` ORDER BY b;
        EXPECTED: [[#];[["12345678912"]];[["first"]];[["second"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":{\"b\":\"first\"}}"]];[2u;["{\"a\":\"scalar\"}"]];[3u;["{\"a\":{\"b\":\"second\"}}"]];[4u;["{\"c\":1}"]];[5u;["{\"a\":{\"b\":12345678912}}"]];[6u;["{\"a\":{\"b\":12345678912}}"]];[7u;["{\"a\":{\"b\":{\"c\":\"depth1\"}}}"]];[8u;["{\"a\":{\"b\":{\"c\":\"depth2\"}}}"]];[9u;["{\"a\":{\"b\":{\"c\":\"depth0\"}}}"]]]
    )";
    Y_UNIT_TEST_STRING_VARIATOR(MixedScanDepth, scriptMixedScanDepth) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    Y_UNIT_TEST(DenseEncoding) {
        // An empty object has no stored values for that row and is read back as an absent document.
        const TString script = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                    `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0`,
                    `DICTIONARY_UNIQUE_FRACTION`=`1`, `DENSE_ENCODING_VERSION`=`1`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a":"one"}')), (2u, JsonDocument('{}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"a":"two"}')), (4u, JsonDocument('{"a":"one"}'))
        ------
        ONE_COMPACTION:
        ALTER TABLE `/Root/ColumnTable` COMPACT
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"one\"}"]];[2u;#];[3u;["{\"a\":\"two\"}"]];[4u;["{\"a\":\"one\"}"]]]
        )";
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(UnsupportedDenseEncodingVersionFailsQuery) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
        TKikimrRunner kikimr(settings);
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TUnsupportedDenseEncodingVersionController>();

        auto execute = [&](const TString& query) {
            return kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        };

        auto result = execute(R"(
            CREATE TABLE `/Root/ColumnTable` (
                Col1 Uint64 NOT NULL,
                Col2 JsonDocument,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);

            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `DICTIONARY_UNIQUE_FRACTION`=`1`, `DENSE_ENCODING_VERSION`=`1`);
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());

        controller->Enable();
        result = execute(R"(
            REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a":"one"}'));
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        UNIT_ASSERT(controller->IsVersionChanged());

        result = kikimr.GetQueryClient()
                     .ExecuteQuery("SELECT Col2 FROM `/Root/ColumnTable` ORDER BY Col1;", NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                     .GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToOneLineString());
        UNIT_ASSERT_C(result.GetIssues().ToOneLineString().contains("unsupported dense encoding version"), result.GetIssues().ToOneLineString());
    }

    // YDBBUGS-934: one TestInit row makes Kind = "TestInit" a one-value predicate, so OR skips the JSON_VALUE assembler
    // after the shared filter fetch already stored the Stats fetcher. The projection must still return the full Stats value.
    // SIMPLE and TRIVIAL both use IDataSource::DoApplyPendingFetcher; the plain column stays PLAIN so it does not reset the reader.
    TString scriptDuplicateStatsFetch = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Id Uint64 NOT NULL,
            Kind Utf8 NOT NULL,
            Success Uint32 NOT NULL,
            Stats JsonDocument,
            PRIMARY KEY (Id)
        )
        PARTITION BY HASH(Id)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`$$SIMPLE|TRIVIAL$$`)
        ------
        SCHEMA:
        $$ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Stats, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`)|ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Stats, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`PLAIN`)$$
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Id, Kind, Success, Stats) VALUES
            (1u, "TestInit", 1u, JsonDocument('{"aggregation_level":"none","note":"init-a"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Id, Kind, Success, Stats) VALUES
            (3u, "Stability", 0u, JsonDocument('{"aggregation_level":"aggregate","note":"stab-yes"}')),
            (4u, "Stability", 1u, JsonDocument('{"aggregation_level":"aggregate","note":"stab-success"}')),
            (5u, "Stability", 0u, JsonDocument('{"aggregation_level":"row","note":"stab-no"}'))
        ------
        READ: SELECT Id, Kind, Stats FROM `/Root/ColumnTable` WHERE Kind = "TestInit" OR (JSON_VALUE(Stats, "$.aggregation_level") = "aggregate" AND Success = 0) ORDER BY Id;
        EXPECTED: [[1u;"TestInit";["{\"aggregation_level\":\"none\",\"note\":\"init-a\"}"]];[3u;"Stability";["{\"aggregation_level\":\"aggregate\",\"note\":\"stab-yes\"}"]]]

    )";
    Y_UNIT_TEST_STRING_VARIATOR(DuplicateStatsFetch, scriptDuplicateStatsFetch) {
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute();
    }

    TString BuildNonAsciiJsonPathScript(const char* accessorClass, const char* jsonPath) {
        return Sprintf(R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/JsonTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/JsonTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`TRIVIAL`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/JsonTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
            `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`%s`)
        ------
        DATA:
        UPSERT INTO `/Root/JsonTable` (Col1, Col2) VALUES
            (1u, JsonDocument('{"ключ":{"a":["v"]}}')),
            (2u, JsonDocument('{"b":1}'));
        ------
        DATA:
        UPSERT INTO `/Root/JsonTable` (Col1, Col2) VALUES
            (3u, JsonDocument('{"ключ":{"a":["w"]}}'));
        ------
        ONE_COMPACTION:
        ALTER TABLE `/Root/JsonTable` COMPACT
        ------
        READ: SELECT Col1, JSON_VALUE(Col2, "%s") FROM `/Root/JsonTable` ORDER BY Col1;
        EXPECTED: [[1u;["v"]];[2u;#];[3u;["w"]]]
    )", accessorClass, jsonPath);
    }

    Y_UNIT_TEST(NonAsciiJsonPathPlainColumn) {
        Variator::ToExecutor(Variator::SingleScript(BuildNonAsciiJsonPathScript("PLAIN", R"($.\"ключ\".a[0])"))).Execute();
    }

    Y_UNIT_TEST(NonAsciiJsonPathSubColumns) {
        Variator::ToExecutor(Variator::SingleScript(BuildNonAsciiJsonPathScript("SUB_COLUMNS", R"($.\"ключ\".a[0])"))).Execute();
    }

    Y_UNIT_TEST(NonAsciiJsonPathPlainColumnLineBreak) {
        Variator::ToExecutor(Variator::SingleScript(BuildNonAsciiJsonPathScript("PLAIN", "$.\\\"ключ\\\"\n.a[0]"))).Execute();
    }

    Y_UNIT_TEST(NonAsciiJsonPathSubColumnsLineBreak) {
        Variator::ToExecutor(Variator::SingleScript(BuildNonAsciiJsonPathScript("SUB_COLUMNS", "$.\\\"ключ\\\"\n.a[0]"))).Execute();
    }

}

namespace {

using NArrow::NAccessor::NSubColumns::EValueType;

constexpr const char* CreateColumnTableDdl = R"(CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            Col2 JsonDocument,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);)";

// STOP_COMPACTION + create the JsonDocument table + pin the SIMPLE scan reader, then turn Col2 into a
// SUB_COLUMNS column that separates every key (OTHERS_ALLOWED_FRACTION=0) with native scalar storage on.
// tiling++ compaction to enforce merging of portions.
TString NativeTableSetup() {
    TStringBuilder script;
    script << R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        )" << CreateColumnTableDdl << R"(
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `OTHERS_ALLOWED_FRACTION`=`0`, `ENABLE_NATIVE_COLUMNS`=`true`)
        ------)";
    return script;
}

// primary_index_stats assertion that every separated Col2 sub-column in every chunk was stored with the
// given native `expectedValueType` (mirrors dictionary_ut's AccessorTypeCheck, but on $.columns.value_type;
// the value_type numeric code is what ChunkDetails serializes). 0 (BinaryJson) is the non-native default.
TString NativeValueTypeCheck(const EValueType expectedValueType) {
    return Sprintf(R"SQL(READ: $All = SELECT COUNT(*) AS cnt FROM `/Root/ColumnTable/.sys/primary_index_stats`
                  WHERE Activity == 1 AND EntityName = 'Col2';
              $Ok = SELECT SUM(CASE
                    WHEN JSON_EXISTS(CAST(ChunkDetails AS JsonDocument), "$.columns.value_type[0]") AND
                         NOT JSON_EXISTS(CAST(ChunkDetails AS JsonDocument), "$.columns.value_type[*] ? (@ != %u)")
                    THEN 1 ELSE 0 END) AS ok
                  FROM `/Root/ColumnTable/.sys/primary_index_stats`
                  WHERE Activity == 1 AND EntityName = 'Col2';
              SELECT ($All > 0u) AND ($All == $Ok);
        EXPECTED: [[[%%true]]])SQL",
        (ui32)expectedValueType);
}

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapJsonNativeScalars) {

    Y_UNIT_TEST(Double) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a" : 1.5}')), (2u, JsonDocument('{"a" : 2.5}')),
                                                             (3u, JsonDocument('{"a" : 3.5}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":1.5}"]];[2u;["{\"a\":2.5}"]];[3u;["{\"a\":3.5}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::Double);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(Bool) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a" : true}')), (2u, JsonDocument('{"a" : false}')),
                                                             (3u, JsonDocument('{"a" : true}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":true}"]];[2u;["{\"a\":false}"]];[3u;["{\"a\":true}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::Bool);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(String) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a" : "x"}')), (2u, JsonDocument('{"a" : "yy"}')),
                                                             (3u, JsonDocument('{"a" : "zzz"}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"a\":\"x\"}"]];[2u;["{\"a\":\"yy\"}"]];[3u;["{\"a\":\"zzz\"}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::String);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(MixedDocument) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"b" : true, "n" : 1.5, "s" : "x"}')),
                                                             (2u, JsonDocument('{"b" : false, "n" : 2.5, "s" : "yy"}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"b\":true,\"n\":1.5,\"s\":\"x\"}"]];[2u;["{\"b\":false,\"n\":2.5,\"s\":\"yy\"}"]]]
        )";
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(Compaction) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"n" : 1.5}')), (2u, JsonDocument('{"n" : 2.5}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"n" : 3.5}')), (4u, JsonDocument('{"n" : 1.5}'))
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"n\":1.5}"]];[2u;["{\"n\":2.5}"]];[3u;["{\"n\":3.5}"]];[4u;["{\"n\":1.5}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::Double);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    // A full cycle test for doubles near max magnitude. The stored value stays exact; reading back renders
    // it with fewer digits (17 in, 16 out) on BinaryJson level.
    Y_UNIT_TEST(CompactionNearMaxDouble) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"n" : 1.7976931348623157e308}')),
                                                             (2u, JsonDocument('{"n" : -1.7976931348623157e308}'))
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"n\":1.797693134862316e+308}"]];[2u;["{\"n\":-1.797693134862316e+308}"]]]
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"n" : 1.5}'))
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"n\":1.797693134862316e+308}"]];[2u;["{\"n\":-1.797693134862316e+308}"]];[3u;["{\"n\":1.5}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::Double);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(CompactionDivergentTypesFallback) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"n" : 1.5}')), (2u, JsonDocument('{"n" : 2.5}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"n" : "a"}')), (4u, JsonDocument('{"n" : "b"}'))
        ------
        ONE_COMPACTION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;["{\"n\":1.5}"]];[2u;["{\"n\":2.5}"]];[3u;["{\"n\":\"a\"}"]];[4u;["{\"n\":\"b\"}"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::BinaryJson);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(IndexOverNativeStringColumn) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"s" : "xxxx"}')), (2u, JsonDocument('{"s" : "yyyy"}')),
                                                             (3u, JsonDocument('{"s" : "zzzz"}'))
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=s_index, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"s"'}}`);
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.s") like "%xxx%" ORDER BY Col1;
        EXPECTED: [[1u;["{\"s\":\"xxxx\"}"]]]
        ------
        READ: SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.s") like "%aaa%" ORDER BY Col1;
        EXPECTED: []
        ------
        )" << NativeValueTypeCheck(EValueType::String);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }

    Y_UNIT_TEST(DictionaryCompaction) {
        const TString script = TStringBuilder() << NativeTableSetup() << R"(
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                    `OTHERS_ALLOWED_FRACTION`=`0`, `ENABLE_NATIVE_COLUMNS`=`true`, `DICTIONARY_UNIQUE_FRACTION`=`1`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (1u, JsonDocument('{"a":"x"}')), (2u, JsonDocument('{"a":"y"}'))
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (3u, JsonDocument('{"a":"x"}')), (4u, JsonDocument('{"a":"y"}'))
        ------
        ONE_COMPACTION
        ------
        READ: SELECT JSON_VALUE(Col2, "$.a") FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[["x"]];[["y"]];[["x"]];[["y"]]]
        ------
        )" << NativeValueTypeCheck(EValueType::String) << R"(
        ------
        )"
            << NSubColumnsScenarios::AccessorTypeCheck(NArrow::NAccessor::IChunkedArray::EType::Dictionary);
        Variator::ToExecutor(Variator::SingleScript(script)).Execute();
    }
}

}   // namespace NKikimr::NKqp
