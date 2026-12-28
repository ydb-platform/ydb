#include "yt_arrow_converter.h"
#include "yt_codec_io.h"
#include "yt_codec_io_ut_helpers.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/errors.h>
#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <yt/yql/providers/yt/common/yql_configuration.h>
#include <yt/yql/providers/yt/lib/yson_helpers/yson_helpers.h>
#include <yql/essentials/providers/common/codec/yql_codec.h>
#include <yql/essentials/providers/common/codec/yql_codec_type_flags.h>
#include <yql/essentials/providers/common/codec/yt_arrow_converter_interface/yt_arrow_converter_details.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>
#include <yql/essentials/minikql/aligned_page_pool.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_mem_info.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <arrow/builder.h>
#include <arrow/compute/cast.h>

#include <library/cpp/streams/brotli/brotli.h>

#include <library/cpp/yson/node/node_visitor.h>
#include <library/cpp/yson/public.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/buffer.h>
#include <util/stream/str.h>
#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/utility.h>
#include <util/generic/vector.h>
#include <util/generic/buffer.h>
#include <util/generic/ylimits.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>
#include <cstring>
#include <utility>

using namespace NYql;
using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

namespace {

using NCodecTesting::TEncodingError;
using NCodecTesting::TFailingRow;
using NCodecTesting::TFullBlockSkiffRowFixture;
using NCodecTesting::TSkiffCodecFixtureBase;

class TTestInput: public NYT::TRawTableReader {
public:
    TTestInput(const NYT::TNode::TListType& records, size_t fails, size_t retries, bool failAtStart, bool omitLastSemicolon)
        : Records(records)
        , Fails(fails)
        , Retries(retries)
        , FailAtStart(failAtStart)
        , OmitLastSemicolon(omitLastSemicolon)
    {
        Prepare();
    }

    bool Retry(const TMaybe<ui32>& /*rangeIndex*/, const TMaybe<ui64>& rowIndex, const std::exception_ptr& /*error*/) override {
        if (0 == Retries) {
            return false;
        }
        --Retries;
        Prepare(rowIndex.GetOrElse(0));
        CurrentOffset = 0;
        return true;
    }

    void ResetRetries() override {
    }

    // Returns 'true' if the input stream may contain table ranges.
    // The TRawTableReader user is responsible to track active range index in this case
    // in order to pass it to Retry().
    bool HasRangeIndices() const override {
        return false;
    }

protected:
    void Prepare(size_t fromRowIndex = 0) {
        Y_ABORT_UNLESS(fromRowIndex < Records.size());
        AtStart = true;
        Data.Buffer().Clear();
        Data.Rewind();
        TBinaryYsonWriter writer(&Data);
        NYT::TNodeVisitor visitor(&writer);
        auto entity = NYT::TNode::CreateEntity();
        entity.Attributes()("row_index", i64(fromRowIndex));
        visitor.Visit(entity);
        for (size_t i = fromRowIndex; i < Records.size(); ++i) {
            Data.Write(';');
            visitor.Visit(Records[i]);
        }
        if (!OmitLastSemicolon) {
            Data.Write(';');
        }
    }

    size_t DoRead(void* buf, size_t len) override {
        size_t read = Data.Read(buf, len);
        if (AtStart == FailAtStart && Fails > 0 && read > 0) {
            --Fails;
            throw yexception() << "Fail";
        }
        AtStart = false;
        return read;
    }

private:
    const NYT::TNode::TListType& Records;
    TBufferStream Data;
    size_t Fails;
    size_t Retries;
    const bool FailAtStart;
    size_t CurrentOffset = 0;
    bool AtStart = true;
    bool OmitLastSemicolon = false;
};

struct TMkqlCodecFixture {
    TIntrusivePtr<IFunctionRegistry> FunctionRegistry;
    TScopedAlloc Alloc;
    TTypeEnvironment Env;
    TMemoryUsageHolder MemInfo;
    THolderFactory HolderFactory;
    NCommon::TCodecContext CodecCtx;
    TMkqlIOSpecs Specs;

    static const TString INPUT_SPEC;
    static const TString VALUE;

    TMkqlCodecFixture()
        : FunctionRegistry(CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr()))
        , Alloc(__LOCATION__)
        , Env(Alloc)
        , MemInfo("Test")
        , HolderFactory(Alloc.Ref(), MemInfo, FunctionRegistry.Get())
        , CodecCtx(Env, &HolderFactory)
    {
        Specs.Init(CodecCtx, INPUT_SPEC, {}, Nothing());
    }

    static TVector<NYT::TNode> Generate(size_t numRecords) {
        TVector<NYT::TNode> data;
        for (size_t i = 0; i < numRecords; i++) {
            data.push_back(NYT::TNode()("key", i)("value", VALUE));
        }
        return data;
    }

    static void Validate(size_t rowIndex, const NUdf::TUnboxedValue& row) {
        UNIT_ASSERT_VALUES_EQUAL(row.GetElement(0).Get<ui64>(), rowIndex + 1);
        UNIT_ASSERT_VALUES_EQUAL(row.GetElement(1).Get<ui64>(), rowIndex);
        auto value = row.GetElement(2);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(value.AsStringRef()), VALUE);
    }
};

const TString TMkqlCodecFixture::INPUT_SPEC = R"({
    tables = [{
        "_yql_row_spec" = {
            "Type" = [
                "StructType"; [
                    ["key"; ["DataType"; "Uint64"]];
                    ["value"; ["DataType"; "String"]]
                ]
            ]
        };
        "_yql_sys_table" = [
            "record"
        ]
    }]
})";

const TString TMkqlCodecFixture::VALUE = TString().append(100, 'z');

class TSkiffTestInput: public NYT::TRawTableReader {
public:
    TSkiffTestInput(TStringBuf data)
        : Data(data)
    {
    }

    bool Retry(const TMaybe<ui32>& /*rangeIndex*/, const TMaybe<ui64>& /*rowIndex*/, const std::exception_ptr& /*error*/) override {
        return false;
    }

    void ResetRetries() override {
    }

    bool HasRangeIndices() const override {
        return false;
    }

protected:
    size_t DoRead(void* buf, size_t len) override {
        const size_t avail = Min(len, Data.size() - Pos);
        std::memcpy(buf, Data.data() + Pos, avail);
        Pos += avail;
        return avail;
    }

private:
    const TStringBuf Data;
    size_t Pos = 0;
};

struct TSkiffCodecFixture: public TSkiffCodecFixtureBase {
    static const TString ROW_SPEC;
    static constexpr size_t BLOCK_SIZE = 1ULL << 20;

    struct TRow {
        bool Bool;
        i8 Int8;
        i32 Int32;
        ui32 Uint32;
        double Double;
        NDecimal::TInt128 Decimal;
        TString Str;
        TString Utf8;
        i32 NestedNum;
        TString NestedStr;
        TVector<i32> List;
    };

    static TVector<TRow> Generate(size_t numRecords) {
        TVector<TRow> rows;
        for (size_t i = 0; i < numRecords; ++i) {
            TRow row;
            const i64 n = i64(i);
            row.Bool = i % 2 == 0;
            row.Int8 = i8(-100 + n);
            row.Int32 = i32(-2000000000 + n * 13);
            row.Uint32 = ui32(4000000000u + n);
            row.Double = double(i) / 7;
            row.Decimal = NDecimal::TInt128(n * 100 + 42);
            row.Str = TString().append(i * 7 % 40, char('a' + i % 26));
            row.Utf8 = TString("значение-") + ToString(i);
            row.NestedNum = i32(n * 3);
            row.NestedStr = TString().append(i % 20, 'x');
            for (size_t j = 0; j <= i % 3; ++j) {
                row.List.push_back(i32(i * 10 + j));
            }
            rows.push_back(std::move(row));
        }
        return rows;
    }

    TStructType* RowType() {
        if (!RowType_) {
            TMkqlIOSpecs specs;
            specs.Init(CodecCtx, ROW_SPEC);
            RowType_ = specs.Outputs.at(0).RowType;
        }
        return RowType_;
    }

    NUdf::TUnboxedValue MakeRow(const TRow& row) {
        auto* rowType = RowType();
        NUdf::TUnboxedValue* items = nullptr;
        NUdf::TUnboxedValue result = HolderFactory.CreateDirectArrayHolder(rowType->GetMembersCount(), items);
        const auto set = [&](TStringBuf name, NUdf::TUnboxedValue item) {
            items[rowType->GetMemberIndex(name)] = std::move(item);
        };

        set("b", NUdf::TUnboxedValuePod(row.Bool));
        set("i8", NUdf::TUnboxedValuePod(row.Int8));
        set("i32", NUdf::TUnboxedValuePod(row.Int32));
        set("u32", NUdf::TUnboxedValuePod(row.Uint32));
        set("dbl", NUdf::TUnboxedValuePod(row.Double));
        set("dec", NUdf::TUnboxedValuePod(row.Decimal));
        set("str", MakeString(row.Str));
        set("utf8", MakeString(row.Utf8));
        set("vd", NUdf::TUnboxedValuePod::Void());

        auto* nestedType = AS_TYPE(TStructType, rowType->GetMemberType(rowType->GetMemberIndex("nested")));
        NUdf::TUnboxedValue* nestedItems = nullptr;
        NUdf::TUnboxedValue nested = HolderFactory.CreateDirectArrayHolder(nestedType->GetMembersCount(), nestedItems);
        nestedItems[nestedType->GetMemberIndex("num")] = NUdf::TUnboxedValuePod(row.NestedNum);
        nestedItems[nestedType->GetMemberIndex("str")] = MakeString(row.NestedStr);
        set("nested", std::move(nested));

        NUdf::TUnboxedValue* listItems = nullptr;
        NUdf::TUnboxedValue list = HolderFactory.CreateDirectArrayHolder(row.List.size(), listItems);
        for (size_t i = 0; i < row.List.size(); ++i) {
            listItems[i] = NUdf::TUnboxedValuePod(row.List[i]);
        }
        set("list", std::move(list));

        return result;
    }

    TString ToYson(const NUdf::TUnboxedValuePod& value) {
        return NCommon::WriteYsonValue(value, RowType(), nullptr, NYson::EYsonFormat::Text);
    }

    TString Encode(const TString& optLLVM, const TVector<TRow>& rows) {
        TMkqlIOSpecs specs;
        specs.SetUseSkiff(optLLVM);
        specs.Init(CodecCtx, ROW_SPEC);

        TStringStream out;
        TMkqlWriterImpl writer(out, 0, BLOCK_SIZE);
        writer.SetSpecs(specs);
        for (const auto& row : rows) {
            const NUdf::TUnboxedValue value = MakeRow(row);
            writer.AddRow(value);
        }
        writer.Finish();
        out.Finish();
        return out.Str();
    }

    void DecodeAndValidate(const TString& optLLVM, const TString& data, const TVector<TRow>& rows) {
        TMkqlIOSpecs specs;
        specs.SetUseSkiff(optLLVM);
        specs.Init(CodecCtx, ROW_SPEC, {}, Nothing());

        TSkiffTestInput input(data);
        TMkqlReaderImpl reader(input, 0, BLOCK_SIZE);
        reader.SetSpecs(specs, HolderFactory);
        reader.Next();

        for (size_t i = 0; i < rows.size(); reader.Next(), ++i) {
            UNIT_ASSERT(reader.IsValid());
            UNIT_ASSERT_VALUES_EQUAL_C(ToYson(reader.GetRow()), ToYson(MakeRow(rows[i])), "row " << i);
        }
        UNIT_ASSERT(!reader.IsValid());
    }

private:
    TStructType* RowType_ = nullptr;
};

const TString TSkiffCodecFixture::ROW_SPEC = R"({
    tables = [{
        "_yql_row_spec" = {
            "Type" = [
                "StructType"; [
                    ["b"; ["DataType"; "Bool"]];
                    ["dbl"; ["DataType"; "Double"]];
                    ["dec"; ["DataType"; "Decimal"; "10"; "2"]];
                    ["i32"; ["DataType"; "Int32"]];
                    ["i8"; ["DataType"; "Int8"]];
                    ["list"; ["ListType"; ["DataType"; "Int32"]]];
                    ["nested"; ["StructType"; [
                        ["num"; ["DataType"; "Int32"]];
                        ["str"; ["DataType"; "String"]]
                    ]]];
                    ["str"; ["DataType"; "String"]];
                    ["u32"; ["DataType"; "Uint32"]];
                    ["utf8"; ["DataType"; "Utf8"]];
                    ["vd"; ["VoidType"]]
                ]
            ]
        }
    }]
})";

class TTransportError: public yexception {};

class TTestRawWriter: public NYT::TRawTableWriter {
public:
    bool ThrowOnWrite = false;
    bool ThrowOnFinish = false;
    size_t WriteCalls = 0;
    size_t FinishCalls = 0;
    size_t SuccessfulFinishes = 0;
    size_t AbortCalls = 0;
    size_t RowEndCalls = 0;
    TString Data;

    void NotifyRowEnd() override {
        ++RowEndCalls;
    }

    void Abort() noexcept override {
        ++AbortCalls;
    }

private:
    void DoWrite(const void* data, size_t len) override {
        ++WriteCalls;
        if (ThrowOnWrite) {
            throw TTransportError() << "raw write";
        }
        Data.append(static_cast<const char*>(data), len);
    }

    void DoFinish() override {
        ++FinishCalls;
        if (ThrowOnFinish) {
            throw TTransportError() << "raw finish";
        }
        ++SuccessfulFinishes;
    }
};

struct TRawWriterFixture: public TSkiffCodecFixture {
    TMkqlIOSpecs Specs;

    TRawWriterFixture() {
        Specs.SetUseSkiff("OFF");
        Specs.Init(CodecCtx, ROW_SPEC);
    }

    void AddRow(TMkqlWriterImpl& writer) {
        const NUdf::TUnboxedValue row = MakeRow(Generate(1).front());
        writer.AddRow(row);
    }
};

} // unnamed

Y_UNIT_TEST_SUITE(TArrowSkiffParity) {
    using TValue = NUdf::TUnboxedValue;
    using TPod = NUdf::TUnboxedValuePod;
    using ESlot = NUdf::EDataSlot;
    using TArray = std::shared_ptr<arrow::Array>;
    using TValues = TVector<TValue>;

    struct TBufferWriter: NCommon::IBlockWriter {
        char Buffer[1024];
        TString Data;

        void SetRecordBoundaryCallback(std::function<void()>) override {
        }
        std::pair<char*, char*> NextEmptyBlock() override {
            return {Buffer, Buffer + sizeof(Buffer)};
        }
        void ReturnBlock(size_t size, std::optional<size_t>) override {
            Data.append(Buffer, size);
        }
        void Finish() override {
        }
    };

    TArray MakeBlock(TType* type, const TValues& values) {
        auto builder = NUdf::MakeArrayBuilder(TTypeInfoHelper(), type, *NUdf::GetYqlMemoryPool(), values.size(), nullptr);
        for (const auto& value : values) {
            builder->Add(value);
        }
        return builder->Build(true).make_array();
    }

    // Use the same scalar/complex split as TSkiffEncoder and TSkiffDecoder.
    TArray ReadSkiff(const THolderFactory& factory, TType* type, ui64 flags, const TValues& values) {
        TBufferWriter bytes;
        NCommon::TOutputBuf out(bytes, nullptr);
        for (const auto& value : values) {
            if (flags & NTCF_COMPLEX) {
                WriteSkiffComplexValue(type, flags, value, out);
            } else if (type->IsOptional()) {
                out.Write(value ? '\1' : '\0');
                if (value) {
                    WriteSkiffValue(static_cast<TOptionalType*>(type)->GetItemType(), flags, value.GetOptionalValue(), out, true);
                }
            } else {
                WriteSkiffValue(type, flags, value, out, false);
            }
        }
        out.Finish();

        TSkiffTestInput input(bytes.Data);
        auto reader = NYql::MakeBlockReader(input, 0, 1024);
        NCommon::TInputBuf in(*reader, nullptr);
        TValues decoded;
        for (size_t i = 0; i < values.size(); ++i) {
            decoded.push_back(flags & NTCF_COMPLEX
                                  ? ReadSkiffComplexValue(type, flags, factory, in)
                                  : ReadSkiffValue(type, flags, factory, in, false));
        }
        char extra;
        UNIT_ASSERT(!in.TryRead(extra));
        return MakeBlock(type, decoded);
    }

    // Build the physical Arrow arrays that YT sends for this logical type.
    TArray MakeYtInput(TType* type, ui64 flags, const TValues& values) {
        auto* item = type->IsOptional() ? static_cast<TOptionalType*>(type)->GetItemType() : type;
        if (item->IsData()) {
            auto block = MakeBlock(type, values);
            auto cast = [&](auto target) {
                return ARROW_RESULT(arrow::compute::Cast(arrow::Datum(block), target)).make_array();
            };
            const auto slot = *static_cast<TDataType*>(item)->GetDataSlot();
            switch (slot) {
                case ESlot::Bool:
                    return cast(arrow::boolean());
                case ESlot::Float:
                    return flags & NTCF_FLOAT ? block : cast(arrow::float64());
                case ESlot::Date:
                    if (flags & NTCF_DATE) {
                        block = cast(arrow::int32());
                        return cast(arrow::date32());
                    }
                    break;
                case ESlot::Datetime:
                case ESlot::Timestamp:
                    if (flags & NTCF_DATE) {
                        const auto unit = slot == ESlot::Datetime ? arrow::TimeUnit::SECOND : arrow::TimeUnit::MICRO;
                        block = cast(arrow::int64());
                        return cast(arrow::timestamp(unit));
                    }
                    break;
                case ESlot::Json:
                    return flags & NTCF_JSON ? block : cast(arrow::binary());
                default:
                    break;
            }
            return block;
        }

        // For non-native types the outer optional is represented by Arrow validity.
        arrow::BinaryBuilder binary;
        for (const auto& value : values) {
            if (!value) {
                ARROW_OK(binary.AppendNull());
                continue;
            }
            TBufferWriter bytes;
            NCommon::TOutputBuf out(bytes, nullptr);
            if (flags & NTCF_COMPLEX) {
                WriteYsonValueInTableFormat(out, type, flags, value, true);
            } else {
                const auto payload = type->IsOptional() ? value.GetOptionalValue() : TPod(value);
                WriteYsonValueInTableFormat(out, item, NTCF_NONE, payload, true);
            }
            out.Finish();
            ARROW_OK(binary.Append(bytes.Data.data(), bytes.Data.size()));
        }
        return ARROW_RESULT(binary.Finish());
    }

    struct TComparison: TSkiffCodecFixtureBase {
        TSet<ESlot> TestedSlots;

        void Check(TStringBuf label, TType* type, const TValues& values, ui64 flags) {
            auto converter = MakeYtColumnConverter(type, nullptr, *NUdf::GetYqlMemoryPool(), flags);
            auto compare = [&](const TArray& input, const TValues& rows) {
                const TString context = TStringBuilder() << label << ", flags=" << flags << ", input=" << input->type()->ToString();
                auto expected = UNIT_ASSERT_NO_EXCEPTION_RESULT_C(ReadSkiff(HolderFactory, type, flags, rows), context);
                auto result = UNIT_ASSERT_NO_EXCEPTION_RESULT_C(converter->Convert(input->data()).make_array(), context);
                UNIT_ASSERT_C(result->Equals(expected), context << ", Skiff=" << expected->ToString() << ", Arrow=" << result->ToString());
            };

            auto plain = MakeYtInput(type, flags, values);
            compare(plain, values);

            // Reorder and repeat entries. Nulls in YT dictionaries are encoded in the indices.
            arrow::UInt32Builder indices;
            TValues rows;
            for (size_t i = 0; i <= values.size(); ++i) {
                const auto index = i == values.size() ? 0 : values.size() - 1 - i;
                if (values[index]) {
                    ARROW_OK(indices.Append(index));
                } else {
                    ARROW_OK(indices.AppendNull());
                }
                rows.push_back(values[index]);
            }
            auto dictType = arrow::dictionary(arrow::uint32(), plain->type());
            compare(std::make_shared<arrow::DictionaryArray>(dictType, ARROW_RESULT(indices.Finish()), plain), rows);
        }

        TValue Tuple(const TValues& values) {
            TValue* elements;
            TValue tuple = HolderFactory.CreateDirectArrayHolder(values.size(), elements);
            std::copy(values.begin(), values.end(), elements);
            return tuple;
        }

        void Run(ESlot slot, TValue first, TValue second) {
            TestedSlots.insert(slot);
            auto* data = TDataType::Create(NUdf::GetDataTypeInfo(slot).TypeId, Env);
            auto* opt = TOptionalType::Create(data, Env);
            auto* twice = TOptionalType::Create(opt, Env);
            auto* three = TOptionalType::Create(twice, Env);
            TType* fields[] = {data, opt, twice};
            auto* tuple = TTupleType::Create(3, fields, Env);
            auto* optTuple = TOptionalType::Create(tuple, Env);
            TType* outerFields[] = {optTuple, data};
            auto* outer = TTupleType::Create(2, outerFields, Env);
            const TValue innerNull = TPod().MakeOptional();
            const auto full = Tuple({first, second, first});
            const auto missingInner = Tuple({second, {}, innerNull});
            const auto missingOuter = Tuple({first, first, {}});
            const TString name(NUdf::GetDataTypeInfo(slot).Name);

            // Exercise every combination that changes the wire format, plus the standard presets.
            constexpr ui64 relevant = NTCF_COMPLEX | NTCF_DATE | NTCF_FLOAT | NTCF_JSON;
            TVector<ui64> masks = {NTCF_LEGACY, NTCF_PRODUCTION, NTCF_ALL};
            for (ui64 flags = 0; flags <= relevant; ++flags) {
                if (!(flags & ~relevant)) {
                    masks.push_back(flags);
                }
            }
            for (ui64 flags : masks) {
                Check(name, data, {first, second}, flags);
                Check(name + "?", opt, {first, second, {}}, flags);
                Check(name + "?null", opt, {TValue(), TValue()}, flags);
                Check(name + "??", twice, {first, innerNull, {}}, flags);
                Check(name + "???", three, {second, innerNull.MakeOptional(), innerNull, {}}, flags);
                Check(name + "-tuple", tuple, {full, missingInner, missingOuter}, flags);
                Check(name + "-tuple?", optTuple, {full, missingInner, missingOuter, {}}, flags);
                Check(name + "-nested", outer, {Tuple({missingInner, first}), Tuple({{}, second})}, flags);
            }
        }
    };

    Y_UNIT_TEST(UnwrappedOptional) {
        TComparison c;
        auto* data = TDataType::Create(NUdf::TDataType<i64>::Id, c.Env);
        auto* opt = TOptionalType::Create(data, c.Env);
        auto* twice = TOptionalType::Create(opt, c.Env);
        TType* fields[] = {opt, twice};
        auto* type = TTupleType::Create(2, fields, c.Env);
        // [2;3;] instead of [[2;];[[3;];];]
        const TString yson = "[\x02\x04;\x02\x06;]";
        const ui32 size = yson.size();
        TString skiff(reinterpret_cast<const char*>(&size), sizeof(size));
        skiff += yson;
        TSkiffTestInput input(skiff);
        auto reader = NYql::MakeBlockReader(input, 0, 1024);
        NCommon::TInputBuf in(*reader, nullptr);
        auto decoded = ReadSkiffValue(type, 0, c.HolderFactory, in, false);
        UNIT_ASSERT_VALUES_EQUAL(decoded.GetElement(0).Get<i64>(), 2);
        UNIT_ASSERT_VALUES_EQUAL(decoded.GetElement(1).Get<i64>(), 3);
        arrow::BinaryBuilder binary;
        ARROW_OK(binary.Append(yson.data(), yson.size()));
        auto converter = MakeYtColumnConverter(type, nullptr, *NUdf::GetYqlMemoryPool(), 0);
        auto result = converter->Convert(ARROW_RESULT(binary.Finish())->data()).make_array();
        UNIT_ASSERT(result->Equals(MakeBlock(type, {decoded})));
    }

    Y_UNIT_TEST(TimezoneInTuple) {
        TComparison c;
        auto* tail = TDataType::Create(NUdf::TDataType<i64>::Id, c.Env);
        auto check = [&](ESlot slot, TPod value) {
            const auto& info = NUdf::GetDataTypeInfo(slot);
            TType* fields[] = {TDataType::Create(info.TypeId, c.Env), tail};
            auto* type = TTupleType::Create(2, fields, c.Env);
            value.SetTimezoneId(1);
            const auto row = c.Tuple({value, TPod(i64(5))});
            for (ui64 flags : {NTCF_NONE, NTCF_COMPLEX, NTCF_ALL}) {
                c.Check(info.Name, type, {row}, flags);
            }
        };
        check(ESlot::TzDate, TPod(ui16(42)));
        check(ESlot::TzDatetime, TPod(ui32(42)));
        check(ESlot::TzTimestamp, TPod(ui64(42)));
        check(ESlot::TzDate32, TPod(i32(-42)));
        check(ESlot::TzDatetime64, TPod(i64(-42)));
        check(ESlot::TzTimestamp64, TPod(i64(-42)));
    }

    Y_UNIT_TEST(SupportedTypes) {
        TComparison c;
        c.Run(ESlot::Int8, TPod(Min<i8>()), TPod(Max<i8>()));
        c.Run(ESlot::Uint8, TPod(ui8(0)), TPod(Max<ui8>()));
        c.Run(ESlot::Int16, TPod(Min<i16>()), TPod(Max<i16>()));
        c.Run(ESlot::Uint16, TPod(ui16(0)), TPod(Max<ui16>()));
        c.Run(ESlot::Int32, TPod(Min<i32>()), TPod(Max<i32>()));
        c.Run(ESlot::Uint32, TPod(ui32(0)), TPod(Max<ui32>()));
        c.Run(ESlot::Int64, TPod(Min<i64>()), TPod(Max<i64>()));
        c.Run(ESlot::Uint64, TPod(ui64(0)), TPod(Max<ui64>()));
        c.Run(ESlot::Bool, TPod(false), TPod(true));
        c.Run(ESlot::Float, TPod(-17.25f), TPod(1.75f));
        c.Run(ESlot::Double, TPod(-17.25), TPod(1.75));
        c.Run(ESlot::String, MakeString(""), MakeString(TStringBuf("x\0;\xff", 4)));
        c.Run(ESlot::Utf8, MakeString(""), MakeString("Привет"));
        c.Run(ESlot::Yson, MakeString("[#;]"), MakeString("<\x01\x02t=\x05;>{\x01\x02k=\x05;}"));
        c.Run(ESlot::Date, TPod(ui16(0)), TPod(ui16(NUdf::MAX_DATE - 1)));
        c.Run(ESlot::Datetime, TPod(ui32(0)), TPod(ui32(NUdf::MAX_DATETIME - 1)));
        c.Run(ESlot::Timestamp, TPod(ui64(0)), TPod(ui64(NUdf::MAX_TIMESTAMP - 1)));
        c.Run(ESlot::Interval, TPod(-i64(NUdf::MAX_TIMESTAMP) + 1), TPod(i64(NUdf::MAX_TIMESTAMP) - 1));
        // The DQ block reader also uses the converter for Json.
        c.Run(ESlot::Json, MakeString("123"), MakeString("[42]"));

        for (auto slot : DEFAULT_BLOCK_INPUT_SUPPORTED_DATA_TYPES) {
            UNIT_ASSERT_C(c.TestedSlots.contains(slot), "Missing Skiff/Arrow comparison for " << slot);
        }
    }
} // Y_UNIT_TEST_SUITE(TArrowSkiffParity)

Y_UNIT_TEST_SUITE(TMkqlCodec) {
    Y_UNIT_TEST(NativeDecimalYsonAndSkiff) {
        struct TWriter final: NCommon::IBlockWriter {
            char Block[32];
            TString Data;

            void SetRecordBoundaryCallback(std::function<void()>) override {
            }

            void Finish() override {
            }

            std::pair<char*, char*> NextEmptyBlock() override {
                return {Block, Block + sizeof(Block)};
            }

            void ReturnBlock(size_t size, std::optional<size_t>) override {
                Data.append(Block, size);
            }
        };

        TMkqlCodecFixture fixture;
        for (const auto precision : {1, 9, 10, 18, 19, 35}) {
            auto* type = TDataDecimalType::Create(precision, 0, fixture.Env);
            const size_t width = precision <= 9 ? 4 : precision <= 18 ? 8 : 16;
            auto check = [&](NDecimal::TInt128 value, TString payload) {
                TString expected = "\x01";
                expected += static_cast<char>(2 * width);
                expected += payload;

                TWriter writer;
                NCommon::TOutputBuf buffer(writer, nullptr);
                WriteYsonValueInTableFormat(buffer, type, NTCF_DECIMAL, NUdf::TUnboxedValuePod(value), true);
                buffer.Flush();
                UNIT_ASSERT_VALUES_EQUAL(writer.Data, expected);

                TStringStream error;
                auto decoded = ParseYsonValueInTableFormat(fixture.HolderFactory, expected, type, NTCF_DECIMAL, &error);
                UNIT_ASSERT_C(decoded, error.Str());
                UNIT_ASSERT(decoded->GetInt128() == value);

                TWriter skiff;
                NCommon::TOutputBuf output(skiff, nullptr);
                WriteSkiffData(type, NTCF_DECIMAL, NUdf::TUnboxedValuePod(value), output);
                output.Flush();
                UNIT_ASSERT_VALUES_EQUAL(skiff.Data.size(), width);

                TMkqlInput input(MakeStringInput(skiff.Data + skiff.Data, false));
                auto reader = MakeBlockReader(input, 1, 32);
                NCommon::TInputBuf source(*reader, nullptr);
                SkipSkiffData(type, NTCF_DECIMAL, source);
                UNIT_ASSERT(ReadSkiffData(type, NTCF_DECIMAL, source).GetInt128() == value);
            };

            check(0, TString("\x80") + TString(width - 1, '\0'));
            check(1, TString("\x80") + TString(width - 2, '\0') + "\x01");
            check(-1, TString("\x7f") + TString(width - 1, '\xff'));
            check(NDecimal::Inf(), TString(width - 1, '\xff') + "\xfe");
            check(-NDecimal::Inf(), TString(width - 1, '\0') + "\x02");
            check(NDecimal::Nan(), TString(width, '\xff'));
            if (precision == 35) {
                check((NDecimal::TInt128(1) << 96) + 1, TString("\x80\0\0\x01", 4) + TString(11, '\0') + "\x01");
            }

            for (size_t size : {size_t(0), width - 1, width + 1}) {
                TString malformed = "\x01";
                malformed += static_cast<char>(2 * size);
                malformed += TString(size, '\0');
                UNIT_ASSERT(!ParseYsonValueInTableFormat(fixture.HolderFactory, malformed, type, NTCF_DECIMAL, nullptr));
            }
        }
    }

    Y_UNIT_TEST(MkqlInputReadsStream) {
        TMkqlInput empty(MakeStringInput("", false));
        UNIT_ASSERT(empty.ReadAll().empty());

        TMkqlInput input(MakeStringInput("abc", false));
        UNIT_ASSERT(!input.HasRangeIndices());
        UNIT_ASSERT(!input.Retry(Nothing(), Nothing(), {}));
        input.ResetRetries();
        char ch;
        UNIT_ASSERT_VALUES_EQUAL(input.Read(&ch, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(ch, 'a');
        UNIT_ASSERT_VALUES_EQUAL(input.ReadAll(), "bc");
        UNIT_ASSERT_VALUES_EQUAL(input.Read(&ch, 1), 0);
    }

    Y_UNIT_TEST(MkqlInputCompressedString) {
        TStringStream compressed;
        TBrotliCompress compressor(&compressed, 8);
        compressor.Write("abc");
        compressor.Finish();
        TMkqlInput input(MakeStringInput(TString(compressed.Str()), true));
        UNIT_ASSERT_VALUES_EQUAL(input.ReadAll(), "abc");
    }

    Y_UNIT_TEST(MkqlInputAbort) {
        TMkqlInput input(MakeStringInput("abc", false));
        UNIT_ASSERT(!input.IsAborted());
        input.Abort();
        UNIT_ASSERT(input.IsAborted());
        UNIT_ASSERT_EXCEPTION(input.ReadAll(), NYT::TInputStreamAbortedError);
    }


    void TestRead(size_t blockCount) {
        TMkqlCodecFixture fixture;
        auto data = TMkqlCodecFixture::Generate(10);
        // With semicolon in end of input
        {
            TTestInput input(data, 0, 0, false, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
        // Without semicolon in end of input
        {
            TTestInput input(data, 0, 0, false, true);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
    }

    Y_UNIT_TEST(ReadSync) {
        TestRead(0);
    }

    Y_UNIT_TEST(ReadAsync) {
        TestRead(4);
    }

    void TestReadFail(size_t blockCount) {
        TMkqlCodecFixture fixture;
        auto data = TMkqlCodecFixture::Generate(10);
        // Before first record
        {
            TTestInput input(data, 1, 0, true, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            UNIT_ASSERT_EXCEPTION(reader.Next(), yexception);
        }
        // In the middle
        {
            TTestInput input(data, 1, 0, false, false);
            TMkqlReaderImpl reader(input, blockCount, 2 * TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();
            UNIT_ASSERT(reader.IsValid());
            UNIT_ASSERT_EXCEPTION(reader.Next(), yexception);
        }
    }

    Y_UNIT_TEST(ReadSyncFail) {
        TestReadFail(0);
    }

    Y_UNIT_TEST(ReadAsyncFail) {
        TestReadFail(4);
    }

    void TestReadRetry(size_t blockCount) {
        TMkqlCodecFixture fixture;
        auto data = TMkqlCodecFixture::Generate(10);
        // Before first record
        {
            TTestInput input(data, 1, 1, true, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
        // In the middle
        {
            TTestInput input(data, 3, 3, false, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
        // Fail through time
        {
            TTestInput input(data, Max(), Max(), false, false);
            TMkqlReaderImpl reader(input, blockCount, 2 * TMkqlCodecFixture::VALUE.size());
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
        // Small buffer
        {
            TTestInput input(data, blockCount + 1, blockCount + 1, false, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size() / 2);
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
        // Large buffer
        {
            TTestInput input(data, blockCount + 1, blockCount + 1, false, false);
            TMkqlReaderImpl reader(input, blockCount, TMkqlCodecFixture::VALUE.size() * 2);
            reader.SetSpecs(fixture.Specs, fixture.HolderFactory);
            reader.Next();

            for (size_t i = 0; i < 10; reader.Next(), i++) {
                UNIT_ASSERT(reader.IsValid());
                TMkqlCodecFixture::Validate(i, reader.GetRow());
            }
            UNIT_ASSERT(!reader.IsValid());
        }
    }

    Y_UNIT_TEST(ReadSyncRetry) {
        TestReadRetry(0);
    }

    Y_UNIT_TEST(ReadAsyncRetry) {
        TestReadRetry(4);
    }

}

Y_UNIT_TEST_SUITE(TMkqlSkiffCodec) {

    Y_UNIT_TEST(RpcFlatRowWriteFailureAbortsWithoutRetryingOrClosing) {
        TFullBlockSkiffRowFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        TMkqlWriterImpl writer(stream, fixture.BlockSize, TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
        writer.SetSpecs(fixture.Specs);
        const NUdf::TUnboxedValue row = MakeString(fixture.Value);

        // Encoding 32 bytes with a 16-byte codec block writes before Finish.
        stream->ThrowOnWrite = true;
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.AddFlatRow(&row), TTransportError, "raw write");
        UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);

        stream->ThrowOnWrite = false;
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.AddFlatRow(&row), TTransportError, "raw write");
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TTransportError, "raw write");
        UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
    }

    Y_UNIT_TEST(RpcSkiffBatchesShortRowsUntilFinish) {
        TFullBlockSkiffRowFixture fixture;
        NUdf::TUnboxedValue* items = nullptr;
        const NUdf::TUnboxedValue row = fixture.HolderFactory.CreateDirectArrayHolder(1, items);
        constexpr char expected[] =
            "\0\0\x02\0\0\0" "ab"
            "\0\0\x01\0\0\0" "c"
            "\0\0\x03\0\0\0" "def";

        for (bool flat : {false, true}) {
            auto stream = MakeIntrusive<TTestRawWriter>();
            TMkqlWriterImpl writer(stream, /*blockSize*/ 64, TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
            writer.SetSpecs(fixture.Specs);
            for (const TString value : {"ab", "c", "def"}) {
                items[0] = MakeString(value);
                if (flat) {
                    writer.AddFlatRow(items);
                } else {
                    writer.AddRow(row);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 0);
            UNIT_ASSERT_VALUES_EQUAL(stream->RowEndCalls, 0);

            writer.Finish();
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(stream->Data), TStringBuf(expected, sizeof(expected) - 1));
            UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 1);
        }
    }

    Y_UNIT_TEST(RpcFinalFlushFailureDoesNotSignalRowEnd) {
        TFullBlockSkiffRowFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        TMkqlWriterImpl writer(stream, /*blockSize*/ 64, TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
        writer.SetSpecs(fixture.Specs);
        const NUdf::TUnboxedValue row = MakeString(fixture.Value);
        writer.AddFlatRow(&row);
        stream->ThrowOnWrite = true;

        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TTransportError, "raw write");
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TTransportError, "raw write");
        UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->RowEndCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
    }

    Y_UNIT_TEST(WriteLimitRejectsFullSkiffRow) {
        TFullBlockSkiffRowFixture fixture;
        NUdf::TUnboxedValue* items = nullptr;
        const NUdf::TUnboxedValue row = fixture.HolderFactory.CreateDirectArrayHolder(1, items);
        items[0] = MakeString(fixture.Value);

        for (bool flat : {false, true}) {
            auto stream = MakeIntrusive<TTestRawWriter>();
            TMkqlWriterImpl writer(stream, fixture.BlockSize);
            writer.SetSpecs(fixture.Specs);
            writer.SetWriteLimit(31); // A 32-byte row exceeds the limit.
            if (flat) {
                UNIT_ASSERT_EXCEPTION(writer.AddFlatRow(items), TMemoryLimitExceededException);
            } else {
                UNIT_ASSERT_EXCEPTION(writer.AddRow(row), TMemoryLimitExceededException);
            }
            UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
        }
    }

    Y_UNIT_TEST(WriterLLVMSameAsNoLLVM) {
        TSkiffCodecFixture fixture;
        const auto rows = TSkiffCodecFixture::Generate(32);
        const auto data = fixture.Encode("", rows);
        UNIT_ASSERT(!data.empty());
        UNIT_ASSERT_STRINGS_EQUAL(data, fixture.Encode("OFF", rows));
    }

    Y_UNIT_TEST(ReaderLLVMSameAsNoLLVM) {
        TSkiffCodecFixture fixture;
        const auto rows = TSkiffCodecFixture::Generate(32);
        const auto data = fixture.Encode("OFF", rows);
        fixture.DecodeAndValidate("", data, rows);
        fixture.DecodeAndValidate("OFF", data, rows);
    }

}

Y_UNIT_TEST_SUITE(TMkqlRawWriterCleanup) {

    Y_UNIT_TEST(RawWriteFailureCanBeAbortedWithoutClose) {
        TRawWriterFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        stream->ThrowOnWrite = true;
        TMkqlWriterImpl writer(stream, TSkiffCodecFixture::BLOCK_SIZE);
        writer.SetSpecs(fixture.Specs);
        fixture.AddRow(writer);
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TTransportError, "raw write");
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
        stream->Abort();
        writer.Abort();
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->SuccessfulFinishes, 0);
    }

    Y_UNIT_TEST(RawFinishFailureCanBeAbortedWithoutRetryingClose) {
        TRawWriterFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        stream->ThrowOnFinish = true;
        TMkqlWriterImpl writer(stream, TSkiffCodecFixture::BLOCK_SIZE);
        writer.SetSpecs(fixture.Specs);
        fixture.AddRow(writer);
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TTransportError, "raw finish");
        stream->Abort();
        writer.Abort();
        writer.Finish();
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->SuccessfulFinishes, 0);
    }

    Y_UNIT_TEST(EncodingFailureIsAbortedWithoutFlushingPartialRow) {
        TRawWriterFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        TMkqlWriterImpl writer(stream, TSkiffCodecFixture::BLOCK_SIZE);
        writer.SetSpecs(fixture.Specs);
        const NUdf::TUnboxedValue row = NUdf::TUnboxedValuePod(new TFailingRow());
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.AddRow(row), TEncodingError, "row encoding");
        stream->Abort();
        writer.Abort();
        UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
    }

    Y_UNIT_TEST(AbortDoesNotFlushBufferedRows) {
        TRawWriterFixture fixture;
        auto stream = MakeIntrusive<TTestRawWriter>();
        TMkqlWriterImpl writer(stream, TSkiffCodecFixture::BLOCK_SIZE);
        writer.SetSpecs(fixture.Specs);
        fixture.AddRow(writer);
        stream->Abort();
        writer.Abort();
        writer.Finish();
        UNIT_ASSERT_VALUES_EQUAL(stream->AbortCalls, 1);
        UNIT_ASSERT_VALUES_EQUAL(stream->WriteCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->FinishCalls, 0);
        UNIT_ASSERT_VALUES_EQUAL(stream->SuccessfulFinishes, 0);
    }
}
