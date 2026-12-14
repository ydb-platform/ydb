#include <ydb/library/yql/providers/dq/mkql/parser.h>

#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/time_provider/time_provider.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/providers/common/mkql/yql_provider_mkql.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/public/udf/udf_validate.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <memory>

using namespace NKikimr::NMiniKQL;
using namespace NYql::NUdf;

TIntrusivePtr<IFunctionRegistry> InitFunctionRegistry() {
    auto functionRegistry = CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone();
    FillStaticModules(*functionRegistry);
    return functionRegistry;
}

namespace {
auto FunctionRegistry = InitFunctionRegistry();

std::vector<NYql::NUdf::TUnboxedValue> FetchAll(NYql::NUdf::TUnboxedValue iterator) {
    std::vector<NYql::NUdf::TUnboxedValue> res;

    NYql::NUdf::TUnboxedValue item;
    while (iterator.Fetch(item) == EFetchStatus::Ok) {
        res.emplace_back(item);
    }

    return res;
}

TUnboxedValue GetElement(const TUnboxedValue& item, const TStructType* itemType, const TString fieldName) {
    return item.GetElement(itemType->GetMemberIndex(fieldName));
}

// TStructType* CombineStructs(TProgramBuilder& pgmBuilder, const TStructType* inputType, const TStructType* parseType) {
//     std::vector<std::pair<std::string_view, NKikimr::NMiniKQL::TType*>> members;

//     for (auto i = 0U; i < inputType->GetMembersCount(); i++) {
//         if (inputType->GetMemberName(i) == "Data") {
//             continue;
//         }

//         members.emplace_back(inputType->GetMemberName(i), inputType->GetMemberType(i));
//     }

//     for (auto i = 0U; i < parseType->GetMembersCount(); i++) {
//         members.emplace_back(parseType->GetMemberName(i), parseType->GetMemberType(i));
//     }

//     return static_cast<TStructType*>(pgmBuilder.NewStructType(members));
// }

struct TSetup {
    TSetup()
        : Alloc(__LOCATION__)
        , TypeEnv(Alloc)
        , PgmBuilder(TypeEnv, *FunctionRegistry)
        , ExptCtx()
        , Compiler()
        , BuildCtx(Compiler, PgmBuilder, ExptCtx)
        , RandomProvider(CreateDeterministicRandomProvider(1))
        , TimeProvider(CreateDeterministicTimeProvider(10000000))
    {
    }

    std::vector<TUnboxedValue> Run(TRuntimeNode input, NKikimr::NMiniKQL::TType* inputItemType, NKikimr::NMiniKQL::TType* parseItemType,
        NKikimr::NMiniKQL::TType* finalItemType, std::unordered_map<TString, ui32>&& metadataColumns, TString format, TString compression,
        TMaybe<TRuntimeNode> extraColumnsByPathIndex = {})
    {
        auto parseNode = NYql::BuildParseCall({}, input, extraColumnsByPathIndex, std::move(metadataColumns), format, compression, {},
            PgmBuilder.NewStreamType(inputItemType), parseItemType, finalItemType, BuildCtx);

        const auto pgmReturn = PgmBuilder.FromFlow(PgmBuilder.NarrowMap(parseNode, [&](TRuntimeNode::TList items) -> TRuntimeNode {
            return PgmBuilder.NewTuple(items);
        }));

        Graph = BuildGraph(pgmReturn);

        return FetchAll(Graph->GetValue());
    }

    std::tuple<TRuntimeNode, NKikimr::NMiniKQL::TType*> BuildRawInputStream(std::vector<TString>&& data) {
        std::vector<TRuntimeNode> tmp;
        for (const auto& item : data) {
            tmp.emplace_back(PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>(item));
        }

        auto inputList = PgmBuilder.NewList(PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String), { tmp });
        auto inputStream = PgmBuilder.Iterator(inputList, {});

        return { inputStream, PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String) };
    }

    std::tuple<TRuntimeNode, NKikimr::NMiniKQL::TStructType*> BuildTupleInputStream(const std::vector<std::tuple<TString, ui32, TString>>& data)
    {
        std::vector<TRuntimeNode> tmp;

        auto itemType = PgmBuilder.NewTupleType({
            PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String), PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::Uint32),
            PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String),
        });

        for (const auto& [val1, val2, val3] : data) {
            tmp.emplace_back(PgmBuilder.NewTuple({ PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>(val1),
                PgmBuilder.NewDataLiteral<ui32>(val2), PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>(val3) }));
        }

        auto inputList = PgmBuilder.NewList(itemType, { tmp });
        auto inputStream = PgmBuilder.Iterator(inputList, {});

        return { inputStream, static_cast<TStructType*>(itemType) };
    }

    std::tuple<TRuntimeNode, NKikimr::NMiniKQL::TStructType*> BuildTupleInputStream2(const std::vector<std::tuple<TString, ui64, TString>>& data)
    {
        std::vector<TRuntimeNode> tmp;

        auto itemType = PgmBuilder.NewTupleType({
            PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String), PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::Uint64),
            PgmBuilder.NewDataType(NYql::NUdf::EDataSlot::String),
        });

        for (const auto& [val1, val2, val3] : data) {
            tmp.emplace_back(PgmBuilder.NewTuple({ PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>(val1),
                PgmBuilder.NewDataLiteral<ui64>(val2), PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>(val3) }));
        }

        auto inputList = PgmBuilder.NewList(itemType, { tmp });
        auto inputStream = PgmBuilder.Iterator(inputList, {});

        return { inputStream, static_cast<TStructType*>(itemType) };
    }

    TStructType* BuildStructType(std::vector<std::tuple<TString, NYql::NUdf::EDataSlot>> fields) {
        std::vector<std::pair<std::string_view, NKikimr::NMiniKQL::TType*>> tmp;
        for (const auto& [name, dataSlot] : fields) {
            tmp.emplace_back(name, PgmBuilder.NewDataType(dataSlot));
        }

        return static_cast<TStructType*>(PgmBuilder.NewStructType(tmp));
    }

private:
    TScopedAlloc Alloc;
    TTypeEnvironment TypeEnv;

public:
    TProgramBuilder PgmBuilder;

private:
    THolder<IComputationGraph> BuildGraph(TRuntimeNode pgm, const std::vector<TNode*>& entryPoints = std::vector<TNode*>()) {
        Explorer.Walk(pgm.GetNode(), TypeEnv);
        TComputationPatternOpts opts(Alloc.Ref(), TypeEnv, GetBuiltinFactory(), FunctionRegistry.Get(), EValidateMode::None,
            EValidatePolicy::Exception, "OFF", EGraphPerProcess::Multi);
        Pattern = MakeComputationPattern(Explorer, pgm, entryPoints, opts);
        TComputationOptsFull compOpts = opts.ToComputationOptions(*RandomProvider, *TimeProvider);
        THolder<IComputationGraph> graph = Pattern->Clone(compOpts);
        Terminator.reset(new TBindTerminator(graph->GetTerminator()));
        return graph;
    }

    NYql::TExprContext ExptCtx;
    NYql::NCommon::TMkqlCommonCallableCompiler Compiler;
    NYql::NCommon::TMkqlBuildContext BuildCtx;

    TExploringNodeVisitor Explorer;
    IComputationPattern::TPtr Pattern;
    std::unique_ptr<TBindTerminator> Terminator;

    TIntrusivePtr<IRandomProvider> RandomProvider;
    TIntrusivePtr<ITimeProvider> TimeProvider;

    THolder<IComputationGraph> Graph;
};

}   // namespace

Y_UNIT_TEST_SUITE(TParserTest) {
    Y_UNIT_TEST(TestStringRaw) {
        TSetup setup;

        std::vector<TString> expected{ "123", "456", "789" };

        auto [inputStream, inputItemType] = setup.BuildRawInputStream({ "123", "456", "789" });
        auto outputItemType = setup.BuildStructType({ { "Data", NYql::NUdf::EDataSlot::String } });

        auto actual = setup.Run(inputStream, inputItemType, outputItemType, outputItemType, {}, "raw", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            const auto element = actual[i].GetElement(0);
            UNIT_ASSERT_EQUAL(TString(element.AsStringRef()), expected[i]);
        }
    }

    Y_UNIT_TEST(TestStringRawCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildRawInputStream(
            { Base64Decode("H4sIAAAAAAAACsutVChJLS4BAEYg2mMHAAAA"), Base64Decode("H4sIAAAAAAAACsvILFYoSS0uAQAqnE7NCAAAAA==") });
        std::vector<TString> expected{ "my test", "his test" };

        auto outputItemType = setup.BuildStructType({ { "Data", NYql::NUdf::EDataSlot::String } });

        auto actual = setup.Run(inputStream, inputItemType, outputItemType, outputItemType, {}, "raw", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            const auto element = actual[i].GetElement(0);
            UNIT_ASSERT_EQUAL(TString(element.AsStringRef()), expected[i]);
        }
    }

    Y_UNIT_TEST(TestTupleRaw) {
        TSetup setup;

        std::vector<std::tuple<TString, ui32, TString>> expected{ { "123", 45, "567" }, { "456", 87, "987" } };
        auto [inputStream, inputItemType] = setup.BuildTupleInputStream(expected);

        auto* parseItemType = setup.BuildStructType({
            { "Data", NYql::NUdf::EDataSlot::String },
        });

        auto* finalItemType = setup.BuildStructType({
            { "Data", NYql::NUdf::EDataSlot::String },
            { "_yql_sys_meta_field1", NYql::NUdf::EDataSlot::String },
            { "_yql_sys_meta_field2", NYql::NUdf::EDataSlot::String },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "_yql_sys_meta_field1", 1 },
            { "_yql_sys_meta_field2", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "raw", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 3);

            const auto dataElement = GetElement(actual[i], finalItemType, "Data");
            const auto metaElement1 = GetElement(actual[i], finalItemType, "_yql_sys_meta_field1");
            const auto metaElement2 = GetElement(actual[i], finalItemType, "_yql_sys_meta_field2");

            UNIT_ASSERT_EQUAL(TString(dataElement.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(metaElement1.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(metaElement2.AsStringRef()), std::get<2>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleRawCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream({ { Base64Decode("H4sIAAAAAAAACsutVChJLS4BAEYg2mMHAAAA"), 45, "567" },
            { Base64Decode("H4sIAAAAAAAACsvILFYoSS0uAQAqnE7NCAAAAA=="), 87, "987" } });
        std::vector<std::tuple<TString, ui32, TString>> expected{ { "my test", 45, "567" }, { "his test", 87, "987" } };

        auto* parseItemType = setup.BuildStructType({
            { "Data", NYql::NUdf::EDataSlot::String },
        });

        auto* finalItemType = setup.BuildStructType({
            { "Data", NYql::NUdf::EDataSlot::String },
            { "_yql_sys_meta_field1", NYql::NUdf::EDataSlot::String },
            { "_yql_sys_meta_field2", NYql::NUdf::EDataSlot::String },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "_yql_sys_meta_field1", 1 },
            { "_yql_sys_meta_field2", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "raw", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 3);

            const auto dataElement = GetElement(actual[i], finalItemType, "Data");
            const auto metaElement1 = GetElement(actual[i], finalItemType, "_yql_sys_meta_field1");
            const auto metaElement2 = GetElement(actual[i], finalItemType, "_yql_sys_meta_field2");

            UNIT_ASSERT_EQUAL(TString(dataElement.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(metaElement1.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(metaElement2.AsStringRef()), std::get<2>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestStringJsonEachRow) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildRawInputStream({ "{\"field1\": \"val1\", \"field2\": 34}", "{\"field1\": \"val3\", \"field2\": 78}" });
        std::vector<std::tuple<TString, ui32>> expected{ { "val1", 34 }, { "val3", 78 } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, {}, "json_each_row", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 2);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field2");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestStringJsonEachRowCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildRawInputStream({ Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFU0lGAiBgBRYxNagEZV5/QIAAAAA=="),
                Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFW0lGAiBgBRcwtagEOIB+vIAAAAA==") });
        std::vector<std::tuple<TString, ui32>> expected{ { "val1", 34 }, { "val3", 78 } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, {}, "json_each_row", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 2);

            const auto element1 = GetElement(actual[i], parseItemType, "field1");
            const auto element2 = GetElement(actual[i], parseItemType, "field2");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleJsonEachRow) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream(
            { { "{\"field1\": \"val1\", \"field4\": 34}", 56, "test2" }, { "{\"field1\": \"val3\", \"field4\": 78}", 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val3", 78, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_each_row", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleJsonEachRowCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildTupleInputStream({ { Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFU0lGAiJgARYxNagEjYk+zIAAAAA=="), 56, "test2" },
                { Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFW0lGAiJgARcwtagE0Fc/MIAAAAA=="), 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val3", 78, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual =
            setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_each_row", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestStuctJsonEachRowMultiple) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildTupleInputStream({ { "{\"field1\": \"val1\", \"field4\": 34}\n{\"field1\": \"val2\", \"field4\": 37}", 56, "test2" },
                { "{\"field1\": \"val3\", \"field4\": 46}\n{\"field1\": \"val4\", \"field4\": 12}", 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val2", 37, 56, "test2" },
            { "val3", 46, 87, "test3" }, { "val4", 12, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_each_row", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleJsonEachRowMultipleCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream(
            { { Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFU0lGAiJgARYxNarmqURUYoSowrwUA2RfqWUEAAAA="), 56, "test2" },
                { Base64Decode("H4sIAAAAAAAACqtWSstMzUkxVLJSUCpLzDFW0lGAiJgARUzMarmqURWYoCgwNKoFAOG/w0tBAAAA"), 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val2", 37, 56, "test2" },
            { "val3", 46, 87, "test3" }, { "val4", 12, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual =
            setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_each_row", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestStringJsonList) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildRawInputStream({ "[{\"field1\": \"val1\", \"field2\": 34}]", "[{\"field1\": \"val3\", \"field2\": 78}]" });
        std::vector<std::tuple<TString, ui32>> expected{ { "val1", 34 }, { "val3", 78 } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, {}, "json_list", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 2);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field2");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleJsonList) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream(
            { { "[{\"field1\": \"val1\", \"field4\": 34}]", 56, "test2" }, { "[{\"field1\": \"val3\", \"field4\": 78}]", 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val3", 78, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_list", "");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestTupleJsonListCompression) {
        TSetup setup;

        auto [inputStream, inputItemType] =
            setup.BuildTupleInputStream({ { Base64Decode("H4sIAAAAAAAACouuVkrLTM1JMVSyUlAqS8wxVNJRgIiYAEWMTWpjAfepin8iAAAA"), 56, "test2" },
                { Base64Decode("H4sIAAAAAAAACouuVkrLTM1JMVSyUlAqS8wxVtJRgIiYAEXMLWpjAUesJvwiAAAA"), 87, "test3" } });
        std::vector<std::tuple<TString, ui32, ui32, TString>> expected{ { "val1", 34, 56, "test2" }, { "val3", 78, 87, "test3" } };

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
            { "field3", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        std::unordered_map<TString, ui32> metadataColumns{
            { "field2", 1 },
            { "field3", 2 },
        };

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_list", "gzip");

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field4");
            const auto element3 = GetElement(actual[i], finalItemType, "field2");
            const auto element4 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element3.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element4.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestExtraColRaw) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream2({ { "val1", 0, "test2" }, { "val2", 1, "test3" } });

        auto parseItemType = setup.BuildStructType({ { "Data", NYql::NUdf::EDataSlot::String } });

        auto finalItemType = setup.BuildStructType({
            { "Data", NYql::NUdf::EDataSlot::String },   // from parsing
            { "field1", NYql::NUdf::EDataSlot::String },   // from extra columns
            { "field2", NYql::NUdf::EDataSlot::Uint32 },   // from extra columns
            { "field3", NYql::NUdf::EDataSlot::String },   // from metadata
        });

        std::unordered_map<TString, ui32> metadataColumns{ { "field3", 2 } };

        std::vector<std::tuple<TString, TString, ui32, TString>> expected{ { "val1", "extra_val1", 345, "test2" },
            { "val2", "extra_val2", 534, "test3" } };

        auto extraColType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto extraCol = setup.PgmBuilder.NewList(
            extraColType, {
                              setup.PgmBuilder.NewStruct(extraColType,
                                  {
                                      { "field1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val1") },
                                      { "field2", setup.PgmBuilder.NewDataLiteral<ui32>(345) },
                                  }),
                              setup.PgmBuilder.NewStruct(
                                  extraColType, {
                                                    { "field1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val2") },
                                                    { "field2", setup.PgmBuilder.NewDataLiteral<ui32>(534) },
                                                }),
                          });

        const auto actual = setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "raw", "", extraCol);

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 4);

            const auto element0 = GetElement(actual[i], finalItemType, "Data");
            const auto element1 = GetElement(actual[i], finalItemType, "field1");
            const auto element2 = GetElement(actual[i], finalItemType, "field2");
            const auto element3 = GetElement(actual[i], finalItemType, "field3");
            UNIT_ASSERT_EQUAL(TString(element0.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element3.AsStringRef()), std::get<3>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestExtraColJsonList) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream2(
            { { "[{\"field1\": \"val1\", \"field4\": 34}]", 0, "test2" }, { "[{\"field1\": \"val3\", \"field4\": 78}]", 1, "test3" } });

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },   // from parsing
            { "field2_1", NYql::NUdf::EDataSlot::String },   // from extra columns
            { "field2_2", NYql::NUdf::EDataSlot::Uint32 },   // from extra columns
            { "field3", NYql::NUdf::EDataSlot::String },   // from metadata
            { "field4", NYql::NUdf::EDataSlot::Uint32 },   // from parsing
        });

        std::unordered_map<TString, ui32> metadataColumns{ { "field3", 2 } };

        std::vector<std::tuple<TString, TString, ui32, TString, ui32>> expected{ { "val1", "extra_val1", 345, "test2", 34 },
            { "val3", "extra_val2", 534, "test3", 78 } };

        auto extraColType = setup.BuildStructType({
            { "field2_1", NYql::NUdf::EDataSlot::String },
            { "field2_2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto extraCol = setup.PgmBuilder.NewList(
            extraColType, {
                              setup.PgmBuilder.NewStruct(extraColType,
                                  {
                                      { "field2_1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val1") },
                                      { "field2_2", setup.PgmBuilder.NewDataLiteral<ui32>(345) },
                                  }),
                              setup.PgmBuilder.NewStruct(
                                  extraColType, {
                                                    { "field2_1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val2") },
                                                    { "field2_2", setup.PgmBuilder.NewDataLiteral<ui32>(534) },
                                                }),
                          });

        const auto actual =
            setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_list", "", extraCol);

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 5);

            const auto element0 = GetElement(actual[i], finalItemType, "field1");
            const auto element1 = GetElement(actual[i], finalItemType, "field2_1");
            const auto element2 = GetElement(actual[i], finalItemType, "field2_2");
            const auto element3 = GetElement(actual[i], finalItemType, "field3");
            const auto element4 = GetElement(actual[i], finalItemType, "field4");
            UNIT_ASSERT_EQUAL(TString(element0.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element3.AsStringRef()), std::get<3>(expected[i]));
            UNIT_ASSERT_EQUAL(element4.Get<ui32>(), std::get<4>(expected[i]));
        }
    }

    Y_UNIT_TEST(TestExtraColJsonEachRow) {
        TSetup setup;

        auto [inputStream, inputItemType] = setup.BuildTupleInputStream2(
            { { "[{\"field1\": \"val1\", \"field4\": 34}]", 0, "test2" }, { "[{\"field1\": \"val3\", \"field4\": 78}]", 1, "test3" } });

        auto parseItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },
            { "field4", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto finalItemType = setup.BuildStructType({
            { "field1", NYql::NUdf::EDataSlot::String },   // from parsing
            { "field2_1", NYql::NUdf::EDataSlot::String },   // from extra columns
            { "field2_2", NYql::NUdf::EDataSlot::Uint32 },   // from extra columns
            { "field3", NYql::NUdf::EDataSlot::String },   // from metadata
            { "field4", NYql::NUdf::EDataSlot::Uint32 },   // from parsing
        });

        std::unordered_map<TString, ui32> metadataColumns{ { "field3", 2 } };

        std::vector<std::tuple<TString, TString, ui32, TString, ui32>> expected{ { "val1", "extra_val1", 345, "test2", 34 },
            { "val3", "extra_val2", 534, "test3", 78 } };

        auto extraColType = setup.BuildStructType({
            { "field2_1", NYql::NUdf::EDataSlot::String },
            { "field2_2", NYql::NUdf::EDataSlot::Uint32 },
        });

        auto extraCol = setup.PgmBuilder.NewList(
            extraColType, {
                              setup.PgmBuilder.NewStruct(extraColType,
                                  {
                                      { "field2_1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val1") },
                                      { "field2_2", setup.PgmBuilder.NewDataLiteral<ui32>(345) },
                                  }),
                              setup.PgmBuilder.NewStruct(
                                  extraColType, {
                                                    { "field2_1", setup.PgmBuilder.NewDataLiteral<NYql::NUdf::EDataSlot::String>("extra_val2") },
                                                    { "field2_2", setup.PgmBuilder.NewDataLiteral<ui32>(534) },
                                                }),
                          });

        const auto actual =
            setup.Run(inputStream, inputItemType, parseItemType, finalItemType, std::move(metadataColumns), "json_each_row", "", extraCol);

        UNIT_ASSERT_EQUAL(expected.size(), actual.size());
        for (auto i = 0U; i < actual.size(); i++) {
            UNIT_ASSERT_EQUAL(actual[i].GetListLength(), 5);

            const auto element0 = GetElement(actual[i], finalItemType, "field1");
            const auto element1 = GetElement(actual[i], finalItemType, "field2_1");
            const auto element2 = GetElement(actual[i], finalItemType, "field2_2");
            const auto element3 = GetElement(actual[i], finalItemType, "field3");
            const auto element4 = GetElement(actual[i], finalItemType, "field4");
            UNIT_ASSERT_EQUAL(TString(element0.AsStringRef()), std::get<0>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element1.AsStringRef()), std::get<1>(expected[i]));
            UNIT_ASSERT_EQUAL(element2.Get<ui32>(), std::get<2>(expected[i]));
            UNIT_ASSERT_EQUAL(TString(element3.AsStringRef()), std::get<3>(expected[i]));
            UNIT_ASSERT_EQUAL(element4.Get<ui32>(), std::get<4>(expected[i]));
        }
    }
}
