#include <ydb/library/yql/udfs/common/knn/knn-defines.h>

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace {
    namespace NUdf = NYql::NUdf;
    using namespace NKikimr::NMiniKQL;

    struct TMmrTest {
        TScopedAlloc Alloc{__LOCATION__};
        TTypeEnvironment Env{Alloc};
        TMemoryUsageHolder Memory{"MmrTest"};
        THolderFactory Holders{Alloc.Ref(), Memory};
        TDefaultValueBuilder Builder{Holders, NUdf::EValidatePolicy::Exception};
        TOnlyThrowingBindTerminator Terminator;
        TIntrusivePtr<IMutableFunctionRegistry> Registry = CreateFunctionRegistry({})->Clone();
        NUdf::TUnboxedValue Mmr;
        const TString Query = TString("\x01\x02", 2) + char(Format<i8>);

        TMmrTest() {
            FillStaticModules(*Registry);
            const auto settings = NYql::MakeRuntimeSettings();
            TFunctionTypeInfoBuilder types(NYql::UnknownLangVersion, *settings, Env, new TTypeInfoHelper(), "", nullptr, NUdf::TSourcePosition());
            const auto vector = types.Optional()->Item<char*>().Build();
            const auto pair = types.Tuple(2)->Add(vector).Add<ui64>().Build();
            const auto pool = types.List()->Item(pair).Build();
            const auto args = types.Tuple(4)->Add<char*>().Add(pool).Add<ui64>().Add<double>().Build();
            auto userType = types.Tuple(3)->Add(args).Add(types.Struct(0)->Build()).Add(types.Tuple(0)->Build()).Build();

            TFunctionTypeInfo info;
            auto status = Registry->FindFunctionTypeInfo(NYql::UnknownLangVersion, *settings, Env, new TTypeInfoHelper(), nullptr,
                "Knn.Mmr", static_cast<TType*>(userType), {}, 0, NUdf::TSourcePosition(), nullptr, nullptr, &info);
            UNIT_ASSERT_C(status.IsOk(), status.GetError());
            Mmr = NUdf::TUnboxedValuePod(info.Implementation.Release());
        }

        NUdf::TUnboxedValue Run(const NUdf::TUnboxedValue& vector, ui32 count = 1, double weight = 0.5) {
            NUdf::TUnboxedValue* rows = nullptr;
            auto pool = Builder.NewArray(count, rows);
            for (ui32 i = 0; i < count; ++i) {
                NUdf::TUnboxedValue* pair = nullptr;
                rows[i] = Builder.NewArray(2, pair);
                pair[0] = vector;
                pair[1] = NUdf::TUnboxedValuePod(ui64(i));
            }

            const NUdf::TUnboxedValue args[] = {
                Builder.NewString(Query), std::move(pool), NUdf::TUnboxedValuePod(ui64(count)), NUdf::TUnboxedValuePod(weight)
            };
            return Mmr.Run(&Builder, args);
        }
    };
}

Y_UNIT_TEST_SUITE(TKnnMmr) {
    Y_UNIT_TEST(ChecksStoredVectorsBeforeRanking) {
        TMmrTest test;
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run({}), yexception, "non-null");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(test.Builder.NewString("bad")), yexception, "nonzero");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(test.Builder.NewString(TString(65538, 'x'))), yexception, "bytes");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(test.Builder.NewString(TString(2, '\0') + char(Format<i8>))), yexception, "nonzero");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(test.Builder.NewString(TString(1, 'a') + char(Format<i8>))), yexception, "format and dimension");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(test.Builder.NewString(TString(2, 'a') + char(Format<ui8>))), yexception, "format and dimension");
    }

    Y_UNIT_TEST(BoundsWorkAndPreservesInputOrderOnTies) {
        TMmrTest test;
        auto vector = test.Builder.NewString(test.Query);
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(vector, 1, -0.1), yexception, "weight");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(vector, 1, 1.1), yexception, "weight");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(vector, 1, std::numeric_limits<double>::quiet_NaN()), yexception, "weight");
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.Run(vector, 257), yexception, "256 candidates");

        auto result = test.Run(vector, 256);
        UNIT_ASSERT_VALUES_EQUAL(result.GetListLength(), 256);
        for (ui32 i = 0; i < 256; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetElements()[i].Get<ui64>(), i);
        }
    }
}
