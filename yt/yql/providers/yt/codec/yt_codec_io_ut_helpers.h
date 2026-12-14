#pragma once

#include "yt_codec.h"

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_mem_info.h>
#include <yql/essentials/minikql/mkql_node.h>

#include <util/generic/yexception.h>

namespace NYql::NCodecTesting {

struct TSkiffCodecFixtureBase {
    TIntrusivePtr<NKikimr::NMiniKQL::IFunctionRegistry> FunctionRegistry;
    NKikimr::NMiniKQL::TScopedAlloc Alloc;
    NKikimr::NMiniKQL::TTypeEnvironment Env;
    NKikimr::NMiniKQL::TMemoryUsageHolder MemInfo;
    NKikimr::NMiniKQL::THolderFactory HolderFactory;
    NCommon::TCodecContext CodecCtx;

    TSkiffCodecFixtureBase()
        : FunctionRegistry(NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::IBuiltinFunctionRegistry::TPtr()))
        , Alloc(__LOCATION__)
        , Env(Alloc)
        , MemInfo("Test")
        , HolderFactory(Alloc.Ref(), MemInfo, FunctionRegistry.Get())
        , CodecCtx(Env, *FunctionRegistry, &HolderFactory)
    {
    }
};

struct TFullBlockSkiffRowFixture: public TSkiffCodecFixtureBase {
    static constexpr size_t BlockSize = 16;
    const TString Value = "abcdefghijklmnopqrstuvwxyz";
    TMkqlIOSpecs Specs;

    TFullBlockSkiffRowFixture() {
        Specs.SetUseSkiff("OFF");
        Specs.Init(CodecCtx, TString(R"({
            tables = [{
                "_yql_row_spec" = { "Type" = ["StructType"; [["value"; ["DataType"; "String"]]]] }
            }]
        })"));
    }
};

class TEncodingError: public yexception {};

class TFailingRow: public NKikimr::NUdf::TBoxedValue {
private:
    NKikimr::NUdf::TUnboxedValue GetElement(ui32) const override {
        throw TEncodingError() << "row encoding";
    }
};

} // namespace NYql::NCodecTesting
