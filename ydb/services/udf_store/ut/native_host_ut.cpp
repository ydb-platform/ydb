#include "bridge_test_helpers.h"

#include <ydb/services/udf_store/native_host_config.h>
#include <ydb/services/udf_store/wasm/native_host.h>

#include <library/cpp/testing/common/env.h>
#include <util/folder/tempdir.h>
#include <util/system/dynlib.h>
#include <util/system/fs.h>

namespace WAVM::Runtime {
struct ContextRuntimeData;
}   // namespace WAVM::Runtime

namespace NKikimr::NUdfStore::NWasm::NTest {
namespace {

using namespace NYdb::NWasm;

using TBinaryOp = ui64 (*)(WAVM::Runtime::ContextRuntimeData*, ui64, ui64);

ui64 Add(WAVM::Runtime::ContextRuntimeData*, ui64 a, ui64 b) {
    return a + b;
}

ui64 Subtract(WAVM::Runtime::ContextRuntimeData*, ui64 a, ui64 b) {
    return a - b;
}

TNativeHostModulePtr MakeProvider(TBinaryOp fn) {
    auto provider = std::make_shared<TNativeHostModule>();
    provider->Name = "native_math";
    provider->Exports.push_back({ "host_add", reinterpret_cast<void*>(fn), { EWebAssemblyValueType::Int64, EWebAssemblyValueType::Int64 },
        EWebAssemblyValueType::Int64 });
    return provider;
}

constexpr TStringBuf GuestWat = R"((module
    (import "env" "memory" (memory i64 8 2097152))
    (import "env" "BridgeGetInt64" (func $get (param i64) (result i64)))
    (import "env" "BridgeMakeInt64" (func $make (param i64) (result i64)))
    (import "native_math" "host_add" (func $add (param i64 i64) (result i64)))
    (func (export "calc") (param i64) (param $r i64) (param $a i64) (param $b i64)
        (i64.store (local.get $r) (call $make (call $add (call $get (local.get $a)) (call $get (local.get $b))))))))";

std::shared_ptr<TWasmModuleArtifact> Guest() {
    auto artifact = std::make_shared<TWasmModuleArtifact>();
    artifact->ModuleName = "Test";
    artifact->Manifest = ParseManifest(R"({
        "module_name":"Test","module_type":"module","module_kind":"wasm",
        "required_native_modules":["native_math"],
        "functions":[{"name":"calc","argument_types":["Int64","Int64"],"result_type":"Int64"}]})");
    const auto format = EBytecodeFormat::HumanReadable;
    artifact->ModuleBytecode = MakeModuleBytecode(GuestWat, CompileModuleObjectCode(GuestWat, format), format);
    return artifact;
}

}   // namespace

Y_UNIT_TEST_SUITE(TWasmNativeHost) {
    Y_UNIT_TEST(NativeImportsRequireAnExplicitOptIn) {
        NKikimrConfig::TUdfStoreConfig config;
        config.SetEnabled(true);
        config.SetEnableWasmUdf(true);
        config.SetEnableUnsafeNativeUdf(true);
        config.SetUnsafeNativeUdfDir("/tmp/udfs");
        UNIT_ASSERT(!config.HasEnableWasmNativeHostImports());
        UNIT_ASSERT(!AreWasmNativeHostImportsEnabled(config));

        config.SetEnableWasmNativeHostImports(true);
        UNIT_ASSERT(AreWasmNativeHostImportsEnabled(config));
        config.SetEnableUnsafeNativeUdf(false);
        UNIT_ASSERT(!AreWasmNativeHostImportsEnabled(config));
        config.SetEnableUnsafeNativeUdf(true);
        config.SetEnableWasmUdf(false);
        UNIT_ASSERT(!AreWasmNativeHostImportsEnabled(config));
        config.SetEnableWasmUdf(true);
        config.ClearUnsafeNativeUdfDir();
        UNIT_ASSERT(!AreWasmNativeHostImportsEnabled(config));
    }

    Y_UNIT_TEST(GenerationLivesUntilLastCompartment) {
        TBridgeEnv env;
        auto fn = env.Function("calc", { env.Type("Int64"), env.Type("Int64") }, env.Type("Int64"));
        auto call = [&](const TQueryCompartmentHandlePtr& query) {
            TCurrentQueryCompartmentGuard current(query.get());
            TUnboxedValuePod args[] = { TUnboxedValuePod(i64(20)), TUnboxedValuePod(i64(10)) };
            return fn->Invoke(&env.ValueBuilder, args).Get<i64>();
        };
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        catalog.Register(Guest());
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test" }), yexception, "native_math");
        auto first = MakeProvider(Add);
        std::weak_ptr<const TNativeHostModule> retired = first;
        catalog.RegisterNative(std::move(first));
        auto oldQuery = manager.Acquire({ "Test" });
        UNIT_ASSERT_VALUES_EQUAL(call(oldQuery), 30);
        auto clone = oldQuery->Compartment->Clone();
        catalog.RegisterNative(MakeProvider(Subtract));
        auto newQuery = manager.Acquire({ "Test" });
        UNIT_ASSERT_VALUES_EQUAL(call(oldQuery), 30);
        UNIT_ASSERT_VALUES_EQUAL(call(newQuery), 10);

        catalog.UnregisterNative("native_math");
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test" }), yexception, "native_math");
        UNIT_ASSERT_VALUES_EQUAL(call(oldQuery), 30);
        UNIT_ASSERT_VALUES_EQUAL(call(newQuery), 10);
        oldQuery.reset();
        UNIT_ASSERT(!retired.expired());
        clone.reset();
        UNIT_ASSERT(retired.expired());
    }

#ifdef _linux_
    Y_UNIT_TEST(SharedLibraryClosesAfterLastClone) {
        TTempDir dir;
        const TString path = (dir.Path() / "provider.so").GetPath();
        const auto origin = BinaryPath("ydb/tests/functional/udf_store/examples/native_math/libnative_math_host.so");
        const auto load = [&](TStringBuf symbol) {
            NFs::Copy(origin, path);
            return LoadNativeHostModule(path, "native_math",
                TStringBuilder() << R"({"module_name":"native_math","module_type":"library","module_kind":"native",)"
                                 << R"("host_exports":[{"name":"host_add","symbol":")" << symbol
                                 << R"(","params":["i64","i64"],"results":["i64"]}]})");
        };
        auto loaded = [&] {
            TDynamicLibrary probe;
            return probe.TryOpen(path.c_str(), RTLD_NOLOAD | RTLD_NOW);
        };

        UNIT_ASSERT_EXCEPTION(load("missing_symbol"), yexception);
        UNIT_ASSERT(!NFs::Exists(path));
        UNIT_ASSERT(!loaded());

        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        catalog.Register(Guest());
        catalog.RegisterNative(load("native_add"));
        auto query = manager.Acquire({ "Test" });
        auto clone = query->Compartment->Clone();
        catalog.UnregisterNative("native_math");
        query.reset();
        UNIT_ASSERT(NFs::Exists(path));
        UNIT_ASSERT(loaded());
        clone.reset();
        UNIT_ASSERT(!NFs::Exists(path));
        UNIT_ASSERT(!loaded());
    }
#endif

    Y_UNIT_TEST(NativeImportsArePrivateToEachGuest) {
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        catalog.RegisterNative(MakeProvider(Add));
        catalog.Register(Guest());
        auto other = Guest();
        other->ModuleName = "Other";
        other->Manifest.RequiredNativeModules.clear();
        catalog.Register(other);
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test", "Other" }), std::exception, "host_add");
    }

    Y_UNIT_TEST(WrongSignatureFailsToLink) {
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        auto bad = std::make_shared<TNativeHostModule>(*MakeProvider(Add));
        bad->Exports[0].Result = EWebAssemblyValueType::Int32;
        catalog.RegisterNative(bad);
        catalog.Register(Guest());
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test" }), std::exception, "host_add");
    }

    Y_UNIT_TEST(RejectMalformedManifestsBeforeOpeningLibrary) {
        TTempDir dir;
        const TString path = (dir.Path() / "missing.so").GetPath();
        auto load = [&](TStringBuf exports) {
            return LoadNativeHostModule(path, "math",
                TStringBuilder() << R"({"module_name":"math","module_type":"library","module_kind":"native","host_exports":)" << exports << "}");
        };
        UNIT_ASSERT_EXCEPTION_CONTAINS(load("[]"), yexception, "non-empty");
        UNIT_ASSERT_EXCEPTION_CONTAINS(load(R"([{"name":"a"},{"name":"a"}])"), yexception, "duplicate");
        UNIT_ASSERT_EXCEPTION_CONTAINS(load(R"([{"name":"a","results":["i32","i64"]}])"), yexception, "one native result");
        UNIT_ASSERT_EXCEPTION_CONTAINS(load(R"([{"name":"a","params":["pointer"]}])"), yexception, "Unsupported");
        for (auto names : { "false", "[1]", R"(["env"])", R"(["GOT.func"])", R"(["math","math"])" }) {
            UNIT_ASSERT_EXCEPTION(
                ParseManifest(
                    TStringBuilder()
                    << R"({"module_name":"Test","module_type":"module","module_kind":"wasm","functions":[{"name":"f","result_type":"Int64"}],"required_native_modules":)"
                    << names << "}"), yexception);
        }
    }
}   // Y_UNIT_TEST_SUITE(TWasmNativeHost)

}   // namespace NKikimr::NUdfStore::NWasm::NTest
