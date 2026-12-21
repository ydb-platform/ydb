#include "bridge_test_helpers.h"

#include <ydb/services/udf_store/native_host_config.h>
#include <ydb/services/udf_store/wasm/native_host.h>

#include <library/cpp/resource/resource.h>
#include <library/cpp/testing/common/env.h>
#include <util/folder/tempdir.h>
#include <util/system/dynlib.h>
#include <util/system/fs.h>

#include <cstring>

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

TNativeHostModulePtr MakeProvider(TBinaryOp fn, EWebAssemblyValueType result = EWebAssemblyValueType::Int64) {
    const TNativeHostFunction exports[] = { { "host_add", reinterpret_cast<void*>(fn),
        { EWebAssemblyValueType::Int64, EWebAssemblyValueType::Int64 }, result } };
    return std::make_shared<TNativeHostModule>("native_math", exports);
}

ui64 MockHttp(WAVM::Runtime::ContextRuntimeData*, ui64, ui32, ui64 output, ui32 capacity) {
    if (capacity < 8) {
        return 0;
    }
    std::memcpy(GetCurrentCompartment()->GetHostPointer(output, 8), "response", 8);
    return (ui64(200) << 32) | 8;
}

TWasmModuleArtifactPtr Fixture(const TString& name) {
    auto artifact = std::make_shared<TWasmModuleArtifact>();
    artifact->Manifest = ParseManifest(NResource::Find("/" + name + "_manifest.json"));
    artifact->ModuleName = artifact->Manifest.ModuleName;
    const auto wat = NResource::Find("/" + name + ".wat");
    const auto format = EBytecodeFormat::HumanReadable;
    artifact->ModuleBytecode = MakeModuleBytecode(wat, CompileModuleObjectCode(wat, format), format);
    return artifact;
}

constexpr TStringBuf GuestWat = R"((module
    (import "env" "memory" (memory i64 8 2097152))
    (import "env" "BridgeGetInt64" (func $get (param i64) (result i64)))
    (import "env" "BridgeMakeInt64" (func $make (param i64) (result i64)))
    (import "native_math" "host_add" (func $add (param i64 i64) (result i64)))
    (func (export "calc") (param i64) (param $r i64) (param $a i64) (param $b i64)
        (i64.store (local.get $r) (call $make (call $add (call $get (local.get $a)) (call $get (local.get $b))))))))";

std::shared_ptr<TWasmModuleArtifact> Guest(TStringBuf wat = GuestWat) {
    auto artifact = std::make_shared<TWasmModuleArtifact>();
    artifact->ModuleName = "Test";
    artifact->Manifest = ParseManifest(R"({
        "module_name":"Test","module_type":"module","module_kind":"wasm",
        "required_native_modules":["native_math"],
        "functions":[{"name":"calc","argument_types":["Int64","Int64"],"result_type":"Int64"}]})");
    const auto format = EBytecodeFormat::HumanReadable;
    artifact->ModuleBytecode = MakeModuleBytecode(wat, CompileModuleObjectCode(wat, format), format);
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
        UNIT_ASSERT(!NFs::Exists(path));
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
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Other", "Test" }), std::exception, "host_add");

        auto reexport = TString(GuestWat);
        reexport.insert(reexport.rfind(')'), R"((export "host_add" (func $add)))");
        catalog.Register(Guest(reexport));
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test", "Other" }), std::exception, "Cannot re-export native import");
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Other", "Test" }), std::exception, "host_add");
    }

    Y_UNIT_TEST(NativeImportsAreDirectCallsOnly) {
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        catalog.RegisterNative(MakeProvider(Add));
        auto other = Guest(R"((module (func (export "calc") (param i64 i64 i64 i64))))");
        other->ModuleName = "Other";
        other->Manifest.RequiredNativeModules.clear();
        catalog.Register(other);

        const auto withTable = [](TStringBuf extra) {
            auto wat = TString(GuestWat);
            wat.insert(wat.find("(func (export"), R"((import "env" "__indirect_function_table" (table i64 1 funcref)))");
            wat.insert(wat.rfind(')'), extra);
            return Guest(wat);
        };
        for (const auto* extra : {
                 "(elem (i64.const 0) func $add)", "(elem (i64.const 0) funcref (ref.func $add))", "(elem func $add)",
                 "(global funcref (ref.func $add))", "(func (drop (ref.func $add)))",
             }) {
            catalog.Register(withTable(extra));
            UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test", "Other" }), std::exception, "reference to native import");
            UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Other", "Test" }), std::exception, "reference to native import");
        }
        // References to ordinary guest functions are still valid.
        catalog.Register(withTable("(func $local) (elem (i64.const 0) func $local)"));
        UNIT_ASSERT(manager.Acquire({ "Test", "Other" }));
    }

    Y_UNIT_TEST(HttpOutputDoesNotOverwriteAnotherGuest) {
        TBridgeEnv env;
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        const TNativeHostFunction exports[] = { { "host_http_get", reinterpret_cast<void*>(&MockHttp),
            { EWebAssemblyValueType::Int64, EWebAssemblyValueType::Int32, EWebAssemblyValueType::Int64, EWebAssemblyValueType::Int32 },
            EWebAssemblyValueType::Int64 } };
        catalog.RegisterNative(std::make_shared<TNativeHostModule>("native_http", exports));
        catalog.Register(Fixture("local_udf"));
        catalog.Register(Fixture("with_native_http"));
        auto query = manager.Acquire({ "LocalUdf", "WithNativeHttp" });
        TCurrentQueryCompartmentGuard current(query.get());
        env.State->ModuleName = "WithNativeHttp";
        auto get = env.Function("http_get", { env.Type("String") }, env.Type("String"));
        const auto url = env.ValueBuilder.NewString(TStringRef::Of("mock://ok"));
        const auto response = get->Invoke(&env.ValueBuilder, &url);
        UNIT_ASSERT_VALUES_EQUAL(response.AsStringRef(), TStringRef::Of("response"));
        UNIT_ASSERT_VALUES_EQUAL(query->Resident->GuestBytes(), 0);

        env.State->ModuleName = "LocalUdf";
        auto cookie = env.Function("udf_rodata_cookie", {}, env.Type("Optional<Int64>"));
        UNIT_ASSERT_VALUES_EQUAL(cookie->Invoke(&env.ValueBuilder, nullptr).Get<i64>(), 0x0102030405060708ll);
    }

    Y_UNIT_TEST(WrongSignatureFailsToLink) {
        TWasmModuleCatalog catalog;
        TWasmCompartmentManager manager(catalog);
        catalog.RegisterNative(MakeProvider(Add, EWebAssemblyValueType::Int32));
        catalog.Register(Guest());
        UNIT_ASSERT_EXCEPTION_CONTAINS(manager.Acquire({ "Test" }), std::exception, "host_add");
    }

    Y_UNIT_TEST(NativeProviderKeysArePerUpload) {
        UNIT_ASSERT_VALUES_EQUAL(NativeHostKvKey("u1"), "host/u1");
        UNIT_ASSERT_UNEQUAL(NativeHostKvKey("u1"), NativeHostKvKey("u2"));
        UNIT_ASSERT_UNEQUAL(NativeHostKvKey("u1"), "u1");
    }

    Y_UNIT_TEST(NativeProviderNameLimits) {
        const TString longest(3969, 'a');
        for (size_t size : { 251, 252 }) {
            ValidateNativeModuleName(TString(size, 'a'));
        }
        ValidateNativeModuleName(longest);
        UNIT_ASSERT_EXCEPTION_CONTAINS(ValidateNativeModuleName(longest + "a"), yexception, "native host module name");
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
        UNIT_ASSERT_EXCEPTION_CONTAINS(ParseManifest(R"({
            "module_name":"Test","module_type":"module","module_kind":"wasm",
            "required_libraries":["sdk","math"],"required_native_modules":["math"],
            "functions":[{"name":"f","result_type":"Int64"}]})"), yexception, "Ambiguous library dependency");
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
