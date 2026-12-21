#include "bridge_types.h"
#include "invocation_context.h"
#include "native_host.h"

#include "abi/native_host_abi.h"

#include <ydb/public/lib/udf/manifest/manifest.h>

#include <library/cpp/json/json_reader.h>
#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/ascii.h>
#include <util/system/dynlib.h>
#include <util/system/fs.h>
#include <util/system/tempfile.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NUdfStore::NWasm {

using namespace NYdb::NWasm;

namespace {

constexpr TStringBuf NativeHostKeySuffix = "/host";

void* GuestMemory(uint64_t offset, uint64_t size) {
    auto* compartment = GetCurrentCompartment();
    if (!compartment || !GetCurrentInvocationContext() || IsInsideGuestCallback()) {
        return nullptr;
    }
    const auto limit = compartment->GetLinearMemorySize();
    if (offset >= limit || size > limit - offset) {
        return nullptr;
    }
    return compartment->GetHostPointer(offset, size);
}

bool IsIdentifier(TStringBuf value) {
    return !value.empty() && std::all_of(value.begin(), value.end(), [](char c) {
        return IsAsciiAlnum(c) || c == '_';
    });
}

EWebAssemblyValueType ParseType(const NJson::TJsonValue& value) {
    Y_ENSURE(value.IsString(), "Expected a native host value type");
    const auto& type = value.GetString();
    if (type == "i32") {
        return EWebAssemblyValueType::Int32;
    }
    if (type == "i64") {
        return EWebAssemblyValueType::Int64;
    }
    if (type == "f32") {
        return EWebAssemblyValueType::Float32;
    }
    if (type == "f64") {
        return EWebAssemblyValueType::Float64;
    }
    ythrow yexception() << "Unsupported native host value type: " << type;
}

}   // namespace

TString NativeHostKvKey(TStringBuf name) {
    return TString(name).append(NativeHostKeySuffix);
}

bool IsValidNativeModuleName(TStringBuf name) {
    constexpr size_t MaxKvKeySize = 4000;   // ydb/core/keyvalue/keyvalue_state.cpp
    // kv_volume_tool appends "_part_" and a decimal ui64 to multipart keys.
    constexpr size_t MaxPartSuffixSize = sizeof("_part_") - 1 + 20;
    return name.size() <= MaxKvKeySize - NativeHostKeySuffix.size() - MaxPartSuffixSize && IsIdentifier(name) && name != "env" &&
           name != "wasi_snapshot_preview1";
}

void ValidateNativeModuleName(TStringBuf name) {
    Y_ENSURE(IsValidNativeModuleName(name), "Invalid or reserved native host module name: " << name);
}

TNativeHostModulePtr LoadNativeHostModule(const TString& path, const TString& name, TStringBuf manifest) {
    // MiniKQL LoadUdfs disables dlclose even when Register is absent. Host
    // libraries have a separate ABI and must never go through that path.
#ifdef _win32_
    auto library = std::shared_ptr<TDynamicLibrary>(new TDynamicLibrary, [path](TDynamicLibrary* lib) {
        delete lib;
        NFs::Remove(path);
    });
#else
    std::optional<TTempFile> file(std::in_place, path);
    auto library = std::make_shared<TDynamicLibrary>();
#endif
    const auto common = NYdb::NUdfManifest::Parse(manifest);
    ValidateNativeModuleName(name);
    Y_ENSURE(common.Name == name && common.Type == NYdb::NUdfManifest::EModuleType::Library &&
                 common.Kind == NYdb::NUdfManifest::EModuleKind::Native, "Expected matching native library manifest for " << name);

    NJson::TJsonValue root;
    NJson::ReadJsonTree(manifest, &root, true);
    const auto& exports = root["host_exports"];
    Y_ENSURE(exports.IsArray() && !exports.GetArray().empty(), "host_exports must be a non-empty array");
    TVector<TNativeHostFunction> functions;
    THashSet<TString> names;
    TVector<TString> symbols;
    for (const auto& entry : exports.GetArray()) {
        Y_ENSURE(entry.IsMap() && entry["name"].IsString(), "Expected host export name");
        TNativeHostFunction fn;
        fn.Name = entry["name"].GetString();
        Y_ENSURE(IsIdentifier(fn.Name) && names.insert(fn.Name).second, "Invalid or duplicate host export: " << fn.Name);
        Y_ENSURE(!entry.Has("symbol") || entry["symbol"].IsString(), "Expected native symbol name");
        const auto& symbol = entry.Has("symbol") ? entry["symbol"].GetString() : fn.Name;
        Y_ENSURE(IsIdentifier(symbol) && symbol != "YdbWasmBindMemoryV1", "Invalid native symbol: " << symbol);
        symbols.push_back(symbol);
        if (entry.Has("params")) {
            Y_ENSURE(entry["params"].IsArray(), "Expected an array of native parameters");
            for (const auto& param : entry["params"].GetArray()) {
                fn.Params.push_back(ParseType(param));
            }
        }
        if (entry.Has("results")) {
            Y_ENSURE(entry["results"].IsArray() && entry["results"].GetArray().size() <= 1, "Expected at most one native result");
            if (!entry["results"].GetArray().empty()) {
                fn.Result = ParseType(entry["results"].GetArray().front());
            }
        }
        functions.push_back(std::move(fn));
    }
#ifdef _win32_
    library->Open(path.c_str());
#else
    library->Open(path.c_str(), RTLD_NOW | RTLD_LOCAL);
    // The mapping survives unlink. No generation file is left behind if
    // the process exits without running library destructors.
    file.reset();
#endif
    for (size_t i = 0; i < symbols.size(); ++i) {
        functions[i].Address = library->Sym(symbols[i].c_str());
    }
    if (void* bind = library->SymOptional("YdbWasmBindMemoryV1")) {
        reinterpret_cast<TYdbWasmBindMemoryV1>(bind)(&GuestMemory);
    }
    return std::make_shared<TNativeHostModule>(name, functions, std::move(library));
}

}   // namespace NKikimr::NUdfStore::NWasm
