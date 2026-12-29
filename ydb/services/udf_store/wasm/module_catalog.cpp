#include "module_catalog.h"

#include <util/generic/yexception.h>
#include <util/system/guard.h>

namespace NKikimr::NUdfStore::NWasm {

void TWasmModuleCatalog::Register(TWasmModuleArtifactPtr artifact) {
    Y_ENSURE(artifact);
    Y_ENSURE(!artifact->ModuleName.empty());

    with_lock(Mutex_) {
        ByModuleName_[artifact->ModuleName] = artifact;
    }
}

void TWasmModuleCatalog::Unregister(const TString& moduleName) {
    with_lock(Mutex_) {
        ByModuleName_.erase(moduleName);
    }
}

TWasmModuleArtifactPtr TWasmModuleCatalog::FindByModuleName(const TString& moduleName) const {
    with_lock(Mutex_) {
        if (auto it = ByModuleName_.find(moduleName); it != ByModuleName_.end()) {
            return it->second;
        }
    }
    return {};
}

TVector<TString> TWasmModuleCatalog::ListModuleNames() const {
    TVector<TString> result;
    with_lock(Mutex_) {
        result.reserve(ByModuleName_.size());
        for (const auto& [name, _] : ByModuleName_) {
            result.push_back(name);
        }
    }
    return result;
}

void TWasmModuleCatalog::RegisterNative(NYdb::NWasm::TNativeHostModulePtr module) {
    Y_ENSURE(module && !module->Name.empty());
    // Drop the previous generation outside the lock: dlclose runs destructors.
    with_lock(Mutex_) {
        NativeModules_[module->Name].swap(module);
    }
}

void TWasmModuleCatalog::UnregisterNative(const TString& name) {
    NYdb::NWasm::TNativeHostModulePtr retired;
    with_lock(Mutex_) {
        if (auto* slot = NativeModules_.FindPtr(name)) {
            retired.swap(*slot);
            NativeModules_.erase(name);
        }
    }
}

TVector<TWasmModuleCatalog::TResolvedModule> TWasmModuleCatalog::ResolveModules(const TVector<TString>& moduleNames) const {
    TVector<TResolvedModule> result;
    result.reserve(moduleNames.size());
    with_lock(Mutex_) {
        for (const auto& name : moduleNames) {
            auto it = ByModuleName_.find(name);
            if (it == ByModuleName_.end()) {
                ythrow yexception() << "WASM UDF module is not loaded: " << name;
            }
            auto& resolved = result.emplace_back();
            resolved.Artifact = it->second;
            for (const auto& required : it->second->Manifest.RequiredNativeModules) {
                const auto* provider = NativeModules_.FindPtr(required);
                Y_ENSURE(provider, "WASM UDF '" << name << "' requires native host module '" << required << "' which is not loaded");
                resolved.NativeModules.push_back(*provider);
            }
        }
    }
    return result;
}

TWasmModuleCatalog& GetWasmModuleCatalog() {
    static TWasmModuleCatalog catalog;
    return catalog;
}

}   // namespace NKikimr::NUdfStore::NWasm
