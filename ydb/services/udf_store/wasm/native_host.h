#pragma once

#include <ydb/library/wasm/api/compartment.h>

namespace NKikimr::NUdfStore::NWasm {

void ValidateNativeModuleName(TStringBuf name);

// Only the trusted NATIVE_UNSAFE loader can supply a host manifest and binary.
// Takes ownership of the private, generation-specific file, including on failure.
NYdb::NWasm::TNativeHostModulePtr LoadNativeHostModule(const TString& path, const TString& name, TStringBuf manifest);

}   // namespace NKikimr::NUdfStore::NWasm
