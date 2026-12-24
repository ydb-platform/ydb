#pragma once

#include <ydb/core/protos/config.pb.h>

namespace NKikimr::NUdfStore {

// The public upload path and the snapshot loader must agree, including for
// modules installed before a node was restarted with native imports disabled.
inline bool AreWasmNativeHostImportsEnabled(const NKikimrConfig::TUdfStoreConfig& config) {
    return config.GetEnableWasmNativeHostImports() && config.GetEnabled() && config.GetEnableWasmUdf() && config.GetEnableUnsafeNativeUdf() &&
           !config.GetUnsafeNativeUdfDir().empty();
}

}   // namespace NKikimr::NUdfStore
