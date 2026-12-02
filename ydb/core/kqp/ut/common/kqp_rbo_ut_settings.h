#pragma once

namespace NKikimr::NKqp {

inline void DisableRowTableDmlFallbacks(auto& tableService) {
    tableService.SetEnableFallbackToYqlOptimizer(false);
    tableService.SetEnableFallbackOnDML(false);
    // Older schemas predate the separate RBO fallback for row-table reads.
    if constexpr (requires { tableService.SetEnableFallbackOnRowTables(false); }) {
        tableService.SetEnableFallbackOnRowTables(false);
    }
}

} // namespace NKikimr::NKqp
