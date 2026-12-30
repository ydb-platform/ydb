#pragma once

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>

namespace NKikimr::NKqp {

inline void DisableRowTableDmlFallbacks(auto& tableService) {
    tableService.SetEnableFallbackToYqlOptimizer(false);
    tableService.SetEnableFallbackOnDML(false);
    tableService.SetEnableFallbackOnMultipleStatements(false);
    // Older schemas predate the separate RBO fallback for row-table reads.
    if constexpr (requires { tableService.SetEnableFallbackOnRowTables(false); }) {
        tableService.SetEnableFallbackOnRowTables(false);
    }
}

// Exercise row-table SELECTs with the requested optimizer regardless of the rollout defaults.
inline NKikimrConfig::TAppConfig RowTablePlanConfig(bool newRbo, NKikimrConfig::TAppConfig appConfig = {}) {
    auto& config = *appConfig.MutableTableServiceConfig();
    config.SetEnableNewRBO(newRbo);
    config.SetNewRBORolloutRatio(1.0);
    config.SetEnableFallbackOnRowTables(false);
    config.SetEnableFallbackOnDML(true);
    config.SetEnableFallbackOnMultipleStatements(false);
    return appConfig;
}

// These tests assert a BlockHash operator on the new optimizer path.
inline NKikimrConfig::TAppConfig RowTableJoinPlanConfig(bool newRbo) {
    auto appConfig = RowTablePlanConfig(newRbo);
    appConfig.MutableTableServiceConfig()->SetUseBlockHashJoin(newRbo);
    return appConfig;
}

} // namespace NKikimr::NKqp
