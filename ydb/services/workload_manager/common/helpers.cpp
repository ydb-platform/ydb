#include "helpers.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/path.h>

#include <ydb/services/workload_manager/events.h>

namespace NKikimr::NWorkloadManager {

TString DatabaseIdToDatabase(TStringBuf databaseId) {
    TStringBuf id;
    TStringBuf database;
    return databaseId.TrySplit("/", id, database) ? CanonizePath(TString(database))   // Serverless
                                                  : CanonizePath(TString(databaseId));   // Dedicated
}

bool IsServerlessDatabaseId(TStringBuf databaseId) {
    const TStringBuf prefix = databaseId.Before('/');
    return prefix.size() < databaseId.size() && prefix.EndsWith(':');
}

NYql::TIssues GroupIssues(const NYql::TIssues& issues, const TString& message) {
    NYql::TIssue rootIssue(message);

    if (issues.Empty()) {
        return { rootIssue };
    }

    if (issues.Size() == 1) {
        const auto& issue = *issues.begin();
        rootIssue.SetCode(issue.GetCode(), issue.GetSeverity());
        rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
        return { rootIssue };
    }

    rootIssue.SetCode(0, NYql::ESeverity::TSeverityIds_ESeverityId_S_INFO);

    for (const NYql::TIssue& issue : issues) {
        if (issue.GetCode() != 0 && issue.GetSeverity() < rootIssue.GetSeverity()) {
            rootIssue.SetCode(issue.GetCode(), issue.GetSeverity());
        }
        rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
    }

    // Admission may tolerate a space error only when all failing operations ran out of space.
    // Check the original issues, since a tablet can attach other codes as details.
    if (TEvContinueRequest::IsDiskFullIssue(rootIssue)) {
        for (const auto& issue : issues) {
            if (issue.GetSeverity() <= NYql::TSeverityIds::S_ERROR && !TEvContinueRequest::IsDiskFullIssue(issue)) {
                rootIssue.SetCode(issue.GetCode(), rootIssue.GetSeverity());
                break;
            }
        }
    }

    return { rootIssue };
}

void ParsePoolSettings(const NKikimrSchemeOp::TResourcePoolDescription& description, NResourcePool::TPoolSettings& poolConfig) {
    poolConfig = NResourcePool::TPoolSettings(description.GetProperties().GetProperties());
}

ui64 SaturationSub(ui64 x, ui64 y) {
    return (x > y) ? x - y : 0;
}

NResourcePool::TPoolSettings PoolSettingsFromConfig(const NKikimrConfig::TWorkloadManagerConfig& workloadManagerConfig) {
    NResourcePool::TPoolSettings poolSettings;
    if (workloadManagerConfig.HasResourceWeight()) {
        poolSettings.ResourceWeight = workloadManagerConfig.GetResourceWeight();
    }

    if (workloadManagerConfig.HasConcurrentQueryLimit()) {
        poolSettings.ConcurrentQueryLimit = workloadManagerConfig.GetConcurrentQueryLimit();
    }

    if (workloadManagerConfig.HasQueueSize()) {
        poolSettings.QueueSize = workloadManagerConfig.GetQueueSize();
    }

    if (workloadManagerConfig.HasQueryCpuLimitPercentPerNode()) {
        poolSettings.QueryCpuLimitPercentPerNode = workloadManagerConfig.GetQueryCpuLimitPercentPerNode();
    }

    if (workloadManagerConfig.HasTotalMemoryLimitPercentPerNode()) {
        poolSettings.TotalMemoryLimitPercentPerNode = workloadManagerConfig.GetTotalMemoryLimitPercentPerNode();
    }

    if (workloadManagerConfig.HasTotalCpuLimitPercentPerNode()) {
        poolSettings.TotalCpuLimitPercentPerNode = workloadManagerConfig.GetTotalCpuLimitPercentPerNode();
    }

    if (workloadManagerConfig.HasDatabaseLoadCpuThreshold()) {
        poolSettings.DatabaseLoadCpuThreshold = workloadManagerConfig.GetDatabaseLoadCpuThreshold();
    }
    return poolSettings;
}

}   // namespace NKikimr::NWorkloadManager
