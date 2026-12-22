#include "operation_helpers.h"

#include "client.h"

#include <yt/cpp/mapreduce/common/retry_lib.h>
#include <yt/cpp/mapreduce/common/retry_request.h>

#include <yt/cpp/mapreduce/http/context.h>

#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/interface/raw_client.h>

#include <yt/cpp/mapreduce/interface/logging/yt_log.h>

#include <util/string/builder.h>
#include <util/string/subst.h>

#include <util/system/mutex.h>
#include <util/system/rwlock.h>

namespace NYT::NDetail {

////////////////////////////////////////////////////////////////////////////////

ui64 RoundUpFileSize(ui64 size)
{
    constexpr ui64 roundUpTo = 4ull << 10;
    return (size + roundUpTo - 1) & ~(roundUpTo - 1);
}

bool UseLocalModeOptimization(
    const IRawClientPtr& rawClient,
    const TClientContext& context,
    const IClientRetryPolicyPtr& clientRetryPolicy)
{
    if (!context.Config->EnableLocalModeOptimization) {
        return false;
    }

    static THashMap<TString, bool> localModeMap;
    static TRWMutex mutex;

    {
        TReadGuard guard(mutex);
        auto it = localModeMap.find(context.ServerName);
        if (it != localModeMap.end()) {
            return it->second;
        }
    }

    bool isLocalMode = false;
    TString localModeAttr("//sys/@local_mode_fqdn");
    // We don't want to pollute logs with errors about failed request,
    // so we check if path exists before getting it.
    auto exists = RequestWithRetry<bool>(
        clientRetryPolicy->CreatePolicyForGenericRequest(),
        [&rawClient, &localModeAttr] (TMutationId /*mutationId*/) {
            return rawClient->Exists(
                TTransactionId(),
                localModeAttr,
                TExistsOptions().ReadFrom(EMasterReadKind::Cache));
        });
    if (exists) {
        auto fqdnNode = RequestWithRetry<TNode>(
            clientRetryPolicy->CreatePolicyForGenericRequest(),
            [&rawClient, &localModeAttr] (TMutationId /*mutationId*/) {
                return rawClient->TryGet(
                    TTransactionId(),
                    localModeAttr,
                    TGetOptions().ReadFrom(EMasterReadKind::Cache));
            });
        if (!fqdnNode.IsUndefined()) {
            auto fqdn = to_lower(fqdnNode.AsString());
            isLocalMode = (fqdn == to_lower(TProcessState::Get()->FqdnHostName));
            YT_TLOG_DEBUG("Checking local mode")
                .With("LocalModeFqdn", fqdn)
                .With("FqdnHostName", TProcessState::Get()->FqdnHostName)
                .With("IsLocalMode", isLocalMode);
        }
    }

    {
        TWriteGuard guard(mutex);
        localModeMap[context.ServerName] = isLocalMode;
    }

    return isLocalMode;
}

TString GetOperationWebInterfaceUrl(TStringBuf serverName, TOperationId operationId, const TClientPtr& client)
{
    serverName.ChopSuffix(":80");
    serverName.ChopSuffix(".yt.yandex-team.ru");
    serverName.ChopSuffix(".yt.yandex.net");
    auto operationLinkTemplate = client->GetContext().Config->OperationLinkTemplate.Get(client);
    SubstGlobal(operationLinkTemplate, "{operation_id}", GetGuidAsString(operationId));
    SubstGlobal(operationLinkTemplate, "{id}", GetGuidAsString(operationId));
    SubstGlobal(operationLinkTemplate, "{cluster_ui_host}", serverName);
    SubstGlobal(operationLinkTemplate, "{proxy}", serverName);
    return ::TStringBuilder() << operationLinkTemplate;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDetail
