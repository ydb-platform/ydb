#include "yt_rpc_writer.h"

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <util/string/cast.h>
#include <util/system/env.h>

namespace NYql::NDqs {

bool ResolveRpcWriterSetting(TMaybe<bool> rpcRequested) {
    return rpcRequested.GetOrElse(DEFAULT_USE_RPC_WRITER_IN_DQ);
}

bool ShouldUseRpcWriter(bool rpcRequested, bool rpcAvailable) {
    return rpcAvailable && rpcRequested;
}

bool GetLocalRpcWriterSetting() {
    const auto value = GetEnv("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_WRITES");
    return !value.empty() && FromString<bool>(value);
}

TString GetLocalRpcWriterSocketPath(TStringBuf clusterUrl) {
    if (!GetLocalRpcWriterSetting()) {
        return {};
    }
    const auto proxyAddress = GetEnv("YQL_YT_JOB_PROXY_ADDRESS");
    if (proxyAddress.empty() || TStringBuf(proxyAddress) != clusterUrl) {
        return {};
    }
    return GetEnv("YT_JOB_PROXY_SOCKET_PATH");
}

} // namespace NYql::NDqs
