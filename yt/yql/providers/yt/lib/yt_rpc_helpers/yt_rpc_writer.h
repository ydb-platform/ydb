#pragma once

#include <yt/cpp/mapreduce/interface/fwd.h>
#include <yt/cpp/mapreduce/interface/raw_io_interface/fwd.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NYql::NDqs {

bool ResolveRpcWriterSetting(TMaybe<bool> rpcRequested);
bool IsRpcWriterAvailable();
bool ShouldUseRpcWriter(bool rpcRequested, bool rpcAvailable = IsRpcWriterAvailable());
bool GetLocalRpcWriterSetting();

// An empty result selects the external RPC proxy.
TString GetLocalRpcWriterSocketPath(TStringBuf clusterUrl);

NYT::TRawTableWriterPtr CreateRpcTableWriter(
    const TString& clusterUrl,
    const TString& token,
    const NYT::TRichYPath& path,
    const NYT::TFormat& format,
    const NYT::TNode& writerOptions,
    const NYT::TNode& dqWriterOptions);

} // namespace NYql::NDqs
