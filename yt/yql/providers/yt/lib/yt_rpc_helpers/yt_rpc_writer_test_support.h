#pragma once

#include "yt_rpc_writer.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/fwd.h>

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <yt/yt/client/api/options.h>

#include <yt/yt/client/api/rpc_proxy/api_service_proxy.h>

#include <yt/yt/core/concurrency/async_stream.h>

#include <util/datetime/base.h>

#include <util/generic/function_ref.h>

#include <functional>

namespace NYT::NApi::NRpcProxy {
    class TClient;
} // namespace NYT::NApi::NRpcProxy

namespace NYql::NDqs::NDetail {

    NYT::NApi::TClientOptions MakeRpcWriterClientOptions(const TString& queryToken, TFunctionRef<TString()> getDefaultToken);
    NYT::NApi::NRpcProxy::TApiServiceProxy::TReqWriteTablePtr CreateRpcWriteTableRequest(
        NYT::NApi::NRpcProxy::TClient& client,
        const NYT::TNode& dqWriterOptions);

} // namespace NYql::NDqs::NDetail

namespace NYql::NDqs::NTesting {

    // A narrow seam for lifecycle tests: bypass connection setup only. Buffering,
    // row-stream framing, writes, close and abort use the real writer.
    using TRpcWriterStreamFactory = std::function<NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr()>;

    NYT::TRawTableWriterPtr CreateRpcTableWriterWithStreamFactory(
        TRpcWriterStreamFactory streamFactory,
        TDuration closeTimeout = DQ_RPC_WRITER_CLOSE_TIMEOUT);

} // namespace NYql::NDqs::NTesting
