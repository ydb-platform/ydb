#pragma once

#include "yt_rpc_writer.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/fwd.h>

#include <yt/yt/client/api/options.h>
#include <yt/yt/core/concurrency/async_stream.h>

#include <util/generic/function_ref.h>

#include <functional>

namespace NYql::NDqs::NDetail {

    NYT::NApi::TClientOptions MakeRpcWriterClientOptions(const TString& queryToken, TFunctionRef<TString()> getDefaultToken);

} // namespace NYql::NDqs::NDetail

namespace NYql::NDqs::NTesting {

    // A narrow seam for lifecycle tests: bypass connection setup only. Buffering,
    // row-stream framing, writes, close and abort use the real writer.
    using TRpcWriterStreamFactory = std::function<NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr()>;

    NYT::TRawTableWriterPtr CreateRpcTableWriterWithStreamFactory(
        TRpcWriterStreamFactory streamFactory);

} // namespace NYql::NDqs::NTesting
