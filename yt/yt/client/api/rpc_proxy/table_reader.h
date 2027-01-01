#pragma once

#include <yt/yt/client/api/public.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/profiling/timing.h>

namespace NYT::NApi::NRpcProxy {

////////////////////////////////////////////////////////////////////////////////

//! |totalTimer| must be started at the moment the reader was requested.
TFuture<ITableReaderPtr> CreateTableReader(
    NConcurrency::IAsyncZeroCopyInputStreamPtr inputStream,
    const NProfiling::TWallTimer& totalTimer);

//! Wraps the stream after its metadata block has been consumed.
//! |totalTimer| must be started at the moment the reader was requested.
IFormattedTableReaderPtr CreateFormattedTableReader(
    NConcurrency::IAsyncZeroCopyInputStreamPtr inputStream,
    const NProfiling::TWallTimer& totalTimer,
    bool isStreamWithStatistics);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NRpcProxy
