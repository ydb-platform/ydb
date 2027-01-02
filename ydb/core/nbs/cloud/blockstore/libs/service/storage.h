#pragma once

#include "public.h"

#include "request.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

namespace NYdb::NBS::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Storage of one disk. A received request is read-only: the caller owns it
// and its Sglist until the future is ready and the caller closes its own
// TGuardedSgList. Acquire, CreateDepender, Create, and Empty on Sglist stay
// valid. Close, SetSgList, and assigning Checksums or Sglist do not compile.
// Close on a copy or on a Create() result still compiles and closes the
// caller's Sglist. Use CreateDepender for a list the layer closes itself.
struct IStorage
{
    virtual ~IStorage() = default;

    // Reads Headers.Range into Sglist. Does not close Sglist.
    // The caller owns the request and the buffer until the future is ready
    // and the caller has closed its own TGuardedSgList.
    [[nodiscard]] virtual NThreading::TFuture<TReadBlocksLocalResponse>
    ReadBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<const TReadBlocksLocalRequest> request) = 0;

    // Writes Sglist to Headers.Range. Empty Checksums means not calculated.
    // Does not change Checksums or close Sglist.
    [[nodiscard]] virtual NThreading::TFuture<TWriteBlocksLocalResponse>
    WriteBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<const TWriteBlocksLocalRequest> request) = 0;

    // Zero is declared and still unimplemented in TFastPathService.
    [[nodiscard]] virtual NThreading::TFuture<TZeroBlocksLocalResponse>
    ZeroBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<const TZeroBlocksLocalRequest> request) = 0;

    virtual void ReportIOError() = 0;
};

struct TStorageAdapter
{
    [[nodiscard]] static NThreading::TFuture<TReadBlocksLocalResponse> Execute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<const TReadBlocksLocalRequest> request);

    [[nodiscard]] static NThreading::TFuture<TWriteBlocksLocalResponse> Execute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<const TWriteBlocksLocalRequest> request);

    [[nodiscard]] static NThreading::TFuture<TZeroBlocksLocalResponse> Execute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<const TZeroBlocksLocalRequest> request);
};

IStoragePtr CreateStorageStub();

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore
