#pragma once
#include "dq_output.h"
#include "dq_transport.h"

#include <ydb/library/yql/dq/actors/protos/dq_events.pb.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node.h>

#include <limits>

namespace NYql::NDq {

struct TDqAsyncOutputBufferStats : TDqOutputStats {
    ui64 MaxMemoryUsage = 0;
    ui64 MaxRowsInMemory = 0;
    ui64 OutputIndex = 0;
    TString Type;
};

class IDqAsyncOutputBuffer : public IDqOutput {
public:
    using TPtr = TIntrusivePtr<IDqAsyncOutputBuffer>;

    virtual ui64 GetOutputIndex() const = 0;
    virtual const TDqAsyncOutputBufferStats& GetPopStats() const = 0;

    // Return the estimated size. The last whole row may exceed the byte
    // budget, but the batch must never contain more than maxRows entries.
    [[nodiscard]]
    virtual ui64 Pop(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, ui64 bytes, ui64 maxRows = std::numeric_limits<ui64>::max()) = 0;
    [[nodiscard]]
    virtual ui64 Pop(TDqSerializedBatch&, ui64 bytes) = 0;
    // Pop watermark
    [[nodiscard]]
    virtual bool Pop(NDqProto::TWatermark& watermark) = 0;
    // Pop chechpoint. Checkpoints may be taken from sink even after it is finished.
    [[nodiscard]]
    virtual bool Pop(NDqProto::TCheckpoint& checkpoint) = 0;
};

IDqAsyncOutputBuffer::TPtr CreateDqAsyncOutputBuffer(ui64 outputIndex, const TString& type, NKikimr::NMiniKQL::TType* outputType, ui64 maxStoredBytes,
    TCollectStatsLevel level);

} // namespace NYql::NDq
