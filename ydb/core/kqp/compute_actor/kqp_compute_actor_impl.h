#pragma once

#include <ydb/core/kqp/runtime/common/kqp_compute_context.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/actors/compute/dq_task_runner_exec_ctx.h>

namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NYql::NDq;

class TKqpTaskRunnerExecutionContext : public TDqTaskRunnerExecutionContext {
public:
    TKqpTaskRunnerExecutionContext(ui64 txId, const TComputeRuntimeSettings& settings,
        TMaybe<ui8> minFillPercentage, TWakeUpCallback&& wakeUpCallback,
        TErrorCallback&& errorCallback, NMiniKQL::TKqpComputeContextBase& computeCtx, NActors::TActorId selfId)
        : TDqTaskRunnerExecutionContext(txId, std::move(wakeUpCallback), std::move(errorCallback))
        , WithSpilling_(settings.UseSpilling)
        , BlockHashShuffleFastPathPool_(settings.BlockHashShuffleFastPathPool)
        , MinFillPercentage_(minFillPercentage)
        , ComputeCtx_(computeCtx)
    {
        ComputeCtx_.SetRemoteEmbedderWakeupActor(selfId);
    }

    IDqOutputConsumer::TPtr CreateOutputConsumer(const NDqProto::TTaskOutput& outputDesc,
        const NMiniKQL::TType* type, NUdf::IApplyContext*, const NMiniKQL::TTypeEnvironment& typeEnv,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        TVector<IDqOutput::TPtr>&& outputs, NUdf::IPgBuilder* pgBuilder,
        NMiniKQL::EValuePackerVersion packerVersion) const override;

    IDqChannelStorage::TPtr CreateChannelStorage(ui64 channelId, bool withSpilling) const override {
        return TDqTaskRunnerExecutionContext::CreateChannelStorage(channelId, WithSpilling_ || withSpilling);
    }

private:
    const bool WithSpilling_;
    arrow::MemoryPool* const BlockHashShuffleFastPathPool_;
    const TMaybe<ui8> MinFillPercentage_;
    NMiniKQL::TKqpComputeContextBase& ComputeCtx_;
};

} // namespace NKqp
} // namespace NKikimr
