#pragma once

#include <ydb/core/kqp/executer_actor/kqp_tasks_graph.h>
#include <ydb/core/kqp/node_service/kqp_query_control_plane.h>
#include <ydb/core/kqp/runtime/scheduler/fwd.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>

namespace NKikimr::NKqp {

struct TCurrentQueryResources;

// A single local coordinator replaces the DQ stages of a checked vector
// transaction. The owning data executer keeps authorization, snapshot selection,
// cancellation, reply limits and session lifecycle. No tablet addresses are cached.
class TKqpVectorExecution {
public:
    static std::unique_ptr<TKqpVectorExecution> Prepare(
        const IKqpGateway::TExecPhysicalRequest& request, TKqpTasksGraph& graph,
        const TIntrusivePtr<TUserRequestContext>& context, bool hasBuffer);

    ~TKqpVectorExecution();

    bool IsHnswSearch() const { return Settings.HasHnswEfSearch(); }

    // Returns an admission failure before creating any read actor.
    TMaybe<TString> Start(const TActorId& parent, NYql::NDq::IDqAsyncIoFactory& factory,
        const IKqpGateway::TKqpSnapshot& snapshot, ui64 querySpanId, const NWilson::TTraceId& traceId,
        const NScheduler::NHdrf::NDynamic::TQueryPtr& query);
    bool Poll(NYql::NDq::TDqSerializedBatch& result);
    void FillCurrentStats(TCurrentQueryResources& stats) const;
    void FinishStats(TQueryExecutionStats& stats);

private:
    TKqpVectorExecution(const IKqpGateway::TExecPhysicalRequest& request,
        NKikimrTxDataShard::TKqpVectorSearchSettings settings, TString target,
        TIntrusivePtr<TUserRequestContext> context, ui64 txId);

    const IKqpGateway::TExecPhysicalRequest& Request;
    NKikimrTxDataShard::TKqpVectorSearchSettings Settings;
    const NKqpProto::TKqpPhyVectorExecution& Plan;
    ui64 TxId;
    double CpuTimeUs = 0;
    TString Target;
    TIntrusivePtr<TUserRequestContext> Context;
    TQueryQuotaManagerPtr Quota;
    TTxAllocatorState::TPtr Alloc;
    const NMiniKQL::TType* ResultType = nullptr;
    NYql::NDq::IDqComputeActorAsyncInput* Input = nullptr;
};

} // namespace NKikimr::NKqp
