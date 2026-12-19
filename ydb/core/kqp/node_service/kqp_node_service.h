#pragma once

#include <ydb/core/kqp/compute_actor/kqp_compute_actor_factory.h>

#include <ydb/core/kqp/common/kqp_event_ids.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/yql/dq/runtime/dq_tasks_runner.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/accessor/accessor.h>
#include <ydb/core/protos/tx_datashard.pb.h>

namespace NYql::NDq {
    struct TComputeRuntimeSettings;
    struct TComputeMemoryLimits;
} // namespace NYql::NDq

namespace NKikimr::NKqp {

struct TKqpNodeEvents {
    enum EKqpNodeEvents {
        EvStartKqpTasksRequest = EventSpaceBegin(TKikimrEvents::ES_KQP) + 320,
        EvStartKqpTasksResponse,
        EvFinishKqpTasks,
        EvCancelKqpTasksRequest,
        EvCancelKqpTasksResponse,
    };
};

struct TEvKqpNode {
    struct TEvStartKqpTasksRequest : public TEventPBWithArena<TEvStartKqpTasksRequest, NKikimrKqp::TEvStartKqpTasksRequest, TKqpNodeEvents::EvStartKqpTasksRequest> {
        using TBaseEv = TEventPBWithArena<TEvStartKqpTasksRequest, NKikimrKqp::TEvStartKqpTasksRequest, TKqpNodeEvents::EvStartKqpTasksRequest>;
        using TBaseEv::TEventPBBase;

        TEvStartKqpTasksRequest() = default;
        explicit TEvStartKqpTasksRequest(TIntrusivePtr<NActors::TProtoArenaHolder> arena)
            : TEventPBBase(std::move(arena))
        {}

        // ByteSize of this request walks every task. The planner measures ByteSizeLong()
        // once and remembers a size that fits in ui32. A later interconnect
        // CalculateSerializedSize() reuses it instead of walking the tasks again.
        // A zero cache means the size has not been measured yet.
        ui32 CalculateSerializedSize() const override {
            if (CachedByteSize != 0) {
                return static_cast<ui32>(CachedByteSize);
            }
            const ui32 size = TBaseEv::CalculateSerializedSize();
            CachedByteSize = size;
            return size;
        }

        void RememberSerializedSize(ui32 size) {
            if (size != 0) {
                CachedByteSize = size;
            }
        }

        bool HasRememberedSerializedSize() const {
            return CachedByteSize != 0;
        }
    };

    struct TEvStartKqpTasksResponse : public TEventPB<TEvStartKqpTasksResponse,
        NKikimrKqp::TEvStartKqpTasksResponse, TKqpNodeEvents::EvStartKqpTasksResponse> {};

    struct TEvFinishKqpTask : public TEventLocal<TEvFinishKqpTask, TKqpNodeEvents::EvFinishKqpTasks> {
        const ui64 TxId;
        const ui64 TaskId;
        const bool Success;
        const NYql::TIssues Issues;

        TEvFinishKqpTask(ui64 txId, ui64 taskId, bool success, const NYql::TIssues& issues = {})
            : TxId(txId)
            , TaskId(taskId)
            , Success(success)
            , Issues(issues) {}
    };

    struct TEvCancelKqpTasksRequest : public TEventPB<TEvCancelKqpTasksRequest,
        NKikimrKqp::TEvCancelKqpTasksRequest, TKqpNodeEvents::EvCancelKqpTasksRequest> {};

    struct TEvCancelKqpTasksResponse : public TEventPB<TEvCancelKqpTasksResponse,
        NKikimrKqp::TEvCancelKqpTasksResponse, TKqpNodeEvents::EvCancelKqpTasksResponse> {};
};

NActors::IActor* CreateKqpNodeService(const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    std::shared_ptr<NRm::IKqpResourceManager> resourceManager,
    std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory,
    TIntrusivePtr<TKqpCounters> counters, NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory = nullptr,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup = std::nullopt);

} // namespace NKikimr::NKqp
