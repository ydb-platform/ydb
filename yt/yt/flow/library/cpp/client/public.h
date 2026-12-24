#pragma once

#include <yt/yt/core/misc/public.h>

#include <string_view>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TControllerChannelCache)

////////////////////////////////////////////////////////////////////////////////

/*
    TODO(mikari): naming
    Pipeline State
    1) Stopped - everything stopped and all internal queues is empty.
    2) Paused - everything stopped but some internal queues may not be empty.
    3) Working - usual work.
    4) Draining - preparing to stop pipeline.
        Injection of new messages and trigger activation disabled, waiting for emptiness of internal queues.
    5) Pausing - preparing to pause pipeline.
    6) Completed - everything has been processed.
*/
DEFINE_ENUM(EPipelineState,
    ((Unknown)        (0))
    ((Stopped)        (1))
    ((Paused)         (2))
    ((Working)        (3))
    ((Draining)       (4))
    ((Pausing)        (5))
    ((Completed)      (6))
);

YT_DEFINE_ERROR_ENUM(
    ((SpecVersionMismatch)             (3300))
    ((PipelineStateVersionMismatch)    (3301))
    ((FlowViewKeeperIsNotInitialized)  (3302))
    // FlowCoreTarget value differs from the running controller binary; fail-fast.
    ((FlowCoreTargetMismatch)          (3305))
    // FlowCoreTarget version moved between read and CAS write; retryable.
    ((FlowCoreTargetVersionMismatch)   (3303))
    ((GracefulShutdown)                (3304))
    // The worker cancelled the job after being disconnected from the controller for too long.
    ((AbandonedJob)                    (3306))
    ((TimerStoreLimitExceeded)         (3307))
    ((PartitionKeyLimitExceeded)       (3308))
    ((PersistedStateSnapshotOutdated)   (3309))
    ((NotAFlowPipeline)                (3310))
    ((UnsupportedFlowPipelineFormat)   (3311))
    ((CompanionBatchTooLarge)           (3312))
    ((ThrottlerConfigurationMismatch)   (3313))
    ((JobLeaseExpired)                 (3314))
);

YT_DEFINE_STRONG_TYPEDEF(TVersion, i64);

////////////////////////////////////////////////////////////////////////////////

constexpr std::string_view PipelineFormatVersionAttribute = "pipeline_format_version";
constexpr std::string_view LeaderControllerAddressAttribute = "leader_controller_address";
constexpr std::string_view MonitoringProjectAttribute = "monitoring_project";
constexpr std::string_view MonitoringClusterAttribute = "monitoring_cluster";
constexpr std::string_view IdAttribute = "id";

//! Stops retries within the current job when true on any error node.
inline constexpr char FlowNonRetriableAttribute[] = "flow_non_retriable";

//! Cypress node under the pipeline path that the Cypress election backend locks exclusively.
inline constexpr TStringBuf LeaderControllerLockName = "leader_controller_lock";

//! Row key in the flow_control dynamic table whose value is the YSON-serialized leader
//! controller node info (see TNodeInfo). Supersedes the deprecated
//! LeaderControllerAddressAttribute Cypress attribute.
inline constexpr TStringBuf LeaderControllerKey = "leader_controller";

//! Field inside the LeaderControllerKey value map that holds the controller RPC address.
//! Must match the "rpc_address" parameter registered by TNodeInfo.
inline constexpr TStringBuf LeaderControllerRpcAddressField = "rpc_address";

inline constexpr TStringBuf LeaderControllerCertificatePemField = "certificate_pem";

constexpr int CurrentPipelineFormatVersion = 1;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
