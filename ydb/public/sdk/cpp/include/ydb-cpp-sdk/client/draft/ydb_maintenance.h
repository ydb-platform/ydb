#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/common_client/settings.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/request_settings.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/datetime/base.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace NYdb::inline Dev::NMaintenance {

struct TListClusterNodesSettings : public TOperationRequestSettings<TListClusterNodesSettings> {};
struct TCreateMaintenanceTaskSettings : public TOperationRequestSettings<TCreateMaintenanceTaskSettings> {};
struct TGetMaintenanceTaskSettings : public TOperationRequestSettings<TGetMaintenanceTaskSettings> {};
struct TRefreshMaintenanceTaskSettings : public TOperationRequestSettings<TRefreshMaintenanceTaskSettings> {};
struct TCompleteActionSettings : public TOperationRequestSettings<TCompleteActionSettings> {};
struct TDropMaintenanceTaskSettings : public TOperationRequestSettings<TDropMaintenanceTaskSettings> {};

struct TListMaintenanceTasksSettings : public TOperationRequestSettings<TListMaintenanceTasksSettings> {
    // Filter by the task creator's non-empty SID. Omit to list all tasks.
    FLUENT_SETTING_OPTIONAL(std::string, User);
};

enum class EItemState {
    UNSPECIFIED = 0,
    UP = 1,
    MAINTENANCE = 2,
    DOWN = 3,
};

enum class ENodeType {
    Unknown,
    Storage,
    Dynamic,
};

enum class ENodeRole {
    Unknown,
    StateStorage,
    StaticGroup,
    SystemTablet,
};

struct TNode {
    uint32_t NodeId = 0;
    std::string Host;
    uint32_t Port = 0;
    std::optional<NDiscovery::TNodeLocation> Location;
    EItemState State = EItemState::UNSPECIFIED;
    ENodeType Type = ENodeType::Unknown;
    std::string Tenant; // Dynamic nodes only.
    std::optional<TInstant> StartTime;
    std::string Version;
    std::vector<ENodeRole> Roles;
};

enum class EAvailabilityMode {
    UNSPECIFIED = 0,
    STRONG = 1,
    WEAK = 2,
    FORCE = 3, // Skips storage and state storage checks; may cause data unavailability.
    SMART = 4,
};

struct TMaintenanceTaskOptions {
    // Must be unique. This is not an idempotency key.
    std::string TaskUid;
    std::string Description;
    EAvailabilityMode AvailabilityMode = EAvailabilityMode::STRONG;
    // Check permissions without taking locks. Only supported for lock actions.
    bool DryRun = false;
    int32_t Priority = 0;
    // Limit simultaneously granted independent locks. Zero means no limit.
    // A nonzero limit is not supported for drain or cordon actions.
    uint32_t MaxInflightActions = 0;
};

// GetMaintenanceTask may return only the task ID. The wire format cannot
// distinguish omitted strings and numbers from empty strings and zeros.
struct TMaintenanceTaskInfo {
    std::string TaskUid;
    std::optional<std::string> Description;
    EAvailabilityMode AvailabilityMode = EAvailabilityMode::UNSPECIFIED;
    std::optional<int32_t> Priority;
    // A missing value means the limit is unknown, not necessarily unlimited.
    std::optional<uint32_t> MaxInflightActions;
};

struct TPDiskId {
    uint32_t NodeId = 0;
    uint32_t PDiskId = 0;
};

struct TPDiskLocation {
    std::string Host;
    std::string Path; // Absolute path on Host. Use TPDiskId to address a disk by ID.
};

// Node ID, hostname, or a physical disk. An unknown scope in a response maps to monostate.
// For a host lock, a string that parses as a node ID is rejected. Use uint32_t for node IDs.
using TActionScope = std::variant<std::monostate, uint32_t, std::string, TPDiskId, TPDiskLocation>;

enum class EActionType {
    Unknown,
    Lock,
    Drain,
    Cordon,
};

struct TAction {
    EActionType Type = EActionType::Unknown;
    TActionScope Scope;
    TDuration Duration = TDuration::Zero(); // Must be positive for a lock. Ignored for drain and cordon.
};

// Group locks for an atomic grant, or use one group per lock for independent grants.
// Drain and cordon may reach Hive before permission checks and are not atomic
// with the other actions in a group.
using TActionGroup = std::vector<TAction>;

struct TActionUid {
    std::string TaskUid;
    std::string GroupId;
    std::string ActionId;
};

enum class EActionStatus {
    UNSPECIFIED = 0,
    PENDING = 1,
    PERFORMED = 2,
    IN_PROGRESS = 3,
};

enum class EActionReason {
    UNSPECIFIED = 0,
    OK = 1,
    TOO_MANY_UNAVAILABLE_VDISKS = 2,
    TOO_MANY_UNAVAILABLE_STATE_STORAGE_RINGS = 3,
    DISABLED_NODES_LIMIT_REACHED = 4,
    TENANT_DISABLED_NODES_LIMIT_REACHED = 5,
    WRONG_REQUEST = 6,
    SYS_TABLETS_NODE_LIMIT_REACHED = 7,
    GENERIC = 8,
};

struct TActionState {
    TAction Action;
    TActionUid ActionUid;
    EActionStatus Status = EActionStatus::UNSPECIFIED;
    EActionReason Reason = EActionReason::UNSPECIFIED;
    std::string Details;
    std::optional<TInstant> Deadline;
};

using TActionGroupStates = std::vector<TActionState>;

struct TCompletionStatus {
    TActionUid ActionUid;
    EStatus Status = EStatus::STATUS_UNDEFINED;
};

class TListClusterNodesResult : public TStatus {
public:
    TListClusterNodesResult(TStatus&& status, std::vector<TNode> nodes)
        : TStatus(std::move(status))
        , Nodes_(std::move(nodes))
    {}

    const std::vector<TNode>& GetNodes() const {
        return Nodes_;
    }

private:
    std::vector<TNode> Nodes_;
};

class TListMaintenanceTasksResult : public TStatus {
public:
    TListMaintenanceTasksResult(TStatus&& status, std::vector<std::string> taskUids)
        : TStatus(std::move(status))
        , TaskUids_(std::move(taskUids))
    {}

    const std::vector<std::string>& GetTaskUids() const {
        return TaskUids_;
    }

private:
    std::vector<std::string> TaskUids_;
};

class TMaintenanceTaskResult : public TStatus {
public:
    TMaintenanceTaskResult(TStatus&& status, std::string taskUid, std::vector<TActionGroupStates> groups,
        std::optional<TInstant> createTime, std::optional<TInstant> lastRefreshTime,
        std::optional<TInstant> retryAfter, std::optional<TMaintenanceTaskInfo> options)
        : TStatus(std::move(status))
        , TaskUid_(std::move(taskUid))
        , Groups_(std::move(groups))
        , CreateTime_(createTime)
        , LastRefreshTime_(lastRefreshTime)
        , RetryAfter_(retryAfter)
        , Options_(std::move(options))
    {}

    const std::string& GetTaskUid() const {
        return TaskUid_;
    }

    const std::vector<TActionGroupStates>& GetActionGroupStates() const {
        return Groups_;
    }

    std::optional<TInstant> GetCreateTime() const {
        return CreateTime_;
    }

    std::optional<TInstant> GetLastRefreshTime() const {
        return LastRefreshTime_;
    }

    // Earliest retry time, if supplied by CreateMaintenanceTask or RefreshMaintenanceTask.
    std::optional<TInstant> GetRetryAfter() const {
        return RetryAfter_;
    }

    // Only GetMaintenanceTask returns the task options.
    const std::optional<TMaintenanceTaskInfo>& GetTaskOptions() const {
        return Options_;
    }

private:
    std::string TaskUid_;
    std::vector<TActionGroupStates> Groups_;
    std::optional<TInstant> CreateTime_;
    std::optional<TInstant> LastRefreshTime_;
    std::optional<TInstant> RetryAfter_;
    std::optional<TMaintenanceTaskInfo> Options_;
};

class TCompleteActionResult : public TStatus {
public:
    TCompleteActionResult(TStatus&& status, std::vector<TCompletionStatus> actionStatuses)
        : TStatus(std::move(status))
        , ActionStatuses_(std::move(actionStatuses))
    {}

    // Inspect each action even if the RPC succeeded.
    const std::vector<TCompletionStatus>& GetActionStatuses() const {
        return ActionStatuses_;
    }

private:
    std::vector<TCompletionStatus> ActionStatuses_;
};

using TAsyncListClusterNodesResult = NThreading::TFuture<TListClusterNodesResult>;
using TAsyncListMaintenanceTasksResult = NThreading::TFuture<TListMaintenanceTasksResult>;
using TAsyncMaintenanceTaskResult = NThreading::TFuture<TMaintenanceTaskResult>;
using TAsyncCompleteActionResult = NThreading::TFuture<TCompleteActionResult>;

// Cluster-level operations use the discovery endpoint and do not require a database.
class TMaintenanceClient {
public:
    explicit TMaintenanceClient(const TDriver& driver, const TCommonClientSettings& settings = {});

    TAsyncListClusterNodesResult ListClusterNodes(const TListClusterNodesSettings& settings = {});
    TAsyncListMaintenanceTasksResult ListMaintenanceTasks(const TListMaintenanceTasksSettings& settings = {});

    // A successful RPC may leave some actions pending. Check the returned action states.
    // For drains, use GetMaintenanceTask to track progress.
    TAsyncMaintenanceTaskResult CreateMaintenanceTask(const TMaintenanceTaskOptions& options,
        const std::vector<TActionGroup>& groups, const TCreateMaintenanceTaskSettings& settings = {});

    // Read the current state without attempting to grant pending actions.
    // For drains, PERFORMED means Hive finished the drain attempt, not that the node is empty.
    // If tablet placement was enabled before the drain, it may resume on node restart
    // even while the task still reports PERFORMED.
    TAsyncMaintenanceTaskResult GetMaintenanceTask(const std::string& taskUid,
        const TGetMaintenanceTaskSettings& settings = {});

    // Ask the service to retry pending actions. For drains, this reports permission
    // status, not progress; use GetMaintenanceTask to track the drain.
    TAsyncMaintenanceTaskResult RefreshMaintenanceTask(const std::string& taskUid,
        const TRefreshMaintenanceTaskSettings& settings = {});

    // Release granted locks. To undo a drain or cordon use DropMaintenanceTask instead.
    TAsyncCompleteActionResult CompleteAction(const std::vector<TActionUid>& actions,
        const TCompleteActionSettings& settings = {});

    // Cancel pending actions, release locks and allow tablet placement on drained or cordoned nodes.
    TAsyncStatus DropMaintenanceTask(const std::string& taskUid, const TDropMaintenanceTaskSettings& settings = {});

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::inline Dev::NMaintenance
