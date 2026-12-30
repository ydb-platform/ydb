#pragma once
#include <ydb/core/tx/conveyor_composite/common/category.h>

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/conclusion/result.h>
#include <ydb/library/conclusion/status.h>

#include <array>
#include <cmath>
#include <optional>
#include <vector>
#include <util/datetime/base.h>
#include <util/string/cast.h>

namespace NKikimr::NConveyorComposite::NConfig {

using TProtoWorkerPool = NKikimrConfig::TCompositeConveyorConfig::TWorkersPool;

class TWorkerPoolCategoryUsage {
private:
    YDB_READONLY(ESpecialTaskCategory, Category, ESpecialTaskCategory::Insert);
    YDB_READONLY(double, Weight, 1);

public:
    TWorkerPoolCategoryUsage() = default;

    bool operator==(const TWorkerPoolCategoryUsage&) const = default;

    TWorkerPoolCategoryUsage(const ESpecialTaskCategory cat)
        : Category(cat) {
    }

    TString DebugString() const;

    [[nodiscard]] TConclusionStatus DeserializeFromProto(const NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& proto) {
        if (!TryFromString<ESpecialTaskCategory>(proto.GetCategory(), Category)) {
            return TConclusionStatus::Fail("cannot parse category link: " + proto.GetCategory());
        }
        if (proto.HasWeight()) {
            if (!std::isfinite(proto.GetWeight()) || proto.GetWeight() <= 0) {
                return TConclusionStatus::Fail("incorrect category link weight: " + ::ToString(proto.GetWeight()));
            }
            Weight = proto.GetWeight();
        }
        return TConclusionStatus::Success();
    }
};

class TThreadsCountInfo {
private:
    YDB_READONLY_DEF(std::optional<double>, Count);
    YDB_READONLY(std::optional<double>, Fraction, 0.33);

public:
    TThreadsCountInfo() = default;
    TThreadsCountInfo(const std::optional<double> count, const std::optional<double> fraction);

    bool operator==(const TThreadsCountInfo&) const = default;

    TString DebugString() const;

    ui64 GetThreadsCount(const ui64 totalThreadsCount) const {
        return std::ceil(GetCPUUsageDouble(totalThreadsCount));
    }

    double GetCPUUsageDouble(const ui64 totalThreadsCount) const;

    TConclusionStatus DeserializeFromProto(const TProtoWorkerPool& poolInfo);
};

class THeavyLimit {
private:
    YDB_READONLY(TDuration, CpuLimit, TDuration::Zero());
    YDB_READONLY(ui32, ThreadLimit, 0);

public:
    bool operator==(const THeavyLimit&) const = default;

    TString DebugString() const;
    [[nodiscard]] TConclusionStatus DeserializeFromProto(const NKikimrConfig::TCompositeConveyorConfig::THeavyLimit& proto);
};

class TWorkersPool {
private:
    TString PoolName;
    YDB_READONLY(TProtoWorkerPool::ESchedulingMode, SchedulingMode, TProtoWorkerPool::NonSchedulable);
    YDB_READONLY(ui64, WorkersPoolId, 0);
    YDB_READONLY_DEF(TThreadsCountInfo, WorkersCountInfo);
    YDB_READONLY_DEF(std::vector<TWorkerPoolCategoryUsage>, Links);
    YDB_READONLY(ui64, MaxBatchSize, 30);
    YDB_READONLY_DEF(std::vector<THeavyLimit>, HeavyLimits);

public:
    bool operator==(const TWorkersPool&) const = default;

    const TString& GetName() const;

    double GetWorkerCPUUsage(const ui64 workerIdx, const ui64 totalThreadsCount) const;
    ui64 GetWorkersCount(const ui64 totalThreadsCount) const;

    bool AddLink(const ESpecialTaskCategory cat) {
        for (auto&& i : Links) {
            if (i.GetCategory() == cat) {
                return false;
            }
        }
        Links.emplace_back(TWorkerPoolCategoryUsage(cat));
        return true;
    }

    TString DebugString() const;

    explicit TWorkersPool(const ui32 wpId)
        : WorkersPoolId(wpId) {
    }

    TWorkersPool(const ui32 wpId, const std::optional<double> workersCountDouble, const std::optional<double> workersFraction);

    TWorkersPool(const ui32 wpId, TString poolName,
        TProtoWorkerPool::ESchedulingMode schedulingMode,
        TThreadsCountInfo workersCountInfo, std::vector<THeavyLimit> heavyLimits);

    [[nodiscard]] TConclusionStatus DeserializeFromProto(const TProtoWorkerPool& proto);
};

const std::array<TWorkersPool, 2>& GetDefaultWorkersPoolTemplates();

class TCategory {
private:
    YDB_READONLY(ESpecialTaskCategory, Category, ESpecialTaskCategory::Insert);
    YDB_READONLY(ui32, QueueSizeLimit, 256 * 1024);
    YDB_READONLY(ui64, ProcessesPerSchedulingGroup,
        NKikimrConfig::TCompositeConveyorConfig::TCategory::default_instance().GetProcessesPerSchedulingGroup());
    YDB_READONLY_DEF(std::vector<ui64>, WorkerPools);

public:
    bool operator==(const TCategory&) const = default;

    TString DebugString() const;

    [[nodiscard]] bool AddWorkerPool(const ui32 id) {
        for (auto&& i : WorkerPools) {
            if (i == id) {
                return false;
            }
        }
        WorkerPools.emplace_back(id);
        return true;
    }

    [[nodiscard]] TConclusionStatus DeserializeFromProto(const NKikimrConfig::TCompositeConveyorConfig::TCategory& proto) {
        if (!TryFromString<ESpecialTaskCategory>(proto.GetName(), Category)) {
            return TConclusionStatus::Fail("cannot parse category: " + proto.GetName());
        }
        ProcessesPerSchedulingGroup = proto.GetProcessesPerSchedulingGroup();
        if (proto.HasQueueSizeLimit()) {
            QueueSizeLimit = proto.GetQueueSizeLimit();
        }
        return TConclusionStatus::Success();
    }

    TCategory(const ESpecialTaskCategory cat)
        : Category(cat) {
    }
};

class TConfig {
private:
    YDB_READONLY_DEF(std::vector<TCategory>, Categories);
    YDB_READONLY_DEF(std::vector<TWorkersPool>, WorkerPools);
    YDB_READONLY_FLAG(Enabled, true);

    TConfig() = default;
    [[nodiscard]] TConclusionStatus DeserializeFromProto(const NKikimrConfig::TCompositeConveyorConfig& config);

public:
    bool operator==(const TConfig&) const = default;

    static NKikimrConfig::TCompositeConveyorConfig BuildDefaultProto();
    static TConfig BuildDefault();

    // Overlay YAML worker_pools onto synthesized defaults: pools with no links apply heavy_limits
    // (and other set fields) by exact name; a full list with links replaces the pool topology.
    static TConclusion<NKikimrConfig::TCompositeConveyorConfig> OverlayYamlOnDefaults(
        const NKikimrConfig::TCompositeConveyorConfig& defaults, const NKikimrConfig::TCompositeConveyorConfig& yaml);

    static TConclusion<TConfig> BuildFromProto(const NKikimrConfig::TCompositeConveyorConfig& protoConfig) {
        TConfig config;
        auto conclusion = config.DeserializeFromProto(protoConfig);
        if (conclusion.IsFail()) {
            return conclusion;
        }
        return config;
    }

    const TCategory& GetCategoryConfig(const ESpecialTaskCategory cat) const;

    TString DebugString() const;
};

}   // namespace NKikimr::NConveyorComposite::NConfig

namespace NKikimr::NConveyorComposite {
class TCPULimitsConfig {
    YDB_OPT(double, CPUGroupThreadsLimit);
    YDB_OPT(TString, CPUGroupName);
    YDB_READONLY(double, Weight, 1);

public:
    TCPULimitsConfig() = default;
    TCPULimitsConfig(const double cpuGroupThreadsLimit, const double weight = 1);

    TConclusionStatus DeserializeFromProto(const NKikimrTxDataShard::TEvKqpScan& config);
    TString DebugString() const;
};

}   // namespace NKikimr::NConveyorComposite
