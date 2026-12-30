#pragma once

#include <ydb/core/resource_pools/resource_pool_settings.h>

#include <ydb/library/aclib/aclib.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/services/workload_manager/common/resolver.h>

#include <memory>
#include <optional>
#include <unordered_map>
#include <variant>

namespace NKikimr::NWorkloadManager {

struct TClassifyContext {
    TString PoolId;
    TString AppName;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
};

struct TResourcePoolEntry {
    NResourcePool::TPoolSettings Config;
    std::optional<NACLib::TSecurityObject> SecurityObject;
};

using TResourcePoolMap = std::unordered_map<TString, TResourcePoolEntry>;
using TResourcePoolMapPtr = std::shared_ptr<const TResourcePoolMap>;

struct TResolvedPoolId {
    TString PoolId;
    TResolver Resolver;
    // If true, the caller can use the pool directly, without admission.
    // Used when the pool has per-node caps (TotalCpu/TotalMemory) but no admission gating.
    bool SkipAdmission = false;
    NResourcePool::TPoolSettings PoolConfig;
};

struct TBypass {
    TString Resolver;
};

struct TReject {
    Ydb::StatusIds::StatusCode Code;
    TString Message;
    TString Resolver;
};

using TClassifyResult = std::variant<TBypass, TResolvedPoolId, TReject>;

class IClassifier {
public:
    virtual ~IClassifier() = default;

    [[nodiscard]] virtual TClassifyResult Classify() = 0;
};

using IClassifierPtr = std::shared_ptr<IClassifier>;

}   // namespace NKikimr::NWorkloadManager
