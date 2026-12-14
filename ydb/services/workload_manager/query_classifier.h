#pragma once

#include "classifier.h"

#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/snapshot.h>

namespace NKikimr {
struct TAppData;
}   // namespace NKikimr

namespace NKikimr::NKqp {
struct TUserRequestContext;
class TPreparedQueryHolder;
}   // namespace NKikimr::NKqp

namespace NKikimr::NWorkloadManager {

///
/// Manages per-query workload manager policies
///
class IQueryClassifier {
public:
    enum class EState {
        None,   // Initial state, no classification performed
        PreCompileDone,   // Classified without query plan, final result available
        WaitCompile,   // Awaiting query plan for final classification
        PostCompileDone,   // Classified with query plan, final result available
    };

    struct TPendingCompilation {
        i64 ResumeRank;
    };

    using TPreCompileClassifyResult = std::variant<TBypass, TResolvedPoolId, TReject, TPendingCompilation>;
    using TPostCompileClassifyResult = TClassifyResult;

    virtual ~IQueryClassifier() = default;

    /// Pre compile classification
    [[nodiscard]]
    virtual TPreCompileClassifyResult PreCompileClassify(const NKqp::TUserRequestContext& userRequestContext) = 0;

    /// Refines classification once the query plan is available
    [[nodiscard]]
    virtual TPostCompileClassifyResult PostCompileClassify(
        const NKqp::TPreparedQueryHolder& preparedQuery, const NKqp::TUserRequestContext& userRequestContext) = 0;

    /// Get the current classification state
    [[nodiscard]]
    virtual EState GetState() const = 0;
};

using IQueryClassifierPtr = std::shared_ptr<IQueryClassifier>;

IQueryClassifierPtr CreateQueryClassifier(TResourcePoolMapPtr resourcePoolMap, TClassifierConfigsView classifierView, const TString& databaseId,
    TClassifyContext context, std::optional<TString> resourcePoolForSharedReading);

IQueryClassifierPtr CreateQueryClassifier(TResourcePoolMapPtr resourcePoolMap, TClassifierConfigsView classifierView, const TString& databaseId,
    TClassifyContext context, const TAppData& appData);

}   // namespace NKikimr::NWorkloadManager
