#include "classifier_base.h"
#include "has_full_scan_matcher.h"
#include "has_path_matcher.h"
#include "has_shared_reading_matcher.h"
#include "has_stream_matcher.h"
#include "query_classifier.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>

#include <ydb/library/yverify_stream/yverify_stream.h>

#include <ranges>

namespace NKikimr::NWorkloadManager {

class TQueryClassifier: public IQueryClassifier, private TClassifierBase {
public:
    TQueryClassifier(TResourcePoolMapPtr resourcePoolMap, TClassifierConfigsView classifierView, TString databaseId, TClassifyContext context,
        std::optional<TString> resourcePoolForSharedReading)
        : TClassifierBase(std::move(resourcePoolMap), std::move(databaseId), std::move(context))
        , ClassifierView(std::move(classifierView))
        , ResourcePoolForSharedReading(std::move(resourcePoolForSharedReading))
    {
    }

    TQueryClassifier(const TQueryClassifier&) = delete;
    TQueryClassifier& operator=(const TQueryClassifier&) = delete;

    [[nodiscard]]
    TPreCompileClassifyResult PreCompileClassify(const NKqp::TUserRequestContext& userRequestContext) override {
        if (userRequestContext.IsStreamingQuery && ResourcePoolForSharedReading.has_value()) {
            PreClassifyResult = TPendingCompilation{ .ResumeRank = 0 };
            return *PreClassifyResult;
        }

        // User requested an explicit pool
        if (Context.PoolId) {
            TryResolve(Context.PoolId, PreClassifyResult, TResolver::Direct());
            return *PreClassifyResult;
        }

        // If no classification, use default pool
        if (!ClassifierView) {
            TryResolve(NResourcePool::DEFAULT_POOL_ID, PreClassifyResult, TResolver::Default());
            return *PreClassifyResult;
        }

        // Streaming queries always go through post-compile so dynamic predicates
        // (HAS_STREAM / HAS_PATH / HAS_FULL_SCAN) are evaluated from ResumeRank 0.
        if (userRequestContext.IsStreamingQuery) {
            PreClassifyResult = TPendingCompilation{ .ResumeRank = 0 };
            return *PreClassifyResult;
        }

        for (const auto& [rank, value] : *ClassifierView) {
            const auto& settings = value.GetClassifierSettings();

            if (!MatchesStatic(settings)) {
                continue;
            }

            if (NeedsPreparedQuery(settings)) {
                PreClassifyResult = TPendingCompilation{ .ResumeRank = rank };
                return *PreClassifyResult;
            }

            if (settings.Action == NResourcePool::EClassifierAction::Reject) {
                PreClassifyResult = MakeRejectFromClassifier(value);
                return *PreClassifyResult;
            }

            if (TryResolve(value, PreClassifyResult)) {
                return *PreClassifyResult;
            }
        }

        // No suitable classification, use default pool
        TryResolve(NResourcePool::DEFAULT_POOL_ID, PreClassifyResult, TResolver::Default());
        return *PreClassifyResult;
    }

    [[nodiscard]]
    TPostCompileClassifyResult PostCompileClassify(
        const NKqp::TPreparedQueryHolder& preparedQuery, const NKqp::TUserRequestContext& userRequestContext) override {
        Y_VALIDATE(PreClassifyResult.has_value() && std::holds_alternative<TPendingCompilation>(*PreClassifyResult),
            "Post compile classify requires TPendingCompilation from pre-classification");

        if (userRequestContext.IsStreamingQuery && ResourcePoolForSharedReading.has_value()) {
            if (UsesSharedReading(preparedQuery.GetPhysicalQuery())) {
                const auto resolver = TResolver::SharedReading();
                if (Context.PoolId && Context.PoolId != *ResourcePoolForSharedReading) {
                    PostClassifyResult = TReject{
                        .Code = Ydb::StatusIds::PRECONDITION_FAILED,
                        .Message = TStringBuilder()
                                   << "Explicit resource pool '" << Context.PoolId << "' conflicts with required pool for shared reading '"
                                   << *ResourcePoolForSharedReading << "'"
                                   << ", resolved by: " << resolver.ToLogString(),
                        .Resolver = resolver.ToLogString(),
                    };
                    return *PostClassifyResult;
                }
                // Shared reading must run in its configured pool or be rejected.
                // `mandatoryPool` makes TryResolve hard-reject a missing pool
                // (instead of soft-resolving) and retain the pool id for an
                // unconstrained pool (instead of TBypass).
                TryResolve(*ResourcePoolForSharedReading, PostClassifyResult, resolver, /*mandatoryPool=*/true);
                return *PostClassifyResult;
            }

            // No shared reading — apply the original user pool, if any.
            if (Context.PoolId) {
                TryResolve(Context.PoolId, PostClassifyResult, TResolver::Direct());
                return *PostClassifyResult;
            }

            if (!ClassifierView) {
                TryResolve(NResourcePool::DEFAULT_POOL_ID, PostClassifyResult, TResolver::Default());
                return *PostClassifyResult;
            }
        }

        Y_VALIDATE(ClassifierView, "Post compile classify without configuration");

        const auto& pending = std::get<TPendingCompilation>(*PreClassifyResult);

        const auto first = ClassifierView->lower_bound(pending.ResumeRank);
        for (const auto& [_, classifier] : std::ranges::subrange(first, ClassifierView->end())) {
            const auto& settings = classifier.GetClassifierSettings();

            if (!MatchesStatic(settings)) {
                continue;
            }

            if (!MatchesDynamic(settings, preparedQuery, userRequestContext)) {
                continue;
            }

            if (settings.Action == NResourcePool::EClassifierAction::Reject) {
                PostClassifyResult = MakeRejectFromClassifier(classifier);
                return *PostClassifyResult;
            }

            if (TryResolve(classifier, PostClassifyResult)) {
                return *PostClassifyResult;
            }
        }

        // No suitable classification, use default pool
        TryResolve(NResourcePool::DEFAULT_POOL_ID, PostClassifyResult, TResolver::Default());
        return *PostClassifyResult;
    }

    EState GetState() const override {
        if (!PreClassifyResult) {
            return EState::None;
        }

        if (std::holds_alternative<TPendingCompilation>(*PreClassifyResult)) {
            return !PostClassifyResult ? EState::WaitCompile : EState::PostCompileDone;
        }

        return EState::PreCompileDone;
    }

private:
    ///
    /// Check Predicate HasAppName — strict string equality.
    ///
    static bool MatchesAppName(const std::optional<TString>& expected, const TString& appName) {
        return !expected || *expected == appName;
    }

    ///
    /// Performs query classification using static query parameters. Static parameters are:
    /// - Known before query compilation/execution.
    /// - Independent of SQL analysis, plan building, or computations.
    /// - Provided as session/connection metadata alongside the query.
    ///
    bool MatchesStatic(const NResourcePool::TClassifierSettings& settings) const {
        if (!MatchesAppName(settings.HasAppName, Context.AppName)) {
            return false;
        }

        if (!MatchesMemberName(settings.MemberName)) {
            return false;
        }

        return true;
    }

    bool NeedsPreparedQuery(const NResourcePool::TClassifierSettings& settings) const {
        return settings.HasFullScan.has_value() || settings.HasPath.has_value() || settings.HasStream.has_value();
    }

    ///
    /// Performs query classification based on dynamic query parameters — data that:
    /// - Requires query compilation/execution to be determined.
    /// - Involves SQL analysis, plan building, or computations.
    /// - Depends on actual query structure and execution characteristics.
    ///
    bool MatchesDynamic(const NResourcePool::TClassifierSettings& settings, const NKqp::TPreparedQueryHolder& preparedQuery,
        const NKqp::TUserRequestContext& userRequestContext) const {
        return MatchesFullScan(settings.HasFullScan, preparedQuery.GetPhysicalQuery()) &&
               MatchesPath(settings.HasPath, preparedQuery.GetQueryTables(), preparedQuery.GetPhysicalQuery()) &&
               MatchesStream(settings.HasStream, userRequestContext);
    }

    static TReject MakeRejectFromClassifier(const TResourcePoolClassifierConfig& config) {
        const auto& name = config.GetName();
        const auto rank = config.GetRank();
        return TReject{
            .Code = Ydb::StatusIds::PRECONDITION_FAILED,
            .Message = TStringBuilder() << "Request is rejected by classifier '" << name << "' (rank=" << rank << ")",
            .Resolver = TResolver::Classifier(name).ToLogString(),
        };
    }

private:
    const TClassifierConfigsView ClassifierView;
    const std::optional<TString> ResourcePoolForSharedReading;
    std::optional<TPreCompileClassifyResult> PreClassifyResult;
    std::optional<TPostCompileClassifyResult> PostClassifyResult;
};

IQueryClassifierPtr CreateQueryClassifier(TResourcePoolMapPtr resourcePoolMap, TClassifierConfigsView classifierView, const TString& databaseId,
    TClassifyContext context, std::optional<TString> resourcePoolForSharedReading) {
    return std::make_shared<TQueryClassifier>(
        std::move(resourcePoolMap), std::move(classifierView), databaseId, std::move(context), std::move(resourcePoolForSharedReading));
}

IQueryClassifierPtr CreateQueryClassifier(TResourcePoolMapPtr resourcePoolMap, TClassifierConfigsView classifierView, const TString& databaseId,
    TClassifyContext context, const TAppData& appData) {
    std::optional<TString> resourcePoolForSharedReading;
    if (appData.QueryServiceConfig.GetStreamingQueries().HasResourcePoolForSharedReading()) {
        const auto& pool = appData.QueryServiceConfig.GetStreamingQueries().GetResourcePoolForSharedReading();
        if (!pool.empty()) {
            resourcePoolForSharedReading = pool;
        }
    }
    return std::make_shared<TQueryClassifier>(
        std::move(resourcePoolMap), std::move(classifierView), databaseId, std::move(context), std::move(resourcePoolForSharedReading));
}

}   // namespace NKikimr::NWorkloadManager
