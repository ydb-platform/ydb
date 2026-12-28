#pragma once

#include <library/cpp/time_provider/monotonic_provider.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/ptr.h>
#include <util/stream/output.h>

#include <atomic>
#include <list>
#include <memory>
#include <variant>

namespace NKikimr::NKqp::NScheduler {

    using TTimeProviderPtr = TIntrusivePtr<NMonotonic::IMonotonicTimeProvider>;

    namespace NHdrf {
        using TQueryId = ui64;
        using TPoolId = TString;
        using TDatabaseId = TPoolId;

        struct TFullPoolId {
            TDatabaseId DatabaseId;
            TPoolId PoolId;

            bool operator==(const TFullPoolId&) const = default;
        };

        using TId = std::variant<TQueryId, TPoolId>;

        struct TStaticAttributes;

        namespace NStatic {
            struct TTreeElement;

            class TPool;
            class TDatabase;
            class TRoot;

            using TPoolPtr = std::shared_ptr<const TPool>;
            using TDatabasePtr = std::shared_ptr<const TDatabase>;
            using TRootPtr = std::shared_ptr<const TRoot>;
        } // namespace NStatic

        namespace NDynamic {
            struct TTreeElement;
            struct TMemoryDemandLeaf;

            class TQuery;
            class TPool;
            class TDefaultPool;
            class TDatabase;
            class TRoot;

            using TQueryPtr = std::shared_ptr<TQuery>;
            using TPoolPtr = std::shared_ptr<TPool>;
            using TDatabasePtr = std::shared_ptr<TDatabase>;
            using TRootPtr = std::shared_ptr<TRoot>;
        } // namespace NDynamic

        namespace NSnapshot {
            struct TTreeElement;

            class TQuery;
            class TPool;
            class TDatabase;
            class TRoot;

            using TQueryPtr = std::shared_ptr<TQuery>;
            using TPoolPtr = std::shared_ptr<TPool>;
            using TDatabasePtr = std::shared_ptr<TDatabase>;
            using TRootPtr = std::shared_ptr<TRoot>;
        } // namespace NSnapshot
    }

    struct TSchedulableTask;
    using TSchedulableTaskPtr = std::shared_ptr<TSchedulableTask>;
    using TSchedulableTaskList = std::list<std::pair<TSchedulableTaskPtr::weak_type, std::atomic<bool> /* isThrottled */>>;

    struct TSchedulableRead;
    class TSchedulableReadFactory;
    using TSchedulableReadPtr = std::shared_ptr<TSchedulableRead>;
    using TSchedulableReadFactoryPtr = std::unique_ptr<TSchedulableReadFactory>;

    class TSchedulableMemory;
    using TSchedulableMemoryPtr = std::shared_ptr<TSchedulableMemory>;

    // These params are used when calculating delay for schedulable task, but are taken from the scheduler configuration.
    struct TDelayParams {
        const TDuration MaxDelay;
        const TDuration MinDelay;
        const TDuration AttemptBonus;
        const TDuration MaxRandomDelay;
    };

    struct TOptions {
        bool Enabled = true;
        TDelayParams DelayParams;
        bool MemoryEnabled = true; // TODO: remove later when FeatureFlags.EnableComputeSchedulerMemory=true always.
        TTimeProviderPtr TimeProvider = {};
    };

} // namespace NKikimr::NKqp::NScheduler

template <>
struct THash<NKikimr::NKqp::NScheduler::NHdrf::TFullPoolId> {
    size_t operator()(const NKikimr::NKqp::NScheduler::NHdrf::TFullPoolId& id) const {
        return CombineHashes(THash<TString>{}(id.DatabaseId), THash<TString>{}(id.PoolId));
    }
};

Y_DECLARE_OUT_SPEC(inline, NKikimr::NKqp::NScheduler::NHdrf::TId, out, id) {
    if (id.index() == 0) {
        out << std::get<NKikimr::NKqp::NScheduler::NHdrf::TQueryId>(id);
    } else {
        out << std::get<NKikimr::NKqp::NScheduler::NHdrf::TPoolId>(id);
    }
}
