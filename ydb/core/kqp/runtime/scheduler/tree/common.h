#pragma once

#include "../fwd.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

#include <optional>
#include <set>

template <typename Base, typename Derived>
concept CStaticallyDowncastable = requires(Base* b) {
    static_cast<Derived*>(b);
};

namespace std {

    // TODO: remove after switch to C++26
    template <typename Base, typename Derived>
    inline constexpr bool is_virtual_base_of_v =
        std::is_base_of_v<Base, Derived> && !CStaticallyDowncastable<Base, Derived>;

} // namespace std

namespace NKikimr::NKqp::NScheduler::NHdrf {

    static constexpr ui64 Infinity() {
        return std::numeric_limits<ui64>::max();
    }

    struct TStaticAttributes {
        std::optional<double> Weight;

        std::optional<ui64> CpuLimit;
        std::optional<ui64> CpuGuarantee;
        std::optional<ui64> MemoryLimit;
        std::optional<TDuration> ReadLimit; // per second

        auto GetCpuLimit() const {
            return CpuLimit.value_or(Infinity());
        }

        auto GetCpuGuarantee() const {
            return CpuGuarantee.value_or(0);
        }

        auto GetMemoryLimit() const {
            return MemoryLimit.value_or(Infinity());
        }

        auto GetWeight() const {
            return Weight.value_or(1);
        }

        auto GetReadLimit() const {
            return ReadLimit.value_or(TDuration::Seconds(1));
        }

        TString ToString() const {
            return TStringBuilder()
                << "Weight: " << GetWeight()
                << ", CpuLimit: " << GetCpuLimit()
                << ", CpuGuarantee: " << GetCpuGuarantee()
                << ", MemoryLimit: " << GetMemoryLimit()
                << ", ReadLimit: " << GetReadLimit();
        }
    };

    enum class ETreeType : ui8 {
        DYNAMIC,
        SNAPSHOT,
        STATIC,
    };

    template <ETreeType TreeType>
    struct TTreeElementBase {
        using TPtr = std::shared_ptr<TTreeElementBase>;

        explicit TTreeElementBase(const TId& id) : Id(id) {}
        virtual ~TTreeElementBase() = default;

        // A shallow static copy would expose published children through a mutable builder.
        TTreeElementBase(const TTreeElementBase&) requires (TreeType != ETreeType::STATIC) = default;
        TTreeElementBase(const TTreeElementBase&) requires (TreeType == ETreeType::STATIC) = delete;
        TTreeElementBase& operator=(const TTreeElementBase&) requires (TreeType != ETreeType::STATIC) = default;
        TTreeElementBase& operator=(const TTreeElementBase&) requires (TreeType == ETreeType::STATIC) = delete;

        const TId& GetId() const {
            return Id;
        }

        void AddChild(const TPtr& element) {
            Y_ENSURE(Y_LIKELY(element));
            Y_ENSURE(Children.insert(element).second);
            element->Parent = this;
        }

        void RemoveChild(const TPtr& element) {
            Y_ENSURE(Y_LIKELY(element));
            Y_ENSURE(Children.erase(element));
            // Do not reset child's parent since child may concurrently still refer to parents' attributes.
        }

        size_t ChildrenSize() const {
            return Children.size();
        }

        template <class T, class Fn>
        void ForEachChild(Fn fn) const {
            // Preserve the runtime/snapshot contract; published static trees are deeply const.
            using TChild = std::conditional_t<TreeType == ETreeType::STATIC, const T, T>;
            ForEachChildImpl<TChild>(fn);
        }

        template <class T, class Fn>
        void ForEachChild(Fn fn) requires (TreeType == ETreeType::STATIC) {
            ForEachChildImpl<T>(fn);
        }

    private:
        template <class T, class Fn>
        void ForEachChildImpl(Fn fn) const {
            size_t i = 0;

            for (const auto& child : Children) {
                T* ptr = nullptr;
                if constexpr (std::is_virtual_base_of_v<TTreeElementBase, T>) {
                    ptr = dynamic_cast<T*>(child.get());
                    Y_ASSERT(ptr);
                } else {
                    ptr = static_cast<T*>(child.get());
                }
                if constexpr (std::is_void_v<std::invoke_result_t<Fn, T*, size_t>>) {
                    fn(ptr, i++);
                } else {
                    if (fn(ptr, i++)) {
                        break;
                    }
                }
            }
        }

    public:
        // True for parentless and real root
        virtual bool IsRoot() const {
            return !Parent;
        }

        // True for everything except queries
        virtual bool IsPool() const {
            return true;
        }

        // True for queries and leaf-pools
        virtual bool IsLeaf() const {
            return Children.empty();
        }

    protected:
        const auto& GetChildren() const requires (TreeType == ETreeType::SNAPSHOT) {
            return Children;
        }

        template <class T, class Fn>
        void EraseChildrenIf(Fn fn) requires (TreeType == ETreeType::DYNAMIC) {
            for (auto it = Children.begin(); it != Children.end(); ) {
                auto* ptr = dynamic_cast<T*>(it->get());
                Y_ASSERT(ptr);
                if (fn(ptr, it->use_count())) {
                    it = Children.erase(it);
                } else {
                    ++it;
                }
            }
        }

        const TId Id;
        TTreeElementBase* Parent = nullptr; // TODO: init parent in ctor and make it const.

    private:
        struct TCompareChildren {
            bool operator() (const TPtr& left, const TPtr& right) const;
        };

        std::set<TPtr, TCompareChildren> Children;
    };

    template <ETreeType T>
    bool TTreeElementBase<T>::TCompareChildren::operator() (
        const TTreeElementBase<T>::TPtr& left, const TTreeElementBase<T>::TPtr& right
    ) const {
        if (left->GetId() != right->GetId()) {
            return left->GetId() < right->GetId();
        }
        return left.get() < right.get();
    }

    template <ETreeType T>
    struct TQuery : public virtual TTreeElementBase<T> {
        using TBase = TTreeElementBase<T>;
        using TPtr = std::shared_ptr<TQuery>;

        explicit TQuery(const TQueryId& id) : TBase(id) {}

        void AddChild(const typename TBase::TPtr& element) = delete;
        void RemoveChild(const typename TBase::TPtr& element) = delete;

        bool IsRoot() const final {
            return false;
        }

        bool IsPool() const final {
            return false;
        }
    };

    struct TPoolCounters {
        NMonitoring::TDynamicCounters::TCounterPtr Limit;
        NMonitoring::TDynamicCounters::TCounterPtr Guarantee;
        NMonitoring::TDynamicCounters::TCounterPtr EffectiveGuarantee;
        NMonitoring::TDynamicCounters::TCounterPtr Demand;
        NMonitoring::TDynamicCounters::TCounterPtr ActualDemand;
        NMonitoring::TDynamicCounters::TCounterPtr Usage;
        NMonitoring::TDynamicCounters::TCounterPtr UsageResume;
        NMonitoring::TDynamicCounters::TCounterPtr Read;
        NMonitoring::TDynamicCounters::TCounterPtr Throttle;
        NMonitoring::TDynamicCounters::TCounterPtr FairShare;
        NMonitoring::TDynamicCounters::TCounterPtr InFlight;
        NMonitoring::TDynamicCounters::TCounterPtr Waiting;
        NMonitoring::TDynamicCounters::TCounterPtr Queries;
        NMonitoring::TDynamicCounters::TCounterPtr AdjustedSatisfaction;
        NMonitoring::THistogramPtr                 Delay;
        NMonitoring::TDynamicCounters::TCounterPtr MemoryLimit;
        NMonitoring::TDynamicCounters::TCounterPtr MemoryUsage;
        NMonitoring::TDynamicCounters::TCounterPtr MemoryDemand;
        NMonitoring::TDynamicCounters::TCounterPtr MemoryFairShare;
    };

    template <ETreeType T>
    struct TPool : public virtual TTreeElementBase<T> {
        using TBase = TTreeElementBase<T>;
        using TPtr = std::shared_ptr<TPool>;

        explicit TPool(const TPoolId& id) : TBase(id) {}

        void AddQuery(const TQuery<T>::TPtr& query) {
            Y_ENSURE(Pools.empty());
            Y_ENSURE(!Queries.contains(std::get<TQueryId>(query->GetId())));
            Queries.emplace(std::get<TQueryId>(query->GetId()), query);
            AddChild(query);
        }

        void AddClosingQuery(const TQuery<T>::TPtr& query) {
            Y_ENSURE(Pools.empty());
            AddChild(query);
        }

        void UnregisterQuery(const TQueryId& queryId) {
            Y_ENSURE(Pools.empty());
            auto queryIt = Queries.find(queryId);
            Y_ENSURE(queryIt != Queries.end());
            Queries.erase(queryIt);
        }

        void DetachQuery(const TQuery<T>::TPtr& query) {
            Y_ENSURE(Pools.empty());
            Y_ENSURE(query);
            const auto queryId = std::get<TQueryId>(query->GetId());
            if (const auto it = Queries.find(queryId); it != Queries.end()) {
                Y_ENSURE(it->second != query);
            }
            RemoveChild(query);
        }

        TQuery<T>::TPtr GetQuery(const TQueryId& queryId) const {
            Y_ENSURE(Pools.empty());
            auto it = Queries.find(queryId);
            return it == Queries.end() ? nullptr : it->second;
        }

        size_t QueriesSize() const {
            return Queries.size();
        }

        void AddPool(const TPool::TPtr& pool) {
            Y_ENSURE(Queries.empty() && Pools.size() == this->ChildrenSize());
            Y_ENSURE(!Pools.contains(std::get<TPoolId>(pool->GetId())));
            Pools.emplace(std::get<TPoolId>(pool->GetId()), pool);
            AddChild(pool);
        }

        void RemovePool(const TPoolId& poolId) {
            Y_ENSURE(Queries.empty() && Pools.size() == this->ChildrenSize());
            auto poolIt = Pools.find(poolId);
            Y_ENSURE(poolIt != Pools.end());
            RemoveChild(poolIt->second);
            Pools.erase(poolIt);
        }

        TPool::TPtr GetPool(const TPoolId& poolId) const {
            Y_ENSURE(Queries.empty() && Pools.size() == this->ChildrenSize());
            auto it = Pools.find(poolId);
            return it == Pools.end() ? nullptr : it->second;
        }

        bool IsPool() const final {
            return true;
        }

        bool IsLeaf() const final {
            return Pools.empty();
        }

    protected:
        std::optional<TPoolCounters> Counters;

    private:
        using TBase::AddChild;
        using TBase::RemoveChild;

        THashMap<TQueryId, typename TQuery<T>::TPtr> Queries;
        THashMap<TPoolId, typename TPool::TPtr> Pools;
    };

} // namespace NKikimr::NKqp::NScheduler::NHdrf
