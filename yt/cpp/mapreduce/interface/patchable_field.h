#pragma once

#include "client.h"

#include <library/cpp/yson/node/node.h>

#include <util/generic/maybe.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <typename T>
struct TPatchableFieldTraits
{
    using TValue = T;
    static constexpr bool IsOptional = false;
};

template <typename T>
struct TPatchableFieldTraits<TMaybe<T>>
{
    using TValue = T;
    static constexpr bool IsOptional = true;
};

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

// |NYT::TConfig| field supporting per-client overriding with cluster configuration.
// |name| is a remote config key or an absolute Cypress path starting with "//".
// |T| must be a |TNode| value type or |TMaybe| of such a type.
template <typename T>
class TPatchableField
{
public:
    static constexpr char ConfigProfile[] = "default";

    TPatchableField(TString name, T defaultValue)
        : Name_(std::move(name))
        , Value_(std::move(defaultValue))
    { }

    // Note: Get() can be used from multiple threads, so we can't return const T& here
    T Get(const IClientPtr& client) const
    {
        if (Patched_) {
            return Value_;
        }

        const bool isAbsolutePath = Name_.StartsWith("//");
        const TNode* node = nullptr;
        if (isAbsolutePath) {
            node = &client->GetCachedCypressValue(Name_);
        } else {
            const auto& clusterConfig = client->GetDynamicConfiguration(ConfigProfile);
            auto iter = clusterConfig.find(Name_);
            if (!iter.IsEnd()) {
                node = &iter->second;
            }
        }

        if (node && !node->IsUndefined()) {
            using TTraits = NDetail::TPatchableFieldTraits<T>;
            using TValue = typename TTraits::TValue;

            if constexpr (TTraits::IsOptional) {
                if (node->IsEntity()) {
                    return Nothing();
                }
            }

            if (!node->IsOfType<TValue>()) {
                ythrow yexception() << Name_ << " must be " << typeid(TValue).name();
            }

            return node->As<TValue>();
        }
        return Value_;
    }

    void Set(const T& value)
    {
        Value_ = value;
        Patched_ = true;
    }

private:
    TString Name_;
    T Value_;
    bool Patched_ = false;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
