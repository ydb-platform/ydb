#pragma once

#include "service.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

#include <library/cpp/threading/future/future.h>

#include <functional>

namespace NYdb::NBS::NNbs1CompatApi::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TTestService: public IBlockStore
{
    void Start() override
    {
        StartHandler();
    }

    void Stop() override
    {
        StopHandler();
    }

    std::function<void()> StartHandler = []() {
    };
    std::function<void()> StopHandler = []() {
    };

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        Y_UNUSED(bytesCount);
        return nullptr;
    }

#define NBS1_COMPAT_DECLARE_METHOD(name, ...)                                  \
    using T##name##Handler =                                                   \
        std::function<NThreading::TFuture<NProto::T##name##Response>(          \
            std::shared_ptr<NProto::T##name##Request> request)>;               \
                                                                               \
    T##name##Handler name##Handler;                                            \
                                                                               \
    void SetHandler(T##name##Handler handler)                                  \
    {                                                                          \
        name##Handler = std::move(handler);                                    \
    }                                                                          \
                                                                               \
    NThreading::TFuture<NProto::T##name##Response> name(                       \
        NYdb::NBS::NBlockStore::TCallContextPtr callContext,                   \
        std::shared_ptr<NProto::T##name##Request> request) override            \
    {                                                                          \
        Y_UNUSED(callContext);                                                 \
        Y_DEBUG_ABORT_UNLESS(name##Handler);                                   \
        return name##Handler(std::move(request));                              \
    }                                                                          \
    // NBS1_COMPAT_DECLARE_METHOD

    NBS1_COMPAT_SERVICE(NBS1_COMPAT_DECLARE_METHOD)

#undef NBS1_COMPAT_DECLARE_METHOD
};

}   // namespace NYdb::NBS::NNbs1CompatApi::NBlockStore
