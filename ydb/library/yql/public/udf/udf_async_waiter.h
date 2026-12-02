#pragma once

#include <library/cpp/threading/future/fwd.h>
#include <library/cpp/time_provider/monotonic.h>

namespace NYql::NUdf {

    // Internal hook for statically linked YDB UDFs that need to suspend evaluation.
    // DQ binds it only while the computation is executing.
    class IAsyncUdfWaiter {
    public:
        virtual bool Wait(const NThreading::TFuture<void>& ready, NMonotonic::TMonotonic deadline) = 0;

        static inline thread_local IAsyncUdfWaiter* Current = nullptr;

    protected:
        virtual ~IAsyncUdfWaiter() = default;
    };

} // namespace NYql::NUdf
