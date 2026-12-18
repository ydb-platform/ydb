#pragma once

#include "worker.h"
#include "exception.h"

#include <yql/essentials/minikql/computation/mkql_custom_list.h>
#include <yql/essentials/minikql/mkql_terminator.h>
#include <library/cpp/yson/node/node_io.h>

namespace NYql::NPureCalc {

class TAbiConsumer final: public IConsumer<const NKikimr::NUdf::TUnboxedValue*> {
public:
    explicit TAbiConsumer(NAbi::TConsumerV1 callbacks)
        : Callbacks_(callbacks)
    {
    }

    ~TAbiConsumer() override {
        Callbacks_.Destroy(Callbacks_.Context);
    }

    void OnObject(const NKikimr::NUdf::TUnboxedValue* value) override {
        Callbacks_.OnObject(Callbacks_.Context, value);
    }

    void OnFinish() override {
        Callbacks_.OnFinish(Callbacks_.Context);
    }

private:
    NAbi::TConsumerV1 Callbacks_;
};

inline THolder<TAbiConsumer> MakeAbiConsumer(NAbi::TConsumerV1 callbacks) {
    try {
        return MakeHolder<TAbiConsumer>(callbacks);
    } catch (...) {
        callbacks.Destroy(callbacks.Context);
        throw;
    }
}

inline void* DescribeWorkerException(TWorker::TExceptionMessageConsumer consume) noexcept {
    try {
        const auto message = DescribeCurrentException();
        return consume(message.data(), message.size());
    } catch (...) {
        constexpr TStringBuf message = "Could not allocate error diagnostic";
        return consume(message.data(), message.size());
    }
}

template <typename TWorker>
void InitializeWorkerOperations(TWorker& worker) {
    auto& api = static_cast<NAbi::TWorkerV1&>(worker);
    api.Context = &worker;
    api.CurrentTimeMicroseconds = [](void* context) -> uint64_t {
        return static_cast<TWorker*>(context)->GetTimeProvider()->Now().MicroSeconds();
    };
    api.Destroy = [](void* context) noexcept { delete static_cast<TWorker*>(context); };
    api.Release = [](void* context) noexcept {
        auto* worker = static_cast<TWorker*>(context);
        static_cast<NAbi::TWorkerV1&>(*worker).ExceptionRefiner = {};
        worker->Release();
    };
    api.Invalidate = [](void* context) { static_cast<TWorker*>(context)->Invalidate(); };
    api.CheckState = [](void* context, bool finished) { static_cast<TWorker*>(context)->CheckState(finished); };
    api.BindTerminator = [](void* context) noexcept -> void* {
        return std::exchange(NKikimr::NMiniKQL::TBindTerminator::Terminator,
                             static_cast<TWorker*>(context)->GetGraph().GetTerminator());
    };
    api.RestoreTerminator = [](void* previous) noexcept {
        NKikimr::NMiniKQL::TBindTerminator::Terminator = static_cast<NKikimr::NMiniKQL::ITerminator*>(previous);
    };
    api.ExceptionMessage = DescribeWorkerException;
    api.ClassifyException = ClassifyCurrentException;
}

template <typename TWorker>
NYT::TNode ReadWorkerSchema(TWorker& worker, NAbi::EWorkerSchema kind, uint32_t index, NAbi::TBytes name) {
    switch (kind) {
        case NAbi::EWorkerSchema::Input:
            return worker.MakeInputSchema(index);
        case NAbi::EWorkerSchema::Output:
            return worker.MakeOutputSchema();
        case NAbi::EWorkerSchema::OutputByIndex:
            return worker.MakeOutputSchema(index);
        case NAbi::EWorkerSchema::OutputByName:
            return worker.MakeOutputSchema(TStringBuf(name.Data, name.Size));
        case NAbi::EWorkerSchema::FullOutput:
            return worker.MakeFullOutputSchema();
    }
    ythrow yexception() << "Invalid worker schema operation " << static_cast<uint32_t>(kind);
}

template <typename TWorker>
void InitializeWorkerTypes(TWorker& worker) {
    auto& api = static_cast<NAbi::TWorkerV1&>(worker);
    api.MakeForwardList = [](void* context, NKikimr::NUdf::TUnboxedValue* value) {
        *value = static_cast<TWorker*>(context)->GetGraph().GetHolderFactory().template Create<NKikimr::NMiniKQL::TForwardListValue>(std::move(*value));
    };
    api.MakeSequenceType = [](void* context, const NKikimr::NUdf::TType* type, bool list) -> const NKikimr::NUdf::TType* {
        auto* item = const_cast<NKikimr::NMiniKQL::TType*>(static_cast<const NKikimr::NMiniKQL::TType*>(type));
        auto& environment = static_cast<TWorker*>(context)->GetTypeEnvironment();
        if (list) {
            return NKikimr::NMiniKQL::TListType::Create(item, environment);
        }
        return NKikimr::NMiniKQL::TStreamType::Create(item, environment);
    };
    api.Schema = [](void* context, NAbi::EWorkerSchema kind, uint32_t index, NAbi::TBytes name, void* output, void (*consume)(void*, NAbi::TBytes)) {
        const auto schema = ReadWorkerSchema(*static_cast<TWorker*>(context), kind, index, name);
        const TString bytes = NYT::NodeToYsonString(schema);
        consume(output, {.Data = bytes.data(), .Size = bytes.size()});
    };
}

template <typename TWorker>
void InitializeWorkerMode(TWorker& worker) {
    auto& api = static_cast<NAbi::TWorkerV1&>(worker);
    if constexpr (std::is_same_v<TWorker, TPushStreamWorker>) {
        api.SetConsumer = [](void* context, NAbi::TConsumerV1 consumer) {
            static_cast<TWorker*>(context)->SetConsumer(MakeAbiConsumer(consumer));
        };
        api.Push = [](void* context, NKikimr::NUdf::TUnboxedValue* value) { static_cast<TWorker*>(context)->Push(std::move(*value)); };
        api.OnFinish = [](void* context) { static_cast<TWorker*>(context)->OnFinish(); };
    } else {
        api.SetInput = [](void* context, NKikimr::NUdf::TUnboxedValue* value, uint32_t index) {
            static_cast<TWorker*>(context)->SetInput(std::move(*value), index);
        };
        api.GetOutput = [](void* context) { return &static_cast<TWorker*>(context)->GetOutput(); };
        if constexpr (std::is_same_v<TWorker, TPullListWorker>) {
            api.GetOutputIterator = [](void* context) { return &static_cast<TWorker*>(context)->GetOutputIterator(); };
            api.ResetOutputIterator = [](void* context) { static_cast<TWorker*>(context)->ResetOutputIterator(); };
        }
    }
}

} // namespace NYql::NPureCalc
