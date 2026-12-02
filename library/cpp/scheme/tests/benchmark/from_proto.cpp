#include <benchmark/benchmark.h>

#include <library/cpp/scheme/scheme.h>
#include <library/cpp/scheme/tests/benchmark/from_proto.pb.h>

#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>

#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/cast.h>
#include <util/system/env.h>

#include <exception>
#include <memory>

namespace {
    void FillItem(NSc::NBenchmark::TItem& item, int64_t index) {
        item.SetId(index);
        item.SetName("item-" + ToString(index));
        item.SetScore(index * 0.5);
        item.SetEnabled(index % 2 == 0);
        item.SetPayload(TString(64, 'x'));
    }

    template <bool SharedPool, bool WithJson>
    void Convert(benchmark::State& state, const google::protobuf::Message& input, bool mapAsDict = false) {
        const auto output = GetEnv("SCHEME_PROTOBUF_BENCHMARK_OUTPUT");
        // A fresh pool per conversion includes allocation and destruction in both modes.
        for (auto _ : state) {
            NSc::TValue::TPoolPtr pool;
            if constexpr (SharedPool) {
                pool = new NSc::NDefinitions::TPool;
            }
            auto value = SharedPool ? NSc::TValue::From(input, mapAsDict, pool) : NSc::TValue::From(input, mapAsDict);
            if constexpr (WithJson) {
                auto json = value.ToJson();
                benchmark::DoNotOptimize(json);
                if (!output.empty()) {
                    state.PauseTiming();
                    TFileOutput(output).Write(json);
                    state.ResumeTiming();
                }
            } else {
                benchmark::DoNotOptimize(value);
            }
        }
        state.SetItemsProcessed(state.iterations() * state.range(0));
        state.SetBytesProcessed(state.iterations() * input.ByteSizeLong());
    }

    template <bool SharedPool, bool WithJson>
    void Scalars(benchmark::State& state) {
        NSc::NBenchmark::TInput input;
        for (int64_t i = 0; i < state.range(0); ++i) {
            input.AddNumbers(i);
        }
        Convert<SharedPool, WithJson>(state, input);
    }

    template <bool SharedPool, bool WithJson>
    void Messages(benchmark::State& state) {
        NSc::NBenchmark::TInput input;
        for (int64_t i = 0; i < state.range(0); ++i) {
            FillItem(*input.AddItems(), i);
        }
        Convert<SharedPool, WithJson>(state, input);
    }

    template <bool SharedPool, bool WithJson>
    void Maps(benchmark::State& state) {
        NSc::NBenchmark::TInput input;
        for (int64_t i = 0; i < state.range(0); ++i) {
            FillItem((*input.mutable_itemmap())[ToString(i)], i);
        }
        Convert<SharedPool, WithJson>(state, input, true);
    }

    class TExternalInput {
    public:
        TExternalInput()
            : Descriptors_(google::protobuf::DescriptorPool::generated_pool())
            , Factory_(&Descriptors_)
        {
            google::protobuf::FileDescriptorSet files;
            Y_ENSURE(files.ParseFromString(TFileInput(GetEnv("SCHEME_PROTOBUF_BENCHMARK_DESCRIPTOR")).ReadAll()), "Invalid descriptor set");
            for (const auto& file : files.file()) {
                if (!Descriptors_.FindFileByName(file.name())) {
                    Y_ENSURE(Descriptors_.BuildFile(file), "Cannot build descriptor: " << file.name());
                }
            }
            const auto* type = Descriptors_.FindMessageTypeByName(GetEnv("SCHEME_PROTOBUF_BENCHMARK_TYPE"));
            Y_ENSURE(type, "Unknown message type");
            Message_.reset(Factory_.GetPrototype(type)->New());
            Y_ENSURE(Message_->ParseFromString(TFileInput(GetEnv("SCHEME_PROTOBUF_BENCHMARK_INPUT")).ReadAll()), "Invalid protobuf input");
            const auto clearField = GetEnv("SCHEME_PROTOBUF_BENCHMARK_CLEAR_FIELD");
            if (!clearField.empty()) {
                const auto* field = type->FindFieldByName(clearField);
                Y_ENSURE(field, "Unknown field to clear: " << clearField);
                Message_->GetReflection()->ClearField(Message_.get(), field);
            }
        }

        const google::protobuf::Message& Get() const {
            return *Message_;
        }

    private:
        google::protobuf::DescriptorPool Descriptors_;
        google::protobuf::DynamicMessageFactory Factory_;
        std::unique_ptr<google::protobuf::Message> Message_;
    };

    template <bool SharedPool, bool WithJson>
    void External(benchmark::State& state) {
        try {
            const TExternalInput input;
            Convert<SharedPool, WithJson>(state, input.Get());
        } catch (const std::exception& e) {
            state.SkipWithError(e.what());
        }
    }

    [[maybe_unused]] const bool ExternalRegistered = [] {
        if (GetEnv("SCHEME_PROTOBUF_BENCHMARK_INPUT").empty()) {
            return false;
        }
        benchmark::RegisterBenchmark("From/External/Legacy", External<false, false>)->Arg(1);
        benchmark::RegisterBenchmark("From/External/SharedPool", External<true, false>)->Arg(1);
        benchmark::RegisterBenchmark("FromToJson/External/Legacy", External<false, true>)->Arg(1);
        benchmark::RegisterBenchmark("FromToJson/External/SharedPool", External<true, true>)->Arg(1);
        return true;
    }();
} // namespace

BENCHMARK_TEMPLATE(Scalars, false, false)->Name("From/Scalars/Legacy")->Arg(64)->Arg(1024)->Arg(16384);
BENCHMARK_TEMPLATE(Scalars, true, false)->Name("From/Scalars/SharedPool")->Arg(64)->Arg(1024)->Arg(16384);
BENCHMARK_TEMPLATE(Messages, false, false)->Name("From/Messages/Legacy")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Messages, true, false)->Name("From/Messages/SharedPool")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Maps, false, false)->Name("From/Maps/Legacy")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Maps, true, false)->Name("From/Maps/SharedPool")->Arg(64)->Arg(1024)->Arg(4096);

BENCHMARK_TEMPLATE(Scalars, false, true)->Name("FromToJson/Scalars/Legacy")->Arg(64)->Arg(1024)->Arg(16384);
BENCHMARK_TEMPLATE(Scalars, true, true)->Name("FromToJson/Scalars/SharedPool")->Arg(64)->Arg(1024)->Arg(16384);
BENCHMARK_TEMPLATE(Messages, false, true)->Name("FromToJson/Messages/Legacy")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Messages, true, true)->Name("FromToJson/Messages/SharedPool")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Maps, false, true)->Name("FromToJson/Maps/Legacy")->Arg(64)->Arg(1024)->Arg(4096);
BENCHMARK_TEMPLATE(Maps, true, true)->Name("FromToJson/Maps/SharedPool")->Arg(64)->Arg(1024)->Arg(4096);
