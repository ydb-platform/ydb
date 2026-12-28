#include <yql/essentials/public/purecalc/purecalc.h>
#include "fake_spec.h"
#include <yql/essentials/public/purecalc/io_specs/protobuf/spec.h>
#include <yql/essentials/public/purecalc/helpers/stream/stream_from_vector.h>
#include <yql/essentials/public/purecalc/ut/protos/test_structs.pb.h>
#include <yql/essentials/public/purecalc/abi/serialization/result.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/stream/str.h>

#include <future>
#include <type_traits>

static_assert(std::is_standard_layout_v<NYql::NPureCalc::TWorker>);
static_assert(!std::is_polymorphic_v<NYql::NPureCalc::TWorker>);
static_assert(!std::is_polymorphic_v<NYql::NPureCalc::IPullListWorker>);
static_assert(!std::is_polymorphic_v<NYql::NPureCalc::IPushStreamWorker>);

namespace {

class TInputSpecWithVirtualColumns: public NYql::NPureCalc::TFakeInputSpec {
public:
    TInputSpecWithVirtualColumns(size_t schemas, size_t maps) {
        Schemas.resize(schemas, NYT::TNode::CreateList());
        AllVirtualColumns_.resize(maps);
    }
};

class TInputError: public yexception {
public:
    TInputError() {
        *this << "input failure";
    }
};

struct TNonStandardInputError {};

class TSystemInputError: public TSystemError {
public:
    TSystemInputError()
        : TSystemError(EIO)
    {
        *this << "input system error";
    }
};

class TSystemErrorOutput final: public IOutputStream {
private:
    void DoWrite(const void*, size_t) override {
        ythrow TSystemError(EIO) << "expression output system error";
    }
};

NYql::NPureCalc::NAbi::TResult MakeAbiProgram() {
    using namespace NYql::NPureCalc;
    NAbi::TResult factoryResult(YqlPureCalcCreateV1("", 0, {}, nullptr, &YqlUdfExchangeThreadSymbols, nullptr, 0, NAbi::GetHostExceptionClassifier()));
    const auto request = NAbi::Encode(TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
                                      TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input", ETranslationMode::SQL, 1,
                                      static_cast<ui32>(NAbi::EProcessorMode::PullStream));
    const auto bytes = NAbi::SerializeMessage(request);
    return NAbi::TResult(YqlPureCalcCompileV1(factoryResult.GetHandle(), bytes.data(), bytes.size()));
}

template <class TError>
class TThrowingInput final: public NYql::NPureCalc::IStream<NPureCalcProto::TSimpleMessage*> {
public:
    NPureCalcProto::TSimpleMessage* Fetch() override {
        // Exercise ABI translation of exceptions outside std::exception.
        // NOLINTNEXTLINE(hicpp-exception-baseclass)
        throw TError();
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TestPurecalcAbi) {

Y_UNIT_TEST(VirtualColumnCountsValidatedBeforeSerialization) {
    using namespace NYql::NPureCalc;
    for (size_t schemas = 0; schemas <= 2; ++schemas) {
        for (size_t maps = 0; maps <= 3; ++maps) {
            const TInputSpecWithVirtualColumns input(schemas, maps);
            const auto encode = [&] {
                return NAbi::Encode(input, TFakeOutputSpec(), "", ETranslationMode::SQL, 1,
                                    static_cast<ui32>(NAbi::EProcessorMode::PullStream));
            };
            if (maps && maps != schemas) {
                UNIT_ASSERT_EXCEPTION_CONTAINS(encode(), yexception, "Expected one virtual column map per input schema");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(encode().GetInputs().size(), schemas);
            }
        }
    }
}

Y_UNIT_TEST(ExceptionRefinerCopiesTemporaryDiagnostic) {
    using namespace NYql::NPureCalc;
    TWorker worker;
    worker.SetExceptionRefiner({.Classify = [](const void*, NAbi::TExceptionDetailsV1* details,
                                               NAbi::TExceptionMessageConsumerV1 consume) noexcept {
        try {
            const TString message = "refined input failure";
            details->Diagnostic = consume(message.data(), message.size());
        } catch (...) {
            constexpr TStringBuf message = "Could not allocate error diagnostic";
            details->Diagnostic = consume(message.data(), message.size());
        }
        return NAbi::EExceptionKindV1::Memory;
    }});
    const auto fail = [&] {
        try {
            throw TInputError();
        } catch (...) {
            worker.RethrowException();
        }
    };
    UNIT_ASSERT_EXCEPTION_CONTAINS(fail(), TMemoryException, "refined input failure");
}

Y_UNIT_TEST(ExceptionRefinerPreservesSingletonHandle) {
    using namespace NYql::NPureCalc;
    TWorker worker;
    worker.SetExceptionRefiner({.Classify = [](const void*, NAbi::TExceptionDetailsV1* details,
                                               NAbi::TExceptionMessageConsumerV1 consume) noexcept {
        details->Diagnostic = consume("failure", 7);
        return NAbi::EExceptionKindV1::Memory;
    }});
    const auto consume = +[](const char*, uint64_t) noexcept -> void* {
        static char AllocationFailure;
        return &AllocationFailure;
    };
    try {
        throw TInputError();
    } catch (...) {
        NAbi::TExceptionDetailsV1 details;
        const auto classifier = worker.GetExceptionClassifier();
        UNIT_ASSERT(classifier.Classify(classifier.Context, &details, consume) == NAbi::EExceptionKindV1::Memory);
        UNIT_ASSERT(details.Diagnostic == consume(nullptr, 0));
    }
}

Y_UNIT_TEST(InvokeRefinesTypedExceptions) {
    using namespace NYql::NPureCalc;
    TWorker worker;
    worker.SetExceptionRefiner({.Classify = [](const void*, NAbi::TExceptionDetailsV1* details,
                                               NAbi::TExceptionMessageConsumerV1 consume) noexcept {
        constexpr TStringBuf message = "refined typed failure";
        details->Diagnostic = consume(message.data(), message.size());
        return NAbi::EExceptionKindV1::Memory;
    }});
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Invoke([] { throw TMemoryException(); }), TMemoryException, "refined typed failure");
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Invoke([] { throw TSystemInputError(); }), TMemoryException, "refined typed failure");
}

Y_UNIT_TEST(PullOperationsRefineExceptionOnce) {
    using namespace NYql::NPureCalc;
    IPullListWorker worker;
    struct TContext {
        mutable ui32 Calls = 0;
    } state;
    worker.SetExceptionRefiner({.Context = &state, .Classify = [](const void* context, NAbi::TExceptionDetailsV1* details,
                                                                  NAbi::TExceptionMessageConsumerV1 consume) noexcept {
                                    ++static_cast<const TContext*>(context)->Calls;
                                    constexpr TStringBuf message = "refined pull failure";
                                    details->Diagnostic = consume(message.data(), message.size());
                                    return NAbi::EExceptionKindV1::Memory;
                                }});
    auto& api = static_cast<NAbi::TWorkerV1&>(worker);
    api.GetOutput = api.GetOutputIterator = [](void*) -> NKikimr::NUdf::TUnboxedValue* { throw TInputError(); };
    NKikimr::NUdf::TUnboxedValue value;
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Fetch(value), TMemoryException, "refined pull failure");
    UNIT_ASSERT_VALUES_EQUAL(state.Calls, 1);
    state.Calls = 0;
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Next(value), TMemoryException, "refined pull failure");
    UNIT_ASSERT_VALUES_EQUAL(state.Calls, 1);
}

Y_UNIT_TEST(AbiReleaseClearsExceptionRefiner) {
    using namespace NYql::NPureCalc;
    auto program = MakeAbiProgram();
    NAbi::TResult first(YqlPureCalcWorkerV1(program.GetHandle()));
    auto* worker = first.TakeWorker();
    auto refiner = NAbi::GetHostExceptionClassifier();
    refiner.Context = worker;
    worker->SetExceptionRefiner(refiner);
    auto& api = static_cast<NAbi::TWorkerV1&>(*worker);
    api.Release(api.Context);
    NAbi::TResult second(YqlPureCalcWorkerV1(program.GetHandle()));
    auto* reused = second.TakeWorker();
    Y_DEFER {
        reused->Release();
    };
    UNIT_ASSERT(reused == worker);
    UNIT_ASSERT(!reused->ExceptionRefiner.Classify);
    UNIT_ASSERT(!reused->ExceptionRefiner.Context);
}

Y_UNIT_TEST(MissingWorkerDiagnosticPreservesExceptionKind) {
    using namespace NYql::NPureCalc;
    TWorker worker;
    worker.ExceptionMessage = [](TWorker::TExceptionMessageConsumer) noexcept -> void* { return nullptr; };
    static_cast<NAbi::TWorkerV1&>(worker).ClassifyException = [](int32_t*) noexcept { return NAbi::EExceptionKindV1::Generic; };
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Invoke([] { throw TMemoryException(); }), TMemoryException, "Memory limit exceeded");
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Invoke([] { throw NKikimr::NMiniKQL::TTerminateException(); }),
                                   NKikimr::NMiniKQL::TTerminateException, "Execution terminated");
    UNIT_ASSERT_EXCEPTION_SATISFIES(worker.Invoke([] { throw TSystemInputError(); }), TSystemError, [](const auto& error) {
        return error.Status() == EIO && TStringBuf(error.what()).Contains("System error");
    });
    UNIT_ASSERT_EXCEPTION_CONTAINS(worker.Invoke([] { throw TInputError(); }), yexception, "Could not allocate error diagnostic");
}

Y_UNIT_TEST(EmptyFactoryDiagnosticUsesNeutralMessage) {
    using namespace NYql::NPureCalc;
    const NAbi::TExceptionClassifierV1 classifier{
        .Classify = [](const void*, NAbi::TExceptionDetailsV1* details, NAbi::TExceptionMessageConsumerV1 consume) noexcept {
            details->Diagnostic = consume("", 0);
            return NAbi::EExceptionKindV1::Memory;
        }};
    auto* result = YqlPureCalcCreateV1("\xff", 1, {}, nullptr, &YqlUdfExchangeThreadSymbols, nullptr, 0, classifier);
    Y_DEFER {
        YqlPureCalcFreeResultV1(result);
    };
    size_t size = 0;
    const auto* error = YqlPureCalcErrorV1(result, &size);
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(error, size), "Failed to produce ABI result");
    UNIT_ASSERT(YqlPureCalcExceptionKindV1(result) == NAbi::EExceptionKindV1::Memory);
}

Y_UNIT_TEST(FactoryDiagnosticPreservesAllBytes) {
    using namespace NYql::NPureCalc;
    TString message(16384, 'x');
    message[42] = '\0';
    const NAbi::TExceptionClassifierV1 classifier{
        .Context = &message,
        .Classify = [](const void* context, NAbi::TExceptionDetailsV1* details, NAbi::TExceptionMessageConsumerV1 consume) noexcept {
            const auto& diagnostic = *static_cast<const TString*>(context);
            details->Diagnostic = consume(diagnostic.data(), diagnostic.size());
            return NAbi::EExceptionKindV1::Memory;
        }};
    auto* result = YqlPureCalcCreateV1("\xff", 1, {}, nullptr, &YqlUdfExchangeThreadSymbols, nullptr, 0, classifier);
    Y_DEFER {
        YqlPureCalcFreeResultV1(result);
    };
    size_t size = 0;
    const auto* error = YqlPureCalcErrorV1(result, &size);
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(error, size), message);
    UNIT_ASSERT(YqlPureCalcExceptionKindV1(result) == NAbi::EExceptionKindV1::Memory);
}

Y_UNIT_TEST(FactoryExceptionClassifierCopiesDiagnostic) {
    using namespace NYql::NPureCalc;
    const NAbi::TExceptionClassifierV1 classifier{
        .Classify = [](const void*, NAbi::TExceptionDetailsV1* details, NAbi::TExceptionMessageConsumerV1 consume) noexcept {
            constexpr TStringBuf message = "refined factory failure";
            details->Diagnostic = consume(message.data(), message.size());
            return NAbi::EExceptionKindV1::Memory;
        }};
    const auto fail = [&] {
        NAbi::TResult result(YqlPureCalcCreateV1("\xff", 1, {}, nullptr, &YqlUdfExchangeThreadSymbols, nullptr, 0, classifier));
    };
    UNIT_ASSERT_EXCEPTION_CONTAINS(fail(), TMemoryException, "refined factory failure");
}

SIMPLE_UNIT_FORKED_TEST(RepeatedLoggingConfiguration) {
    using namespace NYql::NPureCalc;
    TStringStream first;
    TStringStream second;
    ConfigureLogging(TLoggingOptions().SetLogLevel(TLOG_DEBUG).SetLogDestination(&first));
    ConfigureLogging(TLoggingOptions().SetLogLevel(TLOG_DEBUG).SetLogDestination(&second));
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
                                                  TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input");
    UNIT_ASSERT(!first.Str().empty());
    UNIT_ASSERT(second.Str().empty());
}

Y_UNIT_TEST(WorkerValidationRetainsResultOwnership) {
    using namespace NYql::NPureCalc;
    auto program = MakeAbiProgram();
    for (const bool invalidVersion : {false, true}) {
        NAbi::TResult result(YqlPureCalcWorkerV1(program.GetHandle()));
        auto* worker = static_cast<NAbi::TWorkerV1*>(result.GetHandle());
        const auto version = worker->Version;
        const auto size = worker->Size;
        Y_DEFER {
            worker->Version = version;
            worker->Size = size;
        };
        if (invalidVersion) {
            worker->Version = 0;
        } else {
            worker->Size = sizeof(uint32_t) * 2;
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(result.TakeWorker(), yexception, "Unsupported purecalc worker ABI");
        UNIT_ASSERT(result.GetHandle() == worker);
    }
}

Y_UNIT_TEST(ConcurrentUsedColumnsReads) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
                                                  TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input");
    TVector<std::future<bool>> readers;
    for (size_t index = 0; index < 8; ++index) {
        readers.push_back(std::async(std::launch::async, [&] {
            return program->GetUsedColumns().contains("X") &&
                   &program->GetUsedColumns() == &program->GetUsedColumns(0);
        }));
    }
    for (auto& reader : readers) {
        UNIT_ASSERT(reader.get());
    }
    UNIT_ASSERT_EXCEPTION(program->GetUsedColumns(1), yexception);
}

Y_UNIT_TEST(SystemExceptionCrossesWorkerAbi) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
                                                  TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input");
    UNIT_ASSERT_EXCEPTION_SATISFIES(program->Apply(MakeHolder<TThrowingInput<TSystemInputError>>())->Fetch(),
                                    TSystemError, [](const auto& error) {
                                        UNIT_ASSERT_VALUES_EQUAL(error.Status(), EIO);
                                        UNIT_ASSERT_STRING_CONTAINS(error.what(), "input system error");
                                        return true;
                                    });
}

Y_UNIT_TEST(SystemExceptionCrossesCompilationAbi) {
    using namespace NYql::NPureCalc;
    TSystemErrorOutput output;
    auto factory = MakeProgramFactory(TProgramFactoryOptions().SetExprOutputStream(&output));
    UNIT_ASSERT_EXCEPTION_SATISFIES(factory->MakePullStreamProgram(TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
                                                                   TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input"), TSystemError,
                                    [](const auto& error) {
                                        UNIT_ASSERT_VALUES_EQUAL(error.Status(), EIO);
                                        UNIT_ASSERT_STRING_CONTAINS(error.what(), "expression output system error");
                                        return true;
                                    });
}

Y_UNIT_TEST(InvalidUserDataEnumsRejectedByReceiver) {
    using namespace NYql::NPureCalc;
    for (const ui32 invalid : {static_cast<ui32>(NAbi::EUserDataTypeV1::Max) + 1, Max<ui32>()}) {
        TProgramFactoryOptions options;
        options.UserData.push_back({static_cast<NYql::NUserData::EType>(invalid), NYql::NUserData::EDisposition::INLINE, "data", ""});
        UNIT_ASSERT_EXCEPTION_CONTAINS(MakeProgramFactory(options), yexception, "stale ABI resources");
    }
    for (const ui32 invalid : {static_cast<ui32>(NAbi::EUserDataDispositionV1::Max) + 1, Max<ui32>()}) {
        TProgramFactoryOptions options;
        options.AddFile(static_cast<NYql::NUserData::EDisposition>(invalid), "data", "");
        UNIT_ASSERT_EXCEPTION_CONTAINS(MakeProgramFactory(options), yexception, "stale ABI resources");
    }
}

Y_UNIT_TEST(InvalidTranslationModeRejectedByReceiver) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    for (const ui32 invalid : {static_cast<ui32>(NAbi::ETranslationModeV1::Max) + 1, Max<ui32>()}) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(factory->MakePullStreamProgram(
                                           TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(), TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(),
                                           "SELECT X FROM Input", static_cast<ETranslationMode>(invalid)), yexception, "stale ABI resources");
    }
}

Y_UNIT_TEST(InvalidProcessorModeRejectedByReceiver) {
    using namespace NYql::NPureCalc;
    NAbi::TResult factoryResult(YqlPureCalcCreateV1("", 0, {}, nullptr, &YqlUdfExchangeThreadSymbols, nullptr, 0, NAbi::GetHostExceptionClassifier()));
    auto* factory = factoryResult.TakeHandle();
    Y_DEFER {
        YqlPureCalcFreeFactoryV1(factory);
    };
    for (const ui32 invalid : {static_cast<ui32>(NAbi::EProcessorMode::Max) + 1, Max<ui32>()}) {
        NAbi::NProto::TCompile request;
        request.SetProcessorMode(invalid);
        const auto bytes = NAbi::SerializeMessage(request);
        UNIT_ASSERT_EXCEPTION_CONTAINS(NAbi::TResult(YqlPureCalcCompileV1(factory, bytes.data(), bytes.size())),
                                       yexception, "stale ABI resources");
    }
}

Y_UNIT_TEST(ProgramOutlivesFactory) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X + 1 AS X FROM Input");
    factory.Reset();
    for (const int value : {0, -1, 42}) {
        NPureCalcProto::TSimpleMessage input;
        input.SetX(value);
        auto output = program->Apply(StreamFromVector(TVector<NPureCalcProto::TSimpleMessage>{input}));
        const auto* row = output->Fetch();
        UNIT_ASSERT(row);
        UNIT_ASSERT_VALUES_EQUAL(row->GetX(), value + 1);
        UNIT_ASSERT(!output->Fetch());
    }
}

Y_UNIT_TEST(EmptyInputAndReusedProgram) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullListProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X FROM Input");
    for (int iteration = 0; iteration < 2; ++iteration) {
        auto output = program->Apply(StreamFromVector(TVector<NPureCalcProto::TSimpleMessage>{}));
        UNIT_ASSERT(!output->Fetch());
    }
}

Y_UNIT_TEST(CodegenWhenAvailable) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory(TProgramFactoryOptions().SetLLVMSettings(""));
    auto program = factory->MakePullStreamProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X * X + 1 AS X FROM Input");
    for (const int value : {0, -7, 42}) {
        NPureCalcProto::TSimpleMessage input;
        input.SetX(value);
        auto output = program->Apply(StreamFromVector(TVector<NPureCalcProto::TSimpleMessage>{input}));
        UNIT_ASSERT_VALUES_EQUAL(output->Fetch()->GetX(), value * value + 1);
        UNIT_ASSERT(!output->Fetch());
    }
}

Y_UNIT_TEST(InputExceptionsBecomePublicErrors) {
    auto factory = NYql::NPureCalc::MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(
        NYql::NPureCalc::TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        NYql::NPureCalc::TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X + 1 AS X FROM Input");
    auto output = program->Apply(MakeHolder<TThrowingInput<TInputError>>());
    try {
        output->Fetch();
        UNIT_FAIL("Expected a public error");
    } catch (const yexception& error) {
        UNIT_ASSERT(dynamic_cast<const TInputError*>(&error) == nullptr);
        UNIT_ASSERT_STRING_CONTAINS(error.what(), "input failure");
    }
    output.Reset();
    output = program->Apply(MakeHolder<TThrowingInput<TNonStandardInputError>>());
    UNIT_ASSERT_EXCEPTION_CONTAINS(output->Fetch(), yexception, "unknown error");
}

Y_UNIT_TEST(MemoryExceptionCrossesWorkerAbi) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(), "SELECT X + 1 AS X FROM Input");
    auto output = program->Apply(MakeHolder<TThrowingInput<std::bad_alloc>>());
    UNIT_ASSERT_EXCEPTION(output->Fetch(), TMemoryException);
    output.Reset();
    output = program->Apply(MakeHolder<TThrowingInput<TMemoryException>>());
    UNIT_ASSERT_EXCEPTION(output->Fetch(), TMemoryException);
}

Y_UNIT_TEST(TerminationCrossesWorkerAbi) {
    using namespace NYql::NPureCalc;
    auto factory = MakeProgramFactory();
    auto program = factory->MakePullStreamProgram(
        TProtobufInputSpec<NPureCalcProto::TSimpleMessage>(),
        TProtobufOutputSpec<NPureCalcProto::TSimpleMessage>(),
        "SELECT Ensure(X, X != 0, 'worker termination') AS X FROM Input");
    NPureCalcProto::TSimpleMessage input;
    input.SetX(0);
    UNIT_ASSERT_EXCEPTION_CONTAINS(
        program->Apply(StreamFromVector(TVector<NPureCalcProto::TSimpleMessage>{input}))->Fetch(),
        NKikimr::NMiniKQL::TTerminateException, "worker termination");
    UNIT_ASSERT_EXCEPTION(
        program->Apply(MakeHolder<TThrowingInput<NKikimr::NMiniKQL::TTerminateException>>())->Fetch(),
        NKikimr::NMiniKQL::TTerminateException);
}

} // Y_UNIT_TEST_SUITE(TestPurecalcAbi)
