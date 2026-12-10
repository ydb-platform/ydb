#include "result.h"

#include <yql/essentials/public/purecalc/common/program_factory.h>
#include <yql/essentials/public/purecalc/common/logger_init.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_udf_service.h>
#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/logger/stream.h>

namespace NYql::NPureCalc::NAbi {
namespace {

class TOutputStream final: public IOutputStream {
public:
    explicit TOutputStream(TOutputStreamV1 callbacks)
        : Callbacks_(callbacks)
    {
    }

private:
    void DoWrite(const void* data, size_t size) override {
        Callbacks_.Write(Callbacks_.Context, static_cast<const char*>(data), size);
    }

    TOutputStreamV1 Callbacks_;
};

struct TFactory {
    TExceptionClassifierV1 HostExceptionClassifier;
    THolder<TOutputStream> Output;
    TIntrusivePtr<TProgramFactory> Factory;
};

class TOwningStreamLogBackend final: public TStreamLogBackend {
public:
    explicit TOwningStreamLogBackend(TOutputStreamV1 callbacks)
        : TStreamLogBackend(&Output_)
        , Output_(callbacks)
    {
    }

private:
    TOutputStream Output_;
};

using TFactoryHandle = std::shared_ptr<TFactory>;

struct TProgram {
    TFactoryHandle Factory;
    IWorkerFactoryPtr Program;
    EProcessorMode Mode;
};

TFactoryHandle CreateFactory(const NProto::TOptions& message, TOutputStreamV1 stream,
                             NKikimr::NUdf::ICountersProvider* counters,
                             TArrayRef<const NYql::NUdf::TYqlUdfStaticLibrary* const> staticLibraries,
                             TExceptionClassifierV1 hostClassifier) {
    auto handle = std::make_shared<TFactory>();
    handle->HostExceptionClassifier = hostClassifier;
    auto options = Decode(message);
    THashMap<TString, TString> resources;
    for (const auto& item : message.GetUserData()) {
        const auto disposition = static_cast<NUserData::EDisposition>(item.GetDisposition());
        if (disposition == NUserData::EDisposition::RESOURCE || disposition == NUserData::EDisposition::RESOURCE_FILE) {
            Y_ENSURE(item.HasResourceContent(), "Unresolved user-data resource: " << item.GetContent());
            resources.emplace(item.GetContent(), item.GetResourceContent());
        }
    }
    if (stream.Write) {
        handle->Output = MakeHolder<TOutputStream>(stream);
        options.ExprOutputStream = handle->Output.Get();
    }
    options.CountersProvider = counters;
    handle->Factory = MakeIntrusive<TProgramFactory>(options, staticLibraries, resources);
    return handle;
}

IWorkerFactoryPtr Compile(TFactory& factory, const NProto::TCompile& request) {
    DecodeEnum<ETranslationModeV1>(request.GetTranslationMode());
    const auto processorMode = DecodeEnum<EProcessorMode>(request.GetProcessorMode());
    Y_ENSURE(request.GetSyntaxVersion() <= Max<ui16>(), "Invalid syntax version");
    TInputSpec input(request);
    TOutputSpec output(request);
    const auto mode = static_cast<ETranslationMode>(request.GetTranslationMode());
    const auto version = static_cast<ui16>(request.GetSyntaxVersion());
    switch (processorMode) {
        case EProcessorMode::PullStream:
            return factory.Factory->MakePullStreamWorkerFactory(input, output, request.GetQuery(), mode, version);
        case EProcessorMode::PullList:
            return factory.Factory->MakePullListWorkerFactory(input, output, request.GetQuery(), mode, version);
        case EProcessorMode::PushStream:
            return factory.Factory->MakePushStreamWorkerFactory(input, output, request.GetQuery(), mode, version);
    }
    ythrow yexception() << "Invalid processor mode " << request.GetProcessorMode();
}

TString ReadProgramSchema(IWorkerFactory& program, const NProto::TProgramRequest& request);

NProto::TProgramResult ReadProgram(IWorkerFactory& program, const NProto::TProgramRequest& request) {
    NProto::TProgramResult result;
    switch (DecodeEnum<EProgramOperation>(request.GetOperation())) {
        case EProgramOperation::UsedColumns:
            for (const auto& column : request.HasIndex() ? program.GetUsedColumns(request.GetIndex()) : program.GetUsedColumns()) {
                result.AddColumns(column);
            }
            break;
        case EProgramOperation::Issues:
            for (const auto& issue : program.GetIssues()) {
                EncodeIssue(issue, *result.AddIssues());
            }
            break;
        case EProgramOperation::CompiledProgram:
            result.SetData(program.GetCompiledProgram());
            break;
        default:
            result.SetData(ReadProgramSchema(program, request));
    }
    return result;
}

TString ReadProgramSchema(IWorkerFactory& program, const NProto::TProgramRequest& request) {
    NYT::TNode schema;
    switch (static_cast<EProgramOperation>(request.GetOperation())) {
        case EProgramOperation::InputSchema:
            schema = request.HasIndex() ? program.MakeInputSchema(request.GetIndex()) : program.MakeInputSchema();
            break;
        case EProgramOperation::OutputSchema:
            schema = program.MakeOutputSchema();
            break;
        case EProgramOperation::OutputSchemaByIndex:
            schema = program.MakeOutputSchema(request.GetIndex());
            break;
        case EProgramOperation::OutputSchemaByName:
            schema = program.MakeOutputSchema(request.GetName());
            break;
        case EProgramOperation::FullOutputSchema:
            schema = program.MakeFullOutputSchema();
            break;
        default:
            ythrow yexception() << "Invalid program operation " << request.GetOperation();
    }
    return NYT::NodeToYsonString(schema);
}

TWorker* MakeWorker(TProgram& program) {
    switch (program.Mode) {
        case EProcessorMode::PullStream:
            return static_cast<IPullStreamWorkerFactory&>(*program.Program).MakeWorker().Release();
        case EProcessorMode::PullList:
            return static_cast<IPullListWorkerFactory&>(*program.Program).MakeWorker().Release();
        case EProcessorMode::PushStream:
            return static_cast<IPushStreamWorkerFactory&>(*program.Program).MakeWorker().Release();
    }
    ythrow yexception() << "Invalid processor mode";
}

} // namespace
} // namespace NYql::NPureCalc::NAbi

using namespace NYql::NPureCalc::NAbi;

extern "C" TYqlPureCalcResult* YqlPureCalcCreateV1(const char* data, size_t size, TOutputStreamV1 stream,
                                                   NKikimr::NUdf::ICountersProvider* counters, NYql::NUdf::TUdfSymbolsExchange exchange,
                                                   const NYql::NUdf::TYqlUdfStaticLibrary* const* staticLibraries, size_t staticLibraryCount,
                                                   TExceptionClassifierV1 hostClassifier) noexcept {
    return Execute([&](auto& result) {
        Y_ENSURE(staticLibraries || !staticLibraryCount, "Null static UDF descriptor array");
        NKikimr::NMiniKQL::SetUdfServiceSymbolsExchange(exchange);
        result.Handle = MakeHolder<TFactoryHandle>(CreateFactory(ParseMessage<NProto::TOptions>(data, size), stream, counters,
                                                                 {staticLibraries, staticLibraryCount}, hostClassifier))
                            .Release();
        result.DestroyHandle = YqlPureCalcFreeFactoryV1;
        return TString();
    }, hostClassifier);
}

extern "C" void YqlPureCalcFreeFactoryV1(void* handle) noexcept {
    delete static_cast<TFactoryHandle*>(handle);
}

extern "C" TYqlPureCalcResult* YqlPureCalcAddUdfV1(void* handle, const char* name, size_t size,
                                                   NKikimr::NUdf::IUdfModule* module) noexcept {
    NKikimr::NUdf::TUniquePtr<NKikimr::NUdf::IUdfModule> owned(module);
    return Execute([&](auto&) {
        (*static_cast<TFactoryHandle*>(handle))->Factory->AddUdfModule(TStringBuf(name, size), std::move(owned));
        return TString();
    }, (*static_cast<TFactoryHandle*>(handle))->HostExceptionClassifier);
}

extern "C" TYqlPureCalcResult* YqlPureCalcCountersV1(void* handle, NKikimr::NUdf::ICountersProvider* counters) noexcept {
    return Execute([&](auto&) {
        (*static_cast<TFactoryHandle*>(handle))->Factory->SetCountersProvider(counters);
        return TString();
    }, (*static_cast<TFactoryHandle*>(handle))->HostExceptionClassifier);
}

extern "C" TYqlPureCalcResult* YqlPureCalcCompileV1(void* handle, const char* data, size_t size) noexcept {
    return Execute([&](auto& result) {
        const auto request = ParseMessage<NProto::TCompile>(data, size);
        auto program = MakeHolder<TProgram>();
        program->Factory = *static_cast<TFactoryHandle*>(handle);
        program->Program = Compile(*program->Factory, request);
        program->Mode = static_cast<EProcessorMode>(request.GetProcessorMode());
        result.Handle = program.Release();
        result.DestroyHandle = YqlPureCalcFreeProgramV1;
        return TString();
    }, (*static_cast<TFactoryHandle*>(handle))->HostExceptionClassifier);
}

extern "C" void YqlPureCalcFreeProgramV1(void* handle) noexcept {
    delete static_cast<TProgram*>(handle);
}

extern "C" TYqlPureCalcResult* YqlPureCalcProgramV1(void* handle, const char* data, size_t size) noexcept {
    return Execute([&](auto&) {
        return SerializeMessage(ReadProgram(*static_cast<TProgram*>(handle)->Program,
                                            ParseMessage<NProto::TProgramRequest>(data, size)));
    }, static_cast<TProgram*>(handle)->Factory->HostExceptionClassifier);
}

extern "C" TYqlPureCalcResult* YqlPureCalcWorkerV1(void* handle) noexcept {
    return Execute([&](auto& result) {
        result.Handle = MakeWorker(*static_cast<TProgram*>(handle));
        result.DestroyHandle = [](void* worker) noexcept { static_cast<NYql::NPureCalc::TWorker*>(worker)->Release(); };
        return TString();
    }, static_cast<TProgram*>(handle)->Factory->HostExceptionClassifier);
}

extern "C" TYqlPureCalcResult* YqlPureCalcLoggingV1(ELogPriorityV1 level, TOutputStreamV1 stream, TExceptionClassifierV1 hostClassifier) noexcept {
    return Execute([&](auto&) {
        const auto priority = static_cast<ELogPriority>(static_cast<int32_t>(level));
        if (stream.Write) {
            NYql::NPureCalc::InitLogging(priority, MakeHolder<TOwningStreamLogBackend>(stream));
        } else {
            NYql::NPureCalc::InitLogging(NYql::NPureCalc::TLoggingOptions().SetLogLevel(priority));
        }
        return TString();
    }, hostClassifier);
}

extern "C" void YqlPureCalcAllocatorV1(NKikimr::NMiniKQL::TAllocatorApiV1* result) noexcept {
    *result = NKikimr::NMiniKQL::MakeAllocatorApi();
}
