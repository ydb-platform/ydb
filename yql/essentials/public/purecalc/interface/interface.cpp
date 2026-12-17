#include "interface.h"

#include <library/cpp/yson/node/node_io.h>
#include <yql/essentials/providers/common/codec/type_flags/yql_codec_type_flags.h>

namespace NYql::NPureCalc {

namespace {

NYT::TNode ReadSchema(const TWorker& worker, NAbi::EWorkerSchema kind, ui32 index = 0, TStringBuf name = {}) {
    TString result;
    worker.Invoke([&] { worker.Schema(worker.Context, kind, index, {.Data = name.data(), .Size = name.size()}, &result,
                                      [](void* context, NAbi::TBytes bytes) {
                                          *static_cast<TString*>(context) = TString(bytes.Data, bytes.Size);
                                      }); });
    return NYT::NodeFromYsonString(result);
}

} // namespace

void TWorker::RethrowException() const {
    const auto consume = +[](const char* message, uint64_t size) noexcept -> void* {
        try {
            return new TString(message, size);
        } catch (...) {
            return nullptr;
        }
    };
    NAbi::TExceptionDetailsV1 details;
    const auto classifier = GetExceptionClassifier();
    const auto kind = classifier.Classify(classifier.Context, &details, consume);
    auto* diagnostic = details.Diagnostic ? details.Diagnostic : ExceptionMessage(consume);
    THolder<TString> message(static_cast<TString*>(diagnostic));
    if (kind == NAbi::EExceptionKindV1::Memory) {
        ythrow TMemoryException() << (message ? TStringBuf(*message) : TStringBuf("Memory limit exceeded"));
    }
    if (kind == NAbi::EExceptionKindV1::Terminate) {
        ythrow NKikimr::NMiniKQL::TTerminateException() << (message ? TStringBuf(*message) : TStringBuf("Execution terminated"));
    }
    if (kind == NAbi::EExceptionKindV1::System) {
        ythrow TSystemError(details.SystemStatus) << (message ? TStringBuf(*message) : TStringBuf("System error"));
    }
    ythrow yexception() << (message ? TStringBuf(*message) : TStringBuf("Could not allocate error diagnostic"));
}

TWorkerAllocatorHandle TWorker::GetAllocatorHandle() {
    return TWorkerAllocatorHandle(AllocatorScope);
}

TWorkerAllocatorHandle::TWorkerAllocatorHandle(NAbi::TAllocatorScopeV1 allocator)
    : Allocator_(allocator)
{
}

TWorkerAllocatorUnguard TWorkerAllocatorHandle::Unbind() const {
    return TWorkerAllocatorUnguard(*this);
}

TWorkerAllocatorUnguard::TWorkerAllocatorUnguard(TWorkerAllocatorHandle allocator)
    : Allocator_(allocator.Allocator_)
{
    Allocator_.Release(Allocator_.Context);
}

TWorkerAllocatorUnguard::~TWorkerAllocatorUnguard() {
    Allocator_.Acquire(Allocator_.Context);
}

TWorkerAllocatorGuard TWorker::BindAllocator() {
    return TWorkerAllocatorGuard(*this);
}

TWorkerTerminatorGuard TWorker::BindTerminator() {
    return TWorkerTerminatorGuard(*this);
}

TWorkerAllocatorGuard::TWorkerAllocatorGuard(TWorker& worker)
    : Worker_(worker)
{
    Worker_.AcquireAllocator();
}

TWorkerAllocatorGuard::~TWorkerAllocatorGuard() {
    Worker_.ReleaseAllocator();
}

TWorkerTerminatorGuard::TWorkerTerminatorGuard(TWorker& worker)
    : PreviousTerminator_(static_cast<NAbi::TWorkerV1&>(worker).BindTerminator(worker.Context))
    , RestoreTerminator_(worker.RestoreTerminator)
{
}

TWorkerTerminatorGuard::~TWorkerTerminatorGuard() {
    RestoreTerminator_(PreviousTerminator_);
}

const NKikimr::NUdf::TType* TWorker::GetUdfInputType(ui32 index) const {
    Y_ENSURE(index < InputsCount, "Invalid input index " << index);
    return InputTypes[index];
}

const NKikimr::NUdf::TType* TWorker::GetUdfRawInputType(ui32 index) const {
    Y_ENSURE(index < InputsCount, "Invalid input index " << index);
    return RawInputTypes[index];
}

NKikimr::NUdf::TUnboxedValue TWorker::MakeForwardList(NKikimr::NUdf::TUnboxedValue stream) {
    Invoke([&] { NAbi::TWorkerV1::MakeForwardList(Context, &stream); });
    return stream;
}

const NKikimr::NUdf::TType* TWorker::MakeListType(const NKikimr::NUdf::TType* type) {
    return Invoke([&] { return MakeSequenceType(Context, type, true); });
}

const NKikimr::NUdf::TType* TWorker::MakeStreamType(const NKikimr::NUdf::TType* type) {
    return Invoke([&] { return MakeSequenceType(Context, type, false); });
}

NYT::TNode TWorker::MakeInputSchema(ui32 index) const {
    return ReadSchema(*this, NAbi::EWorkerSchema::Input, index);
}

NYT::TNode TWorker::MakeInputSchema() const {
    Y_ENSURE(InputsCount == 1, "MakeInputSchema requires a single input");
    return MakeInputSchema(0);
}

NYT::TNode TWorker::MakeOutputSchema() const {
    return ReadSchema(*this, NAbi::EWorkerSchema::Output);
}

NYT::TNode TWorker::MakeOutputSchema(ui32 index) const {
    return ReadSchema(*this, NAbi::EWorkerSchema::OutputByIndex, index);
}

NYT::TNode TWorker::MakeOutputSchema(TStringBuf name) const {
    return ReadSchema(*this, NAbi::EWorkerSchema::OutputByName, 0, name);
}

NYT::TNode TWorker::MakeFullOutputSchema() const {
    return ReadSchema(*this, NAbi::EWorkerSchema::FullOutput);
}

void IPushStreamWorker::SetConsumer(THolder<IConsumer<const NKikimr::NUdf::TUnboxedValue*>> consumer) {
    using TConsumer = IConsumer<const NKikimr::NUdf::TUnboxedValue*>;
    NAbi::TConsumerV1 callbacks{
        .Context = consumer.Release(),
        .Destroy = [](void* context) noexcept { delete static_cast<TConsumer*>(context); },
        .OnObject = [](void* context, const NKikimr::NUdf::TUnboxedValue* value) { static_cast<TConsumer*>(context)->OnObject(value); },
        .OnFinish = [](void* context) { static_cast<TConsumer*>(context)->OnFinish(); },
    };
    Invoke([&] { NAbi::TWorkerV1::SetConsumer(Context, callbacks); });
}

TLoggingOptions::TLoggingOptions()
    : LogLevel(ELogPriority::TLOG_ERR)
    , LogDestination(&Clog)
{
}

TLoggingOptions& TLoggingOptions::SetLogLevel(ELogPriority logLevel) {
    LogLevel = logLevel;
    return *this;
}

TLoggingOptions& TLoggingOptions::SetLogDestination(IOutputStream* logDestination) {
    LogDestination = logDestination;
    return *this;
}

TProgramFactoryOptions::TProgramFactoryOptions()
    : UdfsDir("")
    , UserData()
    , LLVMSettings("OFF")
    , BlockEngineSettings("disable")
    , ExprOutputStream(nullptr)
    , CountersProvider(nullptr)
    , NativeYtTypeFlags(0)
    , UseSystemColumns(false)
    , UseWorkerPool(true)
    , LangVer(MinLangVersion)
    , RemoveUnsupportedPragmas(false)
{
}

TProgramFactoryOptions& TProgramFactoryOptions::SetLanguageVersion(TLangVersion langver) {
    LangVer = langver;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetUDFsDir(TStringBuf dir) {
    UdfsDir = dir;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::AddLibrary(NUserData::EDisposition disposition, TStringBuf name, TStringBuf content) {
    auto& ref = UserData.emplace_back();

    ref.Type = NUserData::EType::LIBRARY;
    ref.Disposition = disposition;
    ref.Name = name;
    ref.Content = content;

    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::AddFile(NUserData::EDisposition disposition, TStringBuf name, TStringBuf content) {
    auto& ref = UserData.emplace_back();

    ref.Type = NUserData::EType::FILE;
    ref.Disposition = disposition;
    ref.Name = name;
    ref.Content = content;

    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::AddUDF(NUserData::EDisposition disposition, TStringBuf name, TStringBuf content) {
    auto& ref = UserData.emplace_back();

    ref.Type = NUserData::EType::UDF;
    ref.Disposition = disposition;
    ref.Name = name;
    ref.Content = content;

    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetLLVMSettings(TStringBuf llvm_settings) {
    LLVMSettings = llvm_settings;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetBlockEngineSettings(TStringBuf blockEngineSettings) {
    BlockEngineSettings = blockEngineSettings;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetExprOutputStream(IOutputStream* exprOutputStream) {
    ExprOutputStream = exprOutputStream;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetCountersProvider(NKikimr::NUdf::ICountersProvider* countersProvider) {
    CountersProvider = countersProvider;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetUseNativeYtTypes(bool useNativeTypes) {
    NativeYtTypeFlags = useNativeTypes ? NYql::NTCF_PRODUCTION : NYql::NTCF_NONE;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetNativeYtTypeFlags(ui64 nativeTypeFlags) {
    NativeYtTypeFlags = nativeTypeFlags;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetDeterministicTimeProviderSeed(TMaybe<ui64> seed) {
    DeterministicTimeProviderSeed = seed;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetUseSystemColumns(bool useSystemColumns) {
    UseSystemColumns = useSystemColumns;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetUseWorkerPool(bool useWorkerPool) {
    UseWorkerPool = useWorkerPool;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetInternalSettings(const TInternalProgramSettings& settings) {
    InternalSettings = settings;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetIssueReportTarget(const TString& reportTarget) {
    IssueReportTarget = reportTarget;
    return *this;
}

TProgramFactoryOptions& TProgramFactoryOptions::SetRemoveUnsupportedPragmas(bool removeUnsupportedPragmas) {
    RemoveUnsupportedPragmas = removeUnsupportedPragmas;
    return *this;
}

} // namespace NYql::NPureCalc
