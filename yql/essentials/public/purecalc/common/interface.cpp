#include "interface.h"
#include <yql/essentials/public/purecalc/interface/arrow.h>
#include <yql/essentials/minikql/arrow/arrow_util.h>
#include <yql/essentials/minikql/computation/mkql_custom_list.h>

#include <yql/essentials/providers/common/codec/yql_codec_type_flags.h>
#include <yql/essentials/public/purecalc/common/logger_init.h>
#include <yql/essentials/public/purecalc/common/program_factory.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_terminator.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>

using namespace NYql;
using namespace NYql::NPureCalc;

NKikimr::NMiniKQL::TAllocatorApiV1 NYql::NPureCalc::GetAllocatorServiceApi() {
    return NKikimr::NMiniKQL::MakeAllocatorApi();
}

TWorkerAllocatorHandle IWorker::GetAllocatorHandle() {
    return TWorkerAllocatorHandle(&GetScopedAlloc());
}

IWorker::TExceptionMessageHandler IWorker::GetExceptionMessageHandler() const {
    return [](TExceptionMessageConsumer consume) noexcept -> void* {
        try {
            const auto message = CurrentExceptionMessage();
            return consume(message.data(), message.size());
        } catch (...) {
            static constexpr char Message[] = "Could not allocate error diagnostic";
            return consume(Message, sizeof(Message) - 1);
        }
    };
}

NKikimr::NMiniKQL::TAllocatorApiV1 IWorker::GetAllocatorApi() {
    return NKikimr::NMiniKQL::MakeAllocatorApi(GetScopedAlloc());
}

NKikimr::NMiniKQL::TMemoryUsageApiV1* IWorker::GetMemoryUsageApi() {
    return &GetGraph().GetMemInfo();
}

TWorkerAllocatorHandle::TWorkerAllocatorHandle(NKikimr::NMiniKQL::TScopedAlloc* allocator)
    : Allocator_(allocator)
{
}

TWorkerAllocatorUnguard TWorkerAllocatorHandle::Unbind() const {
    return TWorkerAllocatorUnguard(*this);
}

TWorkerAllocatorUnguard::TWorkerAllocatorUnguard(TWorkerAllocatorHandle allocator)
    : Allocator_(allocator.Allocator_)
{
    Allocator_->Release();
}

TWorkerAllocatorUnguard::~TWorkerAllocatorUnguard() {
    Allocator_->Acquire();
}

const NKikimr::NUdf::TType* IWorker::GetUdfRawInputType(ui32 inputIndex) const {
    return GetRawInputType(inputIndex);
}

const NKikimr::NUdf::TType* IWorker::GetUdfRawOutputType() const {
    return GetRawOutputType();
}

NKikimr::NUdf::TUnboxedValue IWorker::MakeForwardList(NKikimr::NUdf::TUnboxedValue stream) {
    return GetGraph().GetHolderFactory().Create<NKikimr::NMiniKQL::TForwardListValue>(std::move(stream));
}

NKikimr::NUdf::TUnboxedValue NYql::NPureCalc::MakeArrowBlock(IWorker& worker, arrow::Datum datum) {
    return worker.GetGraph().GetHolderFactory().CreateArrowBlock(std::move(datum), NYql::DefaultDatumValidationMode);
}

arrow::Datum NYql::NPureCalc::ExportArrowBlock(NKikimr::NUdf::TUnboxedValuePod value, bool untrack) {
    auto datum = NKikimr::NMiniKQL::TArrowBlock::From(value).GetDatum();
    if (untrack) {
        NKikimr::NMiniKQL::UntrackDatum(datum);
    }
    return datum;
}

void IWorker::AcquireAllocator() {
    GetScopedAlloc().Acquire();
}

void IWorker::ReleaseAllocator() {
    GetScopedAlloc().Release();
}

TWorkerAllocatorGuard IWorker::BindAllocator() {
    return TWorkerAllocatorGuard(*this);
}

TWorkerTerminatorGuard IWorker::BindTerminator() {
    return TWorkerTerminatorGuard(*this);
}

const NKikimr::NUdf::IValueBuilder* IWorker::GetValueBuilder() {
    return GetGraph().GetContext().Builder;
}

const NKikimr::NUdf::ITypeInfoHelper::TPtr& IWorker::GetTypeInfoHelper() {
    return GetGraph().GetContext().TypeInfoHelper;
}

const NKikimr::NUdf::TType* IWorker::GetUdfInputType(ui32 inputIndex) const {
    return GetInputType(inputIndex);
}

const NKikimr::NUdf::TType* IWorker::GetUdfOutputType() const {
    return GetOutputType();
}

const NKikimr::NUdf::TType* IWorker::MakeListType(const NKikimr::NUdf::TType* itemType) {
    return NKikimr::NMiniKQL::TListType::Create(
        const_cast<NKikimr::NMiniKQL::TType*>(static_cast<const NKikimr::NMiniKQL::TType*>(itemType)), GetTypeEnvironment());
}

const NKikimr::NUdf::TType* IWorker::MakeStreamType(const NKikimr::NUdf::TType* itemType) {
    return NKikimr::NMiniKQL::TStreamType::Create(
        const_cast<NKikimr::NMiniKQL::TType*>(static_cast<const NKikimr::NMiniKQL::TType*>(itemType)), GetTypeEnvironment());
}

TWorkerAllocatorGuard::TWorkerAllocatorGuard(IWorker& worker)
    : Worker_(worker)
{
    Worker_.AcquireAllocator();
}

TWorkerAllocatorGuard::~TWorkerAllocatorGuard() {
    Worker_.ReleaseAllocator();
}

TWorkerTerminatorGuard::TWorkerTerminatorGuard(IWorker& worker)
    : PreviousTerminator_(std::exchange(
          NKikimr::NMiniKQL::TBindTerminator::Terminator, worker.GetGraph().GetTerminator()))
{
}

TWorkerTerminatorGuard::~TWorkerTerminatorGuard() {
    NKikimr::NMiniKQL::TBindTerminator::Terminator =
        static_cast<NKikimr::NMiniKQL::ITerminator*>(PreviousTerminator_);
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
    NativeYtTypeFlags = useNativeTypes ? NTCF_PRODUCTION : NTCF_NONE;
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

void NYql::NPureCalc::ConfigureLogging(const TLoggingOptions& options) {
    InitLogging(options);
}

IProgramFactoryPtr NYql::NPureCalc::MakeProgramFactory(const TProgramFactoryOptions& options) {
    return new TProgramFactory(options);
}
