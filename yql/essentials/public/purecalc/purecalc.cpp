#include "purecalc.h"
#include <yql/essentials/public/udf/udf_static_registry.h>

#include <yql/essentials/public/purecalc/abi/serialization/result.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/resource/resource.h>

namespace NYql::NPureCalc {
namespace {

NAbi::TOutputStreamV1 MakeOutputStream(IOutputStream* stream) {
    if (!stream) {
        return {};
    }
    return {.Context = stream, .Write = [](void* context, const char* data, size_t size) {
                static_cast<IOutputStream*>(context)->Write(data, size);
            }};
}

template <typename TBase, typename TWorkerType>
class TWorkerFactoryProxy final: public TBase {
public:
    TWorkerFactoryProxy(NAbi::TResult& result, ui32 inputCount)
        : Handle_(result.GetHandle())
    {
        UsedColumns_.reserve(inputCount);
        for (ui32 index = 0; index < inputCount; ++index) {
            const auto columns = Request(NAbi::EProgramOperation::UsedColumns, index);
            UsedColumns_.emplace_back(columns.GetColumns().begin(), columns.GetColumns().end());
        }
        result.TakeHandle();
    }

    ~TWorkerFactoryProxy() override {
        YqlPureCalcFreeProgramV1(Handle_);
    }

    TWorkerHolder<TWorkerType> MakeWorker() override {
        NAbi::TResult result(YqlPureCalcWorkerV1(Handle_));
        return TWorkerHolder<TWorkerType>(static_cast<TWorkerType*>(result.TakeWorker()));
    }

    void ReturnWorker(TWorker*) override {
        Y_ENSURE(false, "Workers must be returned through their ABI release callback");
    }

    const THashSet<TString>& GetUsedColumns(ui32 index) const override {
        Y_ENSURE(index < UsedColumns_.size(), "invalid input index (" << index << ") in GetUsedColumns call");
        return UsedColumns_[index];
    }
    const THashSet<TString>& GetUsedColumns() const override {
        Y_ENSURE(UsedColumns_.size() == 1, "GetUsedColumns() can be used only with single-input programs");
        return UsedColumns_[0];
    }
    NYT::TNode MakeInputSchema(ui32 index) const override {
        return Schema(NAbi::EProgramOperation::InputSchema, index);
    }
    NYT::TNode MakeInputSchema() const override {
        return Schema(NAbi::EProgramOperation::InputSchema);
    }
    NYT::TNode MakeOutputSchema() const override {
        return Schema(NAbi::EProgramOperation::OutputSchema);
    }
    NYT::TNode MakeOutputSchema(ui32 index) const override {
        return Schema(NAbi::EProgramOperation::OutputSchemaByIndex, index);
    }
    NYT::TNode MakeOutputSchema(TStringBuf name) const override {
        return Schema(NAbi::EProgramOperation::OutputSchemaByName, {}, name);
    }
    NYT::TNode MakeFullOutputSchema() const override {
        return Schema(NAbi::EProgramOperation::FullOutputSchema);
    }

    TIssues GetIssues() const override {
        const auto message = Request(NAbi::EProgramOperation::Issues);
        TIssues issues;
        for (const auto& issue : message.GetIssues()) {
            issues.AddIssue(NAbi::DecodeIssue(issue));
        }
        return issues;
    }

    TString GetCompiledProgram() override {
        return Request(NAbi::EProgramOperation::CompiledProgram).GetData();
    }

private:
    NAbi::NProto::TProgramResult Request(NAbi::EProgramOperation operation,
                                         TMaybe<ui32> index = {}, TStringBuf name = {}) const {
        NAbi::NProto::TProgramRequest request;
        request.SetOperation(static_cast<ui32>(operation));
        if (index) {
            request.SetIndex(*index);
        }
        request.SetName(TString(name));
        const auto bytes = NAbi::SerializeMessage(request);
        const NAbi::TResult result(YqlPureCalcProgramV1(Handle_, bytes.data(), bytes.size()));
        return NAbi::ParseMessage<NAbi::NProto::TProgramResult>(result.Data().data(), result.Data().size());
    }

    NYT::TNode Schema(NAbi::EProgramOperation operation, TMaybe<ui32> index = {}, TStringBuf name = {}) const {
        return NYT::NodeFromYsonString(Request(operation, index, name).GetData());
    }

    void* Handle_;
    TVector<THashSet<TString>> UsedColumns_;
};

class TProgramFactoryProxy final: public IProgramFactory {
public:
    explicit TProgramFactoryProxy(const TProgramFactoryOptions& options) {
        NAbi::NProto::TOptions request;
        NAbi::Encode(options, request);
        for (auto& item : *request.MutableUserData()) {
            const auto disposition = static_cast<NUserData::EDisposition>(item.GetDisposition());
            if (disposition == NUserData::EDisposition::RESOURCE || disposition == NUserData::EDisposition::RESOURCE_FILE) {
                item.SetResourceContent(NResource::Find(item.GetContent()));
            }
        }
        const auto bytes = NAbi::SerializeMessage(request);
        const auto& staticLibraries = NYql::NUdf::GetStaticUdfLibraryList();
        NAbi::TResult result(YqlPureCalcCreateV1(bytes.data(), bytes.size(),
                                                 MakeOutputStream(options.ExprOutputStream), options.CountersProvider, &YqlUdfExchangeThreadSymbols,
                                                 staticLibraries.data(), staticLibraries.size(), NAbi::GetHostExceptionClassifier()));
        Handle_ = result.TakeHandle();
    }

    ~TProgramFactoryProxy() override {
        YqlPureCalcFreeFactoryV1(Handle_);
    }

    void AddUdfModule(const TStringBuf& name, NKikimr::NUdf::TUniquePtr<NKikimr::NUdf::IUdfModule>&& module) override {
        const NAbi::TResult result(YqlPureCalcAddUdfV1(Handle_, name.data(), name.size(), module.Release()));
    }

    void SetCountersProvider(NKikimr::NUdf::ICountersProvider* counters) override {
        const NAbi::TResult result(YqlPureCalcCountersV1(Handle_, counters));
    }

    IPullStreamWorkerFactoryPtr MakePullStreamWorkerFactory(const TInputSpecBase& input, const TOutputSpecBase& output,
                                                            TString query, ETranslationMode mode, ui16 version) override {
        return Compile<IPullStreamWorkerFactory, IPullStreamWorker>(input, output, query, mode, version, NAbi::EProcessorMode::PullStream);
    }

    IPullListWorkerFactoryPtr MakePullListWorkerFactory(const TInputSpecBase& input, const TOutputSpecBase& output,
                                                        TString query, ETranslationMode mode, ui16 version) override {
        return Compile<IPullListWorkerFactory, IPullListWorker>(input, output, query, mode, version, NAbi::EProcessorMode::PullList);
    }

    IPushStreamWorkerFactoryPtr MakePushStreamWorkerFactory(const TInputSpecBase& input, const TOutputSpecBase& output,
                                                            TString query, ETranslationMode mode, ui16 version) override {
        return Compile<IPushStreamWorkerFactory, IPushStreamWorker>(input, output, query, mode, version, NAbi::EProcessorMode::PushStream);
    }

private:
    template <typename TBase, typename TWorkerType>
    std::shared_ptr<TBase> Compile(const TInputSpecBase& input, const TOutputSpecBase& output, TStringBuf query,
                                   ETranslationMode mode, ui16 version, NAbi::EProcessorMode processor) {
        const auto bytes = NAbi::SerializeMessage(NAbi::Encode(input, output, query, mode, version, static_cast<ui32>(processor)));
        NAbi::TResult result(YqlPureCalcCompileV1(Handle_, bytes.data(), bytes.size()));
        // Precompiled MiniKQL does not carry used-column metadata.
        const auto columnSets = mode == ETranslationMode::Mkql ? 0 : input.GetSchemas().size();
        return std::make_shared<TWorkerFactoryProxy<TBase, TWorkerType>>(result, columnSets);
    }

    void* Handle_ = nullptr;
};

} // namespace

IProgramFactoryPtr MakeProgramFactory(const TProgramFactoryOptions& options) {
    return MakeIntrusive<TProgramFactoryProxy>(options);
}

void ConfigureLogging(const TLoggingOptions& options) {
    const NAbi::TResult result(YqlPureCalcLoggingV1(static_cast<NAbi::ELogPriorityV1>(options.LogLevel), MakeOutputStream(options.LogDestination),
                                                    NAbi::GetHostExceptionClassifier()));
}

NKikimr::NMiniKQL::TAllocatorApiV1 GetAllocatorServiceApi() {
    NKikimr::NMiniKQL::TAllocatorApiV1 result;
    YqlPureCalcAllocatorV1(&result);
    return result;
}

} // namespace NYql::NPureCalc
