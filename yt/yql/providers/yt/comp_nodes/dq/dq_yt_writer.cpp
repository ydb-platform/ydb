#include "dq_yt_writer.h"

#include <library/cpp/yson/node/node_io.h>
#include <util/generic/size_literals.h>
#include <yt/cpp/mapreduce/interface/client.h>
#include <yt/cpp/mapreduce/interface/common.h>
#include <yt/cpp/mapreduce/interface/errors.h>
#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>
#include <yt/yql/providers/yt/codec/yt_codec_io.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_codegen.h> // Y_IGNORE
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/public/udf/udf_log.h>
#include <yql/essentials/public/udf/udf_terminator.h>
#include <yt/yql/providers/yt/common/yql_names.h>
#include <yt/yql/providers/yt/lib/yt_rpc_helpers/dq_writer_options.h>
#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_rpc_writer.h>

#include <util/generic/yexception.h>

#include <exception>
#include <utility>

namespace NYql::NDqs {
namespace {

using namespace NKikimr::NMiniKQL;
using namespace NYT;

constexpr size_t CodecBlockSize = 4_MB;

class TYtDqWideWriteWrapper final : public TStatefulFlowCodegeneratorNode<TYtDqWideWriteWrapper> {
    using TBaseComputation = TStatefulFlowCodegeneratorNode<TYtDqWideWriteWrapper>;

    class TWriterState : public TComputationValue<TWriterState> {
    public:
        TWriterState(
            TMemoryUsageInfo* memInfo,
            IClientPtr&& client,
            ITransactionPtr&& transaction,
            THolder<TMkqlIOSpecs>&& specs,
            TRawTableWriterPtr&& outStream,
            THolder<TMkqlWriterImpl>&& writer,
            bool useRpcWriter,
            size_t width,
            IComputationWideFlowNode* flow,
            NUdf::TLoggerPtr logger,
            NUdf::TLogComponentId logComponent
        )
            : TComputationValue<TWriterState>(memInfo)
            , Client_(std::move(client))
            , Transaction_(std::move(transaction))
            , Specs_(std::move(specs))
            , OutStream_(std::move(outStream))
            , Writer_(std::move(writer))
            , UseRpcWriter_(useRpcWriter)
            , Values_(width)
            , Fields_(GetPointers(Values_))
            , Flow_(flow)
            , Logger_(std::move(logger))
            , LogComponent_(logComponent)
        {}

        ~TWriterState() override {
            try {
                Finish(/*withAbort=*/UseRpcWriter_);
            } catch (...) {
                LogDestructorException();
            }
        }

        EFetchResult FetchRead(TComputationContext& ctx) {
            try {
                switch(Flow_->FetchValues(ctx, Fields_.data())) {
                case EFetchResult::One:
                    Writer_->AddFlatRow(Values_.data());
                    return EFetchResult::One;
                case EFetchResult::Yield:
                    return EFetchResult::Yield;
                case EFetchResult::Finish:
                    Finish(/*withAbort=*/false);
                    return EFetchResult::Finish;
                }
            } catch (const TErrorResponse& error) {
                UdfTerminate(error.GetError().ShortDescription().c_str());
            } catch (const std::exception& error) {
                UdfTerminate(error.what());
            }
        }

    private:
        void LogDestructorException() noexcept {
            try {
                if (Logger_) {
                    Logger_->Log(LogComponent_, NUdf::ELogLevel::Error, TStringBuilder()
                        << "Failed to " << (UseRpcWriter_ ? "abort" : "finish")
                        << " YT DQ writer in destructor: " << CurrentExceptionMessage());
                }
            } catch (...) {
            }
        }

        void Finish(bool withAbort) {
            if (Finished_) {
                return;
            }
            if (withAbort) {
                OutStream_->Abort();
                Writer_->Abort();
            } else {
                Writer_->Finish();
                OutStream_->Finish();
                Values_.clear();
                Fields_.clear();
            }
            Finished_ = true;
        }

        bool Finished_ = false;
        const IClientPtr Client_;
        const ITransactionPtr Transaction_;
        const THolder<TMkqlIOSpecs> Specs_;
        const TRawTableWriterPtr OutStream_;
        const THolder<TMkqlWriterImpl> Writer_;
        const bool UseRpcWriter_;
        std::vector<NUdf::TUnboxedValue> Values_;
        std::vector<NUdf::TUnboxedValue*> Fields_;
        IComputationWideFlowNode* Flow_;
        const NUdf::TLoggerPtr Logger_;
        const NUdf::TLogComponentId LogComponent_;
    };

public:
    TYtDqWideWriteWrapper(TComputationMutables& mutables,
        IComputationWideFlowNode* flow,
        std::vector<EValueRepresentation>&& representations,
        const std::string_view& clusterUrl,
        const std::string_view& token,
        const TRichYPath& path,
        NYT::TNode outSpec,
        NYT::TNode writerOptions,
        const std::string_view& optLLVM,
        NYT::TNode dqWriterOptions,
        THolder<NCommon::TCodecContext>&& codecCtx,
        IStatsRegistry* jobStats
    )
        : TBaseComputation(mutables, flow, EValueRepresentation::Embedded, EValueRepresentation::Boxed)
        , Flow(flow)
        , Representations(std::move(representations))
        , ClusterUrl(clusterUrl)
        , Token(token)
        , Path(path)
        , OutSpec(std::move(outSpec))
        , WriterOptions(std::move(writerOptions))
        , OptLLVM(optLLVM)
        , DqWriterOptions(std::move(dqWriterOptions))
        , CodecCtx(std::move(codecCtx))
        , JobStats(jobStats)
        , Logger(mutables)
        , LogComponent(mutables)
    {}

    NUdf::TUnboxedValuePod DoCalculate(NUdf::TUnboxedValue& state, TComputationContext& ctx) const {
        if (state.IsFinish()) {
            return state;
        } else if (state.IsInvalid()) {
            MakeState(ctx, state);
        }
        auto result = static_cast<TWriterState*>(state.AsBoxed().Get())->FetchRead(ctx);
        switch (result) {
            case EFetchResult::One:
                return NUdf::TUnboxedValuePod::Void();
            case EFetchResult::Yield:
                return NUdf::TUnboxedValuePod::MakeYield();
            case EFetchResult::Finish:
                state = NUdf::TUnboxedValuePod::MakeFinish();
                return state;
        }
    }

#ifndef MKQL_DISABLE_CODEGEN
    Value* DoGenerateGetValue(const TCodegenContext& ctx, Value* statePtr, BasicBlock*& block) const {
        auto& context = ctx.Codegen.GetContext();

        const auto valueType = Type::getInt128Ty(context);
        const auto structPtrType = PointerType::getUnqual(StructType::get(context));

        const auto init = BasicBlock::Create(context, "init", ctx.Func);
        const auto next = BasicBlock::Create(context, "next", ctx.Func);
        const auto returnOne = BasicBlock::Create(context, "returnOne", ctx.Func);
        const auto returnYield = BasicBlock::Create(context, "returnYield", ctx.Func);
        const auto returnFinish = BasicBlock::Create(context, "returnFinish", ctx.Func);
        const auto done = BasicBlock::Create(context, "done", ctx.Func);
        const auto exit = BasicBlock::Create(context, "exit", ctx.Func);

        const auto output = PHINode::Create(valueType, 2U, "output", exit);
        const auto check = new LoadInst(valueType, statePtr, "check", block);
        const auto choise = SwitchInst::Create(check, next, 2U, block);
        // if (state.IsFinish()) => goto returnFinish
        choise->addCase(GetFinish(context), returnFinish);
        // if (state.IsInvalid()) => goto MakeState(ctx, state)
        choise->addCase(GetInvalid(context), init);
        // Calling MakeState
        {
            block = init;

            const auto ptrType = PointerType::getUnqual(StructType::get(context));
            const auto self = CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), uintptr_t(this)), ptrType, "self", block);
            const auto makeFunc = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TYtDqWideWriteWrapper::MakeState>());
            const auto makeType = FunctionType::get(Type::getVoidTy(context), {self->getType(), ctx.Ctx->getType(), statePtr->getType()}, false);
            const auto makeFuncPtr = CastInst::Create(Instruction::IntToPtr, makeFunc, PointerType::getUnqual(makeType), "make_state", block);
            CallInst::Create(makeType, makeFuncPtr, {self, ctx.Ctx, statePtr}, "", block);
            BranchInst::Create(next, block);
        }

        {
            // Calling state->FetchRead()
            block = next;
            const auto state = new LoadInst(valueType, statePtr, "state", block);
            const auto half = CastInst::Create(Instruction::Trunc, state, Type::getInt64Ty(context), "half", block);
            const auto stateArg = CastInst::Create(Instruction::IntToPtr, half, structPtrType, "state_arg", block);

            const auto statusType = Type::getInt32Ty(context);

            const auto fetchFunc = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TWriterState::FetchRead>());
            const auto fetchType = FunctionType::get(statusType, {stateArg->getType(), ctx.Ctx->getType()}, false);
            const auto fetchFunPtr = CastInst::Create(Instruction::IntToPtr, fetchFunc, PointerType::getUnqual(fetchType), "fetch_function", block);
            const auto fetchResult = CallInst::Create(fetchType, fetchFunPtr, {stateArg, ctx.Ctx}, "call_fetch_fun", block);

            const auto way = SwitchInst::Create(fetchResult, returnOne, 2U, block);
            way->addCase(ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Yield)), returnYield);
            way->addCase(ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Finish)), done);
        }
        {
            block = returnOne;
            output->addIncoming(GetFalse(context), block);
            BranchInst::Create(exit, block);
        }
        {
            block = returnYield;
            output->addIncoming(GetYield(context), block);
            BranchInst::Create(exit, block);
        }
        {
            block = returnFinish;
            output->addIncoming(GetFinish(context), block);
            BranchInst::Create(exit, block);
        }
        {
            block = done;
            // state = MakeFinish()
            UnRefBoxed(statePtr, ctx, block);
            new StoreInst(GetFinish(context), statePtr, block);
            BranchInst::Create(returnFinish, block);
        }

        block = exit;
        return output;
    }
#endif
private:
    NUdf::TLoggerPtr GetLogger(TComputationContext& ctx) const {
        if (Logger.Empty(ctx)) {
            return Logger.GetOrCreate(ctx, ctx.MakeLogger());
        }
        return Logger.Get(ctx);
    }

    NUdf::TLogComponentId GetLogComponent(TComputationContext& ctx) const {
        if (LogComponent.Empty(ctx)) {
            return LogComponent.GetOrCreate(ctx, GetLogger(ctx)->RegisterComponent("YtDqWideWrite"));
        }
        return LogComponent.Get(ctx);
    }

    void MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state) const {
        try {
            TString token;
            if (NUdf::TStringRef tokenRef(Token); Token && ctx.Builder->GetSecureParam(tokenRef, tokenRef)) {
                token = tokenRef;
            }

            const bool useRpcWriter = ShouldUseRpcWriter(DqWriterOptions["use_rpc_writer"].AsBool());
            NYT::IClientPtr client;
            NYT::ITransactionPtr transaction;
            if (!useRpcWriter) {
                NYT::TCreateClientOptions createOpts;
                if (token) {
                    createOpts.Token(token);
                }
                client = NYT::CreateClient(ClusterUrl, createOpts);
                transaction = client->AttachTransaction(Path.TransactionId_.GetRef());
            }

            auto specs = MakeHolder<TMkqlIOSpecs>();
            specs->SetUseSkiff(OptLLVM);
            specs->Init(*CodecCtx, OutSpec, JobStats);

            NYT::TRawTableWriterPtr outStream;
            if (useRpcWriter) {
                outStream = CreateRpcTableWriter(
                    ClusterUrl, token, Path, specs->MakeOutputFormat(), WriterOptions, DqWriterOptions);
            } else {
                auto path = Path;
                path.TransactionId_.Clear();
                NYT::TTableWriterOptions options;
                options.Config(WriterOptions);
                outStream = transaction->CreateRawWriter(path, specs->MakeOutputFormat(), options);
            }

            auto writer = MakeHolder<TMkqlWriterImpl>(outStream, CodecBlockSize,
                useRpcWriter ? TMkqlWriterImpl::ERawWriterMode::RpcSkiff : TMkqlWriterImpl::ERawWriterMode::Default);
            writer->SetSpecs(*specs);

            state = ctx.HolderFactory.Create<TWriterState>(
                std::move(client),
                std::move(transaction),
                std::move(specs),
                std::move(outStream),
                std::move(writer),
                useRpcWriter,
                Representations.size(),
                Flow,
                GetLogger(ctx),
                GetLogComponent(ctx));
        } catch (const TErrorResponse& error) {
            UdfTerminate(error.GetError().ShortDescription().c_str());
        } catch (const std::exception& error) {
            UdfTerminate(error.what());
        }
    }

    void RegisterDependencies() const final {
        FlowDependsOn(Flow);
    }

    static std::vector<NUdf::TUnboxedValue*> GetPointers(std::vector<NUdf::TUnboxedValue>& array) {
        std::vector<NUdf::TUnboxedValue*> pointers;
        pointers.reserve(array.size());
        std::transform(array.begin(), array.end(), std::back_inserter(pointers), [](NUdf::TUnboxedValue& v) { return std::addressof(v); });
        return pointers;
    }

    IComputationWideFlowNode* const Flow;
    const std::vector<EValueRepresentation> Representations;

    const TString ClusterUrl;
    const TString Token;
    const TRichYPath Path;
    const NYT::TNode OutSpec;
    const NYT::TNode WriterOptions;
    const TString OptLLVM;
    const NYT::TNode DqWriterOptions;
    const THolder<NCommon::TCodecContext> CodecCtx;
    IStatsRegistry* const JobStats;
    const TMutableDataOnContext<NUdf::TLoggerPtr> Logger;
    const TMutableDataOnContext<NUdf::TLogComponentId> LogComponent;

    std::vector<NUdf::TUnboxedValue> Values;
    const std::vector<NUdf::TUnboxedValue*> Fields;
};

}

IComputationNode* WrapYtDqRowsWideWrite(TCallable& callable, IStatsRegistry* jobStats, const TComputationNodeFactoryContext& ctx) {
    YQL_ENSURE(callable.GetInputsCount() == 8, "Expected eight args.");

    auto dqWriterOptions = ParseDqWriterOptions(AS_VALUE(TDataLiteral, callable.GetInput(7))->AsValue().AsStringRef());
    const auto& clusterUrl = AS_VALUE(TDataLiteral, callable.GetInput(1))->AsValue().AsStringRef();
    const auto& token = AS_VALUE(TDataLiteral, callable.GetInput(2))->AsValue().AsStringRef();

    TRichYPath richYPath;
    Deserialize(richYPath, NYT::NodeFromYsonString(TString(AS_VALUE(TDataLiteral, callable.GetInput(3))->AsValue().AsStringRef())));

    auto outSpec = NYT::NodeFromYsonString(AS_VALUE(TDataLiteral, callable.GetInput(4))->AsValue().AsStringRef());
    auto writerOptions = NYT::NodeFromYsonString(AS_VALUE(TDataLiteral, callable.GetInput(5))->AsValue().AsStringRef());
    const TString optLLVM(AS_VALUE(TDataLiteral, callable.GetInput(6))->AsValue().AsStringRef());
    const auto node = LocateNode(ctx.NodeLocator, callable, 0);

    std::vector<EValueRepresentation> representations;
    auto wideComponents = GetWideComponents(AS_TYPE(TFlowType, callable.GetInput(0).GetStaticType()));
    representations.reserve(wideComponents.size());
    for (ui32 i = 0U; i < wideComponents.size(); ++i) {
        representations.emplace_back(GetValueRepresentation(wideComponents[i]));
    }

    auto codecCtx = MakeHolder<NCommon::TCodecContext>(ctx.Env, &ctx.HolderFactory);
    return new TYtDqWideWriteWrapper(
        ctx.Mutables,
        static_cast<IComputationWideFlowNode*>(node),
        std::move(representations),
        clusterUrl,
        token,
        richYPath,
        std::move(outSpec),
        std::move(writerOptions),
        optLLVM,
        std::move(dqWriterOptions),
        std::move(codecCtx),
        jobStats);
}

} // NYql
