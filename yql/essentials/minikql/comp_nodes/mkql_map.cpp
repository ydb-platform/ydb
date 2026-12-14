#include "mkql_map.h"
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_codegen.h> // Y_IGNORE
#include <yql/essentials/minikql/mkql_node_cast.h>

namespace NKikimr::NMiniKQL {

namespace {

class TFlowMapWrapper: public TStatelessFlowCodegeneratorNode<TFlowMapWrapper> {
    using TBaseComputation = TStatelessFlowCodegeneratorNode<TFlowMapWrapper>;

public:
    TFlowMapWrapper(EValueRepresentation kind, IComputationNode* flow, IComputationExternalNode* item, IComputationNode* newItem)
        : TBaseComputation(flow, kind)
        , Flow_(flow)
        , Item_(item)
        , NewItem_(newItem)
    {
    }

    NUdf::TUnboxedValue DoCalculate(TComputationContext& ctx) const {
        if (auto item = Flow_->GetValue(ctx); item.IsSpecial()) {
            return item;
        } else {
            Item_->SetValue(ctx, std::move(item));
        }
        return NewItem_->GetValue(ctx);
    }

#ifndef MKQL_DISABLE_CODEGEN
    Value* DoGenerateGetValue(const TCodegenContext& ctx, BasicBlock*& block) const override {
        auto& context = ctx.Codegen.GetContext();

        const auto codegenItem = dynamic_cast<ICodegeneratorExternalNode*>(Item_);
        MKQL_ENSURE(codegenItem, "Item must be codegenerator node.");

        const auto item = GetNodeValue(Flow_, ctx, block);

        const auto work = BasicBlock::Create(context, "work", ctx.Func);
        const auto pass = BasicBlock::Create(context, "pass", ctx.Func);
        const auto result = PHINode::Create(item->getType(), 2, "result", pass);
        result->addIncoming(item, block);

        BranchInst::Create(pass, work, IsSpecial(item, block, context), block);

        block = work;
        codegenItem->CreateSetValue(ctx, block, item);
        const auto out = GetNodeValue(NewItem_, ctx, block);
        result->addIncoming(out, block);
        BranchInst::Create(pass, block);

        block = pass;
        return result;
    }
#endif
private:
    void RegisterDependencies() const final {
        if (const auto flow = FlowDependsOn(Flow_)) {
            Own(flow, Item_);
            DependsOn(flow, NewItem_);
        }
    }

    IComputationNode* const Flow_;
    IComputationExternalNode* const Item_;
    IComputationNode* const NewItem_;
};

template <bool IsStream>
class TBaseMapWrapper {
protected:
    class TListValue: public TCustomListValue {
    public:
        class TIterator: public TComputationValue<TIterator> {
        public:
            TIterator(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, NUdf::TUnboxedValue&& iter, IComputationExternalNode* item, IComputationNode* newItem)
                : TComputationValue<TIterator>(memInfo)
                , CompCtx_(compCtx)
                , Iter_(std::move(iter))
                , Item_(item)
                , NewItem_(newItem)
            {
            }

        private:
            bool Skip() override {
                return Iter_.Skip();
            }

            bool Next(NUdf::TUnboxedValue& value) override {
                NYql::NUdf::TUnboxedValue fetchResult;
                if (!Iter_.Next(fetchResult)) {
                    return false;
                }
                Item_->SetValue(CompCtx_, std::move(fetchResult));
                value = NewItem_->GetValue(CompCtx_);
                return true;
            }

            TComputationContext& CompCtx_;
            const NUdf::TUnboxedValue Iter_;
            IComputationExternalNode* const Item_;
            IComputationNode* const NewItem_;
        };

        TListValue(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, NUdf::TUnboxedValue&& list, IComputationExternalNode* item, IComputationNode* newItem)
            : TCustomListValue(memInfo)
            , CompCtx_(compCtx)
            , List_(std::move(list))
            , Item_(item)
            , NewItem_(newItem)
        {
        }

    private:
        NUdf::TUnboxedValue GetListIterator() const final {
            return CompCtx_.HolderFactory.Create<TIterator>(CompCtx_, List_.GetListIterator(), Item_, NewItem_);
        }

        ui64 GetListLength() const final {
            if (!Length_) {
                Length_ = List_.GetListLength();
            }

            return *Length_;
        }

        bool HasListItems() const final {
            if (!HasItems_) {
                HasItems_ = List_.HasListItems();
            }

            return *HasItems_;
        }

        bool HasFastListLength() const final {
            return List_.HasFastListLength();
        }

        TComputationContext& CompCtx_;
        const NUdf::TUnboxedValue List_;
        IComputationExternalNode* const Item_;
        IComputationNode* const NewItem_;
    };

    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, NUdf::TUnboxedValue&& stream, IComputationExternalNode* item, IComputationNode* newItem)
            : TBase(memInfo)
            , CompCtx_(compCtx)
            , Stream_(std::move(stream))
            , Item_(item)
            , NewItem_(newItem)
        {
        }

    private:
        ui32 GetTraverseCount() const final {
            return 1U;
        }

        NUdf::TUnboxedValue GetTraverseItem(ui32) const final {
            return Stream_;
        }

        NUdf::TUnboxedValue Save() const final {
            return NUdf::TUnboxedValuePod::Zero();
        }

        void Load(const NUdf::TStringRef&) final {
        }

        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) final {
            NYql::NUdf::TUnboxedValue fetchResult;
            const auto status = Stream_.Fetch(fetchResult);
            if (status != NUdf::EFetchStatus::Ok) {
                return status;
            }
            Item_->SetValue(CompCtx_, std::move(fetchResult));
            result = NewItem_->GetValue(CompCtx_);
            return NUdf::EFetchStatus::Ok;
        }

        TComputationContext& CompCtx_;
        const NUdf::TUnboxedValue Stream_;
        IComputationExternalNode* const Item_;
        IComputationNode* const NewItem_;
    };

    TBaseMapWrapper(IComputationNode* list, IComputationExternalNode* item, IComputationNode* newItem)
        : List_(list)
        , Item_(item)
        , NewItem_(newItem)
    {
    }

#ifndef MKQL_DISABLE_CODEGEN
    Function* GenerateMapper(NYql::NCodegen::ICodegen& codegen, const TString& name) const {
        auto& module = codegen.GetModule();
        auto& context = codegen.GetContext();

        const auto codegenItem = dynamic_cast<ICodegeneratorExternalNode*>(Item_);

        MKQL_ENSURE(codegenItem, "Item must be codegenerator node.");

        if (const auto f = module.getFunction(name.c_str())) {
            return f;
        }

        const auto valueType = Type::getInt128Ty(context);
        const auto containerType = static_cast<Type*>(valueType);
        const auto contextType = GetCompContextType(context);
        const auto statusType = IsStream ? Type::getInt32Ty(context) : Type::getInt1Ty(context);
        const auto funcType = FunctionType::get(statusType, {PointerType::getUnqual(contextType), containerType, PointerType::getUnqual(valueType)}, /*isVarArg=*/false);

        TCodegenContext ctx(codegen);
        ctx.Func = cast<Function>(module.getOrInsertFunction(name.c_str(), funcType).getCallee());

        DISubprogramAnnotator annotator(ctx, ctx.Func);

        auto args = ctx.Func->arg_begin();

        ctx.Ctx = &*args;
        const auto containerArg = &*++args;
        const auto valuePtr = &*++args;

        const auto main = BasicBlock::Create(context, "main", ctx.Func);
        auto block = main;

        const auto container = static_cast<Value*>(containerArg);

        const auto good = BasicBlock::Create(context, "good", ctx.Func);
        const auto done = BasicBlock::Create(context, "done", ctx.Func);

        const auto [status, itemPtr] = RefValueWithCallResult(codegenItem, ctx, block, [&](Value* itemPtr) {
            return IsStream ? CallBoxedValueFetch(container, ctx, block, itemPtr) : CallBoxedValueNext(container, ctx, block, itemPtr);
        });

        const auto icmp = IsStream ? CmpInst::Create(Instruction::ICmp, ICmpInst::ICMP_NE, status, ConstantInt::get(statusType, static_cast<ui32>(NUdf::EFetchStatus::Ok)), "cond", block) : CmpInst::Create(Instruction::ICmp, ICmpInst::ICMP_EQ, status, ConstantInt::getFalse(context), "cond", block);

        BranchInst::Create(done, good, icmp, block);
        block = good;

        SafeUnRefUnboxedOne(valuePtr, ctx, block);
        GetNodeValue(valuePtr, NewItem_, ctx, block);

        BranchInst::Create(done, block);
        block = done;

        ReturnInst::Create(context, status, block);
        return ctx.Func;
    }

    using TMapPtr = std::conditional_t<IsStream, TStreamCodegenValueStateless::TFetchPtr, TListCodegenValue::TNextPtr>;

    Function* MapFunc_ = nullptr;

    TMapPtr Map_ = nullptr;
#endif

    IComputationNode* const List_;
    IComputationExternalNode* const Item_;
    IComputationNode* const NewItem_;
};

class TStreamMapWrapper: public TCustomValueCodegeneratorNode<TStreamMapWrapper>, private TBaseMapWrapper<true> {
    using TBaseComputation = TCustomValueCodegeneratorNode<TStreamMapWrapper>;
    using TBaseWrapper = TBaseMapWrapper<true>;

public:
    TStreamMapWrapper(TComputationMutables& mutables, IComputationNode* list, IComputationExternalNode* item, IComputationNode* newItem)
        : TBaseComputation(mutables)
        , TBaseWrapper(list, item, newItem)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
#ifndef MKQL_DISABLE_CODEGEN
        if (ctx.ExecuteLLVM && Map_) {
            return ctx.HolderFactory.Create<TStreamCodegenValueStateless>(Map_, &ctx, List_->GetValue(ctx));
        }
#endif
        return ctx.HolderFactory.Create<TStreamValue>(ctx, List_->GetValue(ctx), Item_, NewItem_);
    }

private:
    void RegisterDependencies() const final {
        DependsOn(List_);
        Own(Item_);
        DependsOn(NewItem_);
    }
#ifndef MKQL_DISABLE_CODEGEN
    void GenerateFunctions(NYql::NCodegen::ICodegen& codegen) final {
        MapFunc_ = GenerateMapper(codegen, TBaseComputation::MakeName("Fetch"));
        codegen.ExportSymbol(MapFunc_);
    }

    void FinalizeFunctions(NYql::NCodegen::ICodegen& codegen) final {
        if (MapFunc_) {
            Map_ = reinterpret_cast<TMapPtr>(codegen.GetPointerToFunction(MapFunc_));
        }
    }
#endif
};

class TListMapWrapper: public TBothWaysCodegeneratorNode<TListMapWrapper>, private TBaseMapWrapper<false> {
    using TBaseComputation = TBothWaysCodegeneratorNode<TListMapWrapper>;
    using TBaseWrapper = TBaseMapWrapper<false>;

public:
    TListMapWrapper(TComputationMutables& mutables, IComputationNode* list, IComputationExternalNode* item, IComputationNode* newItem)
        : TBaseComputation(mutables)
        , TBaseWrapper(list, item, newItem)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        auto list = List_->GetValue(ctx);

        if (auto elements = list.GetElements()) {
            auto size = list.GetListLength();
            NUdf::TUnboxedValue* items = nullptr;
            NUdf::TUnboxedValue result = ctx.HolderFactory.CreateDirectArrayHolder(size, items);
            while (size--) {
                Item_->SetValue(ctx, NUdf::TUnboxedValue(*elements++));
                *items++ = NewItem_->GetValue(ctx);
            }
            return result.Release();
        }

        return ctx.HolderFactory.Create<TListValue>(ctx, std::move(list), Item_, NewItem_);
    }

#ifndef MKQL_DISABLE_CODEGEN
    NUdf::TUnboxedValuePod MakeLazyList(TComputationContext& ctx, const NUdf::TUnboxedValuePod value) const {
        return ctx.HolderFactory.Create<TListCodegenValue>(Map_, &ctx, value);
    }

    Value* DoGenerateGetValue(const TCodegenContext& ctx, BasicBlock*& block) const override {
        auto& context = ctx.Codegen.GetContext();

        const auto codegenItem = dynamic_cast<ICodegeneratorExternalNode*>(Item_);
        MKQL_ENSURE(codegenItem, "Item must be codegenerator node.");

        const auto list = GetNodeValue(List_, ctx, block);

        const auto lazy = BasicBlock::Create(context, "lazy", ctx.Func);
        const auto hard = BasicBlock::Create(context, "hard", ctx.Func);
        const auto done = BasicBlock::Create(context, "done", ctx.Func);
        const auto map = PHINode::Create(list->getType(), 2U, "map", done);

        const auto elementsType = PointerType::getUnqual(list->getType());
        const auto elements = CallBoxedValueVirtualMethod<NUdf::TBoxedValueAccessor::EMethod::GetElements>(elementsType, list, ctx.Codegen, block);
        const auto fill = CmpInst::Create(Instruction::ICmp, ICmpInst::ICMP_NE, elements, ConstantPointerNull::get(elementsType), "fill", block);

        BranchInst::Create(hard, lazy, fill, block);

        {
            block = hard;

            const auto size = CallBoxedValueVirtualMethod<NUdf::TBoxedValueAccessor::EMethod::GetListLength>(Type::getInt64Ty(context), list, ctx.Codegen, block);

            const auto itemsPtr = *Stateless_ || ctx.AlwaysInline ? new AllocaInst(elementsType, 0U, "items_ptr", &ctx.Func->getEntryBlock().back()) : new AllocaInst(elementsType, 0U, "items_ptr", block);
            const auto array = GenNewArray(ctx, size, itemsPtr, block);
            const auto items = new LoadInst(elementsType, itemsPtr, "items", block);

            const auto loop = BasicBlock::Create(context, "loop", ctx.Func);
            const auto next = BasicBlock::Create(context, "next", ctx.Func);
            const auto stop = BasicBlock::Create(context, "stop", ctx.Func);

            const auto index = PHINode::Create(size->getType(), 2U, "index", loop);
            index->addIncoming(ConstantInt::get(size->getType(), 0), block);

            BranchInst::Create(loop, block);

            block = loop;

            const auto more = CmpInst::Create(Instruction::ICmp, ICmpInst::ICMP_UGT, size, index, "more", block);

            BranchInst::Create(next, stop, more, block);

            block = next;
            const auto src = GetElementPtrInst::CreateInBounds(list->getType(), elements, {index}, "src", block);
            const auto item = new LoadInst(list->getType(), src, "item", block);
            codegenItem->CreateSetValue(ctx, block, item);
            const auto dst = GetElementPtrInst::CreateInBounds(list->getType(), items, {index}, "dst", block);
            GetNodeValue(dst, NewItem_, ctx, block);

            const auto plus = BinaryOperator::CreateAdd(index, ConstantInt::get(size->getType(), 1), "plus", block);
            index->addIncoming(plus, block);
            BranchInst::Create(loop, block);

            block = stop;
            if (List_->IsTemporaryValue()) {
                CleanupBoxed(list, ctx, block);
            }
            map->addIncoming(array, block);
            BranchInst::Create(done, block);
        }

        {
            block = lazy;

            const auto ptrType = PointerType::getUnqual(StructType::get(context));
            const auto self = CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), uintptr_t(this)), ptrType, "self", block);
            const auto value = EmitFunctionCall<&TListMapWrapper::MakeLazyList>(list->getType(), {self, ctx.Ctx, list}, ctx, block);
            map->addIncoming(value, block);
            BranchInst::Create(done, block);
        }

        block = done;
        return map;
    }
#endif

private:
    void RegisterDependencies() const final {
        DependsOn(List_);
        Own(Item_);
        DependsOn(NewItem_);
    }
#ifndef MKQL_DISABLE_CODEGEN
    void GenerateFunctions(NYql::NCodegen::ICodegen& codegen) final {
        TMutableCodegeneratorRootNode<TListMapWrapper>::GenerateFunctions(codegen);
        MapFunc_ = GenerateMapper(codegen, TBaseComputation::MakeName("Next"));
        codegen.ExportSymbol(MapFunc_);
    }

    void FinalizeFunctions(NYql::NCodegen::ICodegen& codegen) final {
        TMutableCodegeneratorRootNode<TListMapWrapper>::FinalizeFunctions(codegen);
        if (MapFunc_) {
            Map_ = reinterpret_cast<TMapPtr>(codegen.GetPointerToFunction(MapFunc_));
        }
    }
#endif
};

} // namespace

IComputationNode* WrapMap(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    MKQL_ENSURE(callable.GetInputsCount() == 3, "Expected 3 args, got " << callable.GetInputsCount());
    const auto type = callable.GetType()->GetReturnType();
    const auto flow = LocateNode(ctx.NodeLocator, callable, 0);
    const auto newItem = LocateNode(ctx.NodeLocator, callable, 2);
    const auto itemArg = LocateExternalNode(ctx.NodeLocator, callable, 1);
    if (type->IsFlow()) {
        return new TFlowMapWrapper(GetValueRepresentation(type), flow, itemArg, newItem);
    } else if (type->IsStream()) {
        return new TStreamMapWrapper(ctx.Mutables, flow, itemArg, newItem);
    } else if (type->IsList()) {
        return new TListMapWrapper(ctx.Mutables, flow, itemArg, newItem);
    }

    THROW yexception() << "Expected flow, list or stream.";
}

} // namespace NKikimr::NMiniKQL
