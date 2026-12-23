#include "select_yql_aggregation.h"

#include "context.h"
#include "select_yql_window.h"

#include <util/generic/algorithm.h>

namespace NSQLTranslationV1 {

class TYqlAggregation final: public IYqlWindowLikeNode, private TYqlAggregationArgs {
public:
    TYqlAggregation(TPosition position, TYqlAggregationArgs&& args)
        : IYqlWindowLikeNode(std::move(position))
        , TYqlAggregationArgs(std::move(args))
        , Aggregation_(BuildAggregationByType(
              Type,
              GetPos(),
              /*realFunctionName=*/FunctionName,
              /*factoryName=*/FactoryName,
              Mode))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        TAstListNodeImpl dummy(GetPos()); // For a legacy interopability

        for (const ui32 index : Aggregation_->GetFactoryColumnIndices()) {
            if (index < Args.size() && !Args[index]->Init(ctx, src)) {
                return false;
            }
        }

        if (!Aggregation_->InitAggr(ctx, /*isFactory=*/false, src, dummy, Args)) {
            return false;
        }

        Apply_ = Y();

        if (IsWindow()) {
            Apply_ = L(std::move(Apply_), "YqlAggWin");
        } else {
            Apply_ = L(std::move(Apply_), "YqlAgg");
        }

        Apply_ = L(std::move(Apply_), Factory());

        if (IsWindow()) {
            Apply_ = L(std::move(Apply_), Q(GetWindowName()));
        }

        Apply_ = L(std::move(Apply_), Options());
        Apply_ = L(std::move(Apply_), TypeStub());
        for (auto& body : Aggregation_->GetExtractorBodies(/*many=*/false, ctx)) {
            Apply_ = L(std::move(Apply_), std::move(body));
        }

        return true;
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Apply_->Translate(ctx);
    }

    TNodePtr DoClone() const override {
        return new TYqlAggregation(*this);
    }

private:
    TNodePtr Factory() const {
        TNodePtr factory = Y();

        if (IsWindow()) {
            factory = L(std::move(factory), "YqlWinFactory");
        } else {
            factory = L(std::move(factory), "YqlAggFactory");
        }

        factory = L(std::move(factory), Name());
        Aggregation_->AddFactoryArguments(factory);

        return factory;
    }

    TNodePtr Name() const {
        TStringBuf name = FactoryName;
        YQL_ENSURE(name.ChopSuffix("_traits_factory"), "'" << name << "'");
        return Q(TString(name));
    }

    TNodePtr Options() const {
        TNodePtr options = Y();
        if (IsDistinct()) {
            options = L(std::move(options), Q(Y(Q("distinct"))));
        }
        return Q(std::move(options));
    }

    TNodePtr TypeStub() const {
        return Y("Void");
    }

    bool IsDistinct() const {
        return Mode == EAggregateMode::Distinct ||
               Mode == EAggregateMode::OverWindowDistinct;
    }

    bool IsWindow() const {
        return Mode == EAggregateMode::OverWindow ||
               Mode == EAggregateMode::OverWindowDistinct;
    }

    const TAggregationPtr Aggregation_;
    TNodePtr Apply_;
};

bool IsSupported(EAggregationType type) {
    return type == NORMAL ||
           type == COUNT ||
           type == PAYLOAD_PREDICATE ||
           type == LIST ||
           type == PERCENTILE;
}

namespace {

bool IsSubqueryFreeArgument(const TNodePtr& node) {
    if (node->GetOpName() == "YqlSubLink") {
        return false;
    }

    if (node->IsLiteral() || node->IsNull() || node->IsPlainColumn() || node->GetOpName() == "QuotedAtom") {
        return true;
    }

    if (const auto* tuple = node->GetTupleNode()) {
        return AllOf(tuple->Elements(), IsSubqueryFreeArgument);
    }

    if (const auto* call = node->GetCallNode()) {
        return AllOf(call->GetArgs(), IsSubqueryFreeArgument);
    }

    return false;
}

} // namespace

TNodeResult BuildYqlAggregation(TPosition position, TYqlAggregationArgs&& args) {
    if (args.Mode == EAggregateMode::OverWindowDistinct) {
        return std::unexpected(ESQLError::UnsupportedYqlSelect);
    }

    if (args.Type == PAYLOAD_PREDICATE && args.Mode == EAggregateMode::Distinct) {
        return std::unexpected(ESQLError::UnsupportedYqlSelect);
    }

    if (!IsSupported(args.Type)) {
        return std::unexpected(ESQLError::UnsupportedYqlSelect);
    }

    if (args.Type == PAYLOAD_PREDICATE &&
        !AllOf(args.Args, IsSubqueryFreeArgument)) {
        return std::unexpected(ESQLError::UnsupportedYqlSelect);
    }

    return TNonNull(TNodePtr(new TYqlAggregation(std::move(position), std::move(args))));
}

TNodePtr BuildYqlGrouping(TPosition position, TVector<TNodePtr> args) {
    return new TCallNodeImpl(position, "YqlGrouping", args);
}

} // namespace NSQLTranslationV1
