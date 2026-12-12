#include <ydb/library/yql/providers/dq/opt/cbo_provider_context.h>
#include <ydb/library/yql/dq/opt/dq_opt_join_cost_based.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <cmath>

using namespace NYql;
using namespace NYql::NDq;
using namespace NYql::NDqs;

namespace {

using TNode = std::shared_ptr<IBaseOptimizerNode>;

TNode Relation(const TString& name, double rows, int columns = 1) {
    return std::make_shared<TRelOptimizerNode>(name,
        TOptimizerStatistics(BaseTable, rows, columns, 0, rows * columns));
}

std::shared_ptr<TJoinOptimizerNode> Join(const TNode& left, const TNode& right,
    TVector<TJoinColumn> leftKeys, TVector<TJoinColumn> rightKeys)
{
    return std::make_shared<TJoinOptimizerNode>(left, right, std::move(leftKeys), std::move(rightKeys),
        InnerJoin, EJoinAlgoType::Undefined, false, false);
}

bool IsLinear(const TNode& node) {
    if (node->Kind == EOptimizerNodeKind::RelNodeType) {
        return true;
    }
    const auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
    return (join->LeftArg->Kind == EOptimizerNodeKind::RelNodeType ||
            join->RightArg->Kind == EOptimizerNodeKind::RelNodeType) &&
        IsLinear(join->LeftArg) && IsLinear(join->RightArg);
}

bool HasEarlyDemographicsJoin(const TNode& node) {
    if (node->Kind == EOptimizerNodeKind::RelNodeType) {
        return false;
    }
    const auto labels = node->Labels();
    if (labels.size() == 2 &&
        ((labels[0] == "cd1" && labels[1] == "cd2") || (labels[0] == "cd2" && labels[1] == "cd1")))
    {
        return true;
    }
    const auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
    return HasEarlyDemographicsJoin(join->LeftArg) || HasEarlyDemographicsJoin(join->RightArg);
}

TVector<TString> Predicates(const TNode& node) {
    if (node->Kind == EOptimizerNodeKind::RelNodeType) {
        return {};
    }
    const auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
    auto result = Predicates(join->LeftArg);
    for (const auto& predicate : Predicates(join->RightArg)) {
        result.push_back(predicate);
    }
    for (size_t i = 0; i < join->LeftJoinKeys.size(); ++i) {
        auto left = join->LeftJoinKeys[i].RelName + "." + join->LeftJoinKeys[i].AttributeName;
        auto right = join->RightJoinKeys[i].RelName + "." + join->RightJoinKeys[i].AttributeName;
        if (right < left) {
            std::swap(left, right);
        }
        result.push_back(left + "=" + right);
    }
    std::sort(result.begin(), result.end());
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(DqCboProviderContext) {

Y_UNIT_TEST(Q85WithoutJoinKeyStatistics) {
    // The full reference table is read twice; joining its two low-cardinality
    // attributes first creates over 100 billion rows, even at scale factor 1.
    auto sales = Relation("web_sales", 720715, 7);
    auto returns = Relation("web_returns", 72161, 8);
    auto page = Relation("web_page", 60);
    auto date = Relation("date_dim", 7304.9, 2);
    auto cd1 = Relation("cd1", 1920800, 3);
    auto cd2 = Relation("cd2", 1920800, 3);
    auto address = Relation("customer_address", 5000, 3);
    auto reason = Relation("reason", 75, 2);

    auto tree = Join(sales, page, {{"web_sales", "ws_web_page_sk"}}, {{"web_page", "wp_web_page_sk"}});
    tree = Join(returns, tree,
        {{"web_returns", "wr_item_sk"}, {"web_returns", "wr_order_number"}},
        {{"web_sales", "ws_item_sk"}, {"web_sales", "ws_order_number"}});
    tree = Join(date, tree, {{"date_dim", "d_date_sk"}}, {{"web_sales", "ws_sold_date_sk"}});
    tree = Join(cd1, tree, {{"cd1", "cd_demo_sk"}}, {{"web_returns", "wr_refunded_cdemo_sk"}});
    tree = Join(cd2, tree,
        {{"cd2", "cd_demo_sk"}, {"cd2", "cd_marital_status"}, {"cd2", "cd_education_status"}},
        {{"web_returns", "wr_returning_cdemo_sk"}, {"cd1", "cd_marital_status"}, {"cd1", "cd_education_status"}});
    tree = Join(address, tree, {{"customer_address", "ca_address_sk"}}, {{"web_returns", "wr_refunded_addr_sk"}});
    tree = Join(reason, tree, {{"reason", "r_reason_sk"}}, {{"web_returns", "wr_reason_sk"}});

    TExprContext ctx;
    TDqCBOProviderContext unrestricted(MakeIntrusive<TDqConfiguration>(), false);
    std::unique_ptr<IOptimizerNew> originalOptimizer(MakeNativeOptimizerNew(unrestricted, {}, ctx, false));
    const auto originalResult = originalOptimizer->JoinSearch(tree);
    UNIT_ASSERT(!IsLinear(originalResult));
    UNIT_ASSERT(HasEarlyDemographicsJoin(originalResult));

    TDqCBOProviderContext provider(MakeIntrusive<TDqConfiguration>(), true);
    std::unique_ptr<IOptimizerNew> optimizer(MakeNativeOptimizerNew(provider, {}, ctx, false));
    const auto result = optimizer->JoinSearch(tree);
    UNIT_ASSERT(result);
    UNIT_ASSERT(IsLinear(result));
    UNIT_ASSERT(!HasEarlyDemographicsJoin(result));
    UNIT_ASSERT_VALUES_EQUAL(Predicates(result), Predicates(tree));
}

Y_UNIT_TEST(BushyJoinRequiresKeyStatistics) {
    auto left = Join(Relation("a", 100), Relation("b", 100), {{"a", "k"}}, {{"b", "k"}});
    auto right = Join(Relation("c", 100), Relation("d", 100), {{"c", "k"}}, {{"d", "k"}});
    left->Stats.Nrows = right->Stats.Nrows = 100;
    TDqCBOProviderContext provider(MakeIntrusive<TDqConfiguration>(), true);
    const TVector<TJoinColumn> leftKeys{{"a", "k"}}, rightKeys{{"c", "k"}};
    auto applicable = [&] { return provider.IsJoinOrderApplicable(left, right, leftKeys, rightKeys, InnerJoin); };
    UNIT_ASSERT(!applicable());
    UNIT_ASSERT(provider.IsJoinApplicable(left, right, leftKeys, rightKeys, EJoinAlgoType::MapJoin, InnerJoin));

    left->Stats.KeyColumns = MakeIntrusive<TOptimizerStatistics::TKeyColumns>(TVector<TString>{"k"});
    right->Stats.KeyColumns = MakeIntrusive<TOptimizerStatistics::TKeyColumns>(TVector<TString>{"k"});
    UNIT_ASSERT(applicable());
    right->Stats.KeyColumns->Data = {"other"};
    UNIT_ASSERT(!applicable());
    right->Stats.KeyColumns->Data.clear();
    UNIT_ASSERT(!applicable());

    for (const auto& node : {left, right}) {
        node->Stats.KeyColumns = nullptr;
        node->Stats.ColumnStatistics = MakeIntrusive<TOptimizerStatistics::TColumnStatMap>();
        node->Stats.ColumnStatistics->Data["k"].NumUniqueVals = 50;
    }
    UNIT_ASSERT(applicable());
    right->Stats.ColumnStatistics->Data["k"].NumUniqueVals = 0;
    UNIT_ASSERT(!applicable());
    right->Stats.ColumnStatistics->Data["k"].NumUniqueVals = std::nan("");
    UNIT_ASSERT(!applicable());
    right->Stats.ColumnStatistics->Data.clear();
    UNIT_ASSERT(!applicable());
    UNIT_ASSERT(right->Stats.ColumnStatistics->Data.empty());
}

Y_UNIT_TEST(NonInnerAndEmptyJoinsKeepTheirPlans) {
    auto left = Join(Relation("a", 100), Relation("b", 100), {{"a", "k"}}, {{"b", "k"}});
    auto right = Join(Relation("c", 100), Relation("d", 100), {{"c", "k"}}, {{"d", "k"}});
    left->Stats.Nrows = right->Stats.Nrows = 100;
    const TVector<TJoinColumn> leftKeys{{"a", "k"}}, rightKeys{{"c", "k"}};
    TDqCBOProviderContext unrestricted(MakeIntrusive<TDqConfiguration>(), false);
    UNIT_ASSERT(unrestricted.IsJoinOrderApplicable(left, right, leftKeys, rightKeys, InnerJoin));
    TDqCBOProviderContext restricted(MakeIntrusive<TDqConfiguration>(), true);
    UNIT_ASSERT(restricted.IsJoinOrderApplicable(left, right, leftKeys, rightKeys, LeftJoin));
    left->Stats.Nrows = 0;
    UNIT_ASSERT(restricted.IsJoinOrderApplicable(left, right, leftKeys, rightKeys, InnerJoin));
}

} // Y_UNIT_TEST_SUITE
