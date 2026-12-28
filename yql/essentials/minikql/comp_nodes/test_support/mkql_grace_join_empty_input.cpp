#include "mkql_grace_join_empty_input.h"
#include "mkql_program_builder_test_utils.h"

#include <utility>

namespace NKikimr::NMiniKQL::NTest {
namespace {

THolder<IComputationGraph> BuildEmptyJoinGraph(TSetup<false>& setup, EJoinKind kind) {
    auto& builder = *setup.PgmBuilder;
    const auto streamType = MakeCountingStreamType(builder);
    const auto left = builder.Arg(streamType);
    const auto right = builder.Arg(streamType);
    const auto expand = [&](TRuntimeNode stream) {
        return builder.ExpandMap(builder.ToFlow(stream, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList {
            return {builder.Nth(item, 0U), builder.Nth(item, 1U)};
        });
    };
    const auto text = ConvertToMinikqlType<TStringBuf>(builder);
    const auto resultType = builder.NewFlowType(builder.NewMultiType({text, text}));
    const auto join = builder.GraceJoin(expand(left), expand(right), kind, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType);
    const auto program = builder.Collect(builder.NarrowMap(join, [&](TRuntimeNode::TList items) {
        return builder.NewTuple(items);
    }));
    return setup.BuildGraph(program, {left.GetNode(), right.GetNode()});
}

} // namespace

TCountingGraceJoin::TCountingGraceJoin(EJoinKind kind, EEmptySide emptySide)
    : Graph_(BuildEmptyJoinGraph(Setup_, kind))
    , Context_(Graph_->GetContext())
    , LeftInput_(Graph_->GetEntryPoint(0, /*require=*/true))
    , RightInput_(Graph_->GetEntryPoint(1, /*require=*/true))
    , LeftStream_(new TCountingStream(Graph_->GetHolderFactory(), emptySide == EEmptySide::Left ? 0 : GraceJoinNonEmptyInputRowCount))
    , RightStream_(new TCountingStream(Graph_->GetHolderFactory(), emptySide == EEmptySide::Right ? 0 : GraceJoinNonEmptyInputRowCount))
{
}

TCountedJoinResult TCountingGraceJoin::Run() {
    LeftStream_->Rewind();
    RightStream_->Rewind();
    LeftInput_->SetValue(Context_, NUdf::TUnboxedValuePod(LeftStream_.Get()));
    RightInput_->SetValue(Context_, NUdf::TUnboxedValuePod(RightStream_.Get()));
    auto rows = Graph_->GetValue();
    return {.Rows = std::move(rows), .LeftFetches = LeftStream_->GetFetchCount(), .RightFetches = RightStream_->GetFetchCount()};
}

} // namespace NKikimr::NMiniKQL::NTest
