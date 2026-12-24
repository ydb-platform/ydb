#include "rbo_plan_comparison.h"

#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

#include <algorithm>

#include <google/protobuf/util/message_differencer.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {
namespace {

// References are compared by a bijection, not by their allocation numbers.
// Everything outside this explicit reference schema retains protobuf equality.
class TStructuralPlanComparison {
    using TProto = NKikimrKqpRbo::TPlanRoot;
    using TMessage = google::protobuf::Message;
    using TField = google::protobuf::FieldDescriptor;
    using TNode = NYql::TExprNode;
    struct TIds {
        THashMap<ui32, ui32> Forward;
        THashMap<ui32, ui32> Reverse;
        bool Bind(ui32 left, ui32 right) {
            auto [l, inserted] = Forward.emplace(left, right);
            auto [r, reverseInserted] = Reverse.emplace(right, left);
            Y_ENSURE(l->second == right && r->second == left, "Inconsistent reference correspondence");
            Y_ENSURE(inserted == reverseInserted, "Non-bijective reference correspondence");
            return inserted;
        }
    };
    const TProto& Left;
    const TProto& Right;
    NYql::TExprContext Ctx;
    TNode::TPtr LeftExpressions;
    TNode::TPtr RightExpressions;
    TIds IUs, Operators, Hubs, Expressions;
    THashMap<const TNode*, const TNode*> Arguments;
    THashMap<const TNode*, const TNode*> ReverseArguments;
    THashSet<std::pair<const TNode*, const TNode*>> ComparedNodes;
    THashMap<const TNode*, const TNode*> Lambdas;
    THashMap<const TNode*, const TNode*> Calls;
    THashMap<const TNode*, const TNode*> ReverseCalls;
    TVector<std::pair<const TNode*, const TNode*>> RowTypes;

    enum class EReference { None, IU, Expression, Operator, Hub };
    static EReference Reference(const TField& field) {
        const TString key = TString(field.containing_type()->name()) + "." + field.name();
        static const THashSet<TString> ius = {
            "TNamedIU.Id", "TSortKey.Id", "TIdPair.Key", "TIdPair.Value", "TJoinKey.Left", "TJoinKey.Right",
            "TIdSet.Ids", "TEmptySource.Columns", "TRead.Columns", "TMapElement.Output", "TJoin.MarkOutput",
            "TAggregation.Output", "TAggregation.Input", "TAggregate.Keys", "TWindowFunc.Output", "TWindowFunc.Arguments",
            "TWindow.PartitionKeys", "TUnionColumn.Output", "TUnionColumn.Inputs", "TTableLookup.Columns",
            "TEffectOptions.DefaultColumns", "TSubplan.Binding", "TSubplan.Tuple", "TSubplan.ResultIU"
        };
        static const THashSet<TString> expressions = {
            "TExprEntry.ArgTypes", "TExprList.Values", "TEmptySource.Input", "TPointPrefix.Points",
            "TPointPrefix.PointsItemType", "TRangeInfo.ComputeNode", "TRangeInfo.LiteralRange", "TRead.TableCallable",
            "TRead.OlapFilterLambda", "TRead.Limit", "TRead.OriginalPredicate", "TMapElement.Expression",
            "TFilter.Expression", "TJoin.Filters", "TLimit.Limit", "TLimit.Offset", "TSort.Limit",
            "TLookupKeyPrefix.Points", "TLookupKeyPrefix.PointsItemType", "TSourceRead.Predicate", "TTableLookup.Table",
            "TTableLookup.FetchedRowFilter", "TTableEffect.Table", "TSequencer.Table", "TPlanRoot.ReturningRowsLimit"
        };
        if (ius.contains(key)) { return EReference::IU; }
        if (expressions.contains(key)) { return EReference::Expression; }
        if (key == "TOperator.Inputs" || key == "TPlanRoot.Input" || key == "TSubplan.Plan" || key == "TReplicateHub.Input") {
            return EReference::Operator;
        }
        return key == "TReplicateOutput.Hub" ? EReference::Hub : EReference::None;
    }

    void IU(ui32 l, ui32 r) {
        Y_ENSURE(l < ui32(Left.InfoUnitsSize()) && r < ui32(Right.InfoUnitsSize()), "Invalid IU reference");
        if (!IUs.Bind(l, r)) { return; }
        // A matched producer/use defines identity. Physical source column names
        // are checked at reads; result names are checked in TPlanRoot.Columns.
        // Registry aliases and temporary labels do not identify a value.

    }

    void Node(const TNode& l, const TNode& r, const TNode* leftRow = nullptr, const TNode* rightRow = nullptr) {
        Y_ENSURE(l.Type() == r.Type() && l.ChildrenSize() == r.ChildrenSize(), "Expression kind/arity differs");
        if (l.IsLambda()) { Lambdas.emplace(&l, &r); }
        if (l.IsArgument()) {
            const auto [a, inserted] = Arguments.emplace(&l, &r);
            const auto [b, reverseInserted] = ReverseArguments.emplace(&r, &l);
            Y_ENSURE(a->second == &r && b->second == &l && inserted == reverseInserted, "Lambda binding differs");
            return; // Argument spellings are alpha-renamable; binding identity is not.
        }
        if (l.IsAtom() || l.IsCallable()) {
            Y_ENSURE(l.Content() == r.Content(), "Expression content differs: " << l.Content() << " vs " << r.Content());
        }
        if (l.IsAtom()) {
            // ArbitraryContent/MultilineContent select the printed quoting style.
            // Match TExprNode::NormalizeAtomFlags: binary content is significant.
            Y_ENSURE((l.Flags() & NYql::TNodeFlags::BinaryContent) == (r.Flags() & NYql::TNodeFlags::BinaryContent),
                "Binary atom flags differ");
        }
        // Sharing a computation can change evaluation count (Random/Udf/etc.).
        // Literal/type interning is independent of evaluation and may differ
        // merely because the original SQL positions differed.
        if (l.IsCallable() && !l.Content().EndsWith("Type") && !l.IsCallable({
                "Int8", "Int16", "Int32", "Int64", "Uint8", "Uint16", "Uint32", "Uint64",
                "Bool", "Float", "Double", "String", "Utf8", "Decimal", "Null", "Void"})) {
            auto [a, inserted] = Calls.emplace(&l, &r);
            auto [b, reverseInserted] = ReverseCalls.emplace(&r, &l);
            Y_ENSURE(a->second == &r && b->second == &l && inserted == reverseInserted, "Expression sharing differs");
        }
        if (l.IsCallable("Member") && l.HeadPtr().Get() == leftRow && r.HeadPtr().Get() == rightRow) {
            Node(l.Head(), r.Head());
            IU(FromString<ui32>(l.Tail().Content()), FromString<ui32>(r.Tail().Content()));
            return;
        }
        // A visited pair is reusable only with the same outer row correspondence.
        if (!ComparedNodes.emplace(&l, &r).second) { return; }
        for (ui32 i = 0; i < l.ChildrenSize(); ++i) { Node(*l.Child(i), *r.Child(i), leftRow, rightRow); }
    }

    void RowType(const TNode& l, const TNode& r) {
        Y_ENSURE(l.IsCallable("StructType") && r.IsCallable("StructType"),
            "RBO row argument type differs");
        // Struct fields are unordered and named by IU IDs. Match the already
        // established column correspondence, never numeric-looking user fields.
        THashMap<ui32, const TNode*> fields;
        for (const auto& field : r.Children()) { fields.emplace(FromString<ui32>(field->Head().Content()), field.Get()); }
        for (const auto& field : l.Children()) {
            const ui32 id = FromString<ui32>(field->Head().Content());
            const auto mapped = IUs.Forward.find(id);
            // Earlier rewrites can leave dead generated fields in a lambda's
            // cached argument type. They have no producer or use in this plan.
            if (mapped == IUs.Forward.end()) { continue; }
            const auto other = fields.find(mapped->second);
            Y_ENSURE(other != fields.end(), "Missing IU in row type");
            Node(field->Tail(), other->second->Tail());
            fields.erase(other);
        }
        for (const auto& [id, field] : fields) {
            Y_UNUSED(field);
            Y_ENSURE(!IUs.Reverse.contains(id), "Extra live IU in row type");
        }
    }

    void Expression(ui32 l, ui32 r) {
        Y_ENSURE(l < LeftExpressions->ChildrenSize() && r < RightExpressions->ChildrenSize(), "Invalid expression reference");
        if (!Expressions.Bind(l, r)) { return; }
        const auto& a = *LeftExpressions->Child(l);
        const auto& b = *RightExpressions->Child(r);
        const auto& at = Left.GetExpressionEntries(l);
        const auto& bt = Right.GetExpressionEntries(r);
        Y_ENSURE(at.GetTyped() == bt.GetTyped() && at.GetIsType() == bt.GetIsType()
            && at.GetLambdaArgumentsOnly() == bt.GetLambdaArgumentsOnly() && at.ArgTypesSize() == bt.ArgTypesSize(),
            "Expression annotation differs");
        const bool row = !at.GetLambdaArgumentsOnly() && a.IsLambda() && b.IsLambda() && a.Head().ChildrenSize() == 1 && b.Head().ChildrenSize() == 1;
        Node(a, b, row ? &a.Head().Head() : nullptr, row ? &b.Head().Head() : nullptr);
        for (size_t i = 0; i < at.ArgTypesSize(); ++i) {
            const auto li = at.GetArgTypes(i), ri = bt.GetArgTypes(i);
            Y_ENSURE(li < LeftExpressions->ChildrenSize() && ri < RightExpressions->ChildrenSize(), "Invalid argument type reference");
            if (row && i == 0) {
                RowTypes.emplace_back(LeftExpressions->Child(li), RightExpressions->Child(ri));
            } else { Expression(li, ri); }
        }
    }

    void Ref(EReference kind, ui32 l, ui32 r) {
        switch (kind) {
            case EReference::IU: IU(l, r); break;
            case EReference::Expression: Expression(l, r); break;
            case EReference::Operator:
                Y_ENSURE(l < ui32(Left.OperatorsSize()) && r < ui32(Right.OperatorsSize()), "Invalid operator reference");
                if (Operators.Bind(l, r)) { Message(Left.GetOperators(l), Right.GetOperators(r)); }
                break;
            case EReference::Hub:
                Y_ENSURE(l < ui32(Left.HubsSize()) && r < ui32(Right.HubsSize()), "Invalid hub reference");
                if (Hubs.Bind(l, r)) { Message(Left.GetHubs(l), Right.GetHubs(r)); }
                break;
            default: Y_ENSURE(l == r, "Different integer field");
        }
    }

    void Message(const TMessage& l, const TMessage& r) {
        const auto* descriptor = l.GetDescriptor();
        Y_ENSURE(descriptor == r.GetDescriptor(), "Different protobuf message types");
        const auto* a = l.GetReflection();
        const auto* b = r.GetReflection();
        TVector<const TField*> fields;
        for (int f = 0; f < descriptor->field_count(); ++f) { fields.push_back(descriptor->field(f)); }
        if (descriptor->name() == "TOperator") {
            // Uses establish correspondence for intermediate values before we
            // match their definitions (whose maps iterate in allocation order).
            std::stable_partition(fields.begin(), fields.end(), [](const TField* field) { return field->name() != "Inputs"; });
        }
        for (const auto* field : fields) {
            if (field->cpp_type() == TField::CPPTYPE_MESSAGE && field->message_type()->name() == "TPosition") { continue; }
            if (descriptor->name() == "TPlanRoot" && (field->name() == "InfoUnits" || field->name() == "GeneratedCounters"
                || field->name() == "Expressions" || field->name() == "ExpressionEntries" || field->name() == "Operators"
                || field->name() == "Hubs" || field->name() == "Subplans")) { continue; }
            const int count = field->is_repeated() ? a->FieldSize(l, field) : a->HasField(l, field);
            Y_ENSURE(count == (field->is_repeated() ? b->FieldSize(r, field) : b->HasField(r, field)),
                "Different field cardinality: " << field->full_name());
            const bool sourceColumns = field->name() == "Columns"
                && (descriptor->name() == "TRead" || descriptor->name() == "TEmptySource" || descriptor->name() == "TTableLookup");
            if (sourceColumns) {
                TVector<std::pair<TString, ui32>> leftColumns, rightColumns;
                for (int i = 0; i < count; ++i) {
                    const auto li = a->GetRepeatedUInt32(l, field, i), ri = b->GetRepeatedUInt32(r, field, i);
                    Y_ENSURE(li < ui32(Left.InfoUnitsSize()) && ri < ui32(Right.InfoUnitsSize()), "Invalid source column");
                    leftColumns.emplace_back(Left.GetInfoUnits(li).GetColumn(), li);
                    rightColumns.emplace_back(Right.GetInfoUnits(ri).GetColumn(), ri);
                }
                std::sort(leftColumns.begin(), leftColumns.end());
                std::sort(rightColumns.begin(), rightColumns.end());
                for (int i = 0; i < count; ++i) {
                    Y_ENSURE(leftColumns[i].first == rightColumns[i].first, "Different physical source columns");
                    IU(leftColumns[i].second, rightColumns[i].second);
                }
                continue;
            }
            const TString key = TString(descriptor->name()) + "." + field->name();
            const bool outputMap = key == "TMap.Elements" || key == "TAggregate.Aggregations" || key == "TWindow.Functions"
                || key == "TUnionAll.Columns";
            const bool idMap = key == "TGroupingSets.Columns" || key == "TGroupingSets.Indicators" || key == "TReplicateOutput.Rebindings";
            if (outputMap || idMap) {
                const auto* idField = field->message_type()->FindFieldByName(outputMap ? "Output" : "Key");
                THashMap<ui32, int> rightEntries;
                THashSet<int> used;
                for (int i = 0; i < count; ++i) {
                    const auto& entry = b->GetRepeatedMessage(r, field, i);
                    Y_ENSURE(rightEntries.emplace(entry.GetReflection()->GetUInt32(entry, idField), i).second, "Duplicate map key");
                }
                for (int i = 0; i < count; ++i) {
                    const auto& entry = a->GetRepeatedMessage(l, field, i);
                    const auto id = entry.GetReflection()->GetUInt32(entry, idField);
                    const auto mapped = IUs.Forward.find(id);
                    int other = i;
                    if (mapped != IUs.Forward.end()) {
                        const auto found = rightEntries.find(mapped->second);
                        Y_ENSURE(found != rightEntries.end(), "Missing mapped output");
                        other = found->second;
                    } else {
                        other = 0;
                        while (other < count) {
                            const auto& candidate = b->GetRepeatedMessage(r, field, other);
                            const auto candidateId = candidate.GetReflection()->GetUInt32(candidate, idField);
                            if (!used.contains(other) && !IUs.Reverse.contains(candidateId)) { break; }
                            ++other;
                        }
                    }
                    Y_ENSURE(other < count && used.insert(other).second, "Duplicate mapped output");
                    Message(entry, b->GetRepeatedMessage(r, field, other));
                }
                continue;
            }
            for (int i = 0; i < count; ++i) {
                try {
                    if (field->cpp_type() == TField::CPPTYPE_MESSAGE) {
                        Message(field->is_repeated() ? a->GetRepeatedMessage(l, field, i) : a->GetMessage(l, field),
                            field->is_repeated() ? b->GetRepeatedMessage(r, field, i) : b->GetMessage(r, field));
                    } else if (field->cpp_type() == TField::CPPTYPE_UINT32 && Reference(*field) != EReference::None) {
                        Ref(Reference(*field), field->is_repeated() ? a->GetRepeatedUInt32(l, field, i) : a->GetUInt32(l, field),
                            field->is_repeated() ? b->GetRepeatedUInt32(r, field, i) : b->GetUInt32(r, field));
                    } else {
                        google::protobuf::util::MessageDifferencer diff;
                        Y_ENSURE(diff.CompareWithFields(l, r, {field}, {field}), "Different field value");
                    }
                } catch (const std::exception& e) {
                    ythrow yexception() << field->full_name() << '[' << i << "]: " << e.what();
                }
            }
        }
    }

public:
    TStructuralPlanComparison(const TProto& left, const TProto& right)
        : Left(left), Right(right)
        , LeftExpressions(NYql::DeserializeGraph(NYql::TPosition(), left.GetExpressions(), Ctx))
        , RightExpressions(NYql::DeserializeGraph(NYql::TPosition(), right.GetExpressions(), Ctx))
    {}

    void Compare() {
        Y_ENSURE(LeftExpressions && RightExpressions, "Invalid expression graph");
        Y_ENSURE(LeftExpressions->ChildrenSize() == ui32(Left.ExpressionEntriesSize())
            && RightExpressions->ChildrenSize() == ui32(Right.ExpressionEntriesSize()), "Invalid expression metadata");
        // Seed correspondence from the ordered public output before walking
        // definitions, so allocation order cannot change result-column bindings.
        Y_ENSURE(Left.ColumnsSize() == Right.ColumnsSize(), "Different output column counts");
        for (size_t i = 0; i < Left.ColumnsSize(); ++i) { Message(Left.GetColumns(i), Right.GetColumns(i)); }
        Message(Left, Right);
        Y_ENSURE(Left.SubplansSize() == Right.SubplansSize(), "Different subplan counts");
        THashMap<ui32, const NKikimrKqpRbo::TSubplan*> subplans;
        for (const auto& subplan : Right.GetSubplans()) { subplans.emplace(subplan.GetBinding(), &subplan); }
        for (size_t i = 0; i < Left.SubplansSize(); ++i) {
            const auto& subplan = Left.GetSubplans(i);
            const auto mapped = IUs.Forward.find(subplan.GetBinding());
            const auto* other = mapped == IUs.Forward.end() ? &Right.GetSubplans(i) : subplans.at(mapped->second);
            Message(subplan, *other);
        }
        for (const auto& [left, right] : RowTypes) { RowType(*left, *right); }
        THashMap<const TNode*, ui32> rightNested;
        for (size_t i = 0; i < Right.ExpressionEntriesSize(); ++i) {
            if (Right.GetExpressionEntries(i).GetLambdaArgumentsOnly()) { rightNested.emplace(RightExpressions->Child(i), i); }
        }
        size_t nestedCount = 0;
        for (size_t i = 0; i < Left.ExpressionEntriesSize(); ++i) {
            if (!Left.GetExpressionEntries(i).GetLambdaArgumentsOnly()) { continue; }
            const auto mapped = Lambdas.find(LeftExpressions->Child(i));
            Y_ENSURE(mapped != Lambdas.end(), "Unmatched nested lambda");
            const auto other = rightNested.find(mapped->second);
            Y_ENSURE(other != rightNested.end(), "Missing nested lambda annotation");
            Expression(i, other->second);
            ++nestedCount;
        }
        Y_ENSURE(nestedCount == rightNested.size(), "Different nested lambda annotation counts");
        Y_ENSURE(Operators.Forward.size() == size_t(Left.OperatorsSize()) && Operators.Reverse.size() == size_t(Right.OperatorsSize()),
            "Unmatched operators");
    }
};

bool HasSnapshot(const TCapturedPlan& plan) {
    return plan.Error.empty() && plan.Snapshot && plan.Snapshot->OperatorsSize()
        && plan.Snapshot->HasInput() && plan.Snapshot->HasExpressions();
}

TString CaptureStatus(const TCapturedPlan& plan) {
    if (!plan.Error.empty()) {
        return plan.Error;
    }
    return HasSnapshot(plan) ? "supported" : "missing or empty protobuf snapshot";
}

} // namespace

void TPreCboPlanCapture::OnFrontendSelected(bool native, TStringBuf fallbackReason) noexcept {
    std::lock_guard guard(Mutex);
    if (!fallbackReason.empty()) {
        FallbackReason = fallbackReason;
    } else if (!native && Frontend == "native" && FallbackReason.empty()) {
        FallbackReason = "Native compilation retried through the legacy frontend";
    }
    Frontend = native ? "native" : FallbackReason.empty() ? "legacy" : "fallback";
}

TString TPreCboPlanCapture::GetFrontend() const {
    std::lock_guard guard(Mutex);
    return Frontend;
}

TString TPreCboPlanCapture::GetFallbackReason() const {
    std::lock_guard guard(Mutex);
    return FallbackReason;
}

void TPreCboPlanCapture::OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot& plan) noexcept {
    std::lock_guard guard(Mutex);
    Plans.push_back({plan, {}});
}

void TPreCboPlanCapture::OnPlanSerializationFailed(TStringBuf error) noexcept {
    std::lock_guard guard(Mutex);
    Plans.push_back({std::nullopt, TString(error)});
}

TVector<TCapturedPlan> TPreCboPlanCapture::GetPlans() const {
    std::lock_guard guard(Mutex);
    return Plans;
}

TPlanComparison ComparePreCboPlans(const TVector<TCapturedPlan>& legacy, const TVector<TCapturedPlan>& candidate) {
    TPlanComparison result;
    if (legacy.size() != candidate.size()) {
        // Missing captures do not establish a plan difference. Without equal
        // capture counts, positional pairing of roots is not reliable either.
        NJson::TJsonValue gap(NJson::JSON_MAP);
        gap["reason"] = "Different numbers of pre-CBO root captures";
        gap["legacy_captures"] = legacy.size();
        gap["candidate_captures"] = candidate.size();
        result.Gaps.AppendValue(std::move(gap));
        return result;
    }
    if (legacy.empty()) {
        result.Gaps.AppendValue("Neither pipeline reached the pre-CBO cache checkpoint (frontend/optimizer fallback)");
    }
    for (size_t r = 0; r < legacy.size(); ++r) {
        const auto& left = legacy[r];
        const auto& right = candidate[r];
        const TString location = TStringBuilder() << "Root " << r;
        if (!HasSnapshot(left) || !HasSnapshot(right)) {
            NJson::TJsonValue gap(NJson::JSON_MAP);
            gap["location"] = location;
            gap["legacy"] = CaptureStatus(left);
            gap["candidate"] = CaptureStatus(right);
            result.Gaps.AppendValue(std::move(gap));
            continue;
        }
        if (left.Snapshot->SerializeAsString() != right.Snapshot->SerializeAsString()) {
            try {
                TStructuralPlanComparison(*left.Snapshot, *right.Snapshot).Compare();
            } catch (const std::exception& e) {
                TString differences;
                google::protobuf::util::MessageDifferencer differencer;
                differencer.ReportDifferencesToString(&differences);
                differencer.Compare(*left.Snapshot, *right.Snapshot);
                result.Mismatch = location + ": different plan structure: " + e.what() + "\n" + differences;
                return result;
            }
        }
        ++result.ComparedRoots;
    }
    return result;
}

NJson::TJsonValue DescribePreCboPlans(const TVector<TCapturedPlan>& plans) {
    NJson::TJsonValue result(NJson::JSON_ARRAY);
    for (const auto& plan : plans) {
        NJson::TJsonValue entry(NJson::JSON_MAP);
        if (plan.Snapshot) {
            entry["protobuf"] = plan.Snapshot->DebugString();
        }
        if (!HasSnapshot(plan)) {
            entry["unsupported"] = CaptureStatus(plan);
        }
        result.AppendValue(std::move(entry));
    }
    return result;
}

} // namespace NKikimr::NKqp
