#include "row_expression_determinism.h"
#include "row_expression_udf_determinism.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <util/string/builder.h>

#include <algorithm>

namespace NYql {
namespace {

using EResult = ERowExpressionDeterminism;

TStringBuf NonRepeatableOperation(const TExprNode& node) {
    if (node.IsWorld()) {
        return "World";
    }

    if (node.IsCallable("WithSideEffectsMode") && node.ChildrenSize() == 2 && node.Tail().IsAtom({"General", "SemilatticeRT"})) {
        return "WithSideEffectsMode";
    }

    if (NNodes::TCoNonDeterministicBase::Match(&node) || IsNonRowColumnNode(node)
        || node.IsCallable({"ListSample", "ListSampleN", "ListShuffle", "Parameter", "CurrentActorId",
            "HostRuntimeSetting", "UdfRuntimeSetting", "KqlSequencer", "WithContext", "NewMTRand", "NextMTRand"}))
    {
        return node.Content();
    }

    if (node.IsCallable({"SqlCall", "Udf"}) && node.ChildrenSize() && node.Head().IsAtom("Knn.ApplyRemoteEmbedder")) {
        return "Knn.ApplyRemoteEmbedder";
    }

    return {};
}

bool IsRegisteredDataConstructor(const TExprNode& node) {
    return NNodes::TCoDataCtor::Match(&node) && node.ChildrenSize() == 1 && node.Head().IsAtom()
        && GetBuiltinFunctions().contains(TString(node.Content()));
}

bool IsReviewedCallable(const TExprNode& node) {
    static const THashSet<TStringBuf> reviewed = {
        // Scalar operations and comparisons
        "+", "-", "*", "/", "%", "+MayWarn", "-MayWarn", "*MayWarn", "/MayWarn", "%MayWarn",
        "Add", "Sub", "Mul", "Div", "Mod", "Plus", "Minus", "Abs", "Inc", "Dec", "Nanvl",
        "AddMayWarn", "SubMayWarn", "MulMayWarn", "DivMayWarn", "ModMayWarn", "CountBits",
        "DecimalDiv", "DecimalMod", "DecimalMul", "DecimalIntegralAdd", "DecimalIntegralSub",
        "AggrAdd", "AggrMin", "AggrMax", "AggrConcat", "AggrCountInit", "AggrCountUpdate",
        "AggrGreater", "AggrGreaterOrEqual", "AggrLess", "AggrLessOrEqual",
        "CheckedAdd", "CheckedSub", "CheckedMul", "CheckedDiv", "CheckedMod", "CheckedMinus",
        "BitAnd", "BitOr", "BitXor", "BitNot", "ShiftLeft", "ShiftRight", "RotLeft", "RotRight",
        "<", "<=", ">", ">=", "==", "!=", "Less", "LessOrEqual", "Greater", "GreaterOrEqual",
        "AggrEquals", "AggrNotEquals", "OptAggrEquals", "OptAggrNotEquals",
        "IsDistinctFrom", "IsNotDistinctFrom",
        "And", "Or", "Xor", "Not", "Min", "Max", "Concat", "SqlConcat", "Substring", "Size",
        "StartsWith", "EndsWith", "StringContains", "ByteAt", "Find", "RFind", "ToBytes", "FromBytes",
        "AddTimezone", "RemoveTimezone", "TimezoneId", "TimezoneName", "NextValue", "ToIntegral",
        "RoundDown", "RoundUp", "Equal", "NotEqual", "FromString", "StrictFromString",
        "EndsWithIgnoreCase", "StartsWithIgnoreCase", "StringContainsIgnoreCase", "EqualsIgnoreCase",

        // Optional values, casts and type descriptors
        "If", "IfStrict", "IfPresent", "Exists", "Coalesce", "NullIf", "Just", "AsOptional", "Nothing", "Null", "Void",
        "SafeCast", "StrictCast", "Cast", "BitCast", "Convert", "WidenIntegral", "DataType", "PgType", "FromPg",
        "NullType", "VoidType", "UnitType", "ScalarType", "TaggedType", "VariantUnderlyingType",
        "OptionalType", "ListType", "DictType", "TupleType", "StructType", "VariantType", "CallableType", "ResourceType",
        "TypeOf", "ListItemType", "DictKeyType", "DictPayloadType", "OptionalItemType", "TupleElementType",
        "StructMemberType", "EnsureType", "EnsureConvertibleTo", "EnsureTupleSize", "FormatType",
        "EnsureTypeKind", "EnsurePersistable", "InstanceOf", "TypeKind", "MatchType", "IfType", "TypeHandle",
        "ParseType", "FormatTypeDiff", "CallableArgumentType", "CallableResultType", "CastStruct",
        "StructTypeComponents", "TupleTypeComponents",
        "EmptyListType", "EmptyDictType", "AsOptionalType", "DataOrOptionalData", "Data",
        "Optional", "OptionalReduce", "HasNull", "Nvl", "Unwrap", "Ensure", "EnsureWarn",
        "OptionalIf", "FlatOptionalIf", "ListIf", "FlatListIf",

        // Constructors, projections and local collections
        "AsStruct", "AsStructUnordered", "AsList", "AsListMayWarn", "AsListStrict", "List",
        "EmptyList", "EmptyDict", "Member", "Nth", "SqlAccess", "AsTagged", "Untag",
        "AsDict", "AsDictMayWarn", "AsDictStrict", "Dict", "ToDict", "AsSet", "AsSetMayWarn",
        "AsSetStrict", "DictFromKeys", "ToIndexDict",
        "Variant", "AsVariant", "VariantItem", "SqlVariantItem", "StructUnion", "StructIntersection", "StaticMap",
        "Length", "HasItems", "Lookup", "Contains", "Extract", "TryMember", "Struct",
        "ExtractMembers", "SelectMembers", "FilterMembers",
        "SqlIn", "ListMap", "ListFlatMap", "ListFilter", "Map", "FlatMap", "Filter",
        "OrderedMap", "OrderedFlatMap", "OrderedFilter",
        "ListSum", "ListAvg", "ListMin", "ListMax", "ListAny", "ListAll", "ListHas", "ListConcat",
        "ListFold", "ListFold1", "ListFoldMap", "ListFold1Map", "ListHead", "ListLast", "ListReverse",
        "ListSkip", "ListTake", "ListSort", "ListTopSort", "ListTopSortAsc", "ListTopSortDesc",
        "TopSort", "Replicate", "ReplicateScalar",
        "ListTakeWhile", "ListSkipWhile", "ListTakeWhileInclusive",
        "ListSkipWhileInclusive", "ListFromRange",
        "Fold", "Fold1", "FoldMap", "Fold1Map", "Chain1Map", "TakeWhile", "SkipWhile",
        "TakeWhileInclusive", "SkipWhileInclusive", "Head", "Last", "Collect",
        "Zip", "ZipAll", "Reverse", "Sort", "OrderedExtend", "OrderedMultiMap",
        "OrderedFlatMapWarn", "OrderedExtract", "OrderedLMap", "MapNext", "Take", "Skip", "UniqStable",
        "FilterNullElements", "FilterNullMembers", "SkipNullElements", "SkipNullMembers",
        "ListExtract", "ListZip", "ListZipAll", "ListEnumerate", "Enumerate",
        "ListCollect", "ListNotNull", "ListFlatten", "ListUniqStable", "ListExtend", "ListExtendStrict",
        "Append", "Prepend", "ToList", "ToOptional",

        // SQL JSON operations and application metadata
        "JsonExists", "JsonValue", "JsonQuery", "JsonVariables", "DependsOn", "AssumeStrict", "PositionalArgs",
        "AssumeNonStrict", "WithOptionalArgs", "PersistableRepr", "WithSideEffectsMode",
    };

    static const THashSet<TStringBuf> registered = [] {
        THashSet<TStringBuf> result;
        for (const auto& name : GetBuiltinFunctions()) {
            if (reviewed.contains(name)) {
                result.insert(name);
            }
        }
        return result;
    }();

    static const THashSet<TStringBuf> compilerCallables = {
        "AsTuple", "Decimal", "Equals", "NotEquals", "NthArg", "SqlBetween",
    };

    return registered.contains(node.Content()) || compilerCallables.contains(node.Content()) || IsRegisteredDataConstructor(node);
}

TStringBuf GetUdfName(const TExprNode& node) {
    return node.ChildrenSize() && node.Head().IsAtom() ? node.Head().Content() : TStringBuf("<unknown>");
}

bool IsUdf(const TExprNode& node) {
    return node.IsCallable({"SqlCall", "Udf", "ScriptUdf"});
}

bool IsCallableWrapper(const TExprNode& node) {
    return (node.IsCallable({"AssumeStrict", "AssumeNonStrict"}) && node.ChildrenSize() == 1)
        || (node.IsCallable("WithOptionalArgs") && node.ChildrenSize() == 2);
}

const TExprNode& UnwrapCallable(const TExprNode& node) {
    const auto* callable = &node;
    while (IsCallableWrapper(*callable)) {
        callable = callable->Child(0);
    }
    return *callable;
}

TConstArrayRef<TExprNode::TPtr> GetSqlCallArguments(const TExprNode& node) {
    if (node.ChildrenSize() >= 2 && node.Child(1)->IsList() && node.Child(1)->ChildrenSize() == 1) {
        const auto& args = node.Child(1)->Head();
        if (args.IsCallable("PositionalArgs")) {
            return args.Children();
        }
    }
    return {};
}

bool CheckResolvedUdfApplication(const TExprNode& node, const TTypeAnnotationContext* types,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry)
{
    if (!node.IsCallable({"Apply", "NamedApply"}) || !node.ChildrenSize()) {
        return true;
    }

    const auto& callee = UnwrapCallable(node.Head());
    if (!callee.IsCallable("Udf") || ClassifyRowUdf(callee, types, registry) != ERowUdfDeterminism::NeedsArguments) {
        return true;
    }

    if (node.IsCallable("NamedApply")) {
        const bool hasOnlyPositionalArgs = node.ChildrenSize() == 3 && node.Child(1)->IsList()
            && node.Child(2)->IsCallable("AsStruct") && !node.Child(2)->ChildrenSize();
        if (!hasOnlyPositionalArgs) {
            return false;
        }

        const auto positionalArgs = node.Child(1)->Children();
        return CheckRowUdfArguments(GetUdfName(callee), positionalArgs);
    }

    return CheckRowUdfArguments(GetUdfName(callee), node.Children().Slice(1));
}

enum class ECollectionObservation {
    Values,
    Cardinality,
};

bool IteratesDictionary(const TExprNode& node) {
    return node.IsCallable({"DictKeys", "DictItems", "DictPayloads"});
}

// ParseToDictSettings honors the last implementation and multiplicity options.
bool HasDictOption(const TExprNode& dict, std::initializer_list<TStringBuf> options, TStringBuf expected) {
    const auto settings = dict.Tail().Children();
    const auto last = std::find_if(settings.rbegin(), settings.rend(), [&](const auto& option) {
        return option->IsAtom() && std::find(options.begin(), options.end(), option->Content()) != options.end();
    });
    return last != settings.rend() && (*last)->IsAtom(expected);
}

bool HasOrderedDictionaryIteration(const TExprNode& node) {
    if (!IteratesDictionary(node) || node.ChildrenSize() != 1) {
        return false;
    }

    const auto& dict = node.Head();
    if (dict.IsCallable("ToDict") && dict.ChildrenSize() == 4 && dict.Tail().IsList()) {
        return HasDictOption(dict, {"Sorted", "Hashed", "Auto"}, "Sorted");
    }

    return dict.IsCallable("EmptyDict")
        || (dict.IsCallable({"AsDict", "AsDictMayWarn", "AsDictStrict", "AsSet", "AsSetMayWarn", "AsSetStrict"})
            && dict.ChildrenSize() <= 1)
        || (dict.IsCallable("Dict") && dict.ChildrenSize() <= 2);
}

bool MayReorderCollection(const TExprNode& node) {
    return node.IsCallable({"ListUniq", "Uniq", "Unordered", "Extend", "ListUnionAll", "MultiMap"}) || IteratesDictionary(node);
}

ECollectionObservation ObserveChild(const TExprNode& node, size_t index, ECollectionObservation observation) {
    if (index == 0 && node.IsCallable({"Length", "HasItems"})) {
        return ECollectionObservation::Cardinality;
    }
    if (index == 0 && node.IsCallable({"Reverse", "Take", "Skip", "Enumerate", "Collect", "Sort", "TopSort",
            "ListSort", "ListTopSort", "ListTopSortAsc", "ListTopSortDesc"})) {
        return observation;
    }
    return ECollectionObservation::Values;
}

bool IsSortByExactValue(const TExprNode& sort) {
    const auto& key = sort.Tail();
    if (!IsIdentityLambda(key) || !key.GetTypeAnn()) {
        return false;
    }
    const auto* type = RemoveOptionalType(key.GetTypeAnn().Get());
    if (type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }
    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    return IsDataTypeIntegral(slot) || slot == EDataSlot::String || slot == EDataSlot::Utf8;
}

TStringBuf UnsupportedResolvedOperation(const TExprNode& node, ECollectionObservation observation) {
    const auto* type = node.GetTypeAnn().Get();
    if (!type) {
        return {};
    }

    if (observation == ECollectionObservation::Values && node.IsCallable({"Sort", "TopSort"}) && !IsSortByExactValue(node)) {
        // Equal keys can select different rows when a sort is combined with a limit.
        return "sort with unspecified tie order";
    }
    if ((node.IsCallable({"AsDict", "AsDictMayWarn", "AsDictStrict"}) && node.ChildrenSize() > 1)
        || (node.IsCallable("Dict") && node.ChildrenSize() > 2)) {
        return "dictionary literal with potentially duplicate keys";
    }
    if (node.IsCallable("ToDict") && type->GetKind() == ETypeAnnotationKind::Dict) {
        const auto& dict = *type->Cast<TDictExprType>();
        if (dict.GetKeyType()->IsOptionalOrNull() && dict.GetPayloadType()->GetKind() != ETypeAnnotationKind::Void
            && !HasDictOption(node, {"One", "Many"}, "Many")
            && !HasDictOption(node, {"Sorted", "Hashed", "Auto"}, "Sorted")) {
            return "hashed dictionary with potentially duplicate null keys";
        }
    }
    if (node.IsCallable("InstanceOf")) {
        return "InstanceOf used as a value";
    }

    if (node.IsCallable({"Map", "FlatMap", "Filter"}) && type->GetKind() == ETypeAnnotationKind::List) {
        return "list operation with unspecified order";
    }

    return {};
}

bool ReturnsKnownUdfCallable(const TExprNode& node) {
    return node.IsCallable("SqlCall") && node.ChildrenSize() && node.Head().IsAtom({"DateTime2.Format", "DateTime2.Parse", "DateTime2.Parse64"});
}

TRowExpressionFinding ClassifyResolvedOperation(const TExprNode& node, ECollectionObservation observation,
    const TTypeAnnotationContext* types, const NKikimr::NMiniKQL::IFunctionRegistry* registry)
{
    if (const auto operation = UnsupportedResolvedOperation(node, observation); !operation.empty()) {
        return {EResult::Unknown, &node, TString(operation)};
    }
    if (node.IsCallable() && NKikimr::NKqp::IsPgCallable(node.Content()) && !node.IsCallable({"PgType", "FromPg"})) {
        return {EResult::Unknown, &node, TStringBuilder() << "PostgreSQL operation " << node.Content()};
    }
    if (IsUdf(node) && ClassifyRowUdf(node, types, registry) == ERowUdfDeterminism::Unknown) {
        return {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(node)};
    }
    if (!CheckResolvedUdfApplication(node, types, registry)) {
        return {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(UnwrapCallable(node.Head()))};
    }
    return {};
}

struct TScope {
    const TScope* Parent = nullptr;
    const TExprNode* Arguments = nullptr;
    const TExprNode* Application = nullptr;
    // A higher-order lambda can be instantiated with different argument types.
    bool SingleInstantiation = true;
    TNodeSet VisitedValues;
    TNodeSet VisitedCardinalities;
};

class TRowExpressionAnalyzer {
public:
    TRowExpressionAnalyzer(const TExprNode& rowArg, const TTypeAnnotationContext* types,
        const NKikimr::NMiniKQL::IFunctionRegistry* registry, TRowUdfOverloadChecks* deferred)
        : RowArg(rowArg)
        , Types(types)
        , Registry(registry)
        , Deferred(deferred)
    {}

    TRowExpressionFinding Analyze(const TExprNode& body) {
        TScope scope;
        Visit(body, scope);
        return std::move(Finding);
    }

private:
    static constexpr size_t MaxWork = 100'000;

    void Record(EResult result, const TExprNode& node, TString reason) {
        if (result > Finding.Result) {
            Finding = {result, &node, std::move(reason)};
        }
    }

    bool CanContinue() const {
        return Finding.Result < EResult::ContainsNonRepeatableOperation;
    }

    bool TakeStep(const TExprNode& node) {
        if (RemainingWork == 0) {
            Record(EResult::TooComplex, node, {});
            return false;
        }

        --RemainingWork;
        return true;
    }

    std::pair<const TScope*, size_t> FindBinder(const TExprNode& argument, const TScope& useScope) {
        for (auto scope = &useScope; scope && scope->Arguments && TakeStep(argument); scope = scope->Parent) {
            for (size_t i = 0; i < scope->Arguments->ChildrenSize() && TakeStep(argument); ++i) {
                if (scope->Arguments->Child(i) == &argument) {
                    return {scope, i};
                }
            }
        }
        return {nullptr, 0};
    }

    const TExprNode& UnwrapCallee(const TExprNode& node) {
        auto* callee = &node;
        while (IsCallableWrapper(*callee) && TakeStep(*callee)) {
            callee = callee->Child(0);
        }
        return *callee;
    }

    bool HasKnownCallee(const TExprNode& node, const TScope& scope) {
        auto* callee = &node;
        auto* useScope = &scope;
        while (CanContinue()) {
            callee = &UnwrapCallee(*callee);
            if (!callee->IsArgument()) {
                if (callee->IsLambda() || callee->IsCallable("Udf") || ReturnsKnownUdfCallable(*callee)) {
                    return true;
                }
                // Applications and projections can return a callable. Visit also checks their producers.
                return callee->IsCallable({"Apply", "NamedApply", "Nth", "NthArg", "Member"});
            }

            const auto [binder, index] = FindBinder(*callee, *useScope);
            if (!binder || !binder->Application || index + 1 >= binder->Application->ChildrenSize()) {
                return false;
            }

            callee = binder->Application->Child(index + 1);
            useScope = binder->Parent;
        }
        return false;
    }

    bool IsAcceptedUdf(const TExprNode& node, const TScope& scope) {
        switch (ClassifyRowUdf(node, Types, Registry)) {
            case ERowUdfDeterminism::Deterministic:
                return true;
            case ERowUdfDeterminism::NeedsArguments: {
                if (!node.IsCallable("SqlCall")) {
                    return false;
                }
                const auto name = GetUdfName(node);
                const auto args = GetSqlCallArguments(node);
                if (CheckRowUdfArguments(name, args)) {
                    return true;
                }
                return name == "Url.BuildQueryString" && !args.empty() && !args.front()->GetTypeAnn()
                    && scope.SingleInstantiation && Deferred && Deferred->Defer(node);
            }
            case ERowUdfDeterminism::Unknown:
                return false;
        }
        return false;
    }

    void Classify(const TExprNode& node, const TScope& scope) {
        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            Record(EResult::ContainsNonRepeatableOperation, node, TString(operation));
        } else if (node.IsArgument() && (&node == &RowArg || !FindBinder(node, scope).first)) {
            Record(EResult::Unknown, node, &node == &RowArg ? "whole-row reference" : "unbound argument");
        } else if (IsUdf(node)) {
            const auto name = GetUdfName(node);
            if (!IsAcceptedUdf(node, scope)) {
                Record(EResult::Unknown, node, TStringBuilder() << "UDF " << name);
            }
        } else if (node.IsCallable({"Apply", "NamedApply"})) {
            if (!node.ChildrenSize() || !HasKnownCallee(node.Head(), scope)) {
                Record(EResult::Unknown, node, "indirect callable");
            }
        } else if (node.IsCallable() && !IsReviewedCallable(node)
            && !MayReorderCollection(node))
        {
            Record(EResult::Unknown, node, TString(node.Content()));
        }
    }

    void VisitLambda(const TExprNode& node, TScope& scope, const TExprNode* application) {
        TScope nested{
            .Parent = &scope,
            .Arguments = node.Child(0),
            .Application = application,
            .SingleInstantiation = scope.SingleInstantiation && application && application->Child(0) == &node && node.Unique(),
            .VisitedValues = {},
            .VisitedCardinalities = {},
        };
        for (size_t i = 1; i < node.ChildrenSize() && CanContinue(); ++i) {
            Visit(*node.Child(i), nested);
        }
    }

    void VisitChildren(const TExprNode& node, TScope& scope, const TExprNode* applicationForHead, ECollectionObservation observation) {
        for (size_t i = 0; i < node.ChildrenSize() && CanContinue(); ++i) {
            const auto& child = *node.Child(i);
            // Unwrapping a direct application charges the traversal budget.
            const auto* directApplication = i == 0 && node.IsCallable("Apply") && UnwrapCallee(child).IsLambda() ? &node : nullptr;
            const auto* childApplication = i == 0 && applicationForHead ? applicationForHead : directApplication;
            Visit(child, scope, childApplication, ObserveChild(node, i, observation));
        }
    }

    void Visit(const TExprNode& node, TScope& scope, const TExprNode* application = nullptr,
        ECollectionObservation observation = ECollectionObservation::Values) {
        if (!CanContinue() || !TakeStep(node) || IsColumnReference(node, &RowArg)) {
            return;
        }

        auto& visited = observation == ECollectionObservation::Cardinality ? scope.VisitedCardinalities : scope.VisitedValues;
        if ((!application && !visited.insert(&node).second) || node.IsCallable("TypeOf")) {
            return;
        }

        if (observation == ECollectionObservation::Values && MayReorderCollection(node)
            && !HasOrderedDictionaryIteration(node))
        {
            Record(EResult::Unknown, node, TStringBuilder() << node.Content() << " with unspecified order");
        }

        Classify(node, scope);

        if (node.IsLambda()) {
            VisitLambda(node, scope, application);
        } else {
            VisitChildren(node, scope, application, observation);
        }

        if (node.HasSideEffects()) {
            Record(EResult::ContainsNonRepeatableOperation, node, "side effects");
        }
    }

    const TExprNode& RowArg;
    const TTypeAnnotationContext* Types;
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    TRowUdfOverloadChecks* Deferred;
    size_t RemainingWork = MaxWork;
    TRowExpressionFinding Finding;
};

} // namespace

bool TRowUdfOverloadChecks::Defer(const TExprNode& call) {
    if (PendingNames.contains(call.Child(0))) {
        return true;
    }
    // Expansion can copy a call, but preserves its name atom. Only use an atom
    // owned by a single source call as evidence for that particular overload.
    if (!call.Head().Unique()) {
        return false;
    }
    PendingNames.emplace(call.Child(0), call.HeadPtr());
    return true;
}

void TRowUdfOverloadChecks::Observe(const TExprNode& call) {
    if (PendingNames.empty() || !call.IsCallable("SqlCall") || !call.ChildrenSize()) {
        return;
    }
    const auto it = PendingNames.find(call.Child(0));
    if (it != PendingNames.end() && CheckRowUdfArguments(GetUdfName(call), GetSqlCallArguments(call))) {
        PendingNames.erase(it);
    }
}

TRowExpressionFinding TRowUdfOverloadChecks::Unchecked() const {
    if (PendingNames.empty()) {
        return {};
    }
    const auto* name = PendingNames.begin()->first;
    return {EResult::Unknown, name, TStringBuilder() << "UDF " << name->Content()};
}

TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry, TRowUdfOverloadChecks* deferred)
{
    return TRowExpressionAnalyzer(rowArg, types, registry, deferred).Analyze(body);
}

TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry)
{
    TRowExpressionFinding finding;
    TNodeSet visitedValues;
    TNodeSet visitedCardinalities;
    const auto visit = [&](auto&& self, const TExprNode& node, ECollectionObservation observation) -> void {
        auto& visited = observation == ECollectionObservation::Values ? visitedValues : visitedCardinalities;
        if (finding.Result >= EResult::ContainsNonRepeatableOperation || node.IsCallable("TypeOf") || !visited.insert(&node).second) {
            return;
        }

        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            finding = {EResult::ContainsNonRepeatableOperation, &node, TString(operation)};
        } else if (node.HasSideEffects() && std::none_of(node.Children().begin(), node.Children().end(),
            [](const auto& child) { return child->HasSideEffects(); }))
        {
            finding = {EResult::ContainsNonRepeatableOperation, &node, "side effects"};
        } else if (!finding.Node) {
            finding = ClassifyResolvedOperation(node, observation, types, registry);
        }
        for (size_t i = 0; i < node.ChildrenSize(); ++i) {
            self(self, *node.Child(i), ObserveChild(node, i, observation));
        }
    };
    visit(visit, body, ECollectionObservation::Values);
    return finding;
}

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx) {
    if (finding.Result == EResult::RowDeterministic) {
        return true;
    }

    TStringBuilder message;
    message << "Generated column " << columnName << " expression ";
    if (finding.Result == EResult::TooComplex) {
        message << "is too complex to check for determinism";
    } else if (finding.Result == EResult::ContainsNonRepeatableOperation) {
        message << "must be deterministic, but it contains a non-repeatable operation: ";
    } else {
        message << "must be deterministic, but there is no determinism contract for ";
    }

    ctx.AddError(TIssue(message << finding.Reason));
    return false;
}

} // namespace NYql
