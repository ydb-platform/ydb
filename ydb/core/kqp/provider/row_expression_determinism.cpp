#include "row_expression_determinism.h"
#include "generated_column.h"
#include "row_expression_udf_determinism.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NYql {
namespace {

using EResult = ERowExpressionDeterminism;
using TStatus = IGraphTransformer::TStatus;

constexpr TStringBuf CheckedApply = "KqpGeneratedCheckedApply";
constexpr TStringBuf CheckedNamedApply = "KqpGeneratedCheckedNamedApply";
constexpr TStringBuf CheckedCollection = "KqpGeneratedCheckedCollection";

TStringBuf NonRepeatableOperation(const TExprNode& node) {
    if (node.IsWorld()) {
        return "World";
    }

    if (node.IsCallable("WithSideEffectsMode") && node.ChildrenSize() == 2
        && node.Tail().IsAtom({"General", "SemilatticeRT"}))
    {
        return "WithSideEffectsMode";
    }

    if (NNodes::TCoNonDeterministicBase::Match(&node) || IsNonRowColumnNode(node)
        || node.IsCallable({"ListSample", "ListSampleN", "ListShuffle", "Parameter", "CurrentActorId",
            "HostRuntimeSetting", "UdfRuntimeSetting", "KqlSequencer", "WithContext", "NewMTRand", "NextMTRand"}))
    {
        return node.Content();
    }

    if (node.IsCallable({"SqlCall", "Udf"}) && node.ChildrenSize()
        && node.Head().IsAtom() && node.Head().Content() == "Knn.ApplyRemoteEmbedder")
    {
        return "Knn.ApplyRemoteEmbedder";
    }

    return {};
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
        "ParseType", "FormatTypeDiff", "CastStruct", "CallableArgumentType", "CallableResultType",
        "EmptyListType", "EmptyDictType", "AsOptionalType", "DataOrOptionalData", "Data",
        "StructTypeComponents", "TupleTypeComponents", "DictTypeComponents", "DataTypeComponents",
        "Optional", "OptionalReduce", "HasNull", "Nvl", "Unwrap", "Ensure", "EnsureWarn", "RaiseError", "FailMe", "Error",
        "OptionalIf", "FlatOptionalIf", "ListIf", "FlatListIf", "StaticMap", "StaticFold", "StaticFold1", "StaticZip",

        // Constructors, projections and local collections
        "AsStruct", "AsStructUnordered", "AsList", "AsListMayWarn", "AsListStrict", "List",
        "AsDict", "AsDictMayWarn",
        "AsDictStrict", "Dict", "ToDict", "EmptyList", "EmptyDict", "AsSet", "AsSetMayWarn", "AsSetStrict",
        "Member", "Nth", "SqlAccess",
        "Variant", "AsVariant", "VariantItem", "SqlVariantItem", "Way", "Guess", "Visit", "AsTagged", "Untag",
        "AddMember", "ReplaceMember", "RemoveMember", "ForceRemoveMember", "StructUnion",
        "StructIntersection", "StructDifference", "StructSymmetricDifference", "Length", "HasItems",
        "Lookup", "Contains", "Extract", "ExtractMembers", "SelectMembers", "SingleMember",
        "TryMember", "DivePrefixMembers", "FlattenMembers", "FlattenStructs", "RemoveMembers",
        "ForceRemoveMembers", "RemovePrefixMembers", "AddMemberType", "RemoveMemberType",
        "FilterMembers", "Struct", "ToIndexDict", "DictFromKeys",
        "SqlIn", "ListMap", "ListFlatMap", "ListFilter", "Map", "FlatMap", "Filter",
        "OrderedMap", "OrderedFlatMap", "OrderedFilter",
        "ListSum", "ListAvg", "ListMin", "ListMax", "ListAny", "ListAll", "ListHas", "ListConcat",
        "ListFold", "ListFold1", "ListFoldMap", "ListFold1Map", "ListHead", "ListLast", "ListReverse",
        "ListSkip", "ListTake", "ListSort", "ListTopSort", "ListTopSortAsc", "ListTopSortDesc",
        "ListTakeWhile", "ListSkipWhile", "ListTakeWhileInclusive",
        "ListSkipWhileInclusive", "ListFromRange", "Replicate", "ReplicateScalar",
        "Fold", "Fold1", "FoldMap", "Fold1Map", "Chain1Map", "TakeWhile", "SkipWhile",
        "TakeWhileInclusive", "SkipWhileInclusive", "Head", "Last", "Collect",
        "Zip", "ZipAll", "Reverse", "Sort", "TopSort", "OrderedExtend", "OrderedMultiMap",
        "OrderedFlatMapWarn", "OrderedExtract", "OrderedLMap", "MapNext", "Take", "Skip", "UniqStable",
        "FilterNullElements", "FilterNullMembers", "SkipNullElements", "SkipNullMembers",
        "ListExtract", "ListZip", "ListZipAll", "ListEnumerate", "Enumerate",
        "ListCollect", "ListNotNull", "ListFlatten", "ListUniqStable", "ListExtend", "ListExtendStrict",
        "Append", "Prepend", "ToList", "ToOptional",

        // SQL JSON operations and application metadata
        "JsonExists", "JsonValue", "JsonQuery", "JsonVariables", "DependsOn", "AssumeStrict", "PositionalArgs",
        "AssumeNonStrict", "WithOptionalArgs", "AggregationTraits", "PersistableRepr", "WithSideEffectsMode",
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
        "AsTuple", "Decimal", "Equals", "NotEquals", "NthArg", "StructMembers", "SqlBetween",
    };

    return registered.contains(node.Content()) || compilerCallables.contains(node.Content())
        || (NNodes::TCoDataCtor::Match(&node) && node.ChildrenSize() == 1 && node.Head().IsAtom()
            && GetBuiltinFunctions().contains(TString(node.Content())));
}

TStringBuf GetUdfName(const TExprNode& node) {
    return node.ChildrenSize() && node.Head().IsAtom() ? node.Head().Content() : TStringBuf("<unknown>");
}

bool IsUdf(const TExprNode& node) {
    return node.IsCallable({"SqlCall", "Udf", "ScriptUdf"});
}

const TExprNode& UnwrapCallable(const TExprNode& node) {
    const auto* callable = &node;
    while ((callable->IsCallable({"AssumeStrict", "AssumeNonStrict"}) && callable->ChildrenSize() == 1)
        || (callable->IsCallable("WithOptionalArgs") && callable->ChildrenSize() == 2))
    {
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
        return node.ChildrenSize() == 3 && node.Child(1)->IsList() && node.Child(2)->IsCallable("AsStruct")
            && !node.Child(2)->ChildrenSize() && CheckRowUdfArguments(GetUdfName(callee), node.Child(1)->Children());
    }

    return CheckRowUdfArguments(GetUdfName(callee), node.Children().Slice(1));
}

bool IsKnownLocalAggregate(const TExprNode& node) {
    if (node.IsCallable("Aggregate")) {
        return node.ChildrenSize() == 4 && node.Child(1)->IsList() && !node.Child(1)->ChildrenSize();
    }
    return node.IsCallable("AggApply") && node.ChildrenSize() && node.Head().IsAtom({
        "count", "count_all", "sum", "checked_sum", "min", "max", "avg", "some_bool", "every_bool",
        "bool_and", "bool_or", "bool_xor", "bit_and", "bit_or", "bit_xor"});
}

bool IsOrderSensitiveCollection(const TExprNode& node) {
    return node.IsCallable({"DictItems", "DictKeys", "DictPayloads", "ListUniq", "Uniq", "Unordered", "Extend",
        "ListUnionAll", "MultiMap"});
}

bool HasSpecifiedOrder(const TExprNode& node) {
    if (!node.IsCallable({"DictItems", "DictKeys", "DictPayloads"}) || node.ChildrenSize() != 1) {
        return false;
    }

    const auto& dict = node.Head();
    if (dict.IsCallable("ToDict") && dict.ChildrenSize() == 4 && dict.Tail().IsList()) {
        const auto settings = dict.Tail().Children();
        for (auto setting = settings.rbegin(); setting != settings.rend(); ++setting) {
            if ((*setting)->IsAtom({"Sorted", "Hashed", "Auto"})) {
                return (*setting)->IsAtom("Sorted");
            }
        }
        return false;
    }
    return dict.IsCallable("EmptyDict") || (dict.IsCallable("AsDict") && dict.ChildrenSize() <= 1)
        || (dict.IsCallable("Dict") && dict.ChildrenSize() <= 2);
}

bool MayHaveObservableSortTies(const TExprNode& node) {
    const auto& key = node.Tail();
    if (!IsIdentityLambda(key)) {
        return true;
    }

    const auto* type = key.Tail().GetTypeAnn().Get();
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return true;
    }

    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    return !IsDataTypeIntegral(slot) && slot != EDataSlot::Bool && slot != EDataSlot::String && slot != EDataSlot::Utf8;
}

std::optional<TString> LiteralDictKey(const TExprNode& node) {
    const auto& key = node.IsCallable("Just") ? node.Head() : node;
    if (!NNodes::TCoDataCtor::Match(&key) || key.ChildrenSize() != 1 || !key.Head().IsAtom()) {
        return std::nullopt;
    }

    const auto value = key.Head().Content();
    if (key.IsCallable({"String", "Utf8"})) {
        return TString(value);
    }

    const auto* type = key.GetTypeAnn().Get();
    if (type && type->GetKind() == ETypeAnnotationKind::Data) {
        const auto slot = type->Cast<TDataExprType>()->GetSlot();
        i64 signedKey;
        ui64 unsignedKey;
        if (IsDataTypeIntegral(slot) && IsDataTypeSigned(slot) && TryFromString(value, signedKey)) {
            return ToString(signedKey);
        }
        if (IsDataTypeIntegral(slot) && IsDataTypeUnsigned(slot) && TryFromString(value, unsignedKey)) {
            return ToString(unsignedKey);
        }
    }
    return std::nullopt;
}

bool DictLiteralCanChooseDifferentPayload(TConstArrayRef<TExprNode::TPtr> pairs) {
    if (pairs.size() < 2) {
        return false;
    }

    // Lookup can fold to a later matching key while the runtime retains the first.
    THashSet<TString> keys;
    return std::any_of(pairs.begin(), pairs.end(), [&](const auto& pair) {
        const auto key = LiteralDictKey(pair->Head());
        return !key || !keys.insert(*key).second;
    }) && std::any_of(pairs.begin() + 1, pairs.end(), [&](const auto& pair) {
        return pair->Child(1) != pairs.front()->Child(1);
    });
}

bool HasFixedOptionalKey(const TTypeAnnotationNode& type) {
    if (type.GetKind() != ETypeAnnotationKind::Optional) {
        return false;
    }
    const auto& key = RemoveOptionality(type);
    if (key.GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    switch (key.Cast<TDataExprType>()->GetSlot()) {
#define FIXED_KEY_CASE(type, layout) case NUdf::TDataType<type>::Slot:
        KNOWN_FIXED_VALUE_TYPES(FIXED_KEY_CASE)
#undef FIXED_KEY_CASE
            return true;
        default:
            return false;
    }
}

bool HashDictCanReplaceNullPayload(const TExprNode& node, const TDictExprType& type) {
    if (!HasFixedOptionalKey(*type.GetKeyType())) {
        return false;
    }

    // Later settings override earlier ones.
    bool hashed = false;
    bool single = false;
    for (const auto& setting : node.Tail().Children()) {
        if (setting->IsAtom("Sorted")) {
            hashed = false;
        } else if (setting->IsAtom("Hashed")) {
            hashed = true;
        } else if (setting->IsAtom("Auto")) {
            hashed = SelectDictType(EDictType::Auto, type.GetKeyType()) == EDictType::Hashed;
        } else if (setting->IsAtom({"Many", "One"})) {
            single = setting->IsAtom("One");
        }
    }
    return hashed && single;
}

bool HasPostgreSqlType(const TTypeAnnotationNode* type) {
    class TVisitor : public TDefaultTypeAnnotationVisitor {
    public:
        void Visit(const TPgExprType&) final {
            Found = true;
        }

        bool Found = false;
    };

    TVisitor visitor;
    if (type) {
        type->Accept(visitor);
    }
    return visitor.Found;
}

bool UsesPostgreSqlOperation(const TExprNode& node) {
    if (!node.IsCallable()) {
        return false;
    }
    if (NKikimr::NKqp::IsPgCallable(node.Content()) && !node.IsCallable({"PgType", "FromPg"})) {
        return true;
    }
    if (node.IsCallable({"Sort", "Top", "TopSort"})) {
        return HasPostgreSqlType(node.Tail().Tail().GetTypeAnn().Get());
    }
    if (node.IsCallable({"ToDict", "Dict", "AsDict", "AsSet", "DictFromKeys"})) {
        const auto* type = node.GetTypeAnn().Get();
        return type && type->GetKind() == ETypeAnnotationKind::Dict
            && HasPostgreSqlType(type->Cast<TDictExprType>()->GetKeyType());
    }
    if (node.IsCallable({"Contains", "Lookup"})) {
        return node.ChildrenSize() > 1 && HasPostgreSqlType(node.Tail().GetTypeAnn().Get());
    }
    if (node.IsCallable("SqlIn") && node.ChildrenSize() > 1) {
        const auto* collection = RemoveAllOptionals(node.Head().GetTypeAnn().Get());
        if (collection && collection->GetKind() == ETypeAnnotationKind::Dict) {
            return HasPostgreSqlType(collection->Cast<TDictExprType>()->GetKeyType())
                || HasPostgreSqlType(node.Child(1)->GetTypeAnn().Get());
        }
    }

    // Native callables that can invoke PostgreSQL casts, comparisons or hashing.
    return (NNodes::TCoCompare::Match(&node) || node.IsCallable({
        "FromPg", "Cast", "SafeCast", "StrictCast", "Convert", "SqlIn", "SqlBetween", "UniqStable", "ListUniqStable",
        "ListHas", "Equal", "NotEqual", "Equals", "NotEquals", "AggrEquals", "AggrNotEquals",
        "OptAggrEquals", "OptAggrNotEquals", "AggrLess", "AggrLessOrEqual", "AggrGreater", "AggrGreaterOrEqual",
        "IsDistinctFrom", "IsNotDistinctFrom", "Min", "Max", "AggrMin", "AggrMax",
    })) && std::any_of(node.Children().begin(), node.Children().end(), [](const auto& child) {
        return HasPostgreSqlType(child->GetTypeAnn().Get());
    });
}

TStringBuf UnsupportedResolvedOperation(const TExprNode& node) {
    const auto* type = node.GetTypeAnn().Get();
    if (!type) {
        return {};
    }

    if (node.IsCallable("InstanceOf")) {
        return "InstanceOf used as a value";
    }

    if (node.IsCallable({"Map", "FlatMap", "Filter"}) && RemoveAllOptionals(type)->GetKind() == ETypeAnnotationKind::List) {
        return "list operation with unspecified order";
    }

    if (node.IsCallable({"Top", "TopSort"}) && MayHaveObservableSortTies(node)) {
        return "sort with unspecified tie order";
    }
    // Take can turn a stable Sort into TopSort during optimization.
    if (node.IsCallable("Take") && FindNode(node.HeadPtr(), [](const TExprNode::TPtr& input) {
        return input->IsCallable("Sort") && MayHaveObservableSortTies(*input);
    })) {
        return "limit over sort with unspecified tie order";
    }

    if (node.IsCallable({"AggrMin", "AggrMax"})) {
        const auto* data = RemoveAllOptionals(type);
        if (data->GetKind() == ETypeAnnotationKind::Data) {
            const auto slot = data->Cast<TDataExprType>()->GetSlot();
            if (slot == EDataSlot::Float || slot == EDataSlot::Double) {
                return "floating-point aggregate with backend-dependent NaN selection";
            }
        }
    }

    if (type->GetKind() == ETypeAnnotationKind::Dict) {
        const auto& dict = *type->Cast<TDictExprType>();
        if (dict.GetPayloadType()->GetKind() == ETypeAnnotationKind::Void) {
            return {};
        }
        if ((node.IsCallable("AsDict") && DictLiteralCanChooseDifferentPayload(node.Children()))
            || (node.IsCallable("Dict") && DictLiteralCanChooseDifferentPayload(node.Children().subspan(1))))
        {
            return "dictionary literal with potentially duplicate keys";
        }
        if (node.IsCallable("ToDict") && HashDictCanReplaceNullPayload(node, dict)) {
            return "hashed dictionary with nullable keys and single payloads";
        }
    }
    return {};
}

bool ConsumesOnlyCollectionSize(const TExprNode& node) {
    return node.IsCallable({"Length", "HasItems"});
}

bool ReturnsKnownUdfCallable(const TExprNode& node) {
    return node.IsCallable("SqlCall") && node.ChildrenSize()
        && node.Head().IsAtom({"DateTime2.Format", "DateTime2.Parse", "DateTime2.Parse64"});
}

bool HasErrorHandler(const TExprNode& node, size_t index) {
    return index < node.ChildrenSize() && node.Child(index)->IsAtom("Error");
}

TStringBuf JsonErrorOperation(const TExprNode& node) {
    using namespace NNodes;

    if (!TCoJsonQueryBase::Match(&node)) {
        return {};
    }

    if (node.IsCallable("JsonExists") && node.ChildrenSize() == TCoJsonExists::idx_OnError) {
        return "JSON_EXISTS ERROR ON ERROR";
    }
    if (node.IsCallable("JsonValue")) {
        if (HasErrorHandler(node, TCoJsonValue::idx_OnEmptyMode)) {
            return "JSON_VALUE ERROR ON EMPTY";
        }
        if (HasErrorHandler(node, TCoJsonValue::idx_OnErrorMode)) {
            return "JSON_VALUE ERROR ON ERROR";
        }
    }
    if (node.IsCallable("JsonQuery")) {
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnEmpty)) {
            return "JSON_QUERY ERROR ON EMPTY";
        }
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnError)) {
            return "JSON_QUERY ERROR ON ERROR";
        }
    }

    return {};
}

struct TScope {
    const TScope* Parent = nullptr;
    const TExprNode* Arguments = nullptr;
    const TExprNode* Application = nullptr;
    TNodeSet Visited;
};

class TRowExpressionAnalyzer {
public:
    TRowExpressionAnalyzer(const TExprNode& rowArg, const TTypeAnnotationContext* types, TRowExpressionTypeChecks* typeChecks,
        const NKikimr::NMiniKQL::IFunctionRegistry* registry)
        : RowArg(rowArg)
        , Types(types)
        , TypeChecks(typeChecks)
        , Registry(registry)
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
        while (((callee->IsCallable({"AssumeStrict", "AssumeNonStrict"}) && callee->ChildrenSize() == 1)
            || (callee->IsCallable("WithOptionalArgs") && callee->ChildrenSize() == 2)) && TakeStep(*callee))
        {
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

    bool IsAcceptedUdf(const TExprNode& node) {
        switch (ClassifyRowUdf(node, Types, Registry)) {
            case ERowUdfDeterminism::Deterministic:
                return true;
            case ERowUdfDeterminism::NeedsArguments:
                return node.IsCallable("SqlCall") && TypeChecks && TypeChecks->Defer(node);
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
            if (!IsAcceptedUdf(node)) {
                Record(EResult::Unknown, node, TStringBuilder() << "UDF " << name);
            }
        } else if (node.IsCallable({"Apply", "NamedApply"})) {
            if (!node.ChildrenSize() || !HasKnownCallee(node.Head(), scope)) {
                Record(EResult::Unknown, node, "indirect callable");
            }
        } else if (node.IsCallable() && !IsReviewedCallable(node) && !IsKnownLocalAggregate(node)
            && !IsOrderSensitiveCollection(node))
        {
            Record(EResult::Unknown, node, TString(node.Content()));
        }
    }

    void Visit(const TExprNode& node, TScope& scope, const TExprNode* application = nullptr, bool onlySize = false) {
        if (!CanContinue() || !TakeStep(node) || IsColumnReference(node, &RowArg)) {
            return;
        }
        if (IsOrderSensitiveCollection(node) && !onlySize && !HasSpecifiedOrder(node)) {
            Record(EResult::Unknown, node, TStringBuilder() << node.Content() << " with unspecified order");
        }
        if (!application && !scope.Visited.insert(&node).second) {
            return;
        }

        if (node.IsCallable("TypeOf") && node.ChildrenSize() == 1) {
            return;
        }

        Classify(node, scope);
        if (node.IsLambda()) {
            TScope nested{.Parent = &scope, .Arguments = node.Child(0), .Application = application, .Visited = {}};
            for (size_t i = 1; i < node.ChildrenSize() && CanContinue(); ++i) {
                Visit(*node.Child(i), nested);
            }
        } else {
            for (size_t i = 0; i < node.ChildrenSize() && CanContinue(); ++i) {
                const auto& child = *node.Child(i);
                const auto* directCall = i == 0 && node.IsCallable("Apply") && UnwrapCallee(child).IsLambda() ? &node : nullptr;
                Visit(child, scope, i == 0 && application ? application : directCall,
                    i == 0 && ConsumesOnlyCollectionSize(node));
            }
        }

        if (node.HasSideEffects()) {
            Record(EResult::ContainsNonRepeatableOperation, node, "side effects");
        }
    }

    const TExprNode& RowArg;
    const TTypeAnnotationContext* Types;
    TRowExpressionTypeChecks* TypeChecks;
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    size_t RemainingWork = MaxWork;
    TRowExpressionFinding Finding;
};

} // namespace

bool TRowExpressionTypeChecks::Defer(const TExprNode& call) {
    const auto [it, inserted] = Sites.try_emplace(call.Child(0), TSite{call.HeadPtr(), call.UniqueId()});
    return inserted || it->second.CallId == call.UniqueId();
}

bool TRowExpressionTypeChecks::NeedsAnnotation() const {
    return !Sites.empty();
}

bool TRowExpressionTypeChecks::IsDeferredCall(const TExprNode& call) const {
    return call.IsCallable("SqlCall") && call.ChildrenSize() && Sites.contains(call.Child(0));
}

bool TRowExpressionTypeChecks::PrepareForAnnotation(TExprNode::TPtr& root, TExprContext& ctx) const {
    if (Sites.empty()) {
        return true;
    }

    TNodeSet containsDeferredCall;
    TNodeOnNodeOwnedMap replacements;
    VisitExpr(*root, {}, [&](const TExprNode& node) {
        const auto contains = [&](const TExprNode::TPtr& child) { return containsDeferredCall.contains(child.Get()); };
        if (IsDeferredCall(node) || std::any_of(node.Children().begin(), node.Children().end(), contains)) {
            containsDeferredCall.insert(&node);
        }

        if (node.IsCallable({"Apply", "NamedApply"}) && node.ChildrenSize() > 1
            && std::any_of(node.Children().begin() + 1, node.Children().end(), contains))
        {
            // ExpandApply can discard unused arguments before their types are known.
            const auto checked = node.IsCallable("Apply") ? CheckedApply : CheckedNamedApply;
            replacements.emplace(&node, ctx.RenameNode(node, checked));
        }
        return true;
    });

    return replacements.empty()
        || RemapExpr(root, root, replacements, ctx, TOptimizeExprSettings(nullptr)) != TStatus::Error;
}

TExprNode::TPtr TRowExpressionTypeChecks::KeepDiscardedLambdaTypeChecks(const TExprNode& node, TExprContext& ctx) {
    if (Sites.empty() || !node.ChildrenSize() || GuardedCollections.contains(node.UniqueId())) {
        return {};
    }

    const auto* type = node.Head().GetTypeAnn().Get();
    const bool mayDiscardLambda = node.IsCallable({"IfPresent", "StaticMap", "StaticFold", "StaticFold1",
        "StructUnion", "StructIntersection", "StructSymmetricDifference"});
    if (!mayDiscardLambda && (!type || (!IsNull(*type) && !IsEmptyList(*RemoveOptionalType(type))))) {
        return {};
    }

    TExprNode::TListType checks;
    TNodeSet visited;
    TNodeSet usesLocalOrUntypedArgument;
    const auto collect = [&](const TExprNode::TPtr& child) {
        if (child->IsArguments()) {
            for (const auto& arg : child->Children()) {
                usesLocalOrUntypedArgument.insert(arg.Get());
            }
        }

        const auto unavailable = [&](const TExprNode::TPtr& input) {
            return usesLocalOrUntypedArgument.contains(input.Get());
        };
        if ((child->IsArgument() && !child->GetTypeAnn())
            || std::any_of(child->Children().begin(), child->Children().end(), unavailable))
        {
            usesLocalOrUntypedArgument.insert(child.Get());
        } else if (IsDeferredCall(*child)) {
            checks.push_back(child);
        }
        return true;
    };

    for (const auto& child : node.Children()) {
        if (child->IsLambda()) {
            VisitExpr(child, {}, collect, visited);
        }
    }
    if (checks.empty()) {
        return {};
    }

    // Let normal annotation choose the collection result while retaining these calls.
    auto collection = ctx.ShallowCopy(node);
    GuardedCollections.insert(collection->UniqueId());
    checks.push_back(std::move(collection));
    return ctx.NewCallable(node.Pos(), CheckedCollection, std::move(checks));
}

std::optional<TStatus> TRowExpressionTypeChecks::Annotate(const TExprNode& node, TExprNode::TPtr& output,
    TExprContext& ctx, TTypeAnnotationContext& types, TStringBuf columnName)
{
    if (!ReportGeneratedColumnDeterminism(CheckCallable(node), columnName, ctx)) {
        return TStatus::Error;
    }
    if (node.IsCallable(CheckedCollection)) {
        output = node.TailPtr();
        return TStatus::Repeat;
    }
    if (auto checked = KeepDiscardedLambdaTypeChecks(node, ctx)) {
        output = std::move(checked);
        return TStatus::Repeat;
    }
    if (!node.IsCallable({CheckedApply, CheckedNamedApply})) {
        return std::nullopt;
    }

    auto apply = ctx.RenameNode(node, node.IsCallable(CheckedApply) ? "Apply" : "NamedApply");
    ctx.Step.Repeat(TExprStep::ExpandApplyForLambdas);
    return ExpandApplyNoRepeat(apply, output, ctx, types) == TStatus::Error ? TStatus::Error : TStatus::Repeat;
}

TRowExpressionFinding TRowExpressionTypeChecks::CheckCallable(const TExprNode& call) {
    if (!IsDeferredCall(call)) {
        return {};
    }

    const auto it = Sites.find(call.Child(0));
    const auto name = call.Head().Content();
    if (!CheckRowUdfArguments(name, GetSqlCallArguments(call))) {
        return {EResult::Unknown, &call, TStringBuilder() << "UDF " << name};
    }

    it->second.Checked = true;
    return {};
}

TRowExpressionFinding TRowExpressionTypeChecks::CheckComplete() const {
    for (const auto& [name, site] : Sites) {
        if (!site.Checked) {
            return {EResult::Unknown, site.Name.Get(), TStringBuilder() << "UDF " << site.Name->Content()};
        }
    }
    return {};
}

TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types, TRowExpressionTypeChecks* typeChecks,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry)
{
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Node) {
            return false;
        }
        if (const auto operation = JsonErrorOperation(node); !operation.empty()) {
            finding = {EResult::ContainsErrorOperation, &node, TString(operation)};
            return false;
        }
        return true;
    });
    if (finding.Node) {
        return finding;
    }

    return TRowExpressionAnalyzer(rowArg, types, typeChecks, registry).Analyze(body);
}

TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry)
{
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Result >= EResult::ContainsNonRepeatableOperation) {
            return false;
        }

        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            finding = {EResult::ContainsNonRepeatableOperation, &node, TString(operation)};
        } else if (node.HasSideEffects() && std::none_of(node.Children().begin(), node.Children().end(),
            [](const auto& child) { return child->HasSideEffects(); }))
        {
            finding = {EResult::ContainsNonRepeatableOperation, &node, "side effects"};
        } else if (!finding.Node) {
            if (const auto operation = UnsupportedResolvedOperation(node); !operation.empty()) {
                finding = {EResult::Unknown, &node, TString(operation)};
            } else if (UsesPostgreSqlOperation(node)) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "PostgreSQL operation " << node.Content()};
            } else if (IsUdf(node) && ClassifyRowUdf(node, types, registry) == ERowUdfDeterminism::Unknown) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(node)};
            } else if (!CheckResolvedUdfApplication(node, types, registry)) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(UnwrapCallable(node.Head()))};
            }
        }
        return true;
    });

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
    } else if (finding.Result == EResult::ContainsErrorOperation) {
        message << "contains an operation that can raise an error: ";
    } else if (finding.Result == EResult::ContainsNonRepeatableOperation) {
        message << "must be deterministic, but it contains a non-repeatable operation: ";
    } else {
        message << "must be deterministic, but there is no determinism contract for ";
    }

    ctx.AddError(TIssue(message << finding.Reason));
    return false;
}

} // namespace NYql
