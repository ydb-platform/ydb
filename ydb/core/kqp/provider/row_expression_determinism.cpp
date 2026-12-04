#include "row_expression_determinism.h"
#include "generated_column.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_type_ops.h>

#include <util/string/builder.h>

#include <algorithm>
#include <cmath>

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
            "HostRuntimeSetting", "UdfRuntimeSetting", "KqlSequencer", "WithContext"}))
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
    static const THashSet<TStringBuf> callables = {
        // Scalar operations and comparisons
        "+", "-", "*", "/", "%", "+MayWarn", "-MayWarn", "*MayWarn", "/MayWarn", "%MayWarn",
        "Add", "Sub", "Mul", "Div", "Mod", "Plus", "Minus", "Abs",
        "CheckedAdd", "CheckedSub", "CheckedMul", "CheckedDiv", "CheckedMod", "CheckedMinus",
        "BitAnd", "BitOr", "BitXor", "BitNot", "ShiftLeft", "ShiftRight", "RotLeft", "RotRight",
        "<", "<=", ">", ">=", "==", "!=", "Less", "LessOrEqual", "Greater", "GreaterOrEqual",
        "Equals", "NotEquals", "AggrEquals", "AggrNotEquals", "IsDistinctFrom", "IsNotDistinctFrom",
        "And", "Or", "Xor", "Not", "Min", "Max", "Concat", "SqlConcat", "Substring", "Size",
        "StartsWith", "EndsWith", "StringContains", "ByteAt", "Find", "RFind", "ToBytes", "FromBytes",
        "AddTimezone", "RemoveTimezone", "TimezoneId",

        // Optional values, casts and type descriptors
        "If", "IfStrict", "IfPresent", "Exists", "Coalesce", "NullIf", "Just", "AsOptional", "Nothing", "Null", "Void",
        "SafeCast", "StrictCast", "BitCast", "Convert", "Decimal", "DataType", "PgType", "NullType", "VoidType",
        "OptionalType", "ListType", "DictType", "TupleType", "StructType", "VariantType", "CallableType", "ResourceType",
        "TypeOf", "ListItemType", "DictKeyType", "DictPayloadType", "OptionalItemType", "TupleElementType",
        "StructMemberType", "EnsureType", "EnsureConvertibleTo", "EnsureTupleSize", "FormatType",

        // Constructors, projections and local collections
        "AsTuple", "AsStruct", "AsStructUnordered", "AsList", "AsListMayWarn", "AsListStrict", "List",
        "AsDict", "AsDictMayWarn",
        "AsDictStrict", "Dict", "ToDict", "EmptyList", "EmptyDict", "AsSet", "AsSetMayWarn", "AsSetStrict",
        "Member", "Nth", "SqlAccess",
        "Variant", "AsVariant", "VariantItem", "SqlVariantItem", "Way", "Guess", "Visit", "AsTagged", "Untag",
        "AddMember", "ReplaceMember", "RemoveMember", "ForceRemoveMember", "StructMembers", "StructUnion",
        "StructIntersection", "StructDifference", "StructSymmetricDifference", "KqpGeneratedChooseMembers",
        "KqpGeneratedStructMembers", "KqpGeneratedGatherMembers", "KqpGeneratedListFromTuple", "Length", "HasItems",
        "Lookup", "Contains",
        "SqlBetween", "SqlIn", "ListMap", "ListFlatMap", "ListFilter", "Map", "FlatMap", "Filter",
        "OrderedMap", "OrderedFlatMap", "OrderedFilter",
        "ListSum", "ListAvg", "ListMin", "ListMax", "ListAny", "ListAll", "ListHas", "ListConcat",
        "ListFold", "ListFold1", "ListFoldMap", "ListFold1Map", "ListHead", "ListLast", "ListReverse",
        "ListSkip", "ListTake", "ListSort", "ListTopSort", "ListTopSortAsc", "ListTopSortDesc",
        "ListTakeWhile", "ListSkipWhile", "ListTakeWhileInclusive",
        "ListSkipWhileInclusive", "ListFromRange", "ListExtract", "ListZip", "ListZipAll", "ListEnumerate", "Enumerate",
        "ListCollect", "ListNotNull", "ListFlatten", "ListUniqStable", "ListExtend", "ListExtendStrict",
        "Append", "Prepend", "ToList", "ToOptional",

        // SQL JSON operations and application metadata
        "JsonExists", "JsonValue", "JsonQuery", "JsonVariables", "DependsOn", "AssumeStrict", "PositionalArgs",
        "AssumeNonStrict", "WithOptionalArgs",
    };

    return (NNodes::TCoDataCtor::Match(&node) && node.ChildrenSize() == 1 && node.Head().IsAtom())
        || callables.contains(node.Content());
}

bool HasDefaultUdfConfiguration(const TExprNode& node) {
    if (node.IsCallable("SqlCall")) {
        return node.ChildrenSize() == 2;
    }
    if (node.ChildrenSize() == 1) {
        return true;
    }

    if (node.ChildrenSize() < 2 || !node.Child(1)->IsCallable("Void")
        || (node.ChildrenSize() >= 4 && !node.Child(3)->IsAtom("")))
    {
        return false;
    }
    if (node.ChildrenSize() <= 4) {
        return true;
    }

    if (node.ChildrenSize() != 8 || !node.Child(6)->IsAtom("") || !node.Child(7)->IsList())
    {
        return false;
    }

    return std::all_of(node.Child(7)->Children().begin(), node.Child(7)->Children().end(), [](const auto& setting) {
        return setting->IsList() && setting->ChildrenSize() && setting->Head().IsAtom()
            && setting->Head().IsAtom({"strict", "blocks", "minLang", "maxLang"});
    });
}

bool HasDataSlot(const TTypeAnnotationNode* type, EDataSlot slot) {
    if (!type) {
        return false;
    }

    type = RemoveOptionalType(type);
    return type->GetKind() == ETypeAnnotationKind::Data
        && type->Cast<TDataExprType>()->GetSlot() == slot;
}

const TTypeAnnotationNode* GetFirstUdfArgumentType(const TExprNode& udf) {
    const auto type = udf.GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Callable) {
        return nullptr;
    }

    const auto& args = type->Cast<TCallableExprType>()->GetArguments();
    return args.empty() ? nullptr : args.front().Type;
}

bool IsPlainDateType(const TTypeAnnotationNode* type) {
    if (!type || RemoveOptionalType(type)->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto slot = RemoveOptionalType(type)->Cast<TDataExprType>()->GetSlot();
    return slot == EDataSlot::Date || slot == EDataSlot::Datetime || slot == EDataSlot::Timestamp;
}

const TExprNode* GetDeferredUdfArgument(const TExprNode& call, TStringBuf name) {
    if (name != "Yson2.ParseJson" && name != "DateTime2.Split") {
        return nullptr;
    }
    if (!call.IsCallable("SqlCall") || call.ChildrenSize() != 2 || !call.Tail().IsList()
        || call.Tail().ChildrenSize() != 1)
    {
        return nullptr;
    }

    const auto& args = call.Tail().Head();
    const size_t maxArgs = name == "Yson2.ParseJson" ? 2 : 1;
    if (!args.IsCallable("PositionalArgs") || args.ChildrenSize() < 1 || args.ChildrenSize() > maxArgs) {
        return nullptr;
    }

    return args.Child(0);
}

bool IsReviewedUdf(const TExprNode& node, TStringBuf name) {
    static const THashSet<TStringBuf> methods = {
        "String.AsciiToLower", "String.AsciiToUpper", "String.Strip", "String.Reverse", "String.AsciiContainsIgnoreCase",
        "String.AsciiEqualsIgnoreCase", "String.AsciiStartsWithIgnoreCase", "String.ReplaceAll",
        "String.HexEncode", "String.Base64Encode",
        "Unicode.ToLower", "Unicode.ToUpper", "Unicode.GetLength", "Unicode.Reverse",
        "Digest.Crc32c", "Digest.Sha1", "Digest.Sha256", "Digest.Sha512", "Digest.Md5Hex", "Digest.Md5Raw",
        "Digest.CityHash", "Digest.FarmHashFingerprint64",
        "Math.IsFinite", "Math.IsNaN", "Math.IsInf", "Math.Sqrt", "Math.Abs", "Math.Floor", "Math.Ceil",
        "DateTime2.ToSeconds", "DateTime2.ToMilliseconds", "DateTime2.ToMicroseconds",
        "DateTime2.GetYear", "DateTime2.GetMonth", "DateTime2.GetDayOfMonth",
        "DateTime2.GetHour", "DateTime2.GetDayOfWeek", "DateTime2.GetWeekOfYear", "DateTime2.GetWeekOfYearIso8601",
        "Re2.IsValidRegexp",
        "Json2.Parse", "Json2.SqlExists", "Json2.JsonDocumentSqlExists", "Json2.DoubleAsJsonNode",
        "Json2.Utf8AsJsonNode", "Json2.BoolAsJsonNode", "Json2.JsonAsJsonNode",
        "Yson2.Lookup", "Yson2.Options", "Yson2.IsDict", "Yson2.IsList", "Yson2.IsEntity",
        "Yson2.IsString", "Yson2.IsBool", "Yson2.IsInt64", "Yson2.IsUint64", "Yson2.IsDouble",
        "Yson2.TryAsInt64", "Yson2.TryAsString", "Yson2.TryAsBool",
        "Yson2.TryAsUint64", "Yson2.TryAsDouble", "Yson2.TryAsUtf8", "Yson2.TryAsList", "Yson2.TryAsDict",
    };

    if (name == "Yson2.ParseJson") {
        // The Json overload parses input already validated by the same JSON reader.
        return HasDataSlot(GetFirstUdfArgumentType(node), EDataSlot::Json);
    }
    if (name == "DateTime2.Split") {
        // Timezone conversion can move narrow dates outside the supported range.
        return IsPlainDateType(GetFirstUdfArgumentType(node));
    }
    return methods.contains(name);
}

bool HasTrustedUdfBinding(const TExprNode& node, TStringBuf name, const TTypeAnnotationContext* types) {
    if (!types || !types->UdfResolver || !HasDefaultUdfConfiguration(node)) {
        return false;
    }

    const TStringBuf module = name.Before('.');
    if (types->UdfModules.contains(module)) {
        return false;
    }

    auto binding = types->UdfResolver->GetSystemModulePath(module);
    const TString staticPath = TStringBuilder() << NKikimr::NMiniKQL::StaticModulePrefix << module;
    return binding && binding->Path == staticPath;
}

bool IsTrustedUdf(const TExprNode& node, TStringBuf name, const TTypeAnnotationContext* types) {
    return IsReviewedUdf(node, name) && HasTrustedUdfBinding(node, name, types);
}

TStringBuf GetUdfName(const TExprNode& node) {
    return node.ChildrenSize() && node.Head().IsAtom() ? node.Head().Content() : TStringBuf("<unknown>");
}

bool IsUdf(const TExprNode& node) {
    return node.IsCallable({"SqlCall", "Udf", "ScriptUdf"});
}

bool HasErrorHandler(const TExprNode& node, size_t index) {
    return index < node.ChildrenSize() && node.Child(index)->IsAtom("Error");
}

bool IsRepresentableIntegerLiteral(const TExprNode& fallback, const TTypeAnnotationNode* target) {
    if (target->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto& value = fallback.IsCallable("Just") && fallback.ChildrenSize() == 1 ? fallback.Head() : fallback;
    const auto slot = target->Cast<TDataExprType>()->GetSlot();
    return IsDataTypeIntegral(slot) && NNodes::TCoIntegralCtor::Match(&value)
        && value.ChildrenSize() == 1 && value.Head().IsAtom()
        && NKikimr::NMiniKQL::IsValidStringValue(slot, value.Head().Content());
}

bool JsonValueErrorDefaultMayFail(const TExprNode& node) {
    const auto result = node.GetTypeAnn();
    if (!result || node.ChildrenSize() <= NNodes::TCoJsonValue::idx_OnError) {
        return false;
    }

    const auto* fallback = node.Child(NNodes::TCoJsonValue::idx_OnError);
    const auto fallbackType = fallback->GetTypeAnn();
    const auto* target = RemoveOptionalType(result);
    return fallbackType && fallbackType->GetKind() != ETypeAnnotationKind::Null
        && (CastResult<false>(RemoveOptionalType(fallbackType), target) & NKikimr::NUdf::ECastOptions::MayFail)
        && !IsRepresentableIntegerLiteral(*fallback, target);
}

bool IsFiniteFloatLiteral(const TExprNode& value, EDataSlot slot) {
    const auto* literal = &value;
    while (literal->ChildrenSize() == 1 && literal->IsCallable({"Just", "Plus", "Minus"})) {
        literal = literal->Child(0);
    }

    const bool isFloat = slot == EDataSlot::Float;
    if (!literal->IsCallable(isFloat ? "Float" : "Double") || literal->ChildrenSize() != 1 || !literal->Head().IsAtom()) {
        return false;
    }

    const auto parsed = NKikimr::NMiniKQL::ValueFromString(slot, literal->Head().Content());
    return parsed && std::isfinite(isFloat ? parsed.Get<float>() : parsed.Get<double>());
}

bool JsonQueryVariablesMayBeNonFinite(const TExprNode& node) {
    const auto* variables = node.Child(NNodes::TCoJsonQuery::idx_Variables);
    if (!variables->GetTypeAnn() || variables->GetTypeAnn()->GetKind() == ETypeAnnotationKind::EmptyDict) {
        return false;
    }

    // JSON_QUERY serializes the result after applying its ON ERROR handler.
    if (!variables->IsCallable("JsonVariables")) {
        return true;
    }

    for (const auto& variable : NNodes::TCoJsonVariables(variables)) {
        const auto& value = variable.Value().Ref();
        const auto* type = RemoveOptionalType(value.GetTypeAnn());
        if (type->GetKind() == ETypeAnnotationKind::Data) {
            const auto slot = type->Cast<TDataExprType>()->GetSlot();
            if (IsDataTypeFloat(slot) && !IsFiniteFloatLiteral(value, slot)) {
                return true;
            }
        }
    }
    return false;
}

TStringBuf JsonErrorOperation(const TExprNode& node) {
    using namespace NNodes;

    if (node.ChildrenSize() > TCoJsonQueryBase::idx_JsonPath) {
        const auto& path = *node.Child(TCoJsonQueryBase::idx_JsonPath);
        if (!path.IsCallable("Utf8") || path.ChildrenSize() != 1 || !path.Head().IsAtom()) {
            return "non-literal JSON path";
        }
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
        if (JsonValueErrorDefaultMayFail(node)) {
            return "JSON_VALUE DEFAULT ON ERROR conversion";
        }
    }
    if (node.IsCallable("JsonQuery")) {
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnEmpty)) {
            return "JSON_QUERY ERROR ON EMPTY";
        }
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnError)) {
            return "JSON_QUERY ERROR ON ERROR";
        }
        if (node.GetTypeAnn()) {
            const auto& json = *node.Child(TCoJsonQuery::idx_Json);
            // FromBytes validates the binary number index.
            if (HasDataSlot(json.GetTypeAnn(), EDataSlot::JsonDocument) && !json.IsCallable("FromBytes")) {
                return "JSON_QUERY on unchecked JsonDocument can produce non-finite numbers";
            }
            if (JsonQueryVariablesMayBeNonFinite(node)) {
                return "JSON_QUERY PASSING can produce non-finite numbers";
            }
        }
    }

    return {};
}

TStringBuf ErrorOperation(const TExprNode& node) {
    if (node.IsCallable("EnsureWarn")) {
        return "Ensure";
    }
    if (node.IsCallable({"Unwrap", "Ensure", "RaiseError", "Error", "FailMe"})) {
        return node.Content();
    }
    if (node.IsCallable("Replicate")) {
        return "ListReplicate";
    }
    if (node.IsCallable({"SqlCall", "Udf"})) {
        const auto name = GetUdfName(node);
        if (name == "Json2.CompilePath" || name == "Json2.SqlTryExists" || name == "Json2.JsonDocumentSqlTryExists"
            || name == "Re2.Match" || name == "Re2.Grep" || name == "Re2.PatternFromLike")
        {
            return name;
        }
    }
    if (NNodes::TCoJsonQueryBase::Match(&node)) {
        return JsonErrorOperation(node);
    }

    return {};
}

bool IsInfallibleResolvedUnwrap(const TExprNode& node) {
    if (node.ChildrenSize() != 1) {
        return false;
    }

    const auto& optional = node.Head();
    if (optional.IsCallable("Just")) {
        return true;
    }

    // StructUnion coalesces fields wrapped in Just before it unwraps them.
    // Coalesce must preserve the outer optional even when the field is nullable.
    return optional.IsCallable("Coalesce") && optional.ChildrenSize() == 2
        && optional.GetTypeAnn() && optional.Head().GetTypeAnn()
        && IsSameAnnotation(*optional.GetTypeAnn(), *optional.Head().GetTypeAnn())
        && (optional.Head().IsCallable("Just") || optional.Tail().IsCallable("Just"));
}

bool HasUnreviewedPgOverload(const TExprNode& node) {
    using namespace NNodes;

    if (node.IsCallable({"PgCall", "PgOp", "PgCast", "PgConst", "PgResolvedCall", "PgResolvedCallCtx",
        "PgResolvedOp", "PgAnyResolvedOp", "PgAllResolvedOp"}))
    {
        return true;
    }

    const auto hasPgType = [](const TExprNode& input) {
        const auto type = input.GetTypeAnn();
        return type && NKikimr::NKqp::ContainsPgType(*type);
    };
    if (node.IsCallable("Sort")) {
        return hasPgType(*node.Child(TCoSort::idx_KeySelectorLambda));
    }
    if (node.IsCallable({"Top", "TopSort"})) {
        return hasPgType(*node.Child(TCoTopSort::idx_KeySelectorLambda));
    }

    if (!TCoCompare::Match(&node) && !node.IsCallable({"Min", "Max", "AggrMin", "AggrMax",
        "IsDistinctFrom", "IsNotDistinctFrom", "SqlIn", "ListHas", "Contains", "Lookup",
        "ToDict", "Dict", "AsDict", "AsSet", "UniqStable", "StablePickle"}))
    {
        return false;
    }

    return std::any_of(node.Children().begin(), node.Children().end(), [&](const auto& child) {
        return hasPgType(*child);
    });
}

struct TScope {
    const TScope* Parent = nullptr;
    const TExprNode* Arguments = nullptr;
    const TExprNode* Application = nullptr;
    TNodeSet Visited;
};

class TRowExpressionAnalyzer {
public:
    TRowExpressionAnalyzer(const TExprNode& rowArg, const TTypeAnnotationContext* types, TRowExpressionTypeChecks* typeChecks)
        : RowArg(rowArg)
        , Types(types)
        , TypeChecks(typeChecks)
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
                if (callee->IsLambda() || callee->IsCallable("Udf")) {
                    return true;
                }
                // A direct application can produce a closure over its arguments.
                return callee->IsCallable("Apply") && callee->ChildrenSize()
                    && callee->Head().IsLambda() && callee->Head().ChildrenSize() == 2
                    && callee->Head().Tail().IsLambda();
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

    bool IsAcceptedUdf(const TExprNode& node, TStringBuf name) {
        if (node.IsCallable("ScriptUdf")) {
            return false;
        }
        if (IsTrustedUdf(node, name, Types)) {
            return true;
        }

        return TypeChecks && GetDeferredUdfArgument(node, name)
            && HasTrustedUdfBinding(node, name, Types) && TypeChecks->Defer(node);
    }

    void Classify(const TExprNode& node, const TScope& scope) {
        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            Record(EResult::ContainsNonRepeatableOperation, node, TString(operation));
        } else if (node.IsArgument() && (&node == &RowArg || !FindBinder(node, scope).first)) {
            Record(EResult::Unknown, node, &node == &RowArg ? "whole-row reference" : "unbound argument");
        } else if (IsUdf(node)) {
            const auto name = GetUdfName(node);
            if (!IsAcceptedUdf(node, name)) {
                Record(EResult::Unknown, node, TStringBuilder() << "UDF " << name);
            }
        } else if (node.IsCallable({"Apply", "NamedApply"})) {
            if (!node.ChildrenSize() || !HasKnownCallee(node.Head(), scope)) {
                Record(EResult::Unknown, node, "indirect callable");
            }
        } else if (node.IsCallable() && !IsReviewedCallable(node)) {
            Record(EResult::Unknown, node, TString(node.Content()));
        }
    }

    void Visit(const TExprNode& node, TScope& scope, const TExprNode* application = nullptr) {
        if (!CanContinue() || !TakeStep(node) || (!application && !scope.Visited.insert(&node).second)
            || IsColumnReference(node, &RowArg))
        {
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
                Visit(child, scope, i == 0 && application ? application : directCall);
            }
        }

        if (node.HasSideEffects()) {
            Record(EResult::ContainsNonRepeatableOperation, node, "side effects");
        }
    }

    const TExprNode& RowArg;
    const TTypeAnnotationContext* Types;
    TRowExpressionTypeChecks* TypeChecks;
    size_t RemainingWork = MaxWork;
    TRowExpressionFinding Finding;
};

} // namespace

bool TRowExpressionTypeChecks::Defer(const TExprNode& call) {
    const auto [it, inserted] = Sites.try_emplace(call.Child(0), TSite{call.HeadPtr(), call.UniqueId()});
    return inserted || it->second.CallId == call.UniqueId();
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

TExprNode::TPtr TRowExpressionTypeChecks::KeepEmptyCollectionTypeChecks(const TExprNode& node, TExprContext& ctx) {
    if (Sites.empty() || !node.ChildrenSize() || GuardedCollections.contains(node.UniqueId())) {
        return {};
    }

    const auto* type = node.Head().GetTypeAnn().Get();
    if (!type || (!IsNull(*type) && !IsEmptyList(*RemoveOptionalType(type)))) {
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
    if (auto checked = KeepEmptyCollectionTypeChecks(node, ctx)) {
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
    if (!call.IsCallable("SqlCall") || !call.ChildrenSize()) {
        return {};
    }

    const auto it = Sites.find(call.Child(0));
    if (it == Sites.end()) {
        return {};
    }

    const auto name = call.Head().Content();
    const auto* argument = GetDeferredUdfArgument(call, name);
    const auto* type = argument ? argument->GetTypeAnn().Get() : nullptr;
    if (!(name == "Yson2.ParseJson" ? HasDataSlot(type, EDataSlot::Json) : IsPlainDateType(type))) {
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
    const TTypeAnnotationContext* types, TRowExpressionTypeChecks* typeChecks)
{
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Node) {
            return false;
        }
        if (const auto operation = ErrorOperation(node); !operation.empty()) {
            finding = {EResult::ContainsErrorOperation, &node, TString(operation)};
            return false;
        }
        return true;
    });
    if (finding.Node) {
        return finding;
    }

    return TRowExpressionAnalyzer(rowArg, types, typeChecks).Analyze(body);
}

TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types) {
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Result >= EResult::ContainsNonRepeatableOperation) {
            return false;
        }

        if (const auto operation = ErrorOperation(node);
            !operation.empty() && (operation != "Unwrap" || !IsInfallibleResolvedUnwrap(node)))
        {
            finding = {EResult::ContainsErrorOperation, &node, TString(operation)};
            return false;
        }
        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            finding = {EResult::ContainsNonRepeatableOperation, &node, TString(operation)};
        } else if (node.HasSideEffects() && std::none_of(node.Children().begin(), node.Children().end(),
            [](const auto& child) { return child->HasSideEffects(); }))
        {
            finding = {EResult::ContainsNonRepeatableOperation, &node, "side effects"};
        } else if (!finding.Node) {
            if (HasUnreviewedPgOverload(node)) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "PostgreSQL operation " << node.Content()};
            } else if (IsUdf(node) && (node.IsCallable("ScriptUdf") || !IsTrustedUdf(node, GetUdfName(node), types))) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(node)};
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
