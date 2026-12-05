#include "row_expression_udf_determinism.h"

#include <yql/essentials/core/langver/feature.gen.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NYql {
namespace {

using EContract = ERowUdfDeterminism;
using NKikimr::NMiniKQL::IFunctionRegistry;

bool IsDateTimeParser(TStringBuf module, TStringBuf function) {
    return module == "DateTime2" && (function == "Parse" || function == "Parse64");
}

bool IsReviewedDeterministicFunction(TStringBuf module, TStringBuf function) {
    // Review by exported function so a new entry in a static module needs its own contract.
    static const THashMap<TStringBuf, THashSet<TStringBuf>> functions = {
        {"String", {
            "AsciiToLower", "AsciiToUpper", "AsciiToTitle", "ToLower", "ToUpper", "ToTitle",
            "Base32Encode", "Base32Decode", "Base32StrictDecode", "Base64Encode", "Base64EncodeUrl",
            "Base64Decode", "Base64StrictDecode", "HexEncode", "HexDecode", "EscapeC", "UnescapeC",
            "EncodeHtml", "DecodeHtml", "CgiEscape", "CgiUnescape", "Strip", "Collapse", "CollapseText",
            "Reverse", "ReverseBytes", "ReverseBits", "Soundex", "StartsWith", "EndsWith", "HasPrefix", "HasSuffix",
            "StartsWithIgnoreCase", "EndsWithIgnoreCase", "HasPrefixIgnoreCase", "HasSuffixIgnoreCase",
            "AsciiStartsWithIgnoreCase", "AsciiEndsWithIgnoreCase", "AsciiEqualsIgnoreCase", "AsciiContainsIgnoreCase",
            "_yql_AsciiStartsWithIgnoreCase", "_yql_AsciiEndsWithIgnoreCase", "_yql_AsciiEqualsIgnoreCase",
            "_yql_AsciiContainsIgnoreCase", "Contains", "Find", "ReverseFind", "Substring", "SplitToList",
            "JoinFromList", "LevensteinDistance", "ReplaceAll", "ReplaceFirst", "ReplaceLast",
            "RemoveAll", "RemoveFirst", "RemoveLast", "LeftPad", "RightPad", "Hex", "SHex", "Bin", "SBin",
            "HexText", "BinText", "HumanReadableQuantity", "HumanReadableBytes", "HumanReadableDuration", "Prec",
            "ToByteList", "FromByteList", "IsAscii", "IsAsciiSpace", "IsAsciiUpper", "IsAsciiLower",
            "IsAsciiDigit", "IsAsciiAlpha", "IsAsciiAlnum", "IsAsciiHex",
        }},
        {"Unicode", {
            "IsUtf", "GetLength", "Substring", "Find", "RFind", "SplitToList", "JoinFromList", "LevensteinDistance",
            "ReplaceAll", "ReplaceFirst", "ReplaceLast", "RemoveAll", "RemoveFirst", "RemoveLast",
            "ToCodePointList", "FromCodePointList", "Reverse", "ToLower", "ToUpper", "ToTitle", "ToUint64",
            "TryToUint64", "Strip", "IsUnicodeSet", "Normalize", "NormalizeNFD", "NormalizeNFC", "NormalizeNFKD",
            "NormalizeNFKC", "IsAscii", "IsSpace", "IsUpper", "IsLower", "IsDigit", "IsAlpha", "IsAlnum", "IsHex",
        }},
        {"Digest", {
            "Crc32c", "Crc32", "Crc64", "Fnv32", "Fnv64", "MurMurHash", "MurMurHash32", "MurMurHash2A",
            "MurMurHash2A32", "CityHash", "CityHash128", "NumericHash", "Md5Hex", "Md5Raw", "Md5HalfMix",
            "Argon2", "Blake2B", "SipHash", "HighwayHash", "FarmHashFingerprint", "FarmHashFingerprint2",
            "FarmHashFingerprint32", "FarmHashFingerprint64", "FarmHashFingerprint128", "SuperFastHash",
            "Sha1", "Sha224", "Sha256", "Sha384", "Sha512", "IntHash64", "XXH3", "XXH3_128",
        }},
        // Rint reads the current rounding mode. NearbyInt receives its rounding mode as an argument.
        {"Math", {
            "Pi", "E", "Eps", "RoundDownward", "RoundToNearest", "RoundTowardZero", "RoundUpward",
            "Abs", "Acos", "Asin", "Asinh", "Atan", "Cbrt", "Ceil", "Cos", "Cosh", "Erf", "ErfInv", "ErfcInv",
            "Exp", "Exp2", "Expm1", "Fabs", "Floor", "Lgamma", "Sin", "Sinh", "Sqrt", "Tan", "Tanh", "Tgamma",
            "Trunc", "Log", "Log1p", "Log2", "Log10", "Atan2", "Fmod", "Hypot", "Remainder", "Pow", "Ldexp",
            "IsFinite", "IsInf", "IsNaN", "Sigmoid", "FuzzyEquals", "Mod", "Rem", "Round", "NearbyInt", "SwapBytes",
        }},
        {"DateTime2", {
            "Split", "MakeDate", "MakeDatetime", "MakeTimestamp", "MakeTzDate", "MakeTzDatetime", "MakeTzTimestamp",
            "Convert", "MakeDate32", "MakeDatetime64", "MakeTimestamp64", "MakeTzDate32", "MakeTzDatetime64",
            "MakeTzTimestamp64", "GetYear", "GetDayOfYear", "GetMonth", "GetMonthName", "GetWeekOfYear",
            "GetWeekOfYearIso8601", "GetDayOfMonth", "GetDayOfWeek", "GetDayOfWeekName", "GetHour", "GetMinute",
            "GetSecond", "GetMillisecondOfSecond", "GetMicrosecondOfSecond", "GetTimezoneId", "GetTimezoneName",
            "Update", "Init", "Init64", "FromSeconds", "FromMilliseconds", "FromMicroseconds", "FromSeconds64",
            "FromMilliseconds64", "FromMicroseconds64", "IntervalFromDays", "IntervalFromHours", "IntervalFromMinutes",
            "IntervalFromSeconds", "IntervalFromMilliseconds", "IntervalFromMicroseconds", "Interval64FromDays",
            "Interval64FromHours", "Interval64FromMinutes", "Interval64FromSeconds", "Interval64FromMilliseconds",
            "Interval64FromMicroseconds", "ToDays", "ToHours", "ToMinutes", "StartOfYear", "StartOfQuarter",
            "StartOfMonth", "StartOfWeek", "StartOfDay", "StartOf", "TimeOfDay", "ShiftYears", "ShiftQuarters",
            "ShiftMonths", "EndOfYear", "EndOfQuarter", "EndOfMonth", "EndOfWeek", "EndOfDay", "EndOf",
            "ToSeconds", "ToMilliseconds", "ToMicroseconds", "Format", "ParseRfc822",
            "ParseIso8601", "ParseHttp", "ParseX509",
        }},
        {"Ip", {
            "FromString", "Ipv4FromUint32", "SubnetFromString", "ToString", "Ipv4ToUint32", "SubnetToString",
            "IsIPv4", "IsIPv6", "IsEmbeddedIPv4", "ConvertToIPv6", "GetSubnet", "SubnetMatch", "GetSubnetByMask",
        }},
        {"Url", {
            "Normalize", "Parse", "GetScheme", "GetHost", "GetHostPort", "GetSchemeHost", "GetSchemeHostPort",
            "GetPort", "GetTail", "GetPath", "GetFragment", "GetDomain", "GetTLD", "GetDomainLevel", "GetSignificantDomain",
            "GetCGIParam", "CutScheme", "CutWWW", "CutWWW2", "CutQueryStringAndFragment", "Encode", "Decode",
            "IsKnownTLD", "IsWellKnownTLD", "HostNameToPunycode", "ForceHostNameToPunycode", "PunycodeToHostName",
            "ForcePunycodeToHostName", "CanBePunycodeHostName", "QueryStringToList", "QueryStringToDict",
        }},
        {"Json2", {
            "Parse", "Serialize", "SerializeToJsonDocument", "CompilePath", "SqlExists", "SqlTryExists",
            "JsonDocumentSqlExists", "JsonDocumentSqlTryExists", "DoubleAsJsonNode", "Utf8AsJsonNode",
            "BoolAsJsonNode", "JsonAsJsonNode", "SqlValueUtf8", "SqlValueConvertToUtf8", "SqlValueInt64",
            "SqlValueNumber", "SqlValueBool", "JsonDocumentSqlValueUtf8", "JsonDocumentSqlValueConvertToUtf8",
            "JsonDocumentSqlValueInt64", "JsonDocumentSqlValueNumber", "JsonDocumentSqlValueBool", "SqlQuery",
            "SqlQueryWrap", "SqlQueryConditionalWrap", "JsonDocumentSqlQuery", "JsonDocumentSqlQueryWrap",
            "JsonDocumentSqlQueryConditionalWrap",
        }},
        // The non-mutating DOM constructors canonicalize map and attribute keys.
        {"Yson2", {
            "Options", "Parse", "ParseJson", "ParseJsonDecodeUtf8", "ConvertTo", "ConvertToBool", "ConvertToInt64",
            "ConvertToUint64", "ConvertToDouble", "ConvertToString", "ConvertToList", "ConvertToBoolList",
            "ConvertToInt64List", "ConvertToUint64List", "ConvertToDoubleList", "ConvertToStringList", "ConvertToDict",
            "ConvertToBoolDict", "ConvertToInt64Dict", "ConvertToUint64Dict", "ConvertToDoubleDict", "ConvertToStringDict",
            "Attributes", "Contains", "Lookup", "LookupBool", "LookupInt64", "LookupUint64", "LookupDouble", "LookupString",
            "LookupList", "LookupDict", "YPath", "YPathBool", "YPathInt64", "YPathUint64", "YPathDouble", "YPathString",
            "YPathList", "YPathDict", "Serialize", "SerializeText", "SerializePretty", "SerializeJson", "WithAttributes",
            "IsDict", "IsList", "IsEntity", "IsString", "IsUtf8", "IsBool", "IsInt64", "IsUint64", "IsDouble", "From",
            "GetLength", "Equals", "GetHash", "Iterate", "AsBool", "TryAsBool", "AsInt64", "TryAsInt64", "AsUint64",
            "TryAsUint64", "AsDouble", "TryAsDouble", "AsString", "TryAsString", "AsUtf8", "TryAsUtf8", "AsList",
            "TryAsList", "AsDict", "TryAsDict",
        }},
        {"Dsv", {"Parse", "ReadRecord"}},
        {"Compress", {"Gzip", "Zlib", "Brotli", "Lzma", "BZip2", "Snappy", "Zstd"}},
        {"Decompress", {"Gzip", "Zlib", "Brotli", "Lzma", "BZip2", "Snappy", "Zstd", "Xz"}},
        {"TryDecompress", {"Gzip", "Zlib", "Brotli", "Lzma", "BZip2", "Snappy", "Zstd", "Xz"}},
        // Distance and similarity functions dispatch floating-point reductions by worker CPU.
        {"Knn", {
            "ToBinaryStringFloat", "ToBinaryStringFloat16", "ToBinaryStringBFloat16", "ToBinaryStringFloat8E4M3",
            "ToBinaryStringFloat8E5M2", "ToBinaryStringUint4", "ToBinaryStringInt4", "ToBinaryStringInt8",
            "ToBinaryStringUint8", "ToBinaryStringBit", "FloatFromBinaryString", "VectorFormatError",
        }},
        {"HybridSearch", {"RRF", "LinearFuse"}},
        // Serialize also optimizes the source bitmap in place.
        {"Roaring", {
            "Deserialize", "FromUint32List", "Cardinality", "Uint32List", "IsEmpty", "Intersect", "IntersectWithBinary",
            "NaiveBulkAnd", "NaiveBulkAndWithBinary",
        }},
        {"Re2", {"Escape", "Options", "IsValidRegexp", "PatternFromLike", "PatternFromLikeSpark"}},
        {"Re2posix", {"Escape", "Options", "IsValidRegexp", "PatternFromLike", "PatternFromLikeSpark"}},
        {"OlapKernels", {"_yql_AsciiContainsIgnoreCase"}},
    };

    const auto* moduleFunctions = functions.FindPtr(module);
    return moduleFunctions && moduleFunctions->contains(function);
}

EContract FindContract(TStringBuf module, TStringBuf function) {
    if (IsReviewedDeterministicFunction(module, function)) {
        return EContract::Deterministic;
    }

    static const THashSet<TStringBuf> bitmapOperations = {
        "Or", "OrWithBinary", "And", "AndWithBinary", "AndNot", "AndNotWithBinary",
    };
    if (IsDateTimeParser(module, function) || (module == "Roaring" && bitmapOperations.contains(function))
        || (module == "Url" && function == "BuildQueryString"))
    {
        return EContract::NeedsArguments;
    }

    return EContract::Unknown;
}

bool UsesRegexpRunConfig(TStringBuf module, TStringBuf function) {
    // Capture resolves its output layout from a separate type configuration.
    static const THashSet<TStringBuf> functions = {"Match", "Grep", "Replace", "Count", "FindAndConsume"};
    return (module == "Re2" || module == "Re2posix") && functions.contains(function);
}

bool IsSupportedSetting(const TExprNode::TPtr& setting) {
    return setting->IsList() && setting->ChildrenSize() && setting->Head().IsAtom({"strict", "blocks", "minLang", "maxLang"});
}

bool HasSupportedConfiguration(const TExprNode& node, bool allowRunConfig) {
    const bool sqlCall = node.IsCallable("SqlCall");
    const auto arity = node.ChildrenSize();
    if ((sqlCall && arity < 2) || (!sqlCall && arity > 8)) {
        return false;
    }

    const size_t runConfigIndex = sqlCall ? 4 : 1;
    constexpr size_t typeConfigIndex = 3;
    constexpr size_t fileAliasIndex = 6;
    if ((!allowRunConfig && arity > runConfigIndex && !node.Child(runConfigIndex)->IsCallable("Void"))
        || (arity > typeConfigIndex && !node.Child(typeConfigIndex)->IsAtom(""))
        || (!sqlCall && arity > fileAliasIndex && !node.Child(fileAliasIndex)->IsAtom("")))
    {
        return false;
    }

    const size_t settingsIndex = sqlCall ? 5 : 7;
    if (arity <= settingsIndex) {
        return true;
    }
    const auto& settings = *node.Child(settingsIndex);
    return settings.IsList() && std::all_of(settings.Children().begin(), settings.Children().end(), IsSupportedSetting);
}

bool HasTrustedBinding(TStringBuf module, TStringBuf function, const TTypeAnnotationContext& types,
    const IFunctionRegistry& registry)
{
    if (!types.UdfResolver || types.UdfModules.contains(module) || !registry.GetAllModuleNames().contains(module)) {
        return false;
    }

    const TString staticPath = TStringBuilder() << NKikimr::NMiniKQL::StaticModulePrefix << module;
    const auto binding = types.UdfResolver->GetSystemModulePath(module);
    const auto registryPath = registry.FindUdfPath(module);
    return binding && binding->Path == staticPath && registryPath && *registryPath == staticPath
        && registry.GetModuleFunctions(module).contains(TString(function));
}

constexpr TStringBuf NeverMatchesRegexp = R"(\b\B)";

bool IsNamedUdf(const TExprNode& node, TStringBuf name) {
    return node.IsCallable("Udf") && node.ChildrenSize() && node.Head().IsAtom(name);
}

const TExprNode& SkipJust(const TExprNode& node) {
    return node.IsCallable("Just") && node.ChildrenSize() == 1 ? node.Head() : node;
}

// SQL LIKE and ILIKE both use the standard RE2 options and set only CaseSensitive.
const TExprNode* FindLikeCaseSetting(const TExprNode& options) {
    if (!options.IsCallable("NamedApply") || options.ChildrenSize() != 3 || !IsNamedUdf(options.Head(), "Re2.Options")
        || !options.Child(1)->IsList() || options.Child(1)->ChildrenSize()
        || !options.Tail().IsCallable("AsStruct") || options.Tail().ChildrenSize() != 1)
    {
        return nullptr;
    }

    const auto& setting = options.Tail().Head();
    if (!setting.IsList() || setting.ChildrenSize() != 2 || !setting.Head().IsAtom("CaseSensitive")) {
        return nullptr;
    }
    const auto& flag = SkipJust(setting.Tail());
    return flag.IsCallable("Bool") && flag.ChildrenSize() == 1 && flag.Head().IsAtom({"true", "false", "1", "0"})
        ? &setting : nullptr;
}

bool HasGuardedLikeRunConfig(const TExprNode& node, const TTypeAnnotationContext& types, const IFunctionRegistry& registry) {
    if (!node.IsCallable("Udf") || node.ChildrenSize() < 2) {
        return false;
    }

    const auto& config = *node.Child(1);
    if (!config.IsList() || config.ChildrenSize() != 2 || !config.Head().IsCallable("If") || config.Head().ChildrenSize() != 3) {
        return false;
    }

    const auto& options = SkipJust(config.Tail());
    if (!FindLikeCaseSetting(options) || !HasSupportedConfiguration(options.Head(), false)
        || !HasTrustedBinding("Re2", "Options", types, registry))
    {
        return false;
    }

    const auto& guardedPattern = config.Head();
    const auto& fallback = guardedPattern.Tail();
    if (!fallback.IsCallable("String") || fallback.ChildrenSize() != 1 || !fallback.Head().IsAtom(NeverMatchesRegexp)) {
        return false;
    }

    const auto& validator = guardedPattern.Head();
    // Validate the same pattern with the same options that Match will receive.
    return validator.IsCallable("Apply") && validator.ChildrenSize() == 3
        && IsNamedUdf(validator.Head(), "Re2.IsValidRegexp")
        && HasSupportedConfiguration(validator.Head(), false)
        && HasTrustedBinding("Re2", "IsValidRegexp", types, registry)
        && &SkipJust(*validator.Child(1)) == guardedPattern.Child(1)
        && validator.Child(2) == config.Child(1);
}

TExprNode::TPtr PrepareLikeOptions(const TExprNode& options, const TExprNode& caseSetting, TPositionHandle pos, TExprContext& ctx) {
    auto flag = caseSetting.TailPtr();
    if (!flag->IsCallable("Just")) {
        flag = ctx.NewCallable(pos, "Just", {std::move(flag)});
    }

    auto namedOptions = ctx.NewCallable(pos, "AsStruct", {ctx.NewList(pos, {caseSetting.HeadPtr(), std::move(flag)})});
    return ctx.NewCallable(pos, "Just", {ctx.ChangeChildren(options, {options.HeadPtr(), options.ChildPtr(1), std::move(namedOptions)})});
}

TExprNode::TPtr GuardLegacyLike(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!IsNamedUdf(*node, "Re2.Match") || node->ChildrenSize() != 2) {
        return node;
    }
    const auto& config = node->Tail();
    if (!config.IsList() || config.ChildrenSize() != 2 || !config.Head().IsCallable("Apply")
        || (config.Head().ChildrenSize() != 2 && config.Head().ChildrenSize() != 3)
        || !IsNamedUdf(config.Head().Head(), "Re2.PatternFromLike"))
    {
        return node;
    }

    const auto& options = config.Tail();
    const auto* caseSetting = FindLikeCaseSetting(options);
    if (!caseSetting) {
        return node;
    }

    const auto pos = node->Pos();
    auto preparedOptions = PrepareLikeOptions(options, *caseSetting, pos, ctx);

    const auto& regexp = config.HeadPtr();
    auto isValid = ctx.NewCallable(pos, "Apply", {
        ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, "Re2.IsValidRegexp")}),
        ctx.NewCallable(pos, "Just", {regexp}),
        preparedOptions});

    // Preserve the legacy false result for invalid RE2 patterns.
    auto neverMatches = ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, NeverMatchesRegexp)});
    auto validRegexp = ctx.NewCallable(pos, "If", {std::move(isValid), regexp, std::move(neverMatches)});
    return ctx.ChangeChildren(*node, {
        node->HeadPtr(),
        ctx.NewList(pos, {std::move(validRegexp), std::move(preparedOptions)})});
}

bool IsFalseOrNull(const TExprNode& node) {
    const auto& value = SkipJust(node);
    return value.IsCallable({"Null", "Nothing"})
        || (value.IsCallable("Bool") && value.ChildrenSize() == 1 && value.Head().IsAtom({"false", "0"}));
}

bool HasStatelessDateTimeFormat(const TExprNode& node) {
    if (!node.IsCallable({"String", "Utf8"}) || node.ChildrenSize() != 1 || !node.Head().IsAtom()) {
        return false;
    }

    // The %z scanner can reuse an offset from an earlier call. Skip escaped percent signs.
    const auto format = node.Head().Content();
    for (size_t i = format.find('%'); i != TStringBuf::npos && i + 1 < format.size(); i = format.find('%', i + 2)) {
        if (format[i + 1] == 'z') {
            return false;
        }
    }
    return true;
}

} // namespace

TExprNode::TPtr PrepareGeneratedColumnLike(const TExprNode::TPtr& lambda, TLangVersion langVer, TExprContext& ctx) {
    if (langVer >= NFeature::ValidateRegexp.MinLangVer) {
        return lambda;
    }

    TExprNode::TPtr output;
    TOptimizeExprSettings settings(nullptr);
    settings.VisitChanges = true;
    const auto status = OptimizeExpr(lambda, output, GuardLegacyLike, ctx, settings);
    return status == IGraphTransformer::TStatus::Error ? nullptr : output;
}

ERowUdfDeterminism ClassifyRowUdf(const TExprNode& node, const TTypeAnnotationContext* types, const IFunctionRegistry* registry) {
    if (!types || !registry || !node.IsCallable({"SqlCall", "Udf"}) || !node.ChildrenSize() || !node.Head().IsAtom()) {
        return EContract::Unknown;
    }

    TStringBuf module;
    TStringBuf function;
    if (!NKikimr::NMiniKQL::SplitModuleAndFuncName(node.Head().Content(), module, function)) {
        return EContract::Unknown;
    }

    const bool regexp = UsesRegexpRunConfig(module, function);
    auto contract = FindContract(module, function);
    if (regexp && (types->LangVer >= NFeature::ValidateRegexp.MinLangVer
        || (module == "Re2" && function == "Match" && HasGuardedLikeRunConfig(node, *types, *registry))))
    {
        // Before ValidateRegexp, an invalid regexp can consult
        // YQL_RE2_REGEXP_PROBABILITY_FAIL. The guarded LIKE config prevents that.
        contract = EContract::Deterministic;
    }

    const bool allowRunConfig = regexp || (module == "Dsv" && function == "ReadRecord");
    if (contract == EContract::Unknown || !HasSupportedConfiguration(node, allowRunConfig)
        || !HasTrustedBinding(module, function, *types, *registry))
    {
        return EContract::Unknown;
    }
    return contract;
}

bool CheckRowUdfArguments(TStringBuf name, TConstArrayRef<TExprNode::TPtr> args) {
    if (name == "DateTime2.Parse" || name == "DateTime2.Parse64") {
        return args.size() == 1 && HasStatelessDateTimeFormat(*args.front());
    }
    if (name.StartsWith("Roaring.")) {
        // The optional third parameter mutates the left bitmap when true.
        return args.size() == 2 || (args.size() == 3 && IsFalseOrNull(*args[2]));
    }
    if (name == "Url.BuildQueryString" && !args.empty()) {
        // The dictionary overload emits iteration order into the resulting string.
        const auto* type = RemoveOptionalType(args.front()->GetTypeAnn().Get());
        return type && (type->GetKind() == ETypeAnnotationKind::List || type->GetKind() == ETypeAnnotationKind::EmptyList);
    }
    return false;
}

} // namespace NYql
