#include "functions.h"

#include <util/generic/hash.h>
#include <util/generic/singleton.h>
#include <util/string/cast.h>
#include <util/system/yassert.h>

namespace NYql::NSpark {
namespace {

class TFunctionRegistry {
public:
    const TFunction* Find(const TString& name) const {
        return Functions_.FindPtr(name);
    }

    const TAggregateFunction& GetAggregate(TStringBuf name) const {
        const auto* information = Find(TString(name));
        if (information && !information->BindingName.empty()) {
            name = information->BindingName;
        }
        const auto function = AggregateFunctions_.find(name);
        Y_ENSURE(function != AggregateFunctions_.end(), "Missing Spark aggregate implementation: " << name);
        Y_ENSURE(function->second.Arity > 0 && function->second.YqlNames.size() == function->second.Arity,
                 "Invalid Spark aggregate arity: " << name);
        Y_ENSURE(function->second.Arity == 1 || !function->second.PreprocessorBinding.empty(),
                 "Spark aggregate with multiple inputs requires a preprocessor: " << name);
        Y_ENSURE(function->second.Arity == 1 || !function->second.PostprocessorBinding.empty(),
                 "Spark aggregate with multiple results requires a postprocessor: " << name);
        return function->second;
    }

    void Enumerate(const std::function<void(const TString& name, const TFunction& function)>& callback) const {
        for (const auto& [name, function] : Functions_) {
            callback(name, function);
        }
    }

private:
    const THashMap<TStringBuf, TAggregateFunction> AggregateFunctions_ = {
        {"count", {.YqlNames = {"count"}, .PostprocessorBinding = "aggregate_count_post"}},
        {"min", {.YqlNames = {"min"}, .PreprocessorBinding = "aggregate_minmax_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"max", {.YqlNames = {"max"}, .PreprocessorBinding = "aggregate_minmax_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"first", {.YqlNames = {"first"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"last", {.YqlNames = {"last"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"any_value", {.YqlNames = {"some"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"avg", {.YqlNames = {"avg"}, .PreprocessorBinding = "aggregate_numeric_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"sum", {.Arity = 2, .YqlNames = {"checked_sum", "count"}, .PreprocessorBinding = "aggregate_sum_pre", .PostprocessorBinding = "aggregate_sum_post"}},
        {"count_if", {.YqlNames = {"count_if"}, .PreprocessorBinding = "boolean_argument", .PostprocessorBinding = "aggregate_count_post"}},
        {"bool_and", {.YqlNames = {"min"}, .PreprocessorBinding = "boolean_argument"}},
        {"bool_or", {.YqlNames = {"max"}, .PreprocessorBinding = "boolean_argument"}},
        {"bit_and", {.YqlNames = {"bit_and"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
        {"bit_or", {.YqlNames = {"bit_or"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
        {"bit_xor", {.YqlNames = {"bit_xor"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
    };

    const THashMap<TString, TFunction> Functions_ = {
        {"array", {.BindingName = "", .MinArgs = 0, .MaxArgs = Max<ui32>()}},
        {"get", {.BindingName = "get", .MinArgs = 2, .MaxArgs = 2}},
        {"element_at", {.BindingName = "element_at", .MinArgs = 2, .MaxArgs = 2}},
        {"try_element_at", {.BindingName = "try_element_at", .MinArgs = 2, .MaxArgs = 2}},
        {"array_transform", {.BindingName = "array_transform", .MinArgs = 2, .MaxArgs = 2}},
        {"array_transform_indexed", {.BindingName = "array_transform_indexed", .MinArgs = 2, .MaxArgs = 2}},
        {"array_filter", {.BindingName = "array_filter", .MinArgs = 2, .MaxArgs = 2}},
        {"array_filter_indexed", {.BindingName = "array_filter_indexed", .MinArgs = 2, .MaxArgs = 2}},
        {"array_exists", {.BindingName = "array_exists", .MinArgs = 2, .MaxArgs = 2}},
        {"array_forall", {.BindingName = "array_forall", .MinArgs = 2, .MaxArgs = 2}},
        {"transform", {.BindingName = "array_transform", .MinArgs = 2, .MaxArgs = 2}},
        {"filter", {.BindingName = "array_filter", .MinArgs = 2, .MaxArgs = 2}},
        {"exists", {.BindingName = "array_exists", .MinArgs = 2, .MaxArgs = 2}},
        {"forall", {.BindingName = "array_forall", .MinArgs = 2, .MaxArgs = 2}},
        {"count", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"min", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"max", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"first", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true}},
        {"last", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true}},
        {"any_value", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true}},
        {"avg", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"sum", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"mean", {.BindingName = "avg", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"count_if", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"bool_and", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"bool_or", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"every", {.BindingName = "bool_and", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"bit_and", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"bit_or", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"bit_xor", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true}},
        {"concat", {.BindingName = "", .MinArgs = 2, .MaxArgs = Max<ui32>()}},
        {"raise_error", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1}},
        {"nullif", {.BindingName = "nullif", .MinArgs = 2, .MaxArgs = 2}},
        {"nullifzero", {.BindingName = "nullifzero", .MinArgs = 1, .MaxArgs = 1}},
        {"equal_null", {.BindingName = "equal_null", .MinArgs = 2, .MaxArgs = 2}},
        {"isnull", {.BindingName = "isnull", .MinArgs = 1, .MaxArgs = 1}},
        {"isnotnull", {.BindingName = "isnotnull", .MinArgs = 1, .MaxArgs = 1}},
        {"ifnull", {.BindingName = "ifnull", .MinArgs = 2, .MaxArgs = 2}},
        {"coalesce", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2}},
        {"between", {.BindingName = "between", .MinArgs = 3, .MaxArgs = 3}},
        {"if", {.BindingName = "if", .MinArgs = 3, .MaxArgs = 3}},
        {"nvl", {.BindingName = "ifnull", .MinArgs = 2, .MaxArgs = 2}}, // ifnull
        {"nvl2", {.BindingName = "nvl2", .MinArgs = 3, .MaxArgs = 3}},
        {"startswith", {.BindingName = "startswith", .MinArgs = 2, .MaxArgs = 2}},
        {"endswith", {.BindingName = "endswith", .MinArgs = 2, .MaxArgs = 2}},
        {"contains", {.BindingName = "contains", .MinArgs = 2, .MaxArgs = 2}},
        {"instr", {.BindingName = "instr", .MinArgs = 2, .MaxArgs = 2}},
        {"locate", {.BindingName = "locate", .MinArgs = 2, .MaxArgs = 3}},
        {"position", {.BindingName = "locate", .MinArgs = 2, .MaxArgs = 3}}, // locate
        {"levenshtein", {.BindingName = "levenshtein", .MinArgs = 2, .MaxArgs = 3}},
        {"base64", {.BindingName = "base64", .MinArgs = 1, .MaxArgs = 1}},
        {"hex", {.BindingName = "hex", .MinArgs = 1, .MaxArgs = 1}},
        {"bin", {.BindingName = "bin", .MinArgs = 1, .MaxArgs = 1}},
        {"chr", {.BindingName = "chr", .MinArgs = 1, .MaxArgs = 1}},
        {"char", {.BindingName = "chr", .MinArgs = 1, .MaxArgs = 1}}, // chr
        {"unhex", {.BindingName = "unhex", .MinArgs = 1, .MaxArgs = 1}},
        {"md5", {.BindingName = "md5", .MinArgs = 1, .MaxArgs = 1}},
        {"crc32", {.BindingName = "crc32", .MinArgs = 1, .MaxArgs = 1}},
        {"sha1", {.BindingName = "sha1", .MinArgs = 1, .MaxArgs = 1}},
        {"sha", {.BindingName = "sha1", .MinArgs = 1, .MaxArgs = 1}}, // sha1
        {"sha2", {.BindingName = "sha2", .MinArgs = 2, .MaxArgs = 2}},
        {"unbase64", {.BindingName = "unbase64", .MinArgs = 1, .MaxArgs = 1}},
        {"quote", {.BindingName = "quote", .MinArgs = 1, .MaxArgs = 1}},
        {"soundex", {.BindingName = "soundex", .MinArgs = 1, .MaxArgs = 1}},
        {"overlay", {.BindingName = "overlay", .MinArgs = 4, .MaxArgs = 4}},
        {"reverse", {.BindingName = "reverse", .MinArgs = 1, .MaxArgs = 1}},
        {"substring", {.BindingName = "substring", .MinArgs = 2, .MaxArgs = 3}},
        {"left", {.BindingName = "left", .MinArgs = 2, .MaxArgs = 2}},
        {"right", {.BindingName = "right", .MinArgs = 2, .MaxArgs = 2}},
        {"substr", {.BindingName = "substring", .MinArgs = 2, .MaxArgs = 3}}, // substring
        {"lpad", {.BindingName = "lpad", .MinArgs = 2, .MaxArgs = 3}},
        {"rpad", {.BindingName = "rpad", .MinArgs = 2, .MaxArgs = 3}},
        {"replace", {.BindingName = "replace", .MinArgs = 2, .MaxArgs = 3}},
        {"translate", {.BindingName = "translate", .MinArgs = 3, .MaxArgs = 3}},
        {"trim", {.BindingName = "trim", .MinArgs = 1, .MaxArgs = 2}},
        {"btrim", {.BindingName = "btrim", .MinArgs = 1, .MaxArgs = 2}},
        {"ltrim", {.BindingName = "ltrim", .MinArgs = 1, .MaxArgs = 2}},
        {"rtrim", {.BindingName = "rtrim", .MinArgs = 1, .MaxArgs = 2}},
        {"repeat", {.BindingName = "repeat", .MinArgs = 2, .MaxArgs = 2}},
        {"space", {.BindingName = "space", .MinArgs = 1, .MaxArgs = 1}},
        {"split_part", {.BindingName = "split_part", .MinArgs = 3, .MaxArgs = 3}},
        {"find_in_set", {.BindingName = "find_in_set", .MinArgs = 2, .MaxArgs = 2}},
        {"lower", {.BindingName = "lower", .MinArgs = 1, .MaxArgs = 1}},
        {"lcase", {.BindingName = "lower", .MinArgs = 1, .MaxArgs = 1}}, // lower
        {"upper", {.BindingName = "upper", .MinArgs = 1, .MaxArgs = 1}},
        {"ucase", {.BindingName = "upper", .MinArgs = 1, .MaxArgs = 1}}, // upper
        {"length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1}},
        {"len", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1}},              // length
        {"char_length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1}},      // length
        {"character_length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1}}, // length
        {"octet_length", {.BindingName = "octet_length", .MinArgs = 1, .MaxArgs = 1}},
        {"bit_length", {.BindingName = "bit_length", .MinArgs = 1, .MaxArgs = 1}},
        {"abs", {.BindingName = "abs", .MinArgs = 1, .MaxArgs = 1}},
        {"isnan", {.BindingName = "isnan", .MinArgs = 1, .MaxArgs = 1}},
        {"is_valid_utf8", {.BindingName = "is_valid_utf8", .MinArgs = 1, .MaxArgs = 1}},
        {"try_validate_utf8", {.BindingName = "try_validate_utf8", .MinArgs = 1, .MaxArgs = 1}},
        {"validate_utf8", {.BindingName = "validate_utf8", .MinArgs = 1, .MaxArgs = 1}},
        {"nanvl", {.BindingName = "nanvl", .MinArgs = 2, .MaxArgs = 2}},
        {"shiftleft", {.BindingName = "shiftleft", .MinArgs = 2, .MaxArgs = 2}},
        {"shiftright", {.BindingName = "shiftright", .MinArgs = 2, .MaxArgs = 2}},
        {"shiftrightunsigned", {.BindingName = "shiftrightunsigned", .MinArgs = 2, .MaxArgs = 2}},
        {"bit_count", {.BindingName = "bit_count", .MinArgs = 1, .MaxArgs = 1}},
        {"bit_get", {.BindingName = "bit_get", .MinArgs = 2, .MaxArgs = 2}},
        {"getbit", {.BindingName = "bit_get", .MinArgs = 2, .MaxArgs = 2}}, // bit_get
        {"factorial", {.BindingName = "factorial", .MinArgs = 1, .MaxArgs = 1}},
        {"positive", {.BindingName = "positive", .MinArgs = 1, .MaxArgs = 1}},
        {"negative", {.BindingName = "negative", .MinArgs = 1, .MaxArgs = 1}},
        {"try_add", {.BindingName = "try_add", .MinArgs = 2, .MaxArgs = 2}},
        {"try_subtract", {.BindingName = "try_subtract", .MinArgs = 2, .MaxArgs = 2}},
        {"try_multiply", {.BindingName = "try_multiply", .MinArgs = 2, .MaxArgs = 2}},
        {"try_divide", {.BindingName = "try_divide", .MinArgs = 2, .MaxArgs = 2}},
        {"try_mod", {.BindingName = "try_mod", .MinArgs = 2, .MaxArgs = 2}},
        {"mod", {.BindingName = "mod", .MinArgs = 2, .MaxArgs = 2}},
        {"div", {.BindingName = "div", .MinArgs = 2, .MaxArgs = 2}},
        {"sqrt", {.BindingName = "sqrt", .MinArgs = 1, .MaxArgs = 1}},
        {"ceil", {.BindingName = "ceil", .MinArgs = 1, .MaxArgs = 1}},
        {"ceiling", {.BindingName = "ceil", .MinArgs = 1, .MaxArgs = 1}}, // ceil
        {"floor", {.BindingName = "floor", .MinArgs = 1, .MaxArgs = 1}},
        {"round", {.BindingName = "round", .MinArgs = 1, .MaxArgs = 2}},
        {"cbrt", {.BindingName = "cbrt", .MinArgs = 1, .MaxArgs = 1}},
        {"cot", {.BindingName = "cot", .MinArgs = 1, .MaxArgs = 1}},
        {"sec", {.BindingName = "sec", .MinArgs = 1, .MaxArgs = 1}},
        {"csc", {.BindingName = "csc", .MinArgs = 1, .MaxArgs = 1}},
        {"acos", {.BindingName = "acos", .MinArgs = 1, .MaxArgs = 1}},
        {"acosh", {.BindingName = "acosh", .MinArgs = 1, .MaxArgs = 1}},
        {"asin", {.BindingName = "asin", .MinArgs = 1, .MaxArgs = 1}},
        {"atan", {.BindingName = "atan", .MinArgs = 1, .MaxArgs = 1}},
        {"cosh", {.BindingName = "cosh", .MinArgs = 1, .MaxArgs = 1}},
        {"sinh", {.BindingName = "sinh", .MinArgs = 1, .MaxArgs = 1}},
        {"tanh", {.BindingName = "tanh", .MinArgs = 1, .MaxArgs = 1}},
        {"sin", {.BindingName = "sin", .MinArgs = 1, .MaxArgs = 1}},
        {"cos", {.BindingName = "cos", .MinArgs = 1, .MaxArgs = 1}},
        {"tan", {.BindingName = "tan", .MinArgs = 1, .MaxArgs = 1}},
        {"exp", {.BindingName = "exp", .MinArgs = 1, .MaxArgs = 1}},
        {"expm1", {.BindingName = "expm1", .MinArgs = 1, .MaxArgs = 1}},
        {"e", {.BindingName = "e", .MinArgs = 0, .MaxArgs = 0}},
        {"pi", {.BindingName = "pi", .MinArgs = 0, .MaxArgs = 0}},
        {"current_date", {.BindingName = "current_date", .MinArgs = 0, .MaxArgs = 0}},
        {"current_user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0}},
        {"user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0}},
        {"session_user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0}},
        {"current_timestamp", {.BindingName = "current_timestamp", .MinArgs = 0, .MaxArgs = 0}},
        {"year", {.BindingName = "year", .MinArgs = 1, .MaxArgs = 1}},
        {"quarter", {.BindingName = "quarter", .MinArgs = 1, .MaxArgs = 1}},
        {"month", {.BindingName = "month", .MinArgs = 1, .MaxArgs = 1}},
        {"day", {.BindingName = "dayofmonth", .MinArgs = 1, .MaxArgs = 1}},
        {"dayofmonth", {.BindingName = "dayofmonth", .MinArgs = 1, .MaxArgs = 1}},
        {"dayofyear", {.BindingName = "dayofyear", .MinArgs = 1, .MaxArgs = 1}},
        {"dayofweek", {.BindingName = "dayofweek", .MinArgs = 1, .MaxArgs = 1}},
        {"weekday", {.BindingName = "weekday", .MinArgs = 1, .MaxArgs = 1}},
        {"weekofyear", {.BindingName = "weekofyear", .MinArgs = 1, .MaxArgs = 1}},
        {"hour", {.BindingName = "hour", .MinArgs = 1, .MaxArgs = 1}},
        {"minute", {.BindingName = "minute", .MinArgs = 1, .MaxArgs = 1}},
        {"second", {.BindingName = "second", .MinArgs = 1, .MaxArgs = 1}},
        {"log1p", {.BindingName = "log1p", .MinArgs = 1, .MaxArgs = 1}},
        {"log", {.BindingName = "log", .MinArgs = 1, .MaxArgs = 2}},
        {"ln", {.BindingName = "ln", .MinArgs = 1, .MaxArgs = 1}}, // log
        {"log10", {.BindingName = "log10", .MinArgs = 1, .MaxArgs = 1}},
        {"log2", {.BindingName = "log2", .MinArgs = 1, .MaxArgs = 1}},
        {"asinh", {.BindingName = "asinh", .MinArgs = 1, .MaxArgs = 1}},
        {"atanh", {.BindingName = "atanh", .MinArgs = 1, .MaxArgs = 1}},
        {"rint", {.BindingName = "rint", .MinArgs = 1, .MaxArgs = 1}},
        {"sign", {.BindingName = "sign", .MinArgs = 1, .MaxArgs = 1}},
        {"signum", {.BindingName = "sign", .MinArgs = 1, .MaxArgs = 1}}, // sign
        {"degrees", {.BindingName = "degrees", .MinArgs = 1, .MaxArgs = 1}},
        {"radians", {.BindingName = "radians", .MinArgs = 1, .MaxArgs = 1}},
        {"atan2", {.BindingName = "atan2", .MinArgs = 2, .MaxArgs = 2}},
        {"hypot", {.BindingName = "hypot", .MinArgs = 2, .MaxArgs = 2}},
        {"pow", {.BindingName = "pow", .MinArgs = 2, .MaxArgs = 2}},
        {"power", {.BindingName = "pow", .MinArgs = 2, .MaxArgs = 2}}, // pow
        {"pmod", {.BindingName = "pmod", .MinArgs = 2, .MaxArgs = 2}},
    };
};

} // namespace

const TFunction* FindFunction(const TString& name) {
    return Singleton<TFunctionRegistry>()->Find(name);
}

const TAggregateFunction& GetAggregateFunction(TStringBuf name) {
    return Singleton<TFunctionRegistry>()->GetAggregate(name);
}

TString TFunction::GetBindingName(ui32 argumentCount) const {
    TString bindingName = BindingName;
    if (MinArgs != MaxArgs) {
        bindingName += '_';
        bindingName += ToString(argumentCount);
    }
    return bindingName;
}

void EnumerateFunctions(const std::function<void(const TString& name, const TFunction& function)>& callback) {
    Singleton<TFunctionRegistry>()->Enumerate(callback);
}

} // namespace NYql::NSpark
