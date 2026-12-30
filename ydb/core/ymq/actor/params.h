#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>

#include <util/generic/maybe.h>

#include <optional>

namespace NKikimr::NSQS {

class TExecutorBuilder;

class TParameters {
public:
    explicit TParameters(TExecutorBuilder* parent = nullptr)
        : Parent(parent)
    {
    }

    TExecutorBuilder& ParentBuilder() {
        Y_ABORT_UNLESS(Parent);
        return *Parent;
    }

    TParameters& Bool(const TString& name, const bool value) {
        Builder_.AddParam(ParamName(name)).Bool(value).Build();
        return *this;
    }

    TParameters& String(const TString& name, const TString& value) {
        Builder_.AddParam(ParamName(name)).String(value).Build();
        return *this;
    }

    TParameters& Uint64(const TString& name, ui64 value) {
        Builder_.AddParam(ParamName(name)).Uint64(value).Build();
        return *this;
    }

    TParameters& Uint32(const TString& name, ui32 value) {
        Builder_.AddParam(ParamName(name)).Uint32(value).Build();
        return *this;
    }

    TParameters& OptionalBool(const TString& name, const TMaybe<bool>& value) {
        Builder_.AddParam(ParamName(name)).OptionalBool(value ? std::optional<bool>(*value) : std::nullopt).Build();
        return *this;
    }

    TParameters& OptionalUint64(const TString& name, const TMaybe<ui64>& value) {
        Builder_.AddParam(ParamName(name)).OptionalUint64(value ? std::optional<ui64>(*value) : std::nullopt).Build();
        return *this;
    }

    TParameters& Utf8(const TString& name, const TString& value) {
        Builder_.AddParam(ParamName(name)).Utf8(value).Build();
        return *this;
    }

    TParameters& OptionalUtf8(const TString& name, const TMaybe<TString>& value) {
        Builder_.AddParam(ParamName(name)).OptionalUtf8(value ? std::optional<std::string>(*value) : std::nullopt).Build();
        return *this;
    }

    NYdb::TParams Build() {
        return Builder_.Build();
    }

private:
    static std::string ParamName(const TString& name) {
        if (!name.empty() && name[0] == '$') {
            return std::string(name);
        }
        return std::string("$") + std::string(name);
    }

private:
    NYdb::TParamsBuilder Builder_;
    TExecutorBuilder* Parent = nullptr;
};

} // namespace NKikimr::NSQS
