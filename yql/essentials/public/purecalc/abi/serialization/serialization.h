#pragma once

#include <yql/essentials/public/purecalc/interface/interface.h>
#include <yql/essentials/public/purecalc/abi/protos/purecalc.pb.h>
#include <yql/essentials/public/abi_impl/message.h>
#include <yql/essentials/public/abi_impl/enum.h>
#include <yql/essentials/public/purecalc/abi/interface/purecalc.h>

#include <type_traits>

namespace NYql::NPureCalc::NAbi {

using NYql::NAbi::ParseMessage;
using NYql::NAbi::SerializeMessage;

template <typename TEnum>
TEnum DecodeEnum(std::underlying_type_t<TEnum> value) {
    const auto result = static_cast<TEnum>(value);
    Y_ENSURE(NYql::NAbi::IsValidEnum(result), "Unsupported purecalc ABI enum value " << value << "; check for stale ABI resources");
    return result;
}

void EncodeIssue(const TIssue& issue, NIssue::NProto::IssueMessage& message);
TIssue DecodeIssue(const NIssue::NProto::IssueMessage& message);

void Encode(const TProgramFactoryOptions& value, NProto::TOptions& message);
TProgramFactoryOptions Decode(const NProto::TOptions& message);
NProto::TCompile Encode(const TInputSpecBase& input, const TOutputSpecBase& output,
                        TStringBuf query, ETranslationMode mode, ui16 syntaxVersion, ui32 processorMode);

class TInputSpec final: public TInputSpecBase {
public:
    explicit TInputSpec(const NProto::TCompile& message);
    const TVector<NYT::TNode>& GetSchemas() const override;
    bool ProvidesBlocks() const override;

private:
    TVector<NYT::TNode> Schemas_;
    bool ProvidesBlocks_;
};

class TOutputSpec final: public TOutputSpecBase {
public:
    explicit TOutputSpec(const NProto::TCompile& message);
    const NYT::TNode& GetSchema() const override;
    bool AcceptsBlocks() const override;

private:
    NYT::TNode Schema_;
    bool AcceptsBlocks_;
};

} // namespace NYql::NPureCalc::NAbi
