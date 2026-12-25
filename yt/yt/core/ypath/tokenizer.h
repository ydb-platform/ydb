#pragma once

#include "token.h"

#include <type_traits>
#include <variant>

namespace NYT::NYPath {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <bool StoreLiteralValues>
class TBasicTokenizer
{
public:
    explicit TBasicTokenizer(TYPathBuf path = {});

    TBasicTokenizer(const TBasicTokenizer&) = delete;
    TBasicTokenizer& operator=(const TBasicTokenizer&) = delete;

    TBasicTokenizer(TBasicTokenizer&&) noexcept = default;
    TBasicTokenizer& operator=(TBasicTokenizer&&) noexcept = default;

    void Reset(TYPathBuf path);

    ETokenType Advance();

    ETokenType GetType() const;
    ETokenType GetPreviousType() const;
    TStringBuf GetToken() const;
    TYPathBuf GetPrefix() const;
    TYPathBuf GetPrefixPlusToken() const;
    TStringBuf GetSuffix() const;
    TStringBuf GetInput() const;
    TYPathBuf GetPath() const;
    const std::string& GetLiteralValue() const
        requires StoreLiteralValues;

    void Expect(ETokenType expectedType, TSourceLocation location = YT_CURRENT_SOURCE_LOCATION) const;
    void ExpectListIndex(TSourceLocation location = YT_CURRENT_SOURCE_LOCATION) const
        requires StoreLiteralValues;
    bool Skip(ETokenType expectedType);
    [[noreturn]] void ThrowUnexpected(TSourceLocation location = YT_CURRENT_SOURCE_LOCATION) const;

    // For iterations. Restores tokenizer to current state on destruction.
    // Does not restore LiteralValue_.
    class TCheckpoint
    {
    public:
        explicit TCheckpoint(TBasicTokenizer& tokenizer);
        ~TCheckpoint();

    private:
        TBasicTokenizer& Tokenizer_;
        TYPathBuf Path_;
        ETokenType Type_;
        ETokenType PreviousType_;
        TStringBuf Token_;
        TStringBuf Input_;
    };

private:
    TYPathBuf Path_;
    ETokenType Type_;
    ETokenType PreviousType_;
    TStringBuf Token_;
    TStringBuf Input_;
    Y_NO_UNIQUE_ADDRESS std::conditional_t<StoreLiteralValues, std::string, std::monostate> LiteralValue_;

    void SetType(ETokenType type);
    const char* AdvanceEscaped(const char* current);
};

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

bool HasPrefix(TYPathBuf fullPath, TYPathBuf prefixPath);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYPath
