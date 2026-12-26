#include "tokenizer.h"

#include <yt/yt/core/misc/error.h>

namespace NYT::NYPath {

////////////////////////////////////////////////////////////////////////////////

namespace {

[[noreturn]] void ThrowMalformedEscapeSequence(TStringBuf context)
{
    THROW_ERROR_EXCEPTION("Malformed escape sequence %Qv in YPath",
        context);
}

int ParseHexDigit(char ch, TStringBuf context)
{
    if (ch >= '0' && ch <= '9') {
        return ch - '0';
    }

    if (ch >= 'a' && ch <= 'f') {
        return ch - 'a' + 10;
    }

    if (ch >= 'A' && ch <= 'F') {
        return ch - 'A' + 10;
    }

    ThrowMalformedEscapeSequence(context);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <bool StoreLiteralValues>
TBasicTokenizer<StoreLiteralValues>::TBasicTokenizer(TYPathBuf path)
{
    Reset(path);
}

template <bool StoreLiteralValues>
void TBasicTokenizer<StoreLiteralValues>::Reset(TYPathBuf path)
{
    Path_ = path;
    Type_ = ETokenType::StartOfStream;
    PreviousType_ = ETokenType::StartOfStream;
    Token_ = TStringBuf();
    Input_ = Path_;

    if constexpr (StoreLiteralValues) {
        LiteralValue_.clear();
        LiteralValue_.reserve(Path_.length());
    }
}

template <bool StoreLiteralValues>
ETokenType TBasicTokenizer<StoreLiteralValues>::Advance()
{
    // Replace Input_ with suffix.
    Input_ = TStringBuf(Input_.begin() + Token_.length(), Input_.end());
    if constexpr (StoreLiteralValues) {
        LiteralValue_.clear();
    }

    // Check for EndOfStream.
    const char* current = Input_.begin();
    if (current == Input_.end()) {
        SetType(ETokenType::EndOfStream);
        Token_ = TStringBuf();
        return Type_;
    }

    SetType(ETokenType::Literal);
    bool proceed = true;
    while (proceed && current != Input_.end()) {
        switch (*current) {
            case '[':
            case '{':
                if (current == Input_.begin()) {
                    SetType(ETokenType::Range);
                    current = Input_.end();
                }
                proceed = false;
                break;

            case '/':
            case '@':
            case '&':
            case '*':
                if (current == Input_.begin()) {
                    Token_ = TStringBuf(current, current + 1);
                    switch (*current) {
                        case '/': SetType(ETokenType::Slash);     break;
                        case '@': SetType(ETokenType::At);        break;
                        case '&': SetType(ETokenType::Ampersand); break;
                        case '*': SetType(ETokenType::Asterisk);  break;
                        default:  YT_ABORT();
                    }
                    return Type_;
                }
                proceed = false;
                break;

            case '\\':
                current = AdvanceEscaped(current);
                break;

            default:
                if constexpr (StoreLiteralValues) {
                    LiteralValue_.push_back(*current);
                }
                ++current;
                break;
        }
    }

    Token_ = TStringBuf(Input_.begin(), current);
    return Type_;
}

template <bool StoreLiteralValues>
void TBasicTokenizer<StoreLiteralValues>::SetType(ETokenType type)
{
    PreviousType_ = Type_;
    Type_ = type;
}

template <bool StoreLiteralValues>
const char* TBasicTokenizer<StoreLiteralValues>::AdvanceEscaped(const char* current)
{
    YT_ASSERT(*current == '\\');
    ++current;
    if (current == Input_.end()) {
        THROW_ERROR_EXCEPTION("Unexpected end-of-string in YPath while parsing escape sequence");
    }

    char value;
    if (IsSpecialCharacter(*current)) {
        value = *current++;
    } else if (*current == 'x') {
        if (Input_.end() - current < 3) {
            ThrowMalformedEscapeSequence(TStringBuf(current - 1, Input_.end()));
        }
        TStringBuf context(current - 1, current + 3);
        int hi = ParseHexDigit(current[1], context);
        int lo = ParseHexDigit(current[2], context);
        value = static_cast<char>((hi << 4) + lo);
        current = context.end();
    } else {
        ThrowMalformedEscapeSequence(TStringBuf(current - 1, current + 1));
    }

    if constexpr (StoreLiteralValues) {
        LiteralValue_.push_back(value);
    }
    return current;
}

template <bool StoreLiteralValues>
void TBasicTokenizer<StoreLiteralValues>::Expect(ETokenType expectedType, TSourceLocation location) const
{
    if (expectedType == Type_) {
        return;
    }

    // NB: The guard is not free; keep it off the success path.
    auto guard = MakeSourceLocationErrorCodicil(location);
    if (Type_ == ETokenType::EndOfStream) {
        if (PreviousType_ == ETokenType::Slash) {
            THROW_ERROR_EXCEPTION("Expected %Qlv in YPath but found end-of-string; please note that YPath cannot "
                "normally end with \"/\"",
                expectedType);
        } else {
            THROW_ERROR_EXCEPTION("Expected %Qlv in YPath but found end-of-string",
                expectedType);
        }
    } else {
        THROW_ERROR_EXCEPTION("Expected %Qlv in YPath but found %Qlv token %Qv",
            expectedType,
            Type_,
            Token_);
    }
}

template <bool StoreLiteralValues>
void TBasicTokenizer<StoreLiteralValues>::ExpectListIndex(TSourceLocation location) const
    requires StoreLiteralValues
{
    Expect(NYPath::ETokenType::Literal, location);

    i64 index;
    const auto& token = GetLiteralValue();
    if (!IsSpecialListKey(token) && !TryFromString(token, index)) {
        auto guard = MakeSourceLocationErrorCodicil(location);
        THROW_ERROR_EXCEPTION("Expected special list key or integer for repeated field index, %Qv found", token)
            .With("ypath", GetPrefixPlusToken());
    }
}

template <bool StoreLiteralValues>
bool TBasicTokenizer<StoreLiteralValues>::Skip(ETokenType expectedType)
{
    if (Type_ == expectedType) {
        Advance();
        return true;
    }

    return false;
}

template <bool StoreLiteralValues>
void TBasicTokenizer<StoreLiteralValues>::ThrowUnexpected(TSourceLocation location) const
{
    auto guard = MakeSourceLocationErrorCodicil(location);

    if (Type_ == ETokenType::EndOfStream) {
        if (PreviousType_ == ETokenType::Slash) {
            THROW_ERROR_EXCEPTION("Unexpected end-of-string in YPath; "
                "please note that YPath cannot normally end with \"/\"");
        } else {
            THROW_ERROR_EXCEPTION("Unexpected end-of-string in YPath");
        }
    } else {
        THROW_ERROR_EXCEPTION("Unexpected %Qlv token %Qv in YPath",
            Type_,
            Token_);
    }
}

template <bool StoreLiteralValues>
ETokenType TBasicTokenizer<StoreLiteralValues>::GetType() const
{
    return Type_;
}

template <bool StoreLiteralValues>
ETokenType TBasicTokenizer<StoreLiteralValues>::GetPreviousType() const
{
    return PreviousType_;
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetToken() const
{
    return Token_;
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetPrefix() const
{
    return TStringBuf(Path_.begin(), Input_.begin());
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetPrefixPlusToken() const
{
    return TStringBuf(Path_.begin(), Input_.begin() + Token_.length());
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetSuffix() const
{
    return TStringBuf(Input_.begin() + Token_.length(), Input_.end());
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetInput() const
{
    return Input_;
}

template <bool StoreLiteralValues>
TStringBuf TBasicTokenizer<StoreLiteralValues>::GetPath() const
{
    return Path_;
}

template <bool StoreLiteralValues>
const std::string& TBasicTokenizer<StoreLiteralValues>::GetLiteralValue() const
    requires StoreLiteralValues
{
    return LiteralValue_;
}

////////////////////////////////////////////////////////////////////////////////

template <bool StoreLiteralValues>
TBasicTokenizer<StoreLiteralValues>::TCheckpoint::TCheckpoint(TBasicTokenizer& tokenizer)
    : Tokenizer_(tokenizer)
    , Path_(tokenizer.Path_)
    , Type_(tokenizer.Type_)
    , PreviousType_(tokenizer.PreviousType_)
    , Token_(tokenizer.Token_)
    , Input_(tokenizer.Input_)
{ }

template <bool StoreLiteralValues>
TBasicTokenizer<StoreLiteralValues>::TCheckpoint::~TCheckpoint()
{
    Tokenizer_.Path_ = Path_;
    Tokenizer_.Type_ = Type_;
    Tokenizer_.PreviousType_ = PreviousType_;
    Tokenizer_.Token_ = Token_;
    Tokenizer_.Input_ = Input_;
    if constexpr (StoreLiteralValues) {
        Tokenizer_.LiteralValue_.clear();
    }
}

////////////////////////////////////////////////////////////////////////////////

template class TBasicTokenizer<true>;
template class TBasicTokenizer<false>;

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

bool HasPrefix(TYPathBuf fullPath, TYPathBuf prefixPath)
{
    TTokenizerWithoutLiteralValues fullTokenizer(fullPath);
    TTokenizerWithoutLiteralValues prefixTokenizer(prefixPath);

    while (true) {
        if (prefixTokenizer.Advance() == ETokenType::EndOfStream) {
            return true;
        }

        if (fullTokenizer.Advance() == ETokenType::EndOfStream) {
            return false;
        }

        if (prefixTokenizer.GetToken() != fullTokenizer.GetToken()) {
            return false;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYPath
