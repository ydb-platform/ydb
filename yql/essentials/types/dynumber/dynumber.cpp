#include "dynumber.h"

#include <util/string/cast.h>
#include <util/string/builder.h>
#include <array>

namespace NKikimr::NDyNumber {

namespace {
constexpr size_t MaxPrecision = 38;
constexpr i64 MinPower = -129;
constexpr i64 MaxPower = 126;

struct TNormalizedNumber {
    bool Negative = false;
    i64 Power = 0;
    std::array<char, MaxPrecision> Digits{};
    size_t Precision = 0;

    bool ParseMantissa(TStringBuf mantissa) {
        bool afterDot = false;
        size_t digitCount = 0;
        for (char digit : mantissa) {
            if (digit == '.' && !afterDot) {
                afterDot = true;
                continue;
            }
            if (digit < '0' || digit > '9') {
                return false;
            }
            if (digit == '0' && !digitCount) {
                Power -= afterDot;
                continue;
            }
            Power += !afterDot;
            ++digitCount;
            // Zeros only contribute to precision once followed by a nonzero digit.
            if (digit != '0') {
                if (digitCount > MaxPrecision) {
                    return false;
                }
                Digits[digitCount - 1] = digit - '0';
                Precision = digitCount;
            }
        }
        return true;
    }
};

TMaybe<TNormalizedNumber> NormalizeDyNumber(TStringBuf str) {
    TNormalizedNumber number;
    number.Negative = str.SkipPrefix("-");
    if (!number.Negative) {
        str.SkipPrefix("+");
    }
    if (str.empty()) {
        return Nothing();
    }

    i64 exponent = 0;
    const auto separator = str.find_first_of("eE");
    if (separator != TStringBuf::npos && !TryFromString(str.SubStr(separator + 1), exponent)) {
        return Nothing();
    }
    if (!number.ParseMantissa(str.SubStr(0, separator))) {
        return Nothing();
    }
    if (number.Precision) {
        // Check before adding so even extreme exponents cannot overflow.
        if (exponent < MinPower - number.Power || exponent > MaxPower - number.Power) {
            return Nothing();
        }
        number.Power += exponent;
    }
    return number;
}
} // namespace

bool IsValidDyNumber(TStringBuf buffer) {
    const auto size = buffer.size();
    if (!size) {
        return false;
    }
    switch (const auto data = buffer.data(); *data) {
        case '\x00':
            if (size < 2U || size > 21U) {
                return false;
            }
            for (auto i = 2U; i < size; ++i) {
                if ((data[i] & '\x0F') < '\x06' || ((data[i] >> '\x04') & '\x0F') < '\x06') {
                    return false;
                }
            }
            break;
        case '\x01':
            return 1U == size;
        case '\x02':
            if (size < 2U || size > 21U) {
                return false;
            }
            for (auto i = 2U; i < size; ++i) {
                if ((data[i] & '\x0F') > '\x09' || ((data[i] >> '\x04') & '\x0F') > '\x09') {
                    return false;
                }
            }
            break;
        default:
            return false;
    }
    return true;
}

bool IsValidDyNumberString(TStringBuf str) {
    return NormalizeDyNumber(str).Defined();
}

TMaybe<TString> ParseDyNumberString(TStringBuf str) {
    const auto number = NormalizeDyNumber(str);
    if (!number) {
        return Nothing();
    }
    if (!number->Precision) {
        return "\x01";
    }
    const auto effectivePower = number->Power;
    const bool neg = number->Negative;
    // The zero-initialized array provides the padding nibble for odd precision.
    const auto& data = number->Digits;
    TString result;
    result.reserve(2U + (number->Precision + 1) / 2);
    if (neg) {
        result.append('\x00');
        result.append(char(126 - effectivePower));
        for (auto i = 0U; i < number->Precision; i += 2U) {
            result.append((('\x0F' - data[i]) << '\x04') | ('\x0F' - data[i + 1]));
        }
    } else {
        result.append('\x02');
        result.append(char(effectivePower + 129));
        for (auto i = 0U; i < number->Precision; i += 2U) {
            result.append((data[i] << '\x04') | data[i + 1]);
        }
    }

    return result;
}

TMaybe<TString> DyNumberToString(TStringBuf buffer) {
    TStringBuilder out;
    auto s = buffer.data();
    auto l = buffer.size();
    if (l <= 0U || *s >= '\x03') {
        return Nothing();
    }
    if ('\x01' == *s) {
        if (1U != l) {
            return Nothing();
        }
        out << '0';
        return out;
    }
    const bool negative = !*s++;
    if (negative) {
        out << '-';
    }
    if (0U >= --l) {
        return Nothing();
    }
    auto power = ui8(*s++);
    if (negative) {
        power = '\xFF' - power;
    }
    out << '.';
    const auto digits = negative ? "FEDCBA9876543210" : "0123456789ABCDEF";
    while (--l) {
        const auto c = *s++;
        out << digits[(c >> '\x04') & '\x0F'];
        if (const auto digit = c & '\x0F'; digit != (negative ? '\x0F' : '\x00') || l > 1U) {
            out << digits[digit];
        }
    }
    if (const auto e = power - 129) {
        out << 'e' << e;
    }
    return out;
}

} // namespace NKikimr::NDyNumber
