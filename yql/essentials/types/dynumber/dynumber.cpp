#include "dynumber.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/yexception.h>
#include <util/string/cast.h>
#include <util/string/builder.h>
#include <util/stream/buffer.h>
#include <util/stream/format.h>

namespace NKikimr::NDyNumber {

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
    if (str.empty()) {
        return false;
    }
    auto s = str.data();
    auto l = str.size();
    const bool neg = '-' == *s;
    if (neg || '+' == *s) {
        ++s;
        --l;
    }
    if (!l) {
        return false;
    }
    bool hasDot = false;
    auto beforeDot = 0U;
    auto nonZeroAfterDot = 0U;
    bool hasNonZeroAfterDot = false;
    auto zeroAfterDot = 0U;
    i16 ePower = 0;
    auto tailZeros = 0U;
    for (auto i = 0U; i < l; ++i) {
        const auto c = s[i];
        const bool isZero = '0' == c;
        if (!hasDot && isZero && !beforeDot) {
            continue;
        }
        if (c == '.') {
            if (hasDot) {
                return false;
            }
            hasDot = true;
            continue;
        }
        if (c == 'e' || c == 'E') {
            if (++i >= l) {
                return false;
            }
            if (!TryFromString(s + i, l - i, ePower)) {
                return false;
            }
            break;
        }
        if (!std::isdigit(c)) {
            return false;
        }
        if (!hasDot) {
            ++beforeDot;
        } else {
            if (!isZero) {
                hasNonZeroAfterDot = true;
            }
            if (hasNonZeroAfterDot) {
                if (isZero) {
                    ++tailZeros;
                } else {
                    nonZeroAfterDot += tailZeros;
                    tailZeros = 0U;
                }
            } else {
                ++zeroAfterDot;
                if (beforeDot) {
                    ++tailZeros;
                }
            }
        }
    }
    auto effectivePower = ePower;
    if (beforeDot) {
        effectivePower += beforeDot;
    } else if (hasNonZeroAfterDot) {
        effectivePower -= zeroAfterDot;
    } else {
        return true;
    }
    if (beforeDot + zeroAfterDot + nonZeroAfterDot > 38U) {
        return false;
    }
    if (effectivePower < -129 || effectivePower > 126) {
        return false;
    }
    return true;
}

TMaybe<TString> ParseDyNumberString(TStringBuf str) {
    if (str.empty()) {
        return Nothing();
    }
    auto s = str.data();
    auto l = str.size();
    const bool neg = '-' == *s;
    if (neg || '+' == *s) {
        ++s;
        --l;
    }
    if (!l) {
        return Nothing();
    }
    bool hasDot = false;
    auto beforeDot = 0U;
    auto nonZeroAfterDot = 0U;
    bool hasNonZeroAfterDot = false;
    auto zeroAfterDot = 0U;
    auto tailZerosBeforeDot = 0U;
    i16 ePower = 0;
    auto tailZeros = 0U;
    TSmallVec<char> data;
    data.reserve(l);
    for (auto i = 0U; i < l; ++i) {
        const auto c = s[i];
        const bool isZero = '0' == c;
        if (!hasDot && isZero && !beforeDot) {
            continue;
        }
        if (c == '.') {
            if (hasDot) {
                return Nothing();
            }
            hasDot = true;
            continue;
        }
        if (c == 'e' || c == 'E') {
            if (++i >= l) {
                return Nothing();
            }
            if (!TryFromString(s + i, l - i, ePower)) {
                return Nothing();
            }
            break;
        }
        if (!std::isdigit(c)) {
            return Nothing();
        }
        if (!hasDot) {
            ++beforeDot;
            if (isZero) {
                ++tailZerosBeforeDot;
            } else {
                for (; tailZerosBeforeDot; --tailZerosBeforeDot) {
                    data.emplace_back('\x00');
                }
                data.emplace_back(c - '0');
            }
        } else {
            if (!isZero) {
                hasNonZeroAfterDot = true;
            }
            if (hasNonZeroAfterDot) {
                if (isZero) {
                    ++tailZeros;
                } else {
                    for (; tailZerosBeforeDot; --tailZerosBeforeDot) {
                        data.emplace_back('\x00');
                    }
                    for (; tailZeros; --tailZeros) {
                        data.emplace_back('\x00');
                        ++nonZeroAfterDot;
                    }
                    data.emplace_back(c - '0');
                }
            } else {
                ++zeroAfterDot;
                if (beforeDot) {
                    ++tailZeros;
                }
            }
        }
    }
    auto effectivePower = ePower;
    if (beforeDot) {
        effectivePower += beforeDot;
    } else if (hasNonZeroAfterDot) {
        effectivePower -= zeroAfterDot;
    } else {
        return "\x01";
    }
    if (beforeDot + zeroAfterDot + nonZeroAfterDot > 38U) {
        return Nothing();
    }
    if (effectivePower < -129 || effectivePower > 126) {
        return Nothing();
    }
    if (data.size() % 2U) {
        data.emplace_back('\x00');
    }

    TString result;
    result.reserve(2U + (data.size() >> 1U));
    if (neg) {
        result.append('\x00');
        result.append(char(126 - effectivePower));
        for (auto i = 0U; i < data.size(); i += 2U) {
            result.append((('\x0F' - data[i]) << '\x04') | ('\x0F' - data[i + 1]));
        }
    } else {
        result.append('\x02');
        result.append(char(effectivePower + 129));
        for (auto i = 0U; i < data.size(); i += 2U) {
            result.append((data[i] << '\x04') | data[i + 1]);
        }
    }

    // Cerr << str << ": " << HexText(TStringBuf{result.c_str(), result.size()}) << Endl;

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

TString DyNumberToDecimalString(TStringBuf bytes) {
    Y_ENSURE(IsValidDyNumber(bytes));
    if (bytes[0] == 1) {
        return "0";
    }
    const bool negative = bytes[0] == 0;
    const ui8 mask = negative ? 0xff : 0;
    TStringBuilder result;
    result << (negative ? "-0" : "0");
    if (bytes.size() > 2) {
        result << '.';
        for (const ui8 byte : bytes.SubStr(2)) {
            const ui8 digits = byte ^ mask;
            result << char('0' + (digits >> 4)) << char('0' + (digits & 15));
        }
    }
    result << 'e' << ((ui8(bytes[1]) ^ mask) - 129);
    return result;
}

TMaybe<TString> DyNumberFromDecimalString(TStringBuf text) {
    if (text == "0") {
        return TString(1, char(1));
    }
    const bool negative = text.SkipPrefix("-");
    if (!text.SkipPrefix("0")) {
        return Nothing();
    }
    TStringBuf digits, exponent;
    if (!text.TrySplit('e', digits, exponent)) {
        return Nothing();
    }
    int power;
    if (!TryFromString(exponent, power) || power < -129 || power > 126) {
        return Nothing();
    }
    if (!digits.empty() && (!digits.SkipPrefix(".") || digits.empty())) {
        return Nothing();
    }
    if (digits.size() > 38 || digits.size() % 2) {
        return Nothing();
    }
    const ui8 mask = negative ? 0xff : 0;
    TString bytes;
    bytes.append(char(negative ? 0 : 2));
    bytes.append(char((power + 129) ^ mask));
    for (size_t i = 0; i < digits.size(); i += 2) {
        const auto high = digits[i] - '0';
        const auto low = digits[i + 1] - '0';
        if (high < 0 || high > 9 || low < 0 || low > 9) {
            return Nothing();
        }
        bytes.append(char(((high << 4) | low) ^ mask));
    }
    return bytes;
}

} // namespace NKikimr::NDyNumber
