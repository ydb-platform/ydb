#pragma once

#include <util/string/builder.h>
#include <util/string/cast.h>

#include <optional>

namespace NActors::NV2SessionTest {

    inline std::optional<TString> GetSessionRowValue(const TString& page, TStringBuf name) {
        const TString start = TStringBuilder() << "<tr><td>" << name << "</td><td>";
        const size_t pos = page.find(start);
        if (pos == TString::npos) {
            return std::nullopt;
        }
        const size_t begin = pos + start.size();
        const size_t end = page.find('<', begin);
        if (end == TString::npos || page.find(start, end) != TString::npos) {
            return std::nullopt;
        }
        return page.substr(begin, end - begin);
    }

    inline std::optional<ui64> GetSessionRow(const TString& page, TStringBuf name) {
        const auto row = GetSessionRowValue(page, name);
        ui64 value;
        if (!row || !TryFromString(*row, value)) {
            return std::nullopt;
        }
        return value;
    }

    struct TWireSnapshot {
        TString SessionId;
        ui64 MainLogical;
        ui64 MainWire;
        ui64 XdcLogical;
        ui64 XdcWire;
    };

    inline std::optional<TWireSnapshot> ParseWireSnapshot(const TString& page) {
        const auto id = GetSessionRowValue(page, "SessionID");
        const auto mainLogical = GetSessionRow(page, "MainLogicalSent");
        const auto mainWire = GetSessionRow(page, "MainWireSent");
        const auto xdcLogical = GetSessionRow(page, "XdcLogicalSent");
        const auto xdcWire = GetSessionRow(page, "XdcWireSent");
        if (!id || id->empty() || !mainLogical || !mainWire || !xdcLogical || !xdcWire) {
            return std::nullopt;
        }
        return TWireSnapshot{*id, *mainLogical, *mainWire, *xdcLogical, *xdcWire};
    }

    inline std::optional<TWireSnapshot> WireDelta(const std::optional<TWireSnapshot>& end,
            const std::optional<TWireSnapshot>& begin) {
        if (!end || !begin || end->SessionId != begin->SessionId) {
            return std::nullopt;
        }
        return TWireSnapshot{end->SessionId, end->MainLogical - begin->MainLogical, end->MainWire - begin->MainWire,
            end->XdcLogical - begin->XdcLogical, end->XdcWire - begin->XdcWire};
    }

} // namespace NActors::NV2SessionTest
