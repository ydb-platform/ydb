#pragma once

#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <optional>

namespace NActors::NV2SessionTest {

    // Both the proxy and its session can contribute rows to the same page.
    inline TVector<TString> GetRowValues(const TString& page, TStringBuf name) {
        const TString start = TStringBuilder() << "<tr><td>" << name << "</td><td>";
        TVector<TString> values;
        size_t pos = page.find(start);
        while (pos != TString::npos) {
            pos += start.size();
            const size_t end = page.find('<', pos);
            if (end == TString::npos) {
                break;
            }
            values.push_back(page.substr(pos, end - pos));
            pos = page.find(start, end);
        }
        return values;
    }

    inline std::optional<ui64> GetSessionRow(const TString& page, TStringBuf name) {
        const auto values = GetRowValues(page, name);
        ui64 value;
        if (values.empty() || !TryFromString(values.front(), value)) {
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
        const auto ids = GetRowValues(page, "SessionID");
        const auto mainLogical = GetSessionRow(page, "MainLogicalSent");
        const auto mainWire = GetSessionRow(page, "MainWireSent");
        const auto xdcLogical = GetSessionRow(page, "XdcLogicalSent");
        const auto xdcWire = GetSessionRow(page, "XdcWireSent");
        if (ids.size() != 1 || ids.front().empty() || !mainLogical || !mainWire || !xdcLogical || !xdcWire) {
            return std::nullopt;
        }
        return TWireSnapshot{ids.front(), *mainLogical, *mainWire, *xdcLogical, *xdcWire};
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
