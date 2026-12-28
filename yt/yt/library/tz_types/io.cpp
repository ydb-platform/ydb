#include "io.h"

#include <library/cpp/type_info/tz/tz.h>

#include <library/cpp/yt/error/error.h>

#include <contrib/libs/cctz/include/cctz/time_zone.h>

#include <util/stream/format.h>

#include <util/generic/singleton.h>

#include <iterator>
#include <optional>
#include <string>
#include <vector>

namespace NYT::NTzTypes {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TTimezones
{
    std::vector<std::optional<cctz::time_zone>> Zones;

    TTimezones()
    {
        auto timezones = NTi::GetTimezones();
        Zones.resize(timezones.size());
        for (int index = 0; index < std::ssize(timezones); ++index) {
            auto name = timezones[index];
            if (name.empty()) {
                continue;
            }

            auto& zone = Zones[index].emplace();
            bool isLoaded = cctz::load_time_zone(std::string(name), &zone);

            THROW_ERROR_EXCEPTION_UNLESS(isLoaded, "Failed to load timezone %Qv",
                name);
        }
    }

    const cctz::time_zone& GetZone(ui16 tzId) const
    {
        THROW_ERROR_EXCEPTION_UNLESS(tzId < Zones.size(), "Invalid timezone ID %v",
            tzId);

        return *Zones[tzId];
    }
};

////////////////////////////////////////////////////////////////////////////////

void WriteDate(IOutputStream& out, i32 year, ui32 month, ui32 day)
{
    out << year << '-' << LeftPad(month, 2, '0') << '-' << LeftPad(day, 2, '0');
}

void WriteTime(IOutputStream& out, ui32 hour, ui32 min, ui32 sec)
{
    out << LeftPad(hour, 2, '0') << ':' << LeftPad(min, 2, '0') << ':' << LeftPad(sec, 2, '0');
}

void WriteUs(IOutputStream& out, ui32 value)
{
    if (value) {
        out << '.';
        out << LeftPad(value, 6, '0');
    }
}

i64 FromCctzYear(i64 value)
{
    if (value <= 0) {
        return value - 1;
    }

    return value;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void WriteTzDate(IOutputStream& out, TTZItem<ui16> date)
{
    const auto& [value, tzId] = date;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    const ui32 seconds = 86400U * value + (86400U - 1U);
    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, converted.year(), converted.month(), converted.day());
    out << ',' << tz.name();
}

void WriteTzDatetime(IOutputStream& out, TTZItem<ui32> datetime)
{
    const auto& [value, tzId] = datetime;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    const ui32 seconds = value;
    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, converted.year(), converted.month(), converted.day());
    out << 'T';
    WriteTime(out, converted.hour(), converted.minute(), converted.second());
    out << ',' << tz.name();
}

void WriteTzTimestamp(IOutputStream& out, TTZItem<ui64> timestamp)
{
    const auto& [value, tzId] = timestamp;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    const ui32 seconds = ui32(value / 1000000U);
    const ui32 frac = ui32(value % 1000000U);
    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, converted.year(), converted.month(), converted.day());
    out << 'T';
    WriteTime(out, converted.hour(), converted.minute(), converted.second());
    WriteUs(out, frac);
    out << ',' << tz.name();
}

void WriteTzDate32(IOutputStream& out, TTZItem<i32> date)
{
    const auto& [value, tzId] = date;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    const i64 seconds = 86400ULL * value + (86400U - 1U);
    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, FromCctzYear(converted.year()), converted.month(), converted.day());
    out << ',' << tz.name();
}

void WriteTzDatetime64(IOutputStream& out, TTZItem<i64> datetime)
{
    const auto& [value, tzId] = datetime;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    const i64 seconds = value;
    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, FromCctzYear(converted.year()), converted.month(), converted.day());
    out << 'T';
    WriteTime(out, converted.hour(), converted.minute(), converted.second());
    out << ',' << tz.name();
}

void WriteTzTimestamp64(IOutputStream& out, TTZItem<i64> timestamp)
{
    const auto& [value, tzId] = timestamp;
    const auto& tz = Singleton<TTimezones>()->GetZone(tzId);
    i64 seconds = value / 1000000U;
    i32 frac = value % 1000000U;
    if (frac < 0) {
        frac += 1000000U;
        seconds -= 1;
    }

    const auto converted = cctz::convert(std::chrono::system_clock::from_time_t(seconds), tz);
    WriteDate(out, FromCctzYear(converted.year()), converted.month(), converted.day());
    out << 'T';
    WriteTime(out, converted.hour(), converted.minute(), converted.second());
    WriteUs(out, frac);
    out << ',' << tz.name();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTzTypes
