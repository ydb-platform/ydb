#include <yt/yt/library/tz_types/io.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/type_info/tz/tz.h>

#include <library/cpp/yt/string/format.h>
#include <library/cpp/yt/string/stream.h>

#include <initializer_list>
#include <iterator>
#include <string_view>

namespace NYT::NTzTypes {
namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui16 Moscow = 1;
constexpr ui16 LosAngeles = 148;
constexpr ui16 Utc = 588;

template <class T>
struct TCase
{
    TTZItem<T> Value;
    std::string_view Output;
};

template <class T>
using TWriter = void (*)(IOutputStream&, TTZItem<T>);

template <class T>
void TestWriter(TWriter<T> write, std::initializer_list<TCase<T>> cases)
{
    for (const auto& test : cases) {
        TStdStringStream output;
        write(output, test.Value);
        EXPECT_EQ(test.Output, output.Str());
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TTzIOTest, AllTimezones)
{
    auto timezones = NTi::GetTimezones();
    for (int index = 0; index < std::ssize(timezones); ++index) {
        auto name = timezones[index];
        if (name.empty()) {
            continue;
        }

        SCOPED_TRACE(name);

        TStdStringStream output;
        WriteTzDatetime64(output, {0, static_cast<ui16>(index)});
        EXPECT_THAT(output.Str(), ::testing::EndsWith(Format(",%v", name)));
    }
}

TEST(TTzIOTest, UnsignedValues)
{
    TestWriter(WriteTzDate, {
        {
            .Value = {10956, Moscow},
            .Output = "2000-01-01,Europe/Moscow",
        },
    });

    TestWriter(WriteTzDatetime, {
        {
            .Value = {946677723, Moscow},
            .Output = "2000-01-01T01:02:03,Europe/Moscow",
        },
    });

    TestWriter(WriteTzTimestamp, {
        {
            .Value = {946677723456789, Moscow},
            .Output = "2000-01-01T01:02:03.456789,Europe/Moscow",
        },
    });
}

TEST(TTzIOTest, UnsignedBounds)
{
    constexpr ui16 MaxDate = 49'672;
    constexpr ui32 MaxDatetime = 4'291'747'199;
    constexpr ui64 MaxTimestamp = 4'291'747'199'999'999;

    TestWriter(WriteTzDate, {
        {
            .Value = {0, Moscow},
            .Output = "1970-01-02,Europe/Moscow",
        },
        {
            .Value = {0, LosAngeles},
            .Output = "1970-01-01,America/Los_Angeles",
        },
        {
            .Value = {MaxDate - 1, Moscow},
            .Output = "2105-12-31,Europe/Moscow",
        },
        {
            .Value = {MaxDate, LosAngeles},
            .Output = "2105-12-31,America/Los_Angeles",
        },
    });

    TestWriter(WriteTzDatetime, {
        {
            .Value = {0, Moscow},
            .Output = "1970-01-01T03:00:00,Europe/Moscow",
        },
        {
            .Value = {0, LosAngeles},
            .Output = "1969-12-31T16:00:00,America/Los_Angeles",
        },
        {
            .Value = {MaxDatetime, Moscow},
            .Output = "2106-01-01T02:59:59,Europe/Moscow",
        },
        {
            .Value = {MaxDatetime, LosAngeles},
            .Output = "2105-12-31T15:59:59,America/Los_Angeles",
        },
    });

    TestWriter(WriteTzTimestamp, {
        {
            .Value = {0, Moscow},
            .Output = "1970-01-01T03:00:00,Europe/Moscow",
        },
        {
            .Value = {0, LosAngeles},
            .Output = "1969-12-31T16:00:00,America/Los_Angeles",
        },
        {
            .Value = {MaxTimestamp, Moscow},
            .Output = "2106-01-01T02:59:59.999999,Europe/Moscow",
        },
        {
            .Value = {MaxTimestamp, LosAngeles},
            .Output = "2105-12-31T15:59:59.999999,America/Los_Angeles",
        },
    });
}

TEST(TTzIOTest, DaylightSavingTransitions)
{
    TestWriter(WriteTzDatetime, {
        {
            .Value = {1300011300, LosAngeles},
            .Output = "2011-03-13T03:15:00,America/Los_Angeles",
        },
        {
            .Value = {1320567300, LosAngeles},
            .Output = "2011-11-06T01:15:00,America/Los_Angeles",
        },
    });
}

TEST(TTzIOTest, HistoricalMoscowOffset)
{
    TestWriter(WriteTzDate32, {
        {
            .Value = {-25568, Moscow},
            .Output = "1900-01-01,Europe/Moscow",
        },
        {
            .Value = {-25567, Moscow},
            .Output = "1900-01-02,Europe/Moscow",
        },
    });

    TestWriter(WriteTzDatetime64, {
        {
            .Value = {-2208994094, Moscow},
            .Output = "1900-01-01T01:02:03,Europe/Moscow",
        },
        {
            .Value = {-2208985077, Moscow},
            .Output = "1900-01-01T03:32:20,Europe/Moscow",
        },
    });

    TestWriter(WriteTzTimestamp64, {
        {
            .Value = {-2208994093543211, Moscow},
            .Output = "1900-01-01T01:02:03.456789,Europe/Moscow",
        },
        {
            .Value = {-2208985076543211, Moscow},
            .Output = "1900-01-01T03:32:20.456789,Europe/Moscow",
        },
    });
}

TEST(TTzIOTest, SignedBounds)
{
    constexpr i32 MinDate32 = -53'375'809;
    constexpr i32 MaxDate32 = 53'375'807;
    constexpr i64 MinDatetime64 = -4'611'669'897'600;
    constexpr i64 MaxDatetime64 = 4'611'669'811'199;
    constexpr i64 MinTimestamp64 = -4'611'669'897'600'000'000;
    constexpr i64 MaxTimestamp64 = 4'611'669'811'199'999'999;

    TestWriter(WriteTzDate32, {
        {
            .Value = {MinDate32, Utc},
            .Output = "-144169-01-01,UTC",
        },
        {
            .Value = {MinDate32, Moscow},
            .Output = "-144169-01-02,Europe/Moscow",
        },
        {
            .Value = {MinDate32, LosAngeles},
            .Output = "-144169-01-01,America/Los_Angeles",
        },
        {
            .Value = {MaxDate32, Utc},
            .Output = "148107-12-31,UTC",
        },
        {
            .Value = {MaxDate32, Moscow},
            .Output = "148108-01-01,Europe/Moscow",
        },
        {
            .Value = {MaxDate32, LosAngeles},
            .Output = "148107-12-31,America/Los_Angeles",
        },
        {
            .Value = {MaxDate32 - 1, Moscow},
            .Output = "148107-12-31,Europe/Moscow",
        },
    });

    TestWriter(WriteTzDatetime64, {
        {
            .Value = {MinDatetime64, Utc},
            .Output = "-144169-01-01T00:00:00,UTC",
        },
        {
            .Value = {MinDatetime64, Moscow},
            .Output = "-144169-01-01T02:30:17,Europe/Moscow",
        },
        {
            .Value = {MinDatetime64, LosAngeles},
            .Output = "-144170-12-31T16:07:02,America/Los_Angeles",
        },
        {
            .Value = {MaxDatetime64, Utc},
            .Output = "148107-12-31T23:59:59,UTC",
        },
        {
            .Value = {MaxDatetime64, Moscow},
            .Output = "148108-01-01T02:59:59,Europe/Moscow",
        },
        {
            .Value = {MaxDatetime64, LosAngeles},
            .Output = "148107-12-31T15:59:59,America/Los_Angeles",
        },
    });

    TestWriter(WriteTzTimestamp64, {
        {
            .Value = {MinTimestamp64, Utc},
            .Output = "-144169-01-01T00:00:00,UTC",
        },
        {
            .Value = {MinTimestamp64, Moscow},
            .Output = "-144169-01-01T02:30:17,Europe/Moscow",
        },
        {
            .Value = {MinTimestamp64, LosAngeles},
            .Output = "-144170-12-31T16:07:02,America/Los_Angeles",
        },
        {
            .Value = {MaxTimestamp64, Utc},
            .Output = "148107-12-31T23:59:59.999999,UTC",
        },
        {
            .Value = {MaxTimestamp64, Moscow},
            .Output = "148108-01-01T02:59:59.999999,Europe/Moscow",
        },
        {
            .Value = {MaxTimestamp64, LosAngeles},
            .Output = "148107-12-31T15:59:59.999999,America/Los_Angeles",
        },
    });
}

TEST(TTzIOTest, EraBoundary)
{
    TestWriter(WriteTzDate32, {
        {
            .Value = {-719162, Utc},
            .Output = "1-01-01,UTC",
        },
        {
            .Value = {-719162, Moscow},
            .Output = "1-01-02,Europe/Moscow",
        },
        {
            .Value = {-719163, Utc},
            .Output = "-1-12-31,UTC",
        },
        {
            .Value = {-719163, Moscow},
            .Output = "1-01-01,Europe/Moscow",
        },
    });

    TestWriter(WriteTzDatetime64, {
        {
            .Value = {-62135596800, Utc},
            .Output = "1-01-01T00:00:00,UTC",
        },
        {
            .Value = {-62135596800, Moscow},
            .Output = "1-01-01T02:30:17,Europe/Moscow",
        },
        {
            .Value = {-62135596801, Utc},
            .Output = "-1-12-31T23:59:59,UTC",
        },
        {
            .Value = {-62135596801, Moscow},
            .Output = "1-01-01T02:30:16,Europe/Moscow",
        },
    });

    TestWriter(WriteTzTimestamp64, {
        {
            .Value = {-62'135'596'800'000'000, Utc},
            .Output = "1-01-01T00:00:00,UTC",
        },
        {
            .Value = {-62'135'596'800'000'000, Moscow},
            .Output = "1-01-01T02:30:17,Europe/Moscow",
        },
        {
            .Value = {-62135596800000001, Utc},
            .Output = "-1-12-31T23:59:59.999999,UTC",
        },
        {
            .Value = {-62135596800000001, Moscow},
            .Output = "1-01-01T02:30:16.999999,Europe/Moscow",
        },
    });
}

TEST(TTzIOTest, FractionalSeconds)
{
    TestWriter(WriteTzTimestamp, {
        {
            .Value = {100'000, Utc},
            .Output = "1970-01-01T00:00:00.100000,UTC",
        },
    });

    TestWriter(WriteTzTimestamp64, {
        {
            .Value = {-1, Utc},
            .Output = "1969-12-31T23:59:59.999999,UTC",
        },
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTzTypes
