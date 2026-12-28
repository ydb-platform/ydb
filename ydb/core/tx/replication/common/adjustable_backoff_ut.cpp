#include "adjustable_backoff.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication {

namespace {

constexpr TBackoffSettings DefaultSettings{
    .InitialDelay = TDuration::MilliSeconds(50),
    .MaxDelay = TDuration::Seconds(2),
};

TDuration RepeatNext(TAdjustableBackoff& backoff, const TBackoffSettings& settings, size_t count) {
    TDuration delay;
    for (size_t i = 0; i < count; ++i) {
        delay = backoff.Next(settings);
    }
    return delay;
}

}

Y_UNIT_TEST_SUITE(AdjustableBackoff) {
    Y_UNIT_TEST(ShouldReachMaxDelayWhenFailuresRepeat) {
        // given
        TAdjustableBackoff backoff;
        const auto first = backoff.Next(DefaultSettings);
        UNIT_ASSERT_GE(first, DefaultSettings.InitialDelay);
        UNIT_ASSERT_LT(first, 2 * DefaultSettings.InitialDelay);

        // when
        const auto delay = RepeatNext(backoff, DefaultSettings, 15);

        // then
        UNIT_ASSERT_GE(delay, DefaultSettings.MaxDelay);
        UNIT_ASSERT_LE(delay, DefaultSettings.MaxDelay * 5 / 4);
        UNIT_ASSERT_VALUES_EQUAL(backoff.GetIteration(), 16);
    }

    Y_UNIT_TEST(ShouldUseNewSettingsWhenTheyChangeBetweenFailures) {
        // given
        TAdjustableBackoff backoff;
        RepeatNext(backoff, DefaultSettings, 15);
        const TBackoffSettings lowered{
            .InitialDelay = TDuration::MilliSeconds(10),
            .MaxDelay = TDuration::MilliSeconds(100),
        };

        // when
        const auto delay = backoff.Next(lowered);

        // then
        UNIT_ASSERT_GE(delay, lowered.MaxDelay);
        UNIT_ASSERT_LE(delay, lowered.MaxDelay * 5 / 4);
    }

    Y_UNIT_TEST(ShouldNotSpeedUpWhenMaxDelayIsRaisedBetweenFailures) {
        // given
        TAdjustableBackoff backoff;
        RepeatNext(backoff, DefaultSettings, 15);
        const TBackoffSettings raised{
            .InitialDelay = DefaultSettings.InitialDelay,
            .MaxDelay = TDuration::Seconds(10),
        };

        // when
        const auto delay = backoff.Next(raised);

        // then
        UNIT_ASSERT_GE(delay, DefaultSettings.MaxDelay);
        UNIT_ASSERT_VALUES_EQUAL(backoff.GetIteration(), 16);
    }

    Y_UNIT_TEST(ShouldNotExceedMaxDelayWhenInitialDelayIsLarger) {
        // given
        TAdjustableBackoff backoff;
        const TBackoffSettings settings{
            .InitialDelay = TDuration::Seconds(10),
            .MaxDelay = TDuration::Seconds(1),
        };

        // when
        const auto delay = backoff.Next(settings);

        // then
        UNIT_ASSERT_GE(delay, settings.MaxDelay);
        UNIT_ASSERT_LE(delay, settings.MaxDelay * 5 / 4);
    }
}

}
