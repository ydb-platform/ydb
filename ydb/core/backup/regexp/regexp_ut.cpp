#include "regexp.h"
#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>

namespace NKikimr::NBackup {

std::vector<TRegExMatch> CallCombineRegexps(const std::vector<TString>& regexps) {
    google::protobuf::RepeatedPtrField<TString> repeatedField(regexps.begin(), regexps.end()); // stores pointers to TString's
    return CombineRegexps(repeatedField);
}

Y_UNIT_TEST_SUITE(CallCombineRegexpsTest) {
    Y_UNIT_TEST(BaseCase) {
        auto regexps = CallCombineRegexps({"foo", "bar[0-9]+"});

        UNIT_ASSERT_VALUES_EQUAL(regexps.size(), 1);
        UNIT_ASSERT(regexps.front().Match("foo"));
        UNIT_ASSERT(regexps.front().Match("xxxbar123yyy"));
        UNIT_ASSERT(!regexps.front().Match("qux"));
    }

    Y_UNIT_TEST(EmptyInputReturnsEmpty) {
        auto regexps = CallCombineRegexps({});

        UNIT_ASSERT(regexps.empty());
    }

    Y_UNIT_TEST(EmptyPatternsDoNotMatchEverything) {
        auto regexps = CallCombineRegexps({"", "foo", "", "bar"});

        UNIT_ASSERT_VALUES_EQUAL(regexps.size(), 1);
        UNIT_ASSERT(regexps.front().Match("foo"));
        UNIT_ASSERT(regexps.front().Match("bar"));
        UNIT_ASSERT(!regexps.front().Match("qux"));
    }

    Y_UNIT_TEST(InvalidRegexpThrows) {
        UNIT_ASSERT_EXCEPTION(CallCombineRegexps({"(", ".*"}), std::exception);
        UNIT_ASSERT_EXCEPTION(CallCombineRegexps({"foo", "("}), std::exception);
    }

    Y_UNIT_TEST(NamedGroupsCollisionFallback) {
        const std::vector<TString> patterns = {"(?<value>foo)", "(?<value>bar)"};

        auto regexps = CallCombineRegexps(patterns);

        UNIT_ASSERT_VALUES_EQUAL(regexps.size(), patterns.size());
        UNIT_ASSERT(regexps[0].Match("foo"));
        UNIT_ASSERT(!regexps[0].Match("bar"));
        UNIT_ASSERT(regexps[1].Match("bar"));
    }

    Y_UNIT_TEST(NamedGroupsNoCollisionCombines) {
        auto regexps = CallCombineRegexps({"(?<a>foo)", "(?<b>bar)"});

        UNIT_ASSERT_VALUES_EQUAL(regexps.size(), 1);
        UNIT_ASSERT(regexps.front().Match("foo"));
        UNIT_ASSERT(regexps.front().Match("bar"));
    }

    Y_UNIT_TEST(CaptureReferencesKeepTheirOriginalTargets) {
        for (const char* pattern : {R"((?<name>private)-\1$)", R"((?<name>private)-(?1)$)", R"((?<name>private)-\g<1>$)"}) {
            const auto regexps = CallCombineRegexps({"(?<other>scratch)", pattern});
            const auto matches = [&](const char* path) {
                return std::any_of(regexps.begin(), regexps.end(), [&](const TRegExMatch& regexp) {
                    return regexp.Match(path);
                });
            };

            UNIT_ASSERT_C(matches("private-private"), pattern);
            UNIT_ASSERT_C(matches("scratch"), pattern);
            UNIT_ASSERT_C(!matches("private-public"), pattern);
        }
    }

    Y_UNIT_TEST(SkipVerbDoesNotSuppressSiblingPattern) {
        const auto regexps = CallCombineRegexps({"foo(*SKIP)(*F)|bar", "foo"});
        const auto matches = [&](const char* path) {
            return std::any_of(regexps.begin(), regexps.end(), [&](const TRegExMatch& regexp) {
                return regexp.Match(path);
            });
        };

        UNIT_ASSERT(matches("foo"));
        UNIT_ASSERT(matches("bar"));
        UNIT_ASSERT(!matches("qux"));
    }

    Y_UNIT_TEST(SpecialCharactersPreservedInCombinedRegexp) {
        auto regexps = CallCombineRegexps({"n|m", "(s)", "^abc", "xyz$"});

        UNIT_ASSERT_VALUES_EQUAL(regexps.size(), 1);
        UNIT_ASSERT(regexps.front().Match("n"));
        UNIT_ASSERT(regexps.front().Match("m"));
        UNIT_ASSERT(regexps.front().Match("s"));
        UNIT_ASSERT(!regexps.front().Match("d"));
        UNIT_ASSERT(regexps.front().Match("abcdef"));
        UNIT_ASSERT(!regexps.front().Match("defabc"));
        UNIT_ASSERT(regexps.front().Match("uvwxyz"));
        UNIT_ASSERT(!regexps.front().Match("xyzuvw"));
    }
}

} // namespace NKikimr::NBackup
