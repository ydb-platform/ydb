#include "wildcard.h"
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
Y_UNIT_TEST_SUITE(TWildcardTest) {
    Y_UNIT_TEST(TestWildcard) {
        for (bool fullMatch : {false, true}) {
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*/*", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some/test/string", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*string", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*str?ng", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*string", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*/test/*", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("", "*", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("", "", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("some/test/string", "ssome*", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("some/test/string", "*strring", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("", "*/test/*", fullMatch));

            UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net", "*.host.net", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net", "service.host.net", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("one.host.net.two.host.net", "*.host.net", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net", "**.host.net", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net", "*?.host.net", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some/*/str?ng", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("foo12bar34baz", "foo*bar*baz", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("foo12bar34baz", "foo*b?r*b?z", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("foobarbaz", "foo*bar*arbaz", fullMatch));
            UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net", "service.*", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("service.host.net", "*.other.net", fullMatch));
            UNIT_ASSERT(!NKikimr::IsMatchesWildcard("", "?", fullMatch));

            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("service.host.net.other.net", "*.host.net", fullMatch), !fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("service.host.net.other.net", "service.host.net", fullMatch), !fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("service.host.net", "**.other.net", fullMatch), !fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("service.host.net", "*?.other.net", fullMatch), !fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("service.host.net", "", fullMatch), !fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("abxabyz", "*b?z", fullMatch), fullMatch);
            UNIT_ASSERT_VALUES_EQUAL(NKikimr::IsMatchesWildcard("abxabyz/end", "*b?z*/end", fullMatch), fullMatch);
        }
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("service.host.net.other.net", "*.host.net"));
    }

    Y_UNIT_TEST(TestWildcards) {
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*strring,*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "*,ssome*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*/*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*/test/*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("service.host.net.other.net", "*.other.org,*.host.net"));
    }
}

} // NKikimr
