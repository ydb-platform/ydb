#include "wildcard.h"
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
Y_UNIT_TEST_SUITE(TWildcardTest) {
    Y_UNIT_TEST(TestWildcard) {
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*/*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some/test/string"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*string"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*str?ng"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "some*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*string"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("some/test/string", "*/test/*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("", "*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcard("", ""));
        UNIT_ASSERT(!NKikimr::IsMatchesWildcard("some/test/string", "ssome*"));
        UNIT_ASSERT(!NKikimr::IsMatchesWildcard("some/test/string", "*strring"));
        UNIT_ASSERT(!NKikimr::IsMatchesWildcard("", "*/test/*"));
    }

    Y_UNIT_TEST(TestLegacyBehavior) {
        UNIT_ASSERT(IsMatchesWildcard("service.host.net.other.net", "*.host.net", false));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net", "*.other.net", false));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net.other.net", "*.host.net"));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net.other.net", "service.host.net"));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "**.other.net"));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "*?.other.net"));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", ""));
        UNIT_ASSERT(!IsMatchesWildcard("abxabyz", "*b?z"));
        UNIT_ASSERT(IsMatchesWildcards("service.host.net.other.net", "*.other.org,*.host.net"));
    }

    Y_UNIT_TEST(TestFullMatch) {
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "*.host.net", true));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "service.host.net", true));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net.other.net", "*.host.net", true));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net.other.net", "service.host.net", true));
        UNIT_ASSERT(IsMatchesWildcard("one.host.net.two.host.net", "*.host.net", true));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "**.host.net", true));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "*?.host.net", true));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net", "**.other.net", true));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net", "*?.other.net", true));
        UNIT_ASSERT(IsMatchesWildcard("abxabyz", "*b?z", true));
        UNIT_ASSERT(IsMatchesWildcard("some/test/string", "some/*/str?ng", true));
        UNIT_ASSERT(IsMatchesWildcard("service.host.net", "service.*", true));
        UNIT_ASSERT(IsMatchesWildcard("", "*", true));
        UNIT_ASSERT(IsMatchesWildcard("", "", true));
        UNIT_ASSERT(!IsMatchesWildcard("service.host.net", "", true));
        UNIT_ASSERT(!IsMatchesWildcard("", "?", true));
    }

    Y_UNIT_TEST(TestWildcards) {
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*strring,*"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "*,ssome*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*/*,*strring"));
        UNIT_ASSERT(NKikimr::IsMatchesWildcards("some/test/string", "ssome*,*/test/*,*strring"));
    }
}

} // NKikimr
