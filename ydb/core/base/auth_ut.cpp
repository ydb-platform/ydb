#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/config.pb.h>

#include "auth.h"

using namespace NKikimr;

namespace {

class TStrictDatabaseOnlyFixture {
public:
    TStrictDatabaseOnlyFixture()
        : AppData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr)
    {
        auto& securityConfig = *AppData.DomainsConfig.MutableSecurityConfig();
        securityConfig.AddDatabaseAllowedSIDs("database");
        securityConfig.AddViewerAllowedSIDs("viewer");
        securityConfig.AddMonitoringAllowedSIDs("monitoring");
        securityConfig.AddAdministrationAllowedSIDs("admin");
        AppData.AdministrationAllowedSIDs = {"admin"};
    }

    const TAppData* GetAppData() const {
        return &AppData;
    }

private:
    TAppData AppData;
};

} // namespace

Y_UNIT_TEST_SUITE(AuthTokenAllowed) {

    const TVector<TString> EmptyList;

    // Empty list allows empty token (regardless of its kind)
    Y_UNIT_TEST(PassOnEmptyListAndEmptyToken) {
        NACLib::TUserToken token(NACLib::TUserToken::TUserTokenInitFields{});
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, EmptyList), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), EmptyList), true);
    }
    Y_UNIT_TEST(PassOnEmptyListAndTokenWithEmptyUserSid) {
        NACLib::TUserToken token({ .UserSID = "" });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, EmptyList), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), EmptyList), true);
    }
    Y_UNIT_TEST(PassOnEmptyListAndTokenWithEmptyUserSidAndGroups) {
        NACLib::TUserToken token({ .UserSID = "", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, EmptyList), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), EmptyList), true);
    }
    Y_UNIT_TEST(PassOnEmptyListAndNoToken) {
        UNIT_ASSERT_EQUAL(IsTokenAllowed(nullptr, EmptyList), true);
    }
    Y_UNIT_TEST(PassOnEmptyListAndToken) {
        NACLib::TUserToken token({ .UserSID = "user1" });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, EmptyList), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), EmptyList), true);
    }
    Y_UNIT_TEST(PassOnEmptyListAndInvalidTokenSerialized) {
        UNIT_ASSERT_EQUAL(IsTokenAllowed("invalid-serialized-protobuf", EmptyList), true);
    }

    // Non empty list forbids empty token (regardless of its kind)
    Y_UNIT_TEST(FailOnListAndEmptyToken) {
        NACLib::TUserToken token(NACLib::TUserToken::TUserTokenInitFields{});
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"entry"}), false);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"entry"}), false);
    }
    Y_UNIT_TEST(FailOnListAndTokenWithEmptyUserSid) {
        NACLib::TUserToken token({ .UserSID = "" });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"entry"}), false);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"entry"}), false);
    }
    Y_UNIT_TEST(FailOnListAndTokenWithEmptyUserSidAndGroups) {
        NACLib::TUserToken token({ .UserSID = "", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"entry"}), false);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"entry"}), false);
    }
    Y_UNIT_TEST(FailOnListAndNoToken) {
        UNIT_ASSERT_EQUAL(IsTokenAllowed(nullptr, {"entry"}), false);
    }

    // List matches token
    Y_UNIT_TEST(PassOnListMatchUserSid) {
        NACLib::TUserToken token({ .UserSID = "user1" });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"group1", "group2", "user1", "user2"}), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"group1", "group2", "user1", "user2"}), true);
    }
    Y_UNIT_TEST(PassOnListMatchUserSidWithGroup) {
        NACLib::TUserToken token({ .UserSID = "user1", .GroupSIDs = {"no-match-group"} });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"group1", "group2", "user1", "user2"}), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"group1", "group2", "user1", "user2"}), true);
    }
    Y_UNIT_TEST(PassOnListMatchGroupSid) {
        NACLib::TUserToken token({ .UserSID = "no-match-user", .GroupSIDs = {"group2"} });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"group1", "group2", "user1", "user2"}), true);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"group1", "group2", "user1", "user2"}), true);
    }

    // List does not matchs token
    Y_UNIT_TEST(FailOnListMatchGroupSid) {
        NACLib::TUserToken token({ .UserSID = "no-match-user", .GroupSIDs = {"no-match-group"} });
        UNIT_ASSERT_EQUAL(IsTokenAllowed(&token, {"group1", "group2", "user1", "user2"}), false);
        UNIT_ASSERT_EQUAL(IsTokenAllowed(token.SerializeAsString(), {"group1", "group2", "user1", "user2"}), false);
    }

}

Y_UNIT_TEST_SUITE(AuthStrictDatabaseOnly) {

    Y_UNIT_TEST(PassOnDatabaseAllowedSidOnly) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "database" });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), true);
    }

    Y_UNIT_TEST(PassOnDatabaseAllowedGroupSidOnly) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "user", .GroupSIDs = {"database"} });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), true);
    }

    Y_UNIT_TEST(FailWithoutDatabaseAllowedSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "user" });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), false);
    }

    Y_UNIT_TEST(FailOnViewerAllowedSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "database", .GroupSIDs = {"viewer"} });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), false);
    }

    Y_UNIT_TEST(FailOnMonitoringAllowedSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "database", .GroupSIDs = {"monitoring"} });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), false);
    }

    Y_UNIT_TEST(FailOnAdministrationAllowedSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "database", .GroupSIDs = {"admin"} });
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(fixture.GetAppData(), token.SerializeAsString()), false);
    }

}

Y_UNIT_TEST_SUITE(AuthAccessLevel) {

    Y_UNIT_TEST(AdministrationAllowedSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "admin" });
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(fixture.GetAppData(), &token), EAccessLevel::Administration);
    }

    Y_UNIT_TEST(ViewerAllowedSidOnly) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "viewer" });
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(fixture.GetAppData(), &token), EAccessLevel::Viewer);
    }

    Y_UNIT_TEST(NoToken) {
        TStrictDatabaseOnlyFixture fixture;
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(fixture.GetAppData(), nullptr), EAccessLevel::None);
    }

    Y_UNIT_TEST(UnknownSid) {
        TStrictDatabaseOnlyFixture fixture;
        NACLib::TUserToken token({ .UserSID = "unknown" });
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(fixture.GetAppData(), &token), EAccessLevel::None);
    }

    Y_UNIT_TEST(EmptyTokenWithEmptyDatabaseAllowedSids) {
        TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        auto& securityConfig = *appData.DomainsConfig.MutableSecurityConfig();
        securityConfig.AddViewerAllowedSIDs("viewer");
        securityConfig.AddMonitoringAllowedSIDs("monitoring");
        securityConfig.AddAdministrationAllowedSIDs("admin");
        appData.AdministrationAllowedSIDs = {"admin"};

        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(&appData, nullptr), EAccessLevel::Database);
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(&appData, ""), EAccessLevel::Database);
    }

    Y_UNIT_TEST(EmptyTokenWithEmptyMonitoringAllowedSids) {
        TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        auto& securityConfig = *appData.DomainsConfig.MutableSecurityConfig();
        securityConfig.AddDatabaseAllowedSIDs("database");
        securityConfig.AddViewerAllowedSIDs("viewer");
        securityConfig.AddAdministrationAllowedSIDs("admin");
        appData.AdministrationAllowedSIDs = {"admin"};

        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(&appData, nullptr), EAccessLevel::Monitoring);
    }

    Y_UNIT_TEST(SameUserInAllSids) {
        TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        auto& securityConfig = *appData.DomainsConfig.MutableSecurityConfig();
        securityConfig.AddDatabaseAllowedSIDs("admin");
        securityConfig.AddViewerAllowedSIDs("admin");
        securityConfig.AddMonitoringAllowedSIDs("admin");
        securityConfig.AddAdministrationAllowedSIDs("admin");
        appData.AdministrationAllowedSIDs = {"admin"};
        NACLib::TUserToken token({ .UserSID = "admin"});
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(&appData, &token), EAccessLevel::Administration);
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(&appData, token.SerializeAsString()), false);
    }

    Y_UNIT_TEST(MatchToAllSids) {
        TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        auto& securityConfig = *appData.DomainsConfig.MutableSecurityConfig();
        securityConfig.AddDatabaseAllowedSIDs("database");
        securityConfig.AddViewerAllowedSIDs("viewer");
        securityConfig.AddMonitoringAllowedSIDs("monitoring");
        securityConfig.AddAdministrationAllowedSIDs("admin");
        appData.AdministrationAllowedSIDs = {"admin"};
        NACLib::TUserToken token({ .UserSID = "user", .GroupSIDs = {"database", "viewer", "monitoring", "admin"} });
        UNIT_ASSERT_EQUAL(GetHighestAccessLevel(&appData, &token), EAccessLevel::Administration);
        UNIT_ASSERT_EQUAL(IsStrictDatabaseOnlyToken(&appData, token.SerializeAsString()), false);
    }
}

Y_UNIT_TEST_SUITE(AuthDatabaseAdmin) {

    // Empty owner forbids empty token (regardless of its kind)
    Y_UNIT_TEST(FailOnEmptyOwnerAndEmptyToken) {
        NACLib::TUserToken token(NACLib::TUserToken::TUserTokenInitFields{});
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, ""), false);
    }
    Y_UNIT_TEST(FailOnEmptyOwnerAndTokenWithEmptyUserSid) {
        NACLib::TUserToken token({ .UserSID = "" });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, ""), false);
    }
    Y_UNIT_TEST(FailOnEmptyOwnerAndTokenWithEmptyUserSidAndGroups) {
        NACLib::TUserToken token({ .UserSID = "", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, ""), false);
    }
    Y_UNIT_TEST(FailOnEmptyOwnerAndNoToken) {
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(nullptr, ""), false);
    }

    // Non empty owner forbids empty token (regardless of its kind)
    Y_UNIT_TEST(FailOnOwnerAndEmptyToken) {
        NACLib::TUserToken token(NACLib::TUserToken::TUserTokenInitFields{});
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "owner"), false);
    }
    Y_UNIT_TEST(FailOnOwnerAndTokenWithEmptyUserSid) {
        NACLib::TUserToken token({ .UserSID = "" });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "owner"), false);
    }
    Y_UNIT_TEST(FailOnOwnerAndTokenWithEmptyUserSidAndGroups) {
        NACLib::TUserToken token({ .UserSID = "", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "owner"), false);
    }
    Y_UNIT_TEST(FailOnOwnerAndNoToken) {
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(nullptr, "owner"), false);
    }

    // Owner matches token
    Y_UNIT_TEST(PassOnOwnerMatchUserSid) {
        NACLib::TUserToken token({ .UserSID = "user1" });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "user1"), true);
    }
    Y_UNIT_TEST(PassOnOwnerMatchUserSidWithGroup) {
        NACLib::TUserToken token({ .UserSID = "user1", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "user1"), true);
    }
    Y_UNIT_TEST(PassOnOwnerMatchGroupSid) {
        NACLib::TUserToken token({ .UserSID = "user1", .GroupSIDs = {"group1"} });
        UNIT_ASSERT_EQUAL(IsDatabaseAdministrator(&token, "group1"), true);
    }

}

Y_UNIT_TEST_SUITE(ClientSchemaModificationPolicy) {
    Y_UNIT_TEST(FlagsAndCaller) {
        for (bool enableClientModifications : {false, true}) {
            for (bool enableClientSchemaRestrictions : {false, true}) {
                TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
                appData.AdministrationAllowedSIDs = {"admin@builtin", "admins@builtin"};
                appData.FeatureFlags.SetEnableClientModifications(enableClientModifications);
                appData.FeatureFlags.SetEnableClientSchemaRestrictions(enableClientSchemaRestrictions);

                const NACLib::TUserToken user("user@builtin", {});
                const NACLib::TUserToken admin("admin@builtin", {});
                const NACLib::TUserToken member("member@builtin", {"admins@builtin"});
                UNIT_ASSERT_VALUES_EQUAL(IsClientSchemaModificationAllowed(&appData, &user),
                    enableClientModifications && !enableClientSchemaRestrictions);
                UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, &admin));
                UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, &member));
                UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, &NACLib::TSystemUsers::Tmp()));
                UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, nullptr));

                appData.AdministrationAllowedSIDs.clear();
                UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, &user));
            }
        }
    }

    Y_UNIT_TEST(DefaultIsUnrestricted) {
        TAppData appData(0, 0, 0, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr);
        appData.AdministrationAllowedSIDs = {"admin@builtin"};
        const NACLib::TUserToken user("user@builtin", {});
        UNIT_ASSERT(!appData.FeatureFlags.GetEnableClientSchemaRestrictions());
        UNIT_ASSERT(IsClientSchemaModificationAllowed(&appData, &user));
    }
}
