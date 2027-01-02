#include "validators.h"

#include <ydb/core/protos/blobstorage.pb.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/blobstorage_disk.pb.h>
#include <ydb/core/protos/blobstorage_pdisk_config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/xrange.h>

using namespace NKikimr::NConfig;

#define WITH(x) if (x; true)

namespace {

struct TVDiskLoc {
    ui32 NodeID;
    ui32 PDiskID;
    ui32 VDiskSlotID;
    ui64 PDiskGuid;
    ui32 GroupID;
    ui32 RingID;
    ui32 FailDomainID;
};

void Fill(
    TVDiskLoc loc,
    NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet,
    std::map<TPDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk*>& pdisks,
    std::map<TVDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk*>& vdisks,
    NKikimrBlobStorage::TVDiskLocation& out)
{
    out.SetNodeID(loc.NodeID);
    out.SetPDiskID(loc.PDiskID);
    out.SetVDiskSlotID(loc.VDiskSlotID);
    out.SetPDiskGuid(loc.PDiskGuid);

    TPDiskKey pdiskKey{
        .NodeId = loc.NodeID,
        .PDiskId = loc.PDiskID,
    };
    if (auto it = pdisks.find(pdiskKey); it == pdisks.end()) {
        pdisks[pdiskKey] = serviceSet.AddPDisks();
    }
    WITH(auto& pdisk = *pdisks[pdiskKey]) {
        pdisk.SetNodeID(loc.NodeID);
        pdisk.SetPDiskID(loc.PDiskID);
        pdisk.SetPDiskGuid(loc.PDiskGuid);
        pdisk.SetPath(Sprintf("/%d/%d/%lu", loc.NodeID, loc.PDiskID, loc.PDiskGuid));
        pdisk.SetPDiskCategory(5);
    }

    TVDiskKey vdiskKey{
        .NodeId = loc.NodeID,
        .PDiskId = loc.PDiskID,
        .VDiskSlotId = loc.VDiskSlotID,
    };
    if (auto it = vdisks.find(vdiskKey); it == vdisks.end()) {
        vdisks[vdiskKey] = serviceSet.AddVDisks();
    }
    WITH(auto& vdisk = *vdisks[vdiskKey]) {
        vdisk.MutableVDiskLocation()->CopyFrom(out);
        WITH(auto& id = *vdisk.MutableVDiskID()) {
            id.SetRing(loc.RingID);
            id.SetDomain(loc.FailDomainID);
            id.SetGroupID(loc.GroupID);
            id.SetVDisk(0);
        }
    }
}

void FillDefaultServiceSet(NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet) {

    std::map<TPDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk*> pdisks;
    std::map<TVDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk*> vdisks;

    WITH(auto& group = *serviceSet.AddGroups()) {
        ui32 groupID = 0;
        WITH(auto& ring = *group.AddRings()) {
            ui32 ringID = 0;
            WITH(auto& failDomain = *ring.AddFailDomains()) {
                Y_UNUSED(failDomain);
            }

            WITH(auto& failDomain = *ring.AddFailDomains()) {
                ui32 failDomainID = 1;
                WITH(auto& vdiskLoc = *failDomain.AddVDiskLocations()) {
                    Fill(TVDiskLoc{
                            .NodeID = 1,
                            .PDiskID = 1,
                            .VDiskSlotID = 1,
                            .PDiskGuid = 1001,
                            .GroupID = groupID,
                            .RingID = ringID,
                            .FailDomainID = failDomainID,
                        },
                        serviceSet,
                        pdisks,
                        vdisks,
                        vdiskLoc);
                }
            }
        }
    }

    WITH(auto& group = *serviceSet.AddGroups()) {
        ui32 groupID = 1;
        WITH(auto& ring = *group.AddRings()) {
            Y_UNUSED(ring);
        }
        WITH(auto& ring = *group.AddRings()) {
            WITH(auto& failDomain = *ring.AddFailDomains()) {
                Y_UNUSED(failDomain);
            }
        }
        WITH(auto& ring = *group.AddRings()) {
            ui32 ringID = 2;
            WITH(auto& failDomain = *ring.AddFailDomains()) {
                Y_UNUSED(failDomain);
            }
            WITH(auto& failDomain = *ring.AddFailDomains()) {
                ui32 failDomainID = 1;
                WITH(auto& vdiskLoc = *failDomain.AddVDiskLocations()) {
                    Fill(TVDiskLoc{
                            .NodeID = 1,
                            .PDiskID = 1,
                            .VDiskSlotID = 2,
                            .PDiskGuid = 1001,
                            .GroupID = groupID,
                            .RingID = ringID,
                            .FailDomainID = failDomainID,
                        },
                        serviceSet,
                        pdisks,
                        vdisks,
                        vdiskLoc);
                }
                WITH(auto& vdiskLoc = *failDomain.AddVDiskLocations()) {
                    Fill(TVDiskLoc{
                            .NodeID = 2,
                            .PDiskID = 1,
                            .VDiskSlotID = 3,
                            .PDiskGuid = 2001,
                            .GroupID = groupID,
                            .RingID = ringID,
                            .FailDomainID = failDomainID,
                        },
                        serviceSet,
                        pdisks,
                        vdisks,
                        vdiskLoc);
                }
                WITH(auto& vdiskLoc = *failDomain.AddVDiskLocations()) {
                    Fill(TVDiskLoc{
                            .NodeID = 3,
                            .PDiskID = 2,
                            .VDiskSlotID = 4,
                            .PDiskGuid = 3001,
                            .GroupID = groupID,
                            .RingID = ringID,
                            .FailDomainID = failDomainID,
                        },
                        serviceSet,
                        pdisks,
                        vdisks,
                        vdiskLoc);
                }
                WITH(auto& vdiskLoc = *failDomain.AddVDiskLocations()) {
                    Fill(TVDiskLoc{
                            .NodeID = 4,
                            .PDiskID = 4,
                            .VDiskSlotID = 5,
                            .PDiskGuid = 4004,
                            .GroupID = groupID,
                            .RingID = ringID,
                            .FailDomainID = failDomainID,
                        },
                        serviceSet,
                        pdisks,
                        vdisks,
                        vdiskLoc);
                }
            }
            WITH(auto& failDomain = *ring.AddFailDomains()) {
                Y_UNUSED(failDomain);
            }
        }
    }
}

std::pair<NKikimrConfig::TAppConfig, NKikimrConfig::TAppConfig> PrepareStaticStorageTest() {
    NKikimrConfig::TAppConfig cur;
    NKikimrConfig::TAppConfig proposed;
    auto& curServiceSet = *cur.MutableBlobStorageConfig()->MutableServiceSet();
    auto& proposedServiceSet = *proposed.MutableBlobStorageConfig()->MutableServiceSet();

    FillDefaultServiceSet(curServiceSet);
    FillDefaultServiceSet(proposedServiceSet);

    return {cur, proposed};
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(ConfigValidation) {
    Y_UNIT_TEST(SameStaticGroup) {
        auto [cur, proposed] = PrepareStaticStorageTest();

        std::vector<TString> err;
        auto res = ValidateStaticGroup(cur, proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(StaticGroupSizesGrow) {
        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& groups = *proposed.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups()) {
                groups.erase(--groups.end());
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "Group either added or removed");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Warn);
        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *proposed.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& rings = *group.MutableRings()) {
                    rings.erase(++rings.begin());
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "Ring sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *proposed.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& ring = *group.MutableRings(2)) {
                    WITH(auto& failDomains = *ring.MutableFailDomains()) {
                        failDomains.erase(failDomains.begin());
                    }
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "FailDomain sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *proposed.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& ring = *group.MutableRings(2)) {
                    WITH(auto& failDomain = *ring.MutableFailDomains(1)) {
                        WITH(auto& vdiskLocs = *failDomain.MutableVDiskLocations()) {
                            vdiskLocs.erase(++++vdiskLocs.begin());
                        }
                    }
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "VDiskLocation sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
    }

    Y_UNIT_TEST(StaticGroupSizesShrink) {
        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& groups = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups()) {
                groups.erase(--groups.end());
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "Group either added or removed");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Warn);
        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& rings = *group.MutableRings()) {
                    rings.erase(++rings.begin());
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "Ring sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& ring = *group.MutableRings(2)) {
                    WITH(auto& failDomains = *ring.MutableFailDomains()) {
                        failDomains.erase(failDomains.begin());
                    }
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "FailDomain sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        }

        {
            auto [cur, proposed] = PrepareStaticStorageTest();

            WITH(auto& group = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
                WITH(auto& ring = *group.MutableRings(2)) {
                    WITH(auto& failDomain = *ring.MutableFailDomains(1)) {
                        WITH(auto& vdiskLocs = *failDomain.MutableVDiskLocations()) {
                            vdiskLocs.erase(++++vdiskLocs.begin());
                        }
                    }
                }
            }

            std::vector<TString> err;
            auto res = ValidateStaticGroup(cur, proposed, err);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(err[0], "VDiskLocation sizes must be the same");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
    }

    Y_UNIT_TEST(VDiskChanged) {
        auto [cur, proposed] = PrepareStaticStorageTest();

        WITH(auto& group = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
            WITH(auto& ring = *group.MutableRings(2)) {
                WITH(auto& failDomain = *ring.MutableFailDomains(1)) {
                    WITH(auto& vdiskLoc = *failDomain.MutableVDiskLocations(1)) {
                        vdiskLoc.SetNodeID(33); // replaced one disk
                        vdiskLoc.SetPDiskID(2);
                        vdiskLoc.SetVDiskSlotID(33);
                        vdiskLoc.SetPDiskGuid(33001);
                    }
                }
            }
        }

        std::vector<TString> err;
        auto res = ValidateStaticGroup(cur, proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(err[0], "VDiskLocation changed");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Warn);
    }

    Y_UNIT_TEST(TooManyVDiskChanged) {
        auto [cur, proposed] = PrepareStaticStorageTest();

        WITH(auto& group = *cur.MutableBlobStorageConfig()->MutableServiceSet()->MutableGroups(1)) {
            WITH(auto& ring = *group.MutableRings(2)) {
                WITH(auto& failDomain = *ring.MutableFailDomains(1)) {
                    WITH(auto& vdiskLoc = *failDomain.MutableVDiskLocations(0)) {
                        vdiskLoc.SetNodeID(36); // replaced one disk
                        vdiskLoc.SetPDiskID(3);
                        vdiskLoc.SetVDiskSlotID(36);
                        vdiskLoc.SetPDiskGuid(36001);
                    }
                    WITH(auto& vdiskLoc = *failDomain.MutableVDiskLocations(1)) {
                        vdiskLoc.SetNodeID(33); // replaced one disk
                        vdiskLoc.SetPDiskID(2);
                        vdiskLoc.SetVDiskSlotID(33);
                        vdiskLoc.SetPDiskGuid(33001);
                    }
                }
            }
        }

        std::vector<TString> err;
        auto res = ValidateStaticGroup(cur, proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(err[0], "Too many VDiskLocation changes");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }
}

Y_UNIT_TEST_SUITE(DatabaseConfigValidation) {
    Y_UNIT_TEST(AllowedFields) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableStreamWrite(true);

        std::vector<TString> err;
        auto res = ValidateDatabaseConfig(config, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(NotAllowedFields) {
        auto [config, _] = PrepareStaticStorageTest();

        std::vector<TString> err;
        auto res = ValidateDatabaseConfig(config, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(err[0], "'blob_storage_config' is not allowed to be used in the database configuration");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }
}

Y_UNIT_TEST_SUITE(StateStorageConfigValidation) {

    void FillRing(NKikimrConfig::TStateStorageConfig::TRing* ring, ui32 ringsCnt = 8, ui32 nToSelect = 5) {
        ring->SetNToSelect(nToSelect);
        ui32 nodeId = 0;
        for(ui32 _ : xrange(ringsCnt)) {
            auto* r = ring->AddRing();
            for (ui32 _ : xrange(5, 13)) {
                r->AddNode(nodeId++);
            }
        }
    }

    Y_UNIT_TEST(Empty) {
        auto res = ValidateStateStorageConfig("StateStorage", {}, {});
        UNIT_ASSERT_EQUAL(res, "New StateStorage configuration is not filled in");
    }

    Y_UNIT_TEST(Good) {
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        auto res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT(res.empty());
    }

    Y_UNIT_TEST(RejectNestedRingIndexPolicyBeforeBootstrapAndAllowItsRemoval) {
        NKikimrConfig::TAppConfig app;
        app.MutableSelfManagementConfig()->SetEnabled(true);
        auto* domains = app.MutableDomainsConfig();
        auto* legacy = domains->AddStateStorage();
        auto* explicitBoard = domains->MutableExplicitStateStorageBoardConfig();
        for (auto* config : {legacy, explicitBoard}) {
            FillRing(config == legacy ? config->MutableRing() : config->AddRingGroups());
            auto valid = *config;
            auto* group = config->HasRing() ? config->MutableRing() : config->MutableRingGroups(0);
            group->MutableRing(0)->SetUseRingIndexForNodeSelection(true);

            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(ValidateStateStorageConfig(app, errors), EValidationResult::Error);
            UNIT_ASSERT_STRING_CONTAINS(errors.at(0), "must be set on the ring group");
            UNIT_ASSERT(!ValidateStateStorageConfig("Board", valid, *config).empty());
            UNIT_ASSERT(ValidateStateStorageConfig("Board", *config, valid).empty());
            config->Swap(&valid);
        }
    }

    Y_UNIT_TEST(BootstrapLayoutAcceptsPersistedRingIndexMigration) {
        NKikimrConfig::TStateStorageConfig config;
        auto* group = config.AddRingGroups();
        FillRing(group, 3, 3);
        group->SetUseRingIndexForNodeSelection(true);
        group->MutableRing(0)->SetIsDisabled(true);
        UNIT_ASSERT(ValidateStateStorageConfigLayout("SchemeBoard", config).empty());
        group->SetNToSelect(4);
        UNIT_ASSERT_STRING_CONTAINS(ValidateStateStorageConfigLayout("SchemeBoard", config), "SchemeBoard RingGroups[0].NToSelect");
        group->SetNToSelect(3);
        group->SetWriteOnly(true);
        UNIT_ASSERT_STRING_CONTAINS(ValidateStateStorageConfigLayout("SchemeBoard", config), "WriteOnly");
    }

    Y_UNIT_TEST(RingIndexSelectionRequiresNewGroup) {
        NKikimrConfig::TStateStorageConfig current;
        FillRing(current.MutableRing());
        auto changed = current;
        changed.MutableRing()->SetUseRingIndexForNodeSelection(true);
        UNIT_ASSERT(!ValidateStateStorageConfig("SchemeBoard", current, changed).empty());

        current.ClearRing();
        FillRing(current.AddRingGroups());
        auto* other = current.AddRingGroups();
        FillRing(other);
        other->SetRingGroupActorIdOffset(32);
        changed = current;
        changed.MutableRingGroups(1)->SetUseRingIndexForNodeSelection(true);
        for (bool reassign : {false, true}) {
            UNIT_ASSERT(ValidateStateStorageConfig("SchemeBoard", current, current, reassign).empty());
            UNIT_ASSERT(!ValidateStateStorageConfig("SchemeBoard", current, changed, reassign).empty());
        }
    }

    Y_UNIT_TEST(SelectionBoundsForSuppliedSections) {
        for (bool selfManagement : {false, true}) {
            for (ui32 section : xrange<ui32>(4)) {
                for (bool ringGroups : {false, true}) {
                    NKikimrConfig::TAppConfig app;
                    app.MutableSelfManagementConfig()->SetEnabled(selfManagement);
                    auto* domains = app.MutableDomainsConfig();
                    FillRing(domains->AddStateStorage()->MutableRing(), 3, 3);
                    FillRing(domains->MutableExplicitStateStorageConfig()->MutableRing(), 3, 3);
                    FillRing(domains->MutableExplicitStateStorageBoardConfig()->MutableRing(), 3, 3);
                    FillRing(domains->MutableExplicitSchemeBoardConfig()->MutableRing(), 3, 3);
                    auto* config = section == 0 ? domains->MutableStateStorage(0)
                        : section == 1 ? domains->MutableExplicitStateStorageConfig()
                        : section == 2 ? domains->MutableExplicitStateStorageBoardConfig()
                        : domains->MutableExplicitSchemeBoardConfig();
                    config->Clear();
                    if (ringGroups) {
                        FillRing(config->AddRingGroups(), 3, 3);
                    }
                    auto* group = ringGroups ? config->AddRingGroups() : config->MutableRing();
                    FillRing(group, 3, 3);
                    for (ui32 nToSelect : {0u, 9u, 3u}) {
                        group->SetNToSelect(nToSelect);
                        std::vector<TString> errors;
                        const auto result = ValidateConfig(app, errors);
                        if (nToSelect == 3) {
                            UNIT_ASSERT_C(result == EValidationResult::Ok, errors.empty() ? "" : errors[0]);
                        } else {
                            UNIT_ASSERT_EQUAL(result, EValidationResult::Error);
                            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
                            UNIT_ASSERT_STRING_CONTAINS(errors[0],
                                TStringBuilder() << "NToSelect# " << nToSelect << " must be in [1, 3]");
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(LegacyNodesAreSeparateRings) {
        NKikimrConfig::TStateStorageConfig config;
        auto* group = config.MutableRing();
        for (ui32 nodeId : {1u, 2u, 3u}) {
            group->AddNode(nodeId);
        }
        group->SetNToSelect(3);
        UNIT_ASSERT(ValidateStateStorageConfigSelection(config).empty());
        group->SetNToSelect(9);
        UNIT_ASSERT_STRING_CONTAINS(ValidateStateStorageConfigSelection(config), "must be in [1, 3]");
    }

    Y_UNIT_TEST(SelfManagementCanGenerateOmittedSections) {
        NKikimrConfig::TAppConfig app;
        app.MutableSelfManagementConfig()->SetEnabled(true);
        std::vector<TString> errors;
        UNIT_ASSERT_EQUAL(ValidateConfig(app, errors), EValidationResult::Ok);
        UNIT_ASSERT(errors.empty());
    }

    Y_UNIT_TEST(NToSelect) {
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        proposed.MutableRing()->SetNToSelect(0);
        auto res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT_EQUAL(res, "New StateStorage configuration NToSelect has invalid value");
        proposed.MutableRing()->SetNToSelect(10);
        res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT_EQUAL(res, "New StateStorage configuration NToSelect has invalid value");
    }

    Y_UNIT_TEST(RejectsInvalidStructureBeforeBuildingStateStorageInfo) {
        NKikimrConfig::TStateStorageConfig proposed;
        proposed.AddRingGroups()->SetNToSelect(1);
        UNIT_ASSERT_VALUES_EQUAL(
            ValidateStateStorageConfig("StateStorage", {}, proposed),
            "New StateStorage has empty ring group");

        proposed.Clear();
        auto* ringGroup = proposed.AddRingGroups();
        ringGroup->SetNToSelect(1);
        auto* ring = ringGroup->AddRing();
        ring->SetUseSingleNodeActorId(true);
        ring->AddNode(1);
        ring->AddNode(2);
        UNIT_ASSERT_VALUES_EQUAL(
            ValidateStateStorageConfig("StateStorage", {}, proposed),
            "New StateStorage ring with UseSingleNodeActorId must contain exactly one node");

        proposed.Clear();
        FillRing(proposed.MutableRing());
        FillRing(proposed.AddRingGroups());
        UNIT_ASSERT_VALUES_EQUAL(
            ValidateStateStorageConfig("StateStorage", {}, proposed),
            "New StateStorage configuration must contain either Ring or RingGroups");

        proposed.Clear();
        proposed.SetSSId(2);
        FillRing(proposed.MutableRing());
        UNIT_ASSERT_VALUES_EQUAL(
            ValidateStateStorageConfig("StateStorage", {}, proposed),
            "New StateStorage configuration has invalid SSId");
    }

    Y_UNIT_TEST(WriteOnly) {
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.AddRingGroups());
        FillRing(proposed.AddRingGroups());
        proposed.MutableRingGroups(0)->SetWriteOnly(true);
        auto res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT_EQUAL(res, "New StateStorage configuration first ring group is WriteOnly");
    }

    Y_UNIT_TEST(Disabled) {
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing(), 5);
        proposed.MutableRing()->MutableRing(0)->SetIsDisabled(true);
        proposed.MutableRing()->MutableRing(1)->SetIsDisabled(true);
        auto res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT_EQUAL(res, "New StateStorage configuration disabled too many rings");
    }

    Y_UNIT_TEST(DisabledGood) {
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        proposed.MutableRing()->MutableRing(0)->SetIsDisabled(true);
        auto res = ValidateStateStorageConfig("StateStorage", {}, proposed);
        UNIT_ASSERT(res.empty());
    }

    Y_UNIT_TEST(DisabledQuorumInitial) {
        for (ui32 nToSelect : xrange<ui32>(1, 7)) {
            const ui32 maxDisabled = nToSelect > 1 ? (nToSelect - 2) / 2 : 0;

            NKikimrConfig::TStateStorageConfig proposed;
            FillRing(proposed.MutableRing(), nToSelect, nToSelect);
            for (ui32 i : xrange(maxDisabled)) {
                proposed.MutableRing()->MutableRing(i)->SetIsDisabled(true);
            }
            UNIT_ASSERT_C(
                ValidateStateStorageConfig("StateStorage", {}, proposed).empty(),
                "NToSelect# " << nToSelect << " disabled# " << maxDisabled);

            proposed.MutableRing()->MutableRing(maxDisabled)->SetIsDisabled(true);
            UNIT_ASSERT_VALUES_EQUAL_C(
                ValidateStateStorageConfig("StateStorage", {}, proposed),
                "New StateStorage configuration disabled too many rings",
                "NToSelect# " << nToSelect << " disabled# " << maxDisabled + 1);
        }
    }

    Y_UNIT_TEST(DisabledQuorumUpdate) {
        for (ui32 nToSelect : xrange<ui32>(1, 7)) {
            const ui32 maxDisabled = (nToSelect - 1) / 2;

            NKikimrConfig::TStateStorageConfig current;
            FillRing(current.MutableRing(), nToSelect, nToSelect);
            NKikimrConfig::TStateStorageConfig proposed;
            FillRing(proposed.MutableRing(), nToSelect, nToSelect);
            for (ui32 i : xrange(maxDisabled)) {
                proposed.MutableRing()->MutableRing(i)->SetIsDisabled(true);
            }
            UNIT_ASSERT_C(
                ValidateStateStorageConfig("StateStorage", current, proposed).empty(),
                "NToSelect# " << nToSelect << " disabled# " << maxDisabled);

            proposed.MutableRing()->MutableRing(maxDisabled)->SetIsDisabled(true);
            UNIT_ASSERT_C(
                ValidateStateStorageConfig("StateStorage", current, proposed).StartsWith(
                    "StateStorage configuration disabled too many rings"),
                "NToSelect# " << nToSelect << " disabled# " << maxDisabled + 1);
        }
    }

    Y_UNIT_TEST(CanDisableAndChange) {
        NKikimrConfig::TStateStorageConfig cur;
        FillRing(cur.MutableRing());
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        proposed.MutableRing()->MutableRing(0)->SetIsDisabled(true);
        proposed.MutableRing()->MutableRing(0)->AddNode(100);
        auto res = ValidateStateStorageConfig("StateStorage", cur, proposed);
        UNIT_ASSERT(res.empty());
    }

    Y_UNIT_TEST(CanChangeDisabled) {
        NKikimrConfig::TStateStorageConfig cur;
        FillRing(cur.MutableRing());
        cur.MutableRing()->MutableRing(0)->SetIsDisabled(true);
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        proposed.MutableRing()->MutableRing(0)->AddNode(100);
        auto res = ValidateStateStorageConfig("StateStorage", cur, proposed);
        UNIT_ASSERT(res.empty());
    }

    Y_UNIT_TEST(ChangesNotAllowed) {
        NKikimrConfig::TStateStorageConfig cur;
        FillRing(cur.MutableRing());
        NKikimrConfig::TStateStorageConfig proposed;
        FillRing(proposed.MutableRing());
        proposed.MutableRing()->MutableRing(0)->AddNode(100);
        auto res = ValidateStateStorageConfig("StateStorage", cur, proposed);
        UNIT_ASSERT(res.StartsWith("StateStorage ring #0differs from# Ring"));
    }

    Y_UNIT_TEST(ChangeNToSelectRequiresNewReplicaIds) {
        NKikimrConfig::TStateStorageConfig primary;
        FillRing(primary.AddRingGroups(), 3, 3);

        auto target = primary;
        auto* group = target.AddRingGroups();
        FillRing(group, 3, 1);
        group->SetWriteOnly(true);
        group->SetRingGroupActorIdOffset(100);
        auto res = ValidateStateStorageConfig("StateStorage", primary, target);
        UNIT_ASSERT_C(res.empty(), res);

        auto current = target;
        current.MutableRingGroups(1)->SetNToSelect(3);
        res = ValidateStateStorageConfig("StateStorage", current, target);
        UNIT_ASSERT_STRING_CONTAINS(res, "from a changed WriteOnly ring group");

        target.MutableRingGroups(1)->SetRingGroupActorIdOffset(200);
        res = ValidateStateStorageConfig("StateStorage", current, target);
        UNIT_ASSERT_C(res.empty(), res);
    }

    Y_UNIT_TEST(WriteOnlyRingMembershipIsImmutable) {
        NKikimrConfig::TStateStorageConfig current;
        FillRing(current.AddRingGroups(), 3, 3);
        auto* group = current.AddRingGroups();
        group->SetNToSelect(1);
        group->SetWriteOnly(true);
        group->SetRingGroupActorIdOffset(100);
        group->AddRing()->AddNode(1);

        auto expanded = current;
        expanded.MutableRingGroups(1)->MutableRing(0)->AddNode(2);
        auto res = ValidateStateStorageConfig("StateStorage", current, expanded);
        UNIT_ASSERT_STRING_CONTAINS(res, "from a changed WriteOnly ring group");
        res = ValidateStateStorageConfig("StateStorage", expanded, current);
        UNIT_ASSERT_STRING_CONTAINS(res, "from a changed WriteOnly ring group");

        expanded.MutableRingGroups(1)->SetRingGroupActorIdOffset(200);
        res = ValidateStateStorageConfig("StateStorage", current, expanded);
        UNIT_ASSERT_C(res.empty(), res);

        auto promoted = expanded;
        promoted.MutableRingGroups(1)->ClearWriteOnly();
        promoted.MutableRingGroups()->SwapElements(0, 1);
        res = ValidateStateStorageConfig("StateStorage", expanded, promoted);
        UNIT_ASSERT_C(res.empty(), res);
    }

    Y_UNIT_TEST(CanReassignNodeInMultiGroupConfig) {
        NKikimrConfig::TStateStorageConfig current;
        FillRing(current.AddRingGroups());
        FillRing(current.AddRingGroups());
        current.MutableRingGroups(1)->SetRingGroupActorIdOffset(100);

        auto disabled = current;
        auto* disabledRing = disabled.MutableRingGroups(1)->MutableRing(0);
        disabledRing->SetIsDisabled(true);

        auto res = ValidateStateStorageConfig("StateStorage", current, disabled);
        UNIT_ASSERT_C(!res.empty(), res);
        res = ValidateStateStorageConfig("StateStorage", current, disabled, true);
        UNIT_ASSERT_C(res.empty(), res);

        auto replaced = disabled;
        replaced.MutableRingGroups(1)->MutableRing(0)->ClearIsDisabled();
        replaced.MutableRingGroups(1)->MutableRing(0)->MutableNode()->Set(0, 1000);
        res = ValidateStateStorageConfig("StateStorage", disabled, replaced, true);
        UNIT_ASSERT_C(res.empty(), res);

        auto writeOnly = disabled;
        writeOnly.MutableRingGroups(1)->SetWriteOnly(true);
        auto reassigned = replaced;
        reassigned.MutableRingGroups(1)->SetWriteOnly(true);
        res = ValidateStateStorageConfig("StateStorage", writeOnly, reassigned, true);
        UNIT_ASSERT_STRING_CONTAINS(res, "ring group #1 ring #0 differs");

        auto unsafe = current;
        unsafe.MutableRingGroups(1)->MutableRing(0)->MutableNode()->Set(0, 1000);
        res = ValidateStateStorageConfig("StateStorage", current, unsafe, true);
        UNIT_ASSERT_C(!res.empty(), res);

        auto evenSelection = current;
        evenSelection.MutableRingGroups(1)->SetNToSelect(4);
        evenSelection.MutableRingGroups(1)->MutableRing(0)->SetIsDisabled(true);
        auto lostEvenQuorum = evenSelection;
        lostEvenQuorum.MutableRingGroups(1)->MutableRing(1)->SetIsDisabled(true);
        res = ValidateStateStorageConfig("StateStorage", evenSelection, lostEvenQuorum, true);
        UNIT_ASSERT_C(!res.empty(), res);
    }

    Y_UNIT_TEST(ValidateConfigSelfManagement) {
        NKikimrConfig::TAppConfig proposed;
        proposed.MutableSelfManagementConfig()->SetEnabled(true);
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(ValidateConfigInferPDiskSlotSizeSettings) {
        NKikimrConfig::TAppConfig proposed;
        auto* inferSettings = proposed.MutableBlobStorageConfig()->MutableInferPDiskSlotCountSettings();
        inferSettings->MutableRot()->SetSlotSize(600ull << 30);
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_C(err[0].Contains("MaxSlots is mandatory with SlotSize or UnitSize"), err[0]);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        inferSettings->MutableRot()->SetMaxSlots(16);
        err.clear();
        res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);

        inferSettings->MutableRot()->SetUnitSize(100ull << 30);
        err.clear();
        res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_C(err[0].Contains("SlotSize is mutually exclusive with UnitSize"), err[0]);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigPDiskSchedulerWeights) {
        NKikimrConfig::TAppConfig proposed;
        auto* cfg = proposed.MutableBlobStorageConfig()
            ->AddDefineHostConfig()
            ->AddDrive()
            ->MutablePDiskConfig();
        auto checkError = [&](TStringBuf field) {
            std::vector<TString> err;
            UNIT_ASSERT_EQUAL(ValidateConfig(proposed, err), EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
            UNIT_ASSERT_C(err[0].Contains(field), err[0]);
            cfg->Clear();
        };

        for (const char* name : {"BytesSchedulerWeight", "LogWeight", "FreshWeight", "CompWeight",
                "SyncLogWeight", "HugeWeight", "FastReadWeight", "OtherReadWeight", "LoadWeight", "LowReadWeight"}) {
            const auto* field = cfg->GetDescriptor()->FindFieldByName(name);
            UNIT_ASSERT(field);
            cfg->GetReflection()->SetUInt64(cfg, field, 0);
            checkError(name);
        }

        cfg->SetLogWeight(Max<ui64>());
        checkError("overflow");
        cfg->SetLogWeight(2);
        cfg->SetBytesSchedulerWeight(Max<ui64>());
        checkError("overflow");
        cfg->SetFastReadWeight(Max<ui64>());
        checkError("overflow");
        cfg->SetLowReadWeight(Max<ui64>());
        checkError("overflow");
        // Both huge gates fit individually, but their sum exceeds the per-owner limit.
        cfg->SetHugeWeight((Max<ui64>() / 256) / 15);
        checkError("overflow");

        cfg->SetBytesSchedulerWeight(2);
        cfg->SetLowReadWeight(42);
        std::vector<TString> err;
        UNIT_ASSERT_EQUAL(ValidateConfig(proposed, err), EValidationResult::Ok);
        UNIT_ASSERT(err.empty());
    }

    Y_UNIT_TEST(StartupPDiskSchedulerWarningsPreserveErrors) {
        NKikimrConfig::TAppConfig config;
        auto* bs = config.MutableBlobStorageConfig();
        auto* host = bs->AddDefineHostConfig();
        host->MutableDefaultHostPDiskConfig()->SetLogWeight(Max<ui64>());
        auto* pdisk = bs->MutableServiceSet()->AddPDisks()->MutablePDiskConfig();
        pdisk->SetLowReadWeight(0);

        std::vector<TString> messages;
        UNIT_ASSERT_EQUAL(ValidateConfig(config, messages, EConfigValidationMode::Startup), EValidationResult::Warn);
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 2);
        UNIT_ASSERT_STRING_CONTAINS(messages[0], "overflow");
        UNIT_ASSERT_STRING_CONTAINS(messages[1], "LowReadWeight");

        pdisk->SetMaxSlots(2);
        messages.clear();
        UNIT_ASSERT_EQUAL(ValidateConfig(config, messages, EConfigValidationMode::Startup), EValidationResult::Error);
        UNIT_ASSERT_STRING_CONTAINS(messages.front(), "MaxSlots requires ExpectedSlotSize");
    }

    Y_UNIT_TEST(ValidateConfigExpectedSlotSizeRequiresMaxSlots) {
        NKikimrConfig::TAppConfig proposed;
        auto* pdiskConfig = proposed.MutableBlobStorageConfig()
            ->AddDefineHostConfig()
            ->AddDrive()
            ->MutablePDiskConfig();
        pdiskConfig->SetExpectedSlotSize(600ull << 30);

        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_C(err[0].Contains("ExpectedSlotSize requires MaxSlots"), err[0]);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        pdiskConfig->SetMaxSlots(16);
        err.clear();
        res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);

        pdiskConfig->SetExpectedSlotCount(4);
        err.clear();
        res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_C(err[0].Contains("ExpectedSlotSize is mutually exclusive with ExpectedSlotCount"), err[0]);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigMaxSlotsRequiresExpectedSlotSize) {
        NKikimrConfig::TAppConfig proposed;
        auto* pdiskConfig = proposed.MutableBlobStorageConfig()
            ->AddDefineHostConfig()
            ->AddDrive()
            ->MutablePDiskConfig();
        pdiskConfig->SetMaxSlots(16);

        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 1);
        UNIT_ASSERT_C(err[0].Contains("MaxSlots requires ExpectedSlotSize"), err[0]);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);

        pdiskConfig->SetExpectedSlotSize(600ull << 30);
        err.clear();
        res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(ValidateConfigDomainEmpty) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        domains->AddStateStorage();
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 1);
        UNIT_ASSERT_EQUAL(err[0], "Domains is not defined in DomainsConfig");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigSSId) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        domains->AddDomain()->AddSSId(10);
        auto* ss = domains->AddStateStorage();
        ss->SetSSId(1);
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 1);
        UNIT_ASSERT_EQUAL(err[0], "State storage config is not defined in DomainsConfig section");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigBad) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        domains->AddDomain()->AddSSId(1);
        auto* ss = domains->AddStateStorage();
        ss->SetSSId(1);
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 1);
        UNIT_ASSERT_EQUAL(err[0], "New StateStorage configuration is not filled in");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigValidatesStateStorage) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        domains->AddDomain()->AddSSId(1);
        auto* ss = domains->AddStateStorage();
        ss->SetSSId(1);
        FillRing(ss->MutableRing());
        ss->MutableRing()->SetNToSelect(10);
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 1);
        UNIT_ASSERT_EQUAL(err[0], "StateStorage Ring.NToSelect# 10 must be in [1, 8] (number of configured rings)");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }

    Y_UNIT_TEST(ValidateConfigRejectsPathAliasChains) {
        NKikimrConfig::TAppConfig config;
        auto* first = config.MutableResourcePathPrefixMapping()->AddRules();
        first->SetSrc("/alias");
        first->SetDst("/local");
        auto* second = config.MutableResourcePathPrefixMapping()->AddRules();
        second->SetSrc("/local/nested");
        second->SetDst("/other");
        std::vector<TString> errors = {"prior validation warning"};
        UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), EValidationResult::Error);
        UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(errors.front(), "resource_path_prefix_mapping rule 1");
        UNIT_ASSERT_STRING_CONTAINS(errors.front(), "of rule 2");
    }

    Y_UNIT_TEST(ValidateConfigGood) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        domains->AddDomain()->AddSSId(1);
        auto* ss = domains->AddStateStorage();
        ss->SetSSId(1);
        FillRing(ss->MutableRing());
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(ValidateConfigAcceptsIndependentPathAliases) {
        NKikimrConfig::TAppConfig config;
        auto* domains = config.MutableDomainsConfig();
        domains->AddDomain()->AddSSId(1);
        auto* ss = domains->AddStateStorage();
        ss->SetSSId(1);
        FillRing(ss->MutableRing());
        auto* rule = config.MutableResourcePathPrefixMapping()->AddRules();
        rule->SetSrc("/alias");
        rule->SetDst("/local");
        std::vector<TString> errors;
        UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), EValidationResult::Ok);
        UNIT_ASSERT(errors.empty());
    }

    Y_UNIT_TEST(ValidateConfigExplicitGood) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        FillRing(domains->MutableExplicitStateStorageConfig()->MutableRing());
        FillRing(domains->MutableExplicitStateStorageBoardConfig()->MutableRing());
        FillRing(domains->MutableExplicitSchemeBoardConfig()->MutableRing());
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_VALUES_EQUAL(err.size(), 0);
        UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
    }

    Y_UNIT_TEST(ValidateConfigExplicitBad) {
        NKikimrConfig::TAppConfig proposed;
        auto* domains = proposed.MutableDomainsConfig();
        FillRing(domains->MutableExplicitStateStorageConfig()->MutableRing());
        FillRing(domains->MutableExplicitSchemeBoardConfig()->MutableRing());
        std::vector<TString> err;
        auto res = ValidateConfig(proposed, err);
        UNIT_ASSERT_EQUAL(err.size(), 1);
        UNIT_ASSERT_EQUAL(err[0], "Domains is not defined in DomainsConfig");
        UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
    }
}

Y_UNIT_TEST_SUITE(ConfigV2GrpcValidation) {
    void CheckValidation(const NKikimrConfig::TAppConfig& config, bool valid) {
        std::vector<TString> errors;
        UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), valid ? EValidationResult::Ok : EValidationResult::Error);
        if (valid) {
            UNIT_ASSERT(errors.empty());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(errors.front(), "FeatureFlags.SwitchToConfigV2");
        }
    }

    Y_UNIT_TEST_TWIN(ServiceLists, ssl) {
        struct TTestCase {
            TVector<TString> Services;
            TVector<TString> Enabled;
            TVector<TString> Disabled;
            bool Valid;
        };
        const TTestCase cases[] = {
            {{}, {}, {}, true},
            {{"cms"}, {}, {}, false},
            {{"cms", "config"}, {}, {}, true},
            {{"cms"}, {"config"}, {}, true},
            {{}, {}, {"config"}, false},
            {{"cms", "config"}, {}, {"config"}, false},
            {{"cms"}, {"config"}, {"config"}, false},
            {{}, {"cms"}, {"cms"}, true},
        };
        for (const auto& testCase : cases) {
            NKikimrConfig::TAppConfig config;
            config.MutableFeatureFlags()->SetSwitchToConfigV2(true);
            auto& grpcConfig = *config.MutableGRpcConfig();
            if (ssl) {
                grpcConfig.SetSslPort(2135);
            } else {
                grpcConfig.SetPort(2135);
            }
            for (const auto& service : testCase.Services) {
                grpcConfig.AddServices(service);
            }
            for (const auto& service : testCase.Enabled) {
                grpcConfig.AddServicesEnabled(service);
            }
            for (const auto& service : testCase.Disabled) {
                grpcConfig.AddServicesDisabled(service);
            }
            CheckValidation(config, testCase.Valid);
            config.MutableFeatureFlags()->SetSwitchToConfigV2(false);
            CheckValidation(config, true);
        }
    }

    Y_UNIT_TEST(WithoutGrpc) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetSwitchToConfigV2(true);
        CheckValidation(config, true);

        auto& grpcConfig = *config.MutableGRpcConfig();
        grpcConfig.AddServices("cms");
        CheckValidation(config, true);

        grpcConfig.SetPort(2135);
        grpcConfig.SetStartGRpcProxy(false);
        CheckValidation(config, true);
    }

    Y_UNIT_TEST_TWIN(ExtEndpoints, ssl) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetSwitchToConfigV2(true);
        auto& grpcConfig = *config.MutableGRpcConfig();
        grpcConfig.SetPort(2135);
        grpcConfig.AddServicesDisabled("config");
        auto& endpoint = *grpcConfig.AddExtEndpoints();
        CheckValidation(config, false);

        if (ssl) {
            endpoint.SetSslPort(2136);
        } else {
            endpoint.SetPort(2136);
        }
        CheckValidation(config, true);

        endpoint.AddServices("cms");
        CheckValidation(config, false);
        endpoint.AddServicesEnabled("config");
        CheckValidation(config, true);
        endpoint.AddServicesDisabled("config");
        CheckValidation(config, false);

        grpcConfig.ClearServicesDisabled();
        CheckValidation(config, true);
        grpcConfig.ClearPort();
        CheckValidation(config, false);
        endpoint.ClearServicesDisabled();
        CheckValidation(config, true);
    }
}

Y_UNIT_TEST_SUITE(NbsConsoleLogConfigValidation) {
    Y_UNIT_TEST(ShouldDefaultToInfo) {
        NKikimrConfig::TAppConfig config;
        UNIT_ASSERT_VALUES_EQUAL(config.GetNbsConfig().GetConsoleLogLevel(), 5);
        std::vector<TString> errors;
        UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), EValidationResult::Ok);
        UNIT_ASSERT(errors.empty());
    }

    Y_UNIT_TEST(ShouldAcceptSupportedLevels) {
        for (ui32 level = 0; level <= 8; ++level) {
            NKikimrConfig::TAppConfig config;
            config.MutableNbsConfig()->SetConsoleLogLevel(level);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedLevels) {
        for (ui32 level: {9u, 256u, Max<ui32>()}) {
            NKikimrConfig::TAppConfig config;
            config.MutableNbsConfig()->SetConsoleLogLevel(level);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(ValidateConfig(config, errors), EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                errors.front(),
                TStringBuilder() << "NbsConfig.ConsoleLogLevel: expected 0..8, got " << level);
        }
    }
}

Y_UNIT_TEST_SUITE(NbsFrontendConfigValidation) {
    Y_UNIT_TEST(ShouldAcceptDisabledFrontend) {
        {
            NKikimrConfig::TAppConfig config;
            std::vector<TString> errors;

            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }

        {
            NKikimrConfig::TAppConfig config;
            config.MutableNbsConfig()->MutableNbsFrontendConfig();
            std::vector<TString> errors;

            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }

        {
            NKikimrConfig::TAppConfig config;
            config.MutableNbsConfig()
                ->MutableNbsFrontendConfig()
                ->SetEnabled(false);
            std::vector<TString> errors;

            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }
    }

    Y_UNIT_TEST(ShouldAcceptEnabledFrontend) {
        NKikimrConfig::TAppConfig config;
        config.MutableNbsConfig()->SetEnabled(true);
        config.MutableNbsConfig()
            ->MutableNbsFrontendConfig()
            ->SetEnabled(true);
        config.MutableGRpcConfig()->SetStartGRpcProxy(true);
        config.MutableGRpcConfig()->SetPort(2135);
        std::vector<TString> errors;

        UNIT_ASSERT_EQUAL(
            ValidateConfig(config, errors),
            EValidationResult::Ok);
        UNIT_ASSERT(errors.empty());
    }

    Y_UNIT_TEST(ShouldRejectInvalidEnabledFrontend) {
        struct TTestCase
        {
            bool NbsEnabled;
            bool HasGrpcConfig;
            bool StartGrpcProxy;
            ui32 Port;
            TString ExpectedError;
        };

        const TVector<TTestCase> testCases = {
            {
                .NbsEnabled = false,
                .HasGrpcConfig = true,
                .StartGrpcProxy = true,
                .Port = 2135,
                .ExpectedError =
                    "NbsConfig.Enabled: expected true when "
                    "NbsConfig.NbsFrontendConfig.Enabled=true, got false",
            },
            {
                .NbsEnabled = true,
                .HasGrpcConfig = false,
                .ExpectedError =
                    "GRpcConfig: required when "
                    "NbsConfig.NbsFrontendConfig.Enabled=true, got missing",
            },
            {
                .NbsEnabled = true,
                .HasGrpcConfig = true,
                .StartGrpcProxy = false,
                .Port = 2135,
                .ExpectedError =
                    "GRpcConfig.StartGRpcProxy: expected true when "
                    "NbsConfig.NbsFrontendConfig.Enabled=true, got false",
            },
            {
                .NbsEnabled = true,
                .HasGrpcConfig = true,
                .StartGrpcProxy = true,
                .Port = 65536,
                .ExpectedError =
                    "GRpcConfig.Port: expected 1..65535 when "
                    "NbsConfig.NbsFrontendConfig.Enabled=true, got 65536",
            },
        };

        for (const auto& testCase: testCases) {
            NKikimrConfig::TAppConfig config;
            config.MutableNbsConfig()->SetEnabled(testCase.NbsEnabled);
            config.MutableNbsConfig()
                ->MutableNbsFrontendConfig()
                ->SetEnabled(true);
            if (testCase.HasGrpcConfig) {
                config.MutableGRpcConfig()->SetStartGRpcProxy(
                    testCase.StartGrpcProxy);
                config.MutableGRpcConfig()->SetPort(testCase.Port);
            }
            std::vector<TString> errors;

            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(errors.front(), testCase.ExpectedError);
        }
    }
}

Y_UNIT_TEST_SUITE(NbsIcv2ConfigValidation) {
    auto MakeEnabledFrontend = [] {
        NKikimrConfig::TAppConfig config;
        config.MutableNbsConfig()->SetEnabled(true);
        config.MutableNbsConfig()->MutableNbsFrontendConfig()->SetEnabled(true);
        config.MutableGRpcConfig()->SetStartGRpcProxy(true);
        config.MutableGRpcConfig()->SetPort(2135);
        return config;
    };

    Y_UNIT_TEST(ShouldAcceptDisabledAndEnabledIcv2) {
        {
            auto config = MakeEnabledFrontend();
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }

        {
            auto config = MakeEnabledFrontend();
            auto* icv2 = config.MutableNbsConfig()
                             ->MutableNbsFrontendConfig()
                             ->MutableIcv2Config();
            icv2->SetEnabled(false);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }

        {
            auto config = MakeEnabledFrontend();
            auto* icv2 = config.MutableNbsConfig()
                             ->MutableNbsFrontendConfig()
                             ->MutableIcv2Config();
            icv2->SetEnabled(true);
            icv2->SetPort(29766);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Ok);
            UNIT_ASSERT(errors.empty());
        }
    }

    Y_UNIT_TEST(ShouldRejectInvalidEnabledIcv2) {
        {
            auto config = MakeEnabledFrontend();
            config.MutableNbsConfig()
                ->MutableNbsFrontendConfig()
                ->SetEnabled(false);
            auto* icv2 = config.MutableNbsConfig()
                             ->MutableNbsFrontendConfig()
                             ->MutableIcv2Config();
            icv2->SetEnabled(true);
            icv2->SetPort(29766);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                errors.front(),
                "NbsConfig.NbsFrontendConfig.Enabled: expected true when "
                "NbsConfig.NbsFrontendConfig.Icv2Config.Enabled=true, got "
                "false");
        }

        {
            auto config = MakeEnabledFrontend();
            config.MutableNbsConfig()
                ->MutableNbsFrontendConfig()
                ->MutableIcv2Config()
                ->SetEnabled(true);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                errors.front(),
                "NbsConfig.NbsFrontendConfig.Icv2Config.Port: expected "
                "1..65535 when Icv2Config.Enabled=true, got missing");
        }

        {
            auto config = MakeEnabledFrontend();
            auto* icv2 = config.MutableNbsConfig()
                             ->MutableNbsFrontendConfig()
                             ->MutableIcv2Config();
            icv2->SetEnabled(true);
            icv2->SetPort(0);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                errors.front(),
                "NbsConfig.NbsFrontendConfig.Icv2Config.Port: expected "
                "1..65535 when Icv2Config.Enabled=true, got 0");
        }

        {
            auto config = MakeEnabledFrontend();
            auto* icv2 = config.MutableNbsConfig()
                             ->MutableNbsFrontendConfig()
                             ->MutableIcv2Config();
            icv2->SetEnabled(true);
            icv2->SetPort(29766);
            icv2->SetMaxIncomingConnections(0);
            std::vector<TString> errors;
            UNIT_ASSERT_EQUAL(
                ValidateConfig(config, errors),
                EValidationResult::Error);
            UNIT_ASSERT_VALUES_EQUAL(errors.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                errors.front(),
                "NbsConfig.NbsFrontendConfig.Icv2Config."
                "MaxIncomingConnections: expected nonzero, got 0");
        }
    }
}

Y_UNIT_TEST_SUITE(MonitoringConfigValidation) {
    Y_UNIT_TEST(RequireCountersAuthentication) {
        { // Without security config
            NKikimrConfig::TAppConfig config;
            config.MutableMonitoringConfig()->SetRequireCountersAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "Setting EnforceUserTokenRequirement is disabled, but RequireCountersAuthentication is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With EnforceUserTokenRequirement disabled
            NKikimrConfig::TAppConfig config;
            config.MutableDomainsConfig()->MutableSecurityConfig()->SetEnforceUserTokenRequirement(false);
            config.MutableMonitoringConfig()->SetRequireCountersAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "Setting EnforceUserTokenRequirement is disabled, but RequireCountersAuthentication is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With EnforceUserTokenRequirement enabled
            NKikimrConfig::TAppConfig config;
            config.MutableDomainsConfig()->MutableSecurityConfig()->SetEnforceUserTokenRequirement(true);
            config.MutableMonitoringConfig()->SetRequireCountersAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 0);
            UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
        }
    }

    Y_UNIT_TEST(RequireHealthcheckAuthentication) {
        { // Without security config
            NKikimrConfig::TAppConfig config;
            config.MutableMonitoringConfig()->SetRequireHealthcheckAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "Setting EnforceUserTokenRequirement is disabled, but RequireHealthcheckAuthentication is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With EnforceUserTokenRequirement disabled
            NKikimrConfig::TAppConfig config;
            config.MutableDomainsConfig()->MutableSecurityConfig()->SetEnforceUserTokenRequirement(false);
            config.MutableMonitoringConfig()->SetRequireHealthcheckAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "Setting EnforceUserTokenRequirement is disabled, but RequireHealthcheckAuthentication is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With EnforceUserTokenRequirement enabled
            NKikimrConfig::TAppConfig config;
            config.MutableDomainsConfig()->MutableSecurityConfig()->SetEnforceUserTokenRequirement(true);
            config.MutableMonitoringConfig()->SetRequireHealthcheckAuthentication(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 0);
            UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
        }
    }

    Y_UNIT_TEST(ClientCertificateRequired) {
        { // Without monitoring TLS certificate data
            NKikimrConfig::TAppConfig config;
            config.MutableMonitoringConfig()->SetClientCertificateRequired(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "Monitoring server certificate is not set, but ClientCertificateRequired is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With server certificate, but without CA
            NKikimrConfig::TAppConfig config;
            auto* monitoringConfig = config.MutableMonitoringConfig();
            monitoringConfig->SetMonitoringCertificateFile("/path/to/cert.pem");
            monitoringConfig->SetMonitoringPrivateKeyFile("/path/to/key.pem");
            monitoringConfig->SetClientCertificateRequired(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "MonitoringCaFile is not set, but ClientCertificateRequired is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With server certificate and CA
            NKikimrConfig::TAppConfig config;
            auto* monitoringConfig = config.MutableMonitoringConfig();
            monitoringConfig->SetMonitoringCertificateFile("/path/to/cert.pem");
            monitoringConfig->SetMonitoringPrivateKeyFile("/path/to/key.pem");
            monitoringConfig->SetMonitoringCaFile("/path/to/ca.pem");
            monitoringConfig->SetClientCertificateRequired(true);
            std::vector<TString> msg;
            auto res = ValidateMonitoringConfig(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 0);
            UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
        }
    }
}

Y_UNIT_TEST_SUITE(ClientCertificateAuthorizationValidation) {
    Y_UNIT_TEST(ClientCertificateRequired) {
        { // Without RequestClientCertificate
            NKikimrConfig::TAppConfig config;
            config.MutableClientCertificateAuthorization()->SetClientCertificateRequired(true);
            std::vector<TString> msg;
            auto res = ValidateClientCertificateAuthorization(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "RequestClientCertificate is disabled, but ClientCertificateRequired is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
        { // With RequestClientCertificate, with CA file
            NKikimrConfig::TAppConfig config;
            auto* clientCertificateAuthorization = config.MutableClientCertificateAuthorization();
            clientCertificateAuthorization->SetRequestClientCertificate(true);
            clientCertificateAuthorization->SetClientCertificateRequired(true);
            config.MutableGRpcConfig()->SetPathToCaFile("/path/to/ca.pem");
            std::vector<TString> msg;
            auto res = ValidateClientCertificateAuthorization(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 0);
            UNIT_ASSERT_EQUAL(res, EValidationResult::Ok);
        }
        { // With RequestClientCertificate, but without CA file
            NKikimrConfig::TAppConfig config;
            auto* clientCertificateAuthorization = config.MutableClientCertificateAuthorization();
            clientCertificateAuthorization->SetRequestClientCertificate(true);
            clientCertificateAuthorization->SetClientCertificateRequired(true);
            std::vector<TString> msg;
            auto res = ValidateClientCertificateAuthorization(config, msg);
            UNIT_ASSERT_VALUES_EQUAL(msg.size(), 1);
            UNIT_ASSERT_EQUAL(msg[0], "gRPC CA is not set, but ClientCertificateRequired is enabled");
            UNIT_ASSERT_EQUAL(res, EValidationResult::Error);
        }
    }
}
