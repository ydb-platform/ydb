#include "blobstorage_groupinfo.h"
#include "blobstorage_groupinfo_data_check.h"
#include "blobstorage_groupinfo_iter.h"
#include "blobstorage_groupinfo_sets.h"
#include "blobstorage_groupinfo_partlayout.h"
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <library/cpp/testing/unittest/registar.h>

#include <bit>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TBlobStorageGroupInfoTest) {

    Y_UNIT_TEST(SubgroupQuorumForTopologyErasures) {
        for (TErasureType::EErasureSpecies species : {TErasureType::ErasureNone, TErasureType::Erasure4Plus2Block,
                TErasureType::Erasure8Plus2Block, TErasureType::Erasure4Plus3Block,
                TErasureType::Erasure3Plus3Block, TErasureType::ErasureMirror3of4}) {
            TBlobStorageGroupInfo info(species);
            TBlobStorageGroupInfo::TVDiskIds disks;
            ui32 hash = 42;
            info.PickSubgroup(hash, &disks, nullptr);
            const TBlobStorageGroupInfo::ISubgroupQuorumChecker* checker = info.GetSubgroupQuorumChecker(hash);
            UNIT_ASSERT(checker == &info.GetQuorumChecker());
            UNIT_ASSERT(checker == info.GetSubgroupQuorumChecker(disks.front()));
            TBlobStorageGroupInfo::TSubgroupVDisks noFailures(&info.GetTopology());
            TSubgroupPartLayout parts;
            UNIT_ASSERT(!checker->CheckWriteQuorumForLayout(parts));
            UNIT_ASSERT(!checker->CheckEnsuredLayout(parts, noFailures));
            UNIT_ASSERT(checker->CheckEnsuredLayout(parts, ~noFailures));
            for (ui32 disk = 0; disk < disks.size(); ++disk) {
                for (ui32 part = 0; part < info.Type.TotalPartCount(); ++part) {
                    if (info.Type.PartFits(part + 1, disk)) {
                        parts.AddItem(disk, part, info.Type);
                    }
                }
                bool full = info.GetQuorumChecker().GetBlobState(parts, noFailures) == TBlobStorageGroupInfo::EBS_FULL;
                UNIT_ASSERT_VALUES_EQUAL(checker->CheckWriteQuorumForLayout(parts), full);
                UNIT_ASSERT_VALUES_EQUAL(checker->CheckQuorumForLayout(parts), full);
            }
            UNIT_ASSERT(checker->CheckWriteQuorumForLayout(parts));
        }
    }

    Y_UNIT_TEST(ParityBlockIntegrity) {
        for (auto species : {TErasureType::Erasure4Plus2Block, TErasureType::Erasure8Plus2Block}) {
            const TBlobStorageGroupInfo info(species);
            const auto& type = info.Type;
            const auto& checker = info.GetTopology().GetDataIntegrityChecker();
            for (auto crc : {TErasureType::CrcModeNone, TErasureType::CrcModeWholePart}) {
                for (ui32 size : {0, 1, 639, 640, 641, 4097}) {
                    const TLogoBlobID id(1, 1, 1, 0, size, 0, 0, crc);
                    const TString data(size, 'x');
                    TDataPartSet encoded;
                    type.SplitData(crc, data, encoded);
                    TBlobStorageGroupInfo::IDataIntegrityChecker::TPartsData parts;
                    parts.Parts.resize(type.TotalPartCount());
                    for (ui32 part = 0; part < type.TotalPartCount(); ++part) {
                        parts.Parts[part].emplace_back(part, encoded.Parts[part].OwnedString);
                        const TString contiguous = encoded.Parts[part].OwnedString.ConvertToString();
                        UNIT_ASSERT(CheckCrcAtTheEnd(crc, TContiguousSpan(contiguous.data(), contiguous.size())));
                    }
                    const auto check = [&](const auto& input, bool expected) {
                        const auto result = checker.GetDataState(id, input, '\n');
                        UNIT_ASSERT_VALUES_EQUAL_C(result.IsOk, expected,
                            "species# " << species << " crc# " << static_cast<ui32>(crc) << " size# " << size << " " << result.DataInfo);
                        return result;
                    };
                    check(parts, true);
                    for (ui32 count : {type.DataParts() - 1, type.DataParts(), type.TotalPartCount() - 1}) {
                        auto subset = parts;
                        for (ui32 part = count; part < type.TotalPartCount(); ++part) {
                            subset.Parts[part].clear();
                        }
                        check(subset, true);
                    }
                    for (ui32 part = 0; part < type.TotalPartCount(); ++part) {
                        auto copies = parts;
                        copies.Parts[part].emplace_back(type.TotalPartCount(), copies.Parts[part].front().second);
                        check(copies, true);
                        TString bad = encoded.Parts[part].OwnedString.ConvertToString();
                        if (!bad.empty()) {
                            bad.Detach()[0] ^= 1;
                            copies.Parts[part].back().second = TRope(bad);
                            const auto result = check(copies, false);
                            if (crc == TErasureType::CrcModeNone) {
                                UNIT_ASSERT_STRING_CONTAINS(result.DataInfo, "ver1");
                                UNIT_ASSERT_STRING_CONTAINS(result.DataInfo, "CHECK part ");
                            }
                            copies = parts;
                            copies.Parts[part].front().second = TRope(bad);
                            check(copies, false);
                        }
                        copies = parts;
                        copies.Parts[part].front().second = TRope(TString(bad.size() + 1, 'x'));
                        check(copies, false);
                    }
                }
            }
        }
    }



    Y_UNIT_TEST(ParityBlockIntegrityRestoreLimit) {
        for (auto species : {TErasureType::Erasure4Plus2Block, TErasureType::Erasure8Plus2Block}) {
            const TBlobStorageGroupInfo info(species);
            const auto& checker = info.GetTopology().GetDataIntegrityChecker();
            const ui32 totalParts = info.Type.TotalPartCount();
            const TLogoBlobID id(1, 1, 1, 0, 640, 0);
            TDataPartSet encoded;
            info.Type.SplitData(TErasureType::CrcModeNone, TString(id.BlobSize(), 'x'), encoded);
            TBlobStorageGroupInfo::IDataIntegrityChecker::TPartsData parts;
            parts.Parts.resize(totalParts);
            for (ui32 part = 0; part < totalParts; ++part) {
                parts.Parts[part].emplace_back(part, encoded.Parts[part].OwnedString);
            }
            const auto healthy = checker.GetDataState(id, parts, '\n', 1);
            UNIT_ASSERT_C(healthy.IsOk, healthy.DataInfo);
            UNIT_ASSERT(!healthy.DataInfo.Contains("truncated"));

            TString bad = encoded.Parts[0].OwnedString.ConvertToString();
            bad.Detach()[0] ^= 1;
            parts.Parts[0].front().second = TRope(bad);
            const auto corrupted = checker.GetDataState(id, parts, '\n', 1);
            UNIT_ASSERT(!corrupted.IsOk);
            UNIT_ASSERT_STRING_CONTAINS(corrupted.DataInfo, "Erasure diagnostics truncated after 1 restores");
            parts.Parts[0].front().second = encoded.Parts[0].OwnedString;
            parts.Parts[0].emplace_back(totalParts, TRope(bad));
            const auto unlimited = checker.GetDataState(id, parts, '\n');
            UNIT_ASSERT(!unlimited.IsOk);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetDataState(id, parts, '\n', 0).DataInfo, unlimited.DataInfo);
            // Each omitted pair needs one restore, plus one more if part 1 is among the inputs.
            const ui32 restores = (totalParts - 1) * (totalParts - 1);
            for (ui32 limit : {1u, restores - 1, restores, restores + 1}) {
                const auto result = checker.GetDataState(id, parts, '\n', limit);
                UNIT_ASSERT(!result.IsOk);
                if (limit < restores) {
                    UNIT_ASSERT_STRING_CONTAINS(result.DataInfo,
                        TStringBuilder() << "Erasure diagnostics truncated after " << limit << " restores");
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(result.DataInfo, unlimited.DataInfo);
                }
            }

            // Three distinct copies of every part exercise truncation inside the recursive version search.
            for (ui32 part = 0; part < totalParts; ++part) {
                parts.Parts[part].resize(1);
                for (ui32 version : {1u, 2u}) {
                    bad = encoded.Parts[part].OwnedString.ConvertToString();
                    bad.Detach()[0] ^= version;
                    parts.Parts[part].emplace_back(totalParts + version - 1, TRope(bad));
                }
            }
            const auto result = checker.GetDataState(id, parts, '\n', 100);
            UNIT_ASSERT(!result.IsOk);
            UNIT_ASSERT_STRING_CONTAINS(result.DataInfo, "Erasure diagnostics truncated after 100 restores");
        }
    }

    Y_UNIT_TEST(FailRealmStateDefaults) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        const TBlobStorageGroupType type(TBlobStorageGroupType::ErasureMirror3dc);
        TBlobStorageGroupInfo info(type, 1, 3, 3);
        TBlobStorageGroupInfo fromTopology(TBlobStorageGroupInfo::TTopology(type, 3, 3, 1),
            TBlobStorageGroupInfo::TDynamicInfo(info.GroupID, 1), "");
        for (ui32 realm = 0; realm < 3; ++realm) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(info.GetFailRealmState(realm)), static_cast<ui32>(TDataCenterState::INCLUDED));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(fromTopology.GetFailRealmState(realm)), static_cast<ui32>(TDataCenterState::INCLUDED));
            UNIT_ASSERT(info.IsFailRealmIncluded(realm));
            UNIT_ASSERT(!info.IsFailRealmExcluded(realm));
            UNIT_ASSERT(!info.IsFailRealmRecovering(realm));
        }
    }

    Y_UNIT_TEST(FailRealmStatesFromProtoAndGenerationUpdate) {
        using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
        constexpr TDataCenterState::EState states[] = {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::RECOVERING};
        NKikimrBlobStorage::TGroupInfo group;
        group.SetGroupID(1);
        group.SetGroupGeneration(1);
        group.SetErasureSpecies(TBlobStorageGroupType::ErasureMirror3dc);
        for (ui32 realm = 0; realm < 3; ++realm) {
            auto* ring = group.AddRings();
            for (ui32 domain = 0; domain < 3; ++domain) {
                auto* location = ring->AddFailDomains()->AddVDiskLocations();
                location->SetNodeID(realm * 3 + domain + 1);
                location->SetPDiskID(1);
                location->SetVDiskSlotID(1);
            }
        }
        auto previous = TBlobStorageGroupInfo::Parse(group, nullptr, nullptr);
        UNIT_ASSERT(previous);
        for (ui32 realm = 0; realm < 3; ++realm) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(previous->GetFailRealmState(realm)), static_cast<ui32>(TDataCenterState::INCLUDED));
        }
        for (ui32 offset = 0; offset < 3; ++offset) {
            group.SetGroupGeneration(offset + 2);
            for (ui32 realm = 0; realm < 3; ++realm) {
                group.MutableRings(realm)->SetState(states[(realm + offset) % 3]);
            }
            // Exercise the wire representation before NodeWarden's Parse entry point.
            NKikimrBlobStorage::TGroupInfo received;
            UNIT_ASSERT(received.ParseFromString(group.SerializeAsString()));
            auto current = TBlobStorageGroupInfo::Parse(received, nullptr, nullptr);
            UNIT_ASSERT(current);
            // States can change without changing the topology cached by DSProxy/VDisk.
            UNIT_ASSERT(previous->PickTopology()->EqualityCheck(current->GetTopology()));
            auto localVDisk = MakeIntrusive<TBlobStorageGroupInfo>(current, current->GetVDiskId(0),
                current->GetActorId(0));
            UNIT_ASSERT(localVDisk->GetMirror3dcState() == current->GetMirror3dcState());
            for (ui32 realm = 0; realm < 3; ++realm) {
                const auto expected = states[(realm + offset) % 3];
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(current->GetFailRealmState(realm)), static_cast<ui32>(expected));
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(current->GetDynamicInfo().Mirror3dcState.FailRealmStates[realm]), static_cast<ui32>(expected));
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(localVDisk->GetFailRealmState(realm)), static_cast<ui32>(expected));
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(current->Group->GetRings(realm).GetState()), static_cast<ui32>(expected));
                UNIT_ASSERT_VALUES_EQUAL(current->IsFailRealmIncluded(realm), expected == TDataCenterState::INCLUDED);
                UNIT_ASSERT_VALUES_EQUAL(current->IsFailRealmExcluded(realm), expected == TDataCenterState::EXCLUDED);
                UNIT_ASSERT_VALUES_EQUAL(current->IsFailRealmRecovering(realm), expected == TDataCenterState::RECOVERING);
                UNIT_ASSERT_VALUES_EQUAL(localVDisk->IsFailRealmExcluded(realm), expected == TDataCenterState::EXCLUDED);
                UNIT_ASSERT_VALUES_EQUAL(localVDisk->IsFailRealmRecovering(realm), expected == TDataCenterState::RECOVERING);
                const auto old = offset ? states[(realm + offset - 1) % 3] : TDataCenterState::INCLUDED;
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(previous->GetFailRealmState(realm)), static_cast<ui32>(old));
                UNIT_ASSERT_VALUES_EQUAL(previous->IsFailRealmExcluded(realm), old == TDataCenterState::EXCLUDED);
                UNIT_ASSERT_VALUES_EQUAL(previous->IsFailRealmRecovering(realm), old == TDataCenterState::RECOVERING);
            }
            previous = std::move(current);
        }
    }

    Y_UNIT_TEST(TestBelongsToSubgroup) {
        for (ui32 disks = 1; disks < 4; ++disks) {
            for (auto [erasureType, _] : TErasureType::ErasureNames) {
                if (erasureType == TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }

                const ui32 numFailDomains = TBlobStorageGroupType(erasureType).BlobSubgroupSize();
                TBlobStorageGroupInfo info(erasureType, disks, numFailDomains);

                for (ui32 hashIdx = 0; hashIdx < 1000; ++hashIdx) {
                    ui32 hash = 640480 + 13 * hashIdx;
                    TBlobStorageGroupInfo::TVDiskIds vdiskIds;
                    info.PickSubgroup(hash, &vdiskIds, nullptr);
                    TVector<bool> isMissingDomain;
                    auto realm0 = info.FailRealmsBegin();
                    isMissingDomain.resize(realm0.GetNumFailDomainsPerFailRealm());
                    for (const auto& domain : realm0.GetFailRealmFailDomains()) {
                        isMissingDomain[domain.FailDomainOrderNumber] = true;
                    }
                    for (ui32 i = 0; i < vdiskIds.size(); ++i) {
                        isMissingDomain[vdiskIds[i].FailDomain] = false;
                    }
                    for (auto it = realm0.FailRealmFailDomainsBegin(); it != realm0.FailRealmFailDomainsEnd(); ++it) {
                        if (isMissingDomain[it.GetFailDomainIdx()]) {
                            ui32 vDisksSz = it.GetNumVDisksPerFailDomain();
                            for (ui32 vdiskIdx = 0; vdiskIdx < vDisksSz; ++vdiskIdx) {
                                TVDiskID id(0, 1, 0, it.GetFailDomainIdx(), vdiskIdx);
                                bool isReplica = info.BelongsToSubgroup(id, hash);
                                UNIT_ASSERT(!isReplica);
                            }
                        }
                    }

                    for (ui32 i = 0; i < vdiskIds.size(); ++i) {
                        ui32 realmIdx = vdiskIds[i].FailRealm;
                        ui32 domainIdx = vdiskIds[i].FailDomain;
                        for (auto vdiskIt = realm0.FailRealmVDisksBegin(); vdiskIt != realm0.FailRealmVDisksEnd(); ++vdiskIt) {
                            if (vdiskIt.GetFailDomainIdx() != domainIdx) {
                                continue;
                            }
                            ui32 vdiskIdx = vdiskIt.GetVDiskIdx();
                            TVDiskID id(0, 1, realmIdx, domainIdx, vdiskIdx);
                            bool isReplica = info.BelongsToSubgroup(id, hash);
                            UNIT_ASSERT(isReplica == (vdiskIdx == vdiskIds[i].VDisk));
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(SubgroupPartLayout) {
        TLogoBlobID id(1, 1, 1, 0, 100, 0);

        for (auto [erasureType, _] : TErasureType::ErasureNames) {
            if (erasureType == TBlobStorageGroupType::ErasureMirror3dc || erasureType == TBlobStorageGroupType::ErasureMirror3of4) {
                continue;
            }

            // The exhaustive ingress corpus grows to 2^30 layouts for 8+2.
            // Block82 ingress tests cover a bounded corpus separately.
            if (erasureType == TBlobStorageGroupType::Erasure8Plus2Block) {
                continue;
            }
            const ui32 numFailDomains = TBlobStorageGroupType(erasureType).BlobSubgroupSize();
            TBlobStorageGroupInfo info(erasureType, 1, numFailDomains);

            TBlobStorageGroupInfo::TVDiskIds ids;
            info.PickSubgroup(id.Hash(), &ids, nullptr);

            const ui32 totalPartCount = info.Type.TotalPartCount();
            const ui32 handoff = info.Type.Handoff();
            const ui32 numHandoff1 = handoff >= 1 ? totalPartCount : 0;
            const ui32 numHandoff2 = handoff >= 2 ? totalPartCount : 0;

            for (ui32 main = 0; main < (1U << totalPartCount); ++main) {
                for (ui32 handoff1 = 0; handoff1 < (1U << numHandoff1); ++handoff1) {
                    for (ui32 handoff2 = 0; handoff2 < (1U << numHandoff2); ++handoff2) {
                        TIngress ingress;
                        for (ui32 i = 0; i < totalPartCount; ++i) {
                            if (main & (1 << i)) {
                                auto iOpt = TIngress::CreateIngressWithLocal(&info.GetTopology(),
                                                                             ids[i],
                                                                             TLogoBlobID(id, i + 1));
                                ingress.Merge(*iOpt);
                            }
                            if (handoff1 & (1 << i)) {
                                auto iOpt = TIngress::CreateIngressWithLocal(&info.GetTopology(),
                                                                             ids[totalPartCount],
                                                                             TLogoBlobID(id, i + 1));
                                ingress.Merge(*iOpt);
                            }
                            if (handoff2 & (1 << i)) {
                                auto iOpt = TIngress::CreateIngressWithLocal(&info.GetTopology(),
                                                                             ids[totalPartCount + 1],
                                                                             TLogoBlobID(id, i + 1));
                                ingress.Merge(*iOpt);
                            }
                        }
                        TSubgroupPartLayout layout;
                        for (ui32 i = 0; i < totalPartCount; ++i) {
                            if (main & (1 << i)) {
                                layout.AddItem(i, i, info.Type);
                            }
                            if (handoff1 & (1 << i)) {
                                layout.AddItem(totalPartCount, i, info.Type);
                            }
                            if (handoff2 & (1 << i)) {
                                layout.AddItem(totalPartCount + 1, i, info.Type);
                            }
                        }

                        UNIT_ASSERT_EQUAL(layout, TSubgroupPartLayout::CreateFromIngress(ingress, info.Type));

//                        Cerr << "main# " << main << " hanoff1# " << handoff1 << " handoff2# " << handoff2 << " num# " << num << " num2# " << num2 << Endl;
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(GroupQuorumCheckerOrdinary) {
        for (auto [erasure, _] : TErasureType::ErasureNames) {
            if (erasure == TBlobStorageGroupType::ErasureMirror3dc || erasure == TBlobStorageGroupType::ErasureMirror3of4) {
                // separate test for mirror-3-dc
                continue;
            }

            const ui32 numFailDomains = 10;
            const ui32 numVDisks = 3;
            TBlobStorageGroupInfo info(erasure, numVDisks, numFailDomains);

            // calculate number of handoff disks
            const ui32 numHandoff = info.Type.Handoff();
            const ui32 numMasks = 1U << numFailDomains;

            // calculate sets of disks
            TVector<ui32> goodMask, badMask;
            for (ui32 mask = 0; mask < numMasks; ++mask) {
                (static_cast<ui32>(std::popcount(mask)) <= numHandoff ? goodMask : badMask).push_back(mask);
            }

            auto createGroupVDisks = [&](ui32 domainMask, ui32 vdiskMask) {
                TBlobStorageGroupInfo::TGroupVDisks vdisks(&info.GetTopology());
                for (const auto& vdisk : info.GetVDisks()) {
                    if (((domainMask >> vdisk.FailDomainOrderNumber) & 1) && ((vdiskMask >> vdisk.VDiskIdShort.VDisk) & 1)) {
                        auto vd = info.GetVDiskId(vdisk.OrderNumber);
                        vdisks += TBlobStorageGroupInfo::TGroupVDisks(&info.GetTopology(), vd);
                    }
                }
                return vdisks;
            };

            const auto& checker = info.GetQuorumChecker();
            for (ui32 vdiskMask = 1; vdiskMask < (1U << numVDisks); ++vdiskMask) {
                for (ui32 domainMask : goodMask) {
                    UNIT_ASSERT(checker.CheckQuorumForGroup(~createGroupVDisks(domainMask, vdiskMask)));
                }
                for (ui32 domainMask : badMask) {
                    UNIT_ASSERT(!checker.CheckQuorumForGroup(~createGroupVDisks(domainMask, vdiskMask)));
                }
            }
        }
    }

    Y_UNIT_TEST(GroupQuorumCheckerMirror3dc) {
        const ui32 numFailRealms = 3;
        const ui32 numFailDomains = 4;
        TBlobStorageGroupInfo info(TBlobStorageGroupType::ErasureMirror3dc, 1, numFailDomains, numFailRealms);

        auto domainMask = [&](ui32 realm, ui32 domain) {
            return 1U << (realm * numFailDomains + domain);
        };

        TVector<ui32> goodMask;

        goodMask.push_back(0);

        for (ui32 realm = 0; realm < numFailRealms; ++realm) {
            for (ui32 mask = 1; mask < (1U << numFailDomains); ++mask) {
                // first, create failed domains mask for a single fail realm, iterating through all possible options
                // for failed fail domains
                ui32 domMask = 0;
                for (ui32 i = 0; i < numFailDomains; ++i) {
                    if ((mask >> i) & 1) {
                        domMask |= domainMask(realm, i);
                    }
                }

                // push that mask to good ones
                goodMask.push_back(domMask);

                // now iterate through all other realms (not including current one) and add one more failed fail domain
                // to the common mask
                for (ui32 i = 0; i < numFailRealms; ++i) {
                    if (i != realm) {
                        for (ui32 j = 0; j < numFailDomains; ++j) {
                            goodMask.push_back(domMask | domainMask(i, j));
                        }
                    }
                }
            }
        }

        // sort options
        std::sort(goodMask.begin(), goodMask.end());

        // create bad mask
        TVector<ui32> allMasks;
        for (ui32 i = 0; i < (1U << (numFailRealms * numFailDomains)); ++i) {
            allMasks.push_back(i);
        }

        TVector<ui32> badMask;
        std::set_difference(allMasks.begin(), allMasks.end(), goodMask.begin(), goodMask.end(), std::back_inserter(badMask));

        auto createGroupVDisks = [&](ui32 domainMask) {
            TBlobStorageGroupInfo::TGroupVDisks vdisks(&info.GetTopology());
            for (const auto& vdisk : info.GetVDisks()) {
                if ((domainMask >> vdisk.FailDomainOrderNumber) & 1) {
                    auto vd = info.GetVDiskId(vdisk.OrderNumber);
                    vdisks += TBlobStorageGroupInfo::TGroupVDisks(&info.GetTopology(), vd);
                }
            }
            return vdisks;
        };

        const auto& checker = info.GetQuorumChecker();
        for (ui32 domainMask : goodMask) {
            UNIT_ASSERT(checker.CheckQuorumForGroup(~createGroupVDisks(domainMask)));
        }
        for (ui32 domainMask : badMask) {
            UNIT_ASSERT(!checker.CheckQuorumForGroup(~createGroupVDisks(domainMask)));
        }
    }
}

} // namespace NKikimr

