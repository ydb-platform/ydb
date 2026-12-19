#include "blobstorage_replrecoverymachine.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_iter.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/random/fast.h>

#include <algorithm>

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TBlobStorageReplRecoveryMachine) {

        TMap<TLogoBlobID, TVector<TString>> GenerateData(ui32 numBlobs,
                                                        ui32 maxLen,
                                                        const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                                        const TVector<TVDiskID>& vdisks) {
            TMap<TLogoBlobID, TVector<TString>> rv;
            TReallyFastRng32 rng(1);
            ui32 step = 1;

            while (numBlobs--) {
                ui32 len = 1 + rng() % maxLen;
                TString data;
                data.reserve(len);
                for (ui32 i = 0; i < len; ++i) {
                    data.push_back(rng());
                }

                TLogoBlobID id(1, 1, step, 0, len, 0);
                ++step;

                TBlobStorageGroupInfo::TVDiskIds varray;
                TBlobStorageGroupInfo::TServiceIds services;
                info->PickSubgroup(id.Hash(), &varray, &services);

                TDataPartSet parts;
                info->Type.SplitData((TErasureType::ECrcMode)id.CrcMode(), data, parts);

                TVector<TString> diskvec(vdisks.size());

                for (ui32 i = 0; i < info->Type.TotalPartCount(); ++i) {
                    for (ui32 k = 0; k < vdisks.size(); ++k) {
                        if (varray[i] == vdisks[k]) {
                            diskvec[k] = parts.Parts[i].OwnedString.ConvertToString();
                            break;
                        }
                    }
                }

                rv.emplace(id, std::move(diskvec));
            }

            return rv;
        }

        std::shared_ptr<TReplCtx> CreateReplCtx(
            TVector<TVDiskID>& vdisks,
            const TIntrusivePtr<TBlobStorageGroupInfo> &info)
        {
            for (const auto& vdisk : info->GetVDisks()) {
                vdisks.push_back(info->GetVDiskId(vdisk.OrderNumber));
            }

            auto baseInfo = TVDiskConfig::TBaseInfo::SampleForTests();
            baseInfo.VDiskIdShort = TVDiskIdShort(vdisks[0]);
            auto vdiskCfg = MakeIntrusive<TVDiskConfig>(baseInfo);
            vdiskCfg->BlobHeaderMode = GetEffectiveBlobHeaderMode(vdiskCfg->BlobHeaderMode,
                info->Type.TotalPartCount());
            auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            auto vctx = MakeIntrusive<TVDiskContext>(TActorId(), info->PickTopology(), counters, TVDiskID(TGroupId::FromValue(0), 1, 0, 0, 0),
                nullptr, NPDisk::DEVICE_TYPE_UNKNOWN);
            auto hugeBlobCtx = std::make_shared<THugeBlobCtx>("", nullptr, vdiskCfg->BlobHeaderMode);
            auto replCtx = std::make_shared<TReplCtx>(
                vctx,
                nullptr, // HullCtx
                nullptr, // PDiskCtx
                hugeBlobCtx,
                4097,
                nullptr,
                info,
                TActorId(),
                vdiskCfg,
                std::make_unique<std::atomic_uint64_t>());

            return replCtx;
        }

        void TestBasicFunctionality(TBlobStorageGroupType::EErasureSpecies erasure) {
            TRopeArena arena(&TRopeArenaBackend::Allocate);
            TVector<TVDiskID> vdisks;
            auto groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(erasure);
            auto replCtx = CreateReplCtx(vdisks, groupInfo);
            auto info = MakeIntrusive<TEvReplFinished::TInfo>();
            info->WorkUnitsPlanned = Max<ui64>();
            TBlobIdQueuePtr unreplicatedBlobsPtr = std::make_shared<TBlobIdQueue>();
            NRepl::TRecoveryMachine m(replCtx, info);
            TMap<TLogoBlobID, TVector<TString>> data = GenerateData(10000, 1024, groupInfo, vdisks);
            for (const auto& pair : data) {
                const TLogoBlobID& id = pair.first;

                // make ingress for every disk other than SelfVDisk
                TIngress ingress;
                TBlobStorageGroupInfo::TVDiskIds varray;
                TBlobStorageGroupInfo::TServiceIds services;
                groupInfo->PickSubgroup(id.Hash(), &varray, &services);
                for (ui32 i = 0; i < groupInfo->Type.TotalPartCount(); ++i) {
                    TIngress otherDiskIngress(*TIngress::CreateIngressWithLocal(&groupInfo->GetTopology(),
                                                                                varray[i],
                                                                                TLogoBlobID(id, i + 1)));
                    ingress.Merge(otherDiskIngress);
                }
                ingress = ingress.CopyWithoutLocal(groupInfo->Type);

                ui8 partIndex = 0;
                for (partIndex = 0; partIndex < groupInfo->Type.BlobSubgroupSize(); ++partIndex) {
                    if (varray[partIndex] == groupInfo->GetVDiskId(replCtx->VCtx->ShortSelfVDisk)) {
                        break;
                    }
                }
                UNIT_ASSERT(partIndex != groupInfo->Type.BlobSubgroupSize());
                auto partsToRecover = ingress.PartsWeMustHaveLocally(&groupInfo->GetTopology(),
                    replCtx->VCtx->ShortSelfVDisk, id) - ingress.LocalParts(groupInfo->Type);
                if (partIndex >= groupInfo->Type.TotalPartCount()) {
                    // A handoff may need all parts, including both parity parts.
                    partsToRecover = ~NMatrix::TVectorType(0, groupInfo->Type.TotalPartCount());
                } else {
                    UNIT_ASSERT(partsToRecover.Get(partIndex));
                }
                UNIT_ASSERT(!partsToRecover.Empty());
                m.AddTask(id, partsToRecover, false, ingress);
            }
            ui32 handoffRecoveries = 0;
            for (const auto& pair : data) {
                const TLogoBlobID& id = pair.first;
                const TVector<TString>& v = pair.second;

                TBlobStorageGroupInfo::TVDiskIds varray;
                TBlobStorageGroupInfo::TServiceIds services;
                groupInfo->PickSubgroup(id.Hash(), &varray, &services);

                NRepl::TRecoveryMachine::TPartSet p(id, groupInfo->Type);
                for (ui32 i = 1; i < v.size(); ++i) {
                    if (v[i].empty()) {
                        continue;
                    }
                    ui8 partIndex;
                    for (partIndex = 0; partIndex < groupInfo->Type.BlobSubgroupSize(); ++partIndex) {
                        if (varray[partIndex] == vdisks[i]) {
                            break;
                        }
                    }
                    UNIT_ASSERT(partIndex != groupInfo->Type.BlobSubgroupSize());
                    if (v[0].empty() && partIndex >= groupInfo->Type.DataParts()) {
                        continue; // give the handoff only data parts and restore both parity parts
                    }
                    p.AddData(0, TLogoBlobID(id, partIndex + 1), NKikimrProto::OK, TRope(v[i]));
                }
                NRepl::TRecoveryMachine::TRecoveredBlobsQueue rbq;
                struct {
                    void AddUnreplicatedBlobRecord(const NRepl::TRecoveryMachine::TPartSet& /*item*/, TIngress /*ingress*/,
                        bool /*looksLikePhantom*/) {}
                    void DropUnreplicatedBlobRecord(const TLogoBlobID& /*id*/) {}
                    void AddPhantomBlobRecord(const NRepl::TRecoveryMachine::TPartSet& /*item*/, TIngress /*ingress*/,
                            NMatrix::TVectorType /*partsToRecover*/) {
                        Y_ABORT();
                    }
                } processor;
                m.Recover(p, rbq, processor);

                ui8 partIndex;
                for (partIndex = 0; partIndex < groupInfo->Type.BlobSubgroupSize(); ++partIndex) {
                    if (varray[partIndex] == groupInfo->GetVDiskId(replCtx->VCtx->ShortSelfVDisk)) {
                        break;
                    }
                }
                UNIT_ASSERT(partIndex != groupInfo->Type.BlobSubgroupSize());

                UNIT_ASSERT_EQUAL(rbq.size(), 1);
                auto& item = rbq.front();
                UNIT_ASSERT_EQUAL(item.Id, id);

                if (partIndex < groupInfo->Type.TotalPartCount()) {
                    TRope buf = TDiskBlob::Create(id.BlobSize(), partIndex + 1, groupInfo->Type.TotalPartCount(),
                        TRope(v[0]), arena, replCtx->VDiskCfg->BlobHeaderMode, std::nullopt);
                    UNIT_ASSERT_EQUAL(item.Data, buf);
                } else {
                    ++handoffRecoveries;
                    UNIT_ASSERT_VALUES_EQUAL(item.LocalParts.CountBits(), groupInfo->Type.TotalPartCount());
                    const TDiskBlob recovered(&item.Data, item.LocalParts, groupInfo->Type, id);
                    for (ui32 part = 0; part < groupInfo->Type.TotalPartCount(); ++part) {
                        const auto disk = std::find(vdisks.begin(), vdisks.end(), varray[part]);
                        UNIT_ASSERT(disk != vdisks.end());
                        TRope holder;
                        UNIT_ASSERT_VALUES_EQUAL(recovered.GetPart(part, &holder).ConvertToString(),
                            v[disk - vdisks.begin()]);
                    }
                }
            }
            UNIT_ASSERT(handoffRecoveries);
        }
        Y_UNIT_TEST(BasicFunctionality) {
            TestBasicFunctionality(TBlobStorageGroupType::Erasure4Plus2Block);
        }

        Y_UNIT_TEST(BasicFunctionalityBlock82) {
            TestBasicFunctionality(TBlobStorageGroupType::Erasure8Plus2Block);
        }

        Y_UNIT_TEST(InvalidPartIdFromVDisk) {
            const TBlobStorageGroupType gtype(TBlobStorageGroupType::Erasure4Plus2Block);
            const TLogoBlobID id(1, 1, 1, 0, 100, 0);
            NRepl::TRecoveryMachine::TPartSet p(id, gtype);

            // part id 0 or beyond the total part count must not abort the recovery machine;
            // such replies are counted as erroneous (DisksRepliedOther)
            p.AddData(0, TLogoBlobID(id, 0), NKikimrProto::OK, TRope());
            p.AddData(1, TLogoBlobID(id, gtype.TotalPartCount() + 1), NKikimrProto::OK, TRope());
            UNIT_ASSERT_VALUES_EQUAL(p.DisksRepliedOK, 0u);
            UNIT_ASSERT_VALUES_EQUAL(p.DisksRepliedOther, 3u);

            // valid part ids still work
            p.AddData(2, TLogoBlobID(id, 1), NKikimrProto::OK, TRope("data"));
            UNIT_ASSERT_VALUES_EQUAL(p.DisksRepliedOK, 4u);
            UNIT_ASSERT_VALUES_EQUAL(p.PartsMask, 1u);
        }
    }

} // NKikimr
