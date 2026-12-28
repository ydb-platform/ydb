#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/scrub/restore_corrupted_blob_actor.h>

#include <util/random/random.h>

struct TCheckIntegrityEnvBase {
    TEnvironmentSetup Env;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TLogoBlobID Id;
    std::vector<TVDiskID> VDisks;

    TString Data;
    TString ErrorData;

    std::unique_ptr<IEventHandle> Result;

    TCheckIntegrityEnvBase(TEnvironmentSetup::TSettings&& settings, ui32 blobSize = 1024)
        : Env(std::move(settings))
        , Id(72075186270680851, 57, 3905, 6, blobSize, 786432)
    {
        Env.CreateBoxAndPool(1, 1);
        Env.Sim(TDuration::Minutes(1));

        auto groups = Env.GetGroups();
        UNIT_ASSERT(groups.size() == 1);
        Info = Env.GetGroupInfo(groups.front());

        auto size = Id.BlobSize();
        Data.resize(size);
        for (ui32 i = 0; i < size; ++i) {
            Data[i] = RandomNumber<ui8>();
        }
        ErrorData.resize(size);
        for (ui32 i = 0; i < size; ++i) {
            ErrorData[i] = RandomNumber<ui8>();
        }

        for (ui32 i = 0; i < Info->Type.BlobSubgroupSize(); ++i) {
            auto vDiskIdShort = Info->GetTopology().GetVDiskInSubgroup(i, Id.Hash());
            VDisks.push_back(Info->CreateVDiskID(vDiskIdShort));
        }
    }

    TEvBlobStorage::TEvCheckIntegrityResult* Request() {
        const auto edge = Env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);

        Env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, Info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvCheckIntegrity>
                (Id, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead));
        });

        Result.reset(Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCheckIntegrityResult>(edge).Release());
        return Result->Get<TEvBlobStorage::TEvCheckIntegrityResult>();
    }

    TAutoPtr<TEventHandle<TEvRestoreCorruptedBlobResult>> RestorePart(const TVDiskID& vdiskId, ui32 partId,
            const TDiskPart& corruptedPart, bool writeRestoredParts = false) {
        const TActorId actorId = Info->GetActorId(TVDiskIdShort(vdiskId));
        const auto edge = Env.Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
        const TInstant deadline = Env.Runtime->GetClock() + TDuration::Seconds(30);
        std::vector<TEvRestoreCorruptedBlob::TItem> items;
        items.emplace_back(Id, NMatrix::TVectorType::MakeOneHot(partId - 1, Info->Type.TotalPartCount()), Info->Type,
            corruptedPart);
        auto request = NActors::MakeEventUnique<TEvRestoreCorruptedBlob>(deadline, std::move(items), writeRestoredParts,
            false);
        auto event = IEventHandle::CreateUnique(actorId, edge, request.release());
        event->Rewrite(TEvBlobStorage::EvForwardToSkeleton, actorId);
        Env.Runtime->Send(std::move(event), edge.NodeId());
        return Env.WaitForEdgeActorEvent<TEvRestoreCorruptedBlobResult>(edge, true, deadline + TDuration::Seconds(1));
    }

    bool InjectError(
        NKikimrProto::EReplyStatus status,
        const THashSet<TVDiskID>& errorDisks,
        std::unique_ptr<IEventHandle>& ev)
    {
        if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
            auto* msg = ev->Get<TEvBlobStorage::TEvVGet>();
            auto vDiskId = VDiskIDFromVDiskID(msg->Record.GetVDiskID());

            if (!errorDisks.contains(vDiskId)) {
                return true;
            }

            auto result = std::make_unique<TEvBlobStorage::TEvVGetResult>();
            auto& record = result->Record;
            record.SetStatus(status);

            VDiskIDFromVDiskID(vDiskId, record.MutableVDiskID());

            Env.Runtime->Send(
                IEventHandle::Create(ev->Sender, ev->Recipient, result.release(), 0, ev->Cookie),
                ev->Sender.NodeId());
            return false;
        }
        return true;
    }
};

struct TCheckIntegrityEnvBlock42 : public TCheckIntegrityEnvBase {
    std::vector<TString> Parts;
    std::vector<TString> ErrorParts;

    TCheckIntegrityEnvBlock42(TBlobStorageGroupType erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            bool replPausedAtStart = false)
        : TCheckIntegrityEnvBlock42(TEnvironmentSetup::TSettings{
            .NodeCount = erasure.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = replPausedAtStart,
            .Erasure = erasure,
        })
    {}

    TCheckIntegrityEnvBlock42(TEnvironmentSetup::TSettings&& settings, ui32 blobSize = 1024)
        : TCheckIntegrityEnvBase(std::move(settings), blobSize)
    {
        auto crcMode = (TErasureType::ECrcMode)Id.CrcMode();

        TDataPartSet partSet;
        Info->Type.SplitData(crcMode, Data, partSet);
        for (ui32 i = 0; i < partSet.Parts.size(); ++i) {
            Parts.push_back(partSet.Parts[i].OwnedString.ConvertToString());
        }

        TDataPartSet errorPartSet;
        Info->Type.SplitData(crcMode, ErrorData, errorPartSet);
        for (ui32 i = 0; i < errorPartSet.Parts.size(); ++i) {
            ErrorParts.push_back(errorPartSet.Parts[i].OwnedString.ConvertToString());
        }
    }

    void PutPeerParts() {
        const ui32 handoffPartId = Info->Type.DataParts();
        for (ui32 partId = 2; partId <= handoffPartId + 1; ++partId) {
            if (partId != handoffPartId) {
                Env.PutBlob(VDisks[partId - 1], TLogoBlobID(Id, partId), Parts[partId - 1]);
            }
        }
    }

    // store the part on the disk and make its sectors unreadable
    TDiskPart PutCorruptedPart(const TVDiskID& vdiskId, ui32 partId) {
        Env.PutBlob(vdiskId, TLogoBlobID(Id, partId), Parts[partId - 1]);
        const TActorId actorId = Info->GetActorId(TVDiskIdShort(vdiskId));
        Env.CompactVDisk(actorId); // move the part from memory to the disk

        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(actorId);
        const auto& state = Env.PDiskMockStates.at({nodeId, pdiskId});
        TDiskPart corruptedPart;
        ui32 corruptedParts = 0;
        const auto layout = Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        for (const auto& item : layout->Layout) {
            if (item.Database == TEvBlobStorage::TEvCaptureVDiskLayoutResult::EDatabase::LogoBlobs && item.BlobId == Id) {
                const auto& location = item.Location;
                state->SetCorruptedArea(location.ChunkIdx, location.Offset, location.Offset + location.Size, true);
                corruptedPart = location;
                ++corruptedParts;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(corruptedParts, 1);
        return corruptedPart;
    }
};

struct TCheckIntegrityEnvMirror3dc : public TCheckIntegrityEnvBase {
    TCheckIntegrityEnvMirror3dc(ui32 blobSize = 1024)
        : TCheckIntegrityEnvBase(TEnvironmentSetup::TSettings{
            .NodeCount = 9,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        }, blobSize)
    {}
};

struct TCheckIntegrityEnvMirror3of4 : public TCheckIntegrityEnvBase {

    TCheckIntegrityEnvMirror3of4(ui32 blobSize = 1024)
        : TCheckIntegrityEnvBase(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
        }, blobSize)
    {}
};

Y_UNIT_TEST_SUITE(CheckIntegrityBlock42) {

#define PARITY_BLOCK_TEST(name) \
    void Test##name(TBlobStorageGroupType erasure); \
    Y_UNIT_TEST(name) { Test##name(TBlobStorageGroupType::Erasure4Plus2Block); } \
    Y_UNIT_TEST(name##Block82) { Test##name(TBlobStorageGroupType::Erasure8Plus2Block); } \
    void Test##name(TBlobStorageGroupType erasure)

    PARITY_BLOCK_TEST(PlacementOk) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    PARITY_BLOCK_TEST(PlacementOkHandoff) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 2; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, 1), check.Parts[0]);
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount() + 1], TLogoBlobID(check.Id, 2), check.Parts[1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    PARITY_BLOCK_TEST(PlacementMissingParts) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 2; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    PARITY_BLOCK_TEST(PlacementBlobIsLost) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.DataParts() - 1; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_LOST);
    }

    PARITY_BLOCK_TEST(PlacementWrongDisks) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 2; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, 1), check.Parts[0]);
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, 2), check.Parts[1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    PARITY_BLOCK_TEST(PlacementAllOnHandoff) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    PARITY_BLOCK_TEST(PlacementDisintegrated) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[erasure.TotalPartCount() - 1]);
        errorDisks.insert(check.VDisks[erasure.TotalPartCount()]);
        errorDisks.insert(check.VDisks[erasure.TotalPartCount() + 1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::ERROR);
        Cerr << result->ErrorReason << Endl;
    }

    PARITY_BLOCK_TEST(PlacementOkWithErrors) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[erasure.TotalPartCount()]);
        errorDisks.insert(check.VDisks[erasure.TotalPartCount() + 1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    PARITY_BLOCK_TEST(PlacementWithErrorsOnBlobDisks) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[0]);
        errorDisks.insert(check.VDisks[1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    PARITY_BLOCK_TEST(PlacementStatusUnknown) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount() - 1; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[0]);
        errorDisks.insert(check.VDisks[1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_UNKNOWN);
    }

    PARITY_BLOCK_TEST(DataOk) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_OK);

        for (const auto& disk : check.Info->GetVDisks()) {
            check.Env.CompactVDisk(check.Info->GetActorId(disk.OrderNumber));
        }
        for (ui32 node = 1; node <= erasure.BlobSubgroupSize(); ++node) {
            check.Env.RestartNode(node);
        }
        check.Env.Sim(TDuration::Minutes(1));
        result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_OK);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataOkAdditionalEqualParts) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, 1), check.Parts[0]);
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount() + 1], TLogoBlobID(check.Id, 2), check.Parts[1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_OK);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataErrorAdditionalUnequalParts) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, 1), check.ErrorParts[0]);
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount() + 1], TLogoBlobID(check.Id, 1), check.ErrorParts[1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataErrorSixPartsOneBroken) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount() - 1; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount() - 1], TLogoBlobID(check.Id, erasure.TotalPartCount()), check.ErrorParts[erasure.TotalPartCount() - 1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataErrorSixPartsTwoBroken) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.DataParts(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.DataParts()], TLogoBlobID(check.Id, erasure.DataParts() + 1), check.ErrorParts[erasure.DataParts()]);
        check.Env.PutBlob(check.VDisks[erasure.TotalPartCount() - 1], TLogoBlobID(check.Id, erasure.TotalPartCount()), check.ErrorParts[erasure.TotalPartCount() - 1]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataOkErasureFiveParts) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount() - 1; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_OK);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataErrorFivePartsOneBroken) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.DataParts(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        check.Env.PutBlob(check.VDisks[erasure.DataParts()], TLogoBlobID(check.Id, erasure.DataParts() + 1), check.ErrorParts[erasure.DataParts()]);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataErrorHeavySixPartsWithManyBroken) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }
        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[erasure.TotalPartCount()], TLogoBlobID(check.Id, i + 1), check.ErrorParts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);
        UNIT_ASSERT_VALUES_EQUAL(result->DataInfo.Contains("Erasure diagnostics truncated after 100 restores"),
            erasure.GetErasure() == TBlobStorageGroupType::Erasure8Plus2Block);

        Cerr << result->DataInfo << Endl;
    }

    PARITY_BLOCK_TEST(DataStatusUnknown) {
        TCheckIntegrityEnvBlock42 check(erasure);

        for (ui32 i = 0; i < erasure.TotalPartCount() - 1; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[0]);
        errorDisks.insert(check.VDisks[1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_UNKNOWN);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_UNKNOWN);

        Cerr << result->DataInfo << Endl;
    }

    // The checks below are the only traffic of their queues, so the disks have to report the corrupted parts before the
    // queue watchdog drops the connection.

    PARITY_BLOCK_TEST(PlacementBlobIsLostOneCorruptedPart) {
        TCheckIntegrityEnvBlock42 check(erasure, true);

        check.PutCorruptedPart(check.VDisks[0], 1);
        for (ui32 i = 1; i < erasure.DataParts(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        auto result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
        UNIT_ASSERT_C(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_LOST, result->ToString());
    }

    PARITY_BLOCK_TEST(PlacementBlobIsLostManyCorruptedParts) {
        TCheckIntegrityEnvBlock42 check(erasure, true);

        for (ui32 i = 0; i < erasure.TotalPartCount(); ++i) {
            if (i <= erasure.ParityParts()) {
                check.PutCorruptedPart(check.VDisks[i], i + 1);
            } else {
                check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
            }
        }

        auto result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
        UNIT_ASSERT_C(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_LOST, result->ToString());
    }

    PARITY_BLOCK_TEST(PlacementBlobIsRecoverableCorruptedPartOnHandoff) {
        TCheckIntegrityEnvBlock42 check(erasure, true);

        // the other disks don't have enough parts to restore the corrupted one
        const ui32 handoffPartId = erasure.DataParts();
        check.PutPeerParts();
        const TVDiskID& handoff = check.VDisks[erasure.TotalPartCount()];
        check.PutCorruptedPart(handoff, 1);
        check.Env.PutBlob(handoff, TLogoBlobID(check.Id, handoffPartId), check.Parts[handoffPartId - 1]);

        std::optional<NKikimrProto::EReplyStatus> restoreStatus;
        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvRestoreCorruptedBlobResult) {
                for (const auto& item : ev->Get<TEvRestoreCorruptedBlobResult>()->Items) {
                    if (item.BlobId == check.Id) {
                        restoreStatus = item.Status;
                    }
                }
            }
            return true;
        };

        auto result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
        UNIT_ASSERT_C(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE, result->ToString());
        UNIT_ASSERT_C(restoreStatus, "Corrupted part restoration was not attempted");
        UNIT_ASSERT_VALUES_EQUAL(*restoreStatus, NKikimrProto::OK);
    }

    PARITY_BLOCK_TEST(RestoreCorruptedPartWithSaltedHugeSibling) {
        TFeatureFlags featureFlags;
        featureFlags.SetEnableBlobIdInSectorChecksum(true);
        TCheckIntegrityEnvBlock42 check(TEnvironmentSetup::TSettings{
            .NodeCount = erasure.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = erasure,
            .FeatureFlags = featureFlags,
        }, 4_MB);

        const ui32 handoffPartId = erasure.DataParts();
        check.PutPeerParts();
        const TVDiskID& handoff = check.VDisks[erasure.TotalPartCount()];
        const TDiskPart corruptedPart = check.PutCorruptedPart(handoff, 1);
        check.Env.PutBlob(handoff, TLogoBlobID(check.Id, handoffPartId), check.Parts[handoffPartId - 1]);

        const TActorId actorId = check.Info->GetActorId(TVDiskIdShort(handoff));
        const auto layout = check.Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        std::optional<TDiskPart> siblingPart;
        for (const auto& item : layout->Layout) {
            if (item.Database == TEvBlobStorage::TEvCaptureVDiskLayoutResult::EDatabase::LogoBlobs
                    && item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::HugeBlob
                    && item.BlobId.FullID() == check.Id && item.Location != corruptedPart) {
                UNIT_ASSERT(!siblingPart);
                siblingPart = item.Location;
            }
        }
        UNIT_ASSERT(siblingPart);

        bool siblingRead = false;
        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NPDisk::TEvChunkRead::EventType) {
                auto *msg = ev->Get<NPDisk::TEvChunkRead>();
                if (msg->ChunkIdx == siblingPart->ChunkIdx && msg->Offset == siblingPart->Offset) {
                    UNIT_ASSERT(msg->BlobId == TLogoBlobID(check.Id, handoffPartId));
                    siblingRead = true;
                }
            }
            return true;
        };

        auto result = check.RestorePart(handoff, 1, corruptedPart);
        UNIT_ASSERT_C(result, "Timed out waiting for corrupted part restoration");
        UNIT_ASSERT(siblingRead);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.size(), 1);
        const auto& item = result->Get()->Items.front();
        UNIT_ASSERT_VALUES_EQUAL(item.Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(item.GetPartData(TLogoBlobID(check.Id, 1)).ConvertToString(), check.Parts[0]);
    }

    PARITY_BLOCK_TEST(RestoreCorruptedPartFromJointInlineRecord) {
        for (bool deviceReadError : {false, true}) {
            constexpr ui32 partSize = 20480;
            const ui32 blobSize = erasure.SuggestDataSize(TErasureType::CrcModeNone, partSize, false);
            TCheckIntegrityEnvBlock42 check(TEnvironmentSetup::TSettings{
                .NodeCount = erasure.BlobSubgroupSize(),
                .VDiskReplPausedAtStart = true,
                .Erasure = erasure,
                .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                    config.BlobHeaderMode = EBlobHeaderMode::NO_HEADER;
                },
                .SectorFormatInPDiskMock = false,
            }, blobSize);
            for (const auto& part : check.Parts) {
                UNIT_ASSERT_VALUES_EQUAL(part.size(), partSize);
            }

            const ui32 handoffPartId = erasure.DataParts();
            check.PutPeerParts();
            const TVDiskID& handoff = check.VDisks[erasure.TotalPartCount()];
            check.Env.PutBlob(handoff, TLogoBlobID(check.Id, 1), check.Parts[0]);
            check.Env.PutBlob(handoff, TLogoBlobID(check.Id, handoffPartId), check.Parts[handoffPartId - 1]);

            const TActorId actorId = check.Info->GetActorId(TVDiskIdShort(handoff));
            check.Env.CompactVDisk(actorId);
            const auto layout = check.Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
                TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            std::optional<TDiskPart> location;
            for (const auto& item : layout->Layout) {
                if (item.Database == TEvBlobStorage::TEvCaptureVDiskLayoutResult::EDatabase::LogoBlobs
                        && item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::InplaceBlob
                        && item.BlobId.FullID() == check.Id) {
                    UNIT_ASSERT(!location);
                    location = item.Location;
                }
            }
            UNIT_ASSERT(location);
            UNIT_ASSERT_VALUES_EQUAL(location->Size, 2 * partSize);
            const TDiskPart corruptedPart(location->ChunkIdx, location->Offset, partSize);

            bool injectedFault = false;
            bool wholeRecordError = false;
            bool siblingRangeRead = false;
            check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NPDisk::TEvChunkReadResult::EventType) {
                    auto *msg = ev->Get<NPDisk::TEvChunkReadResult>();
                    if (msg->Status == NKikimrProto::OK && msg->ChunkIdx == location->ChunkIdx) {
                        const ui32 readEnd = msg->Offset + msg->Data.Size();
                        const bool overlaps = msg->Offset < corruptedPart.Offset + corruptedPart.Size
                            && corruptedPart.Offset < readEnd;
                        if (deviceReadError && overlaps) {
                            wholeRecordError |= msg->Offset == location->Offset && msg->Data.Size() == location->Size;
                            msg->Status = NKikimrProto::CORRUPTED;
                            msg->Data.Clear();
                            injectedFault = true;
                        } else if (!deviceReadError && msg->Offset == location->Offset) {
                            UNIT_ASSERT_VALUES_EQUAL(msg->Data.Size(), location->Size);
                            msg->Data.AddGap(corruptedPart.Offset, corruptedPart.Offset + corruptedPart.Size);
                            injectedFault = true;
                        }
                        siblingRangeRead |= deviceReadError && msg->Offset == location->Offset + partSize
                            && msg->Data.Size() == partSize;
                    }
                }
                return true;
            };

            auto result = check.RestorePart(handoff, 1, corruptedPart);
            UNIT_ASSERT_C(result, "Timed out waiting for corrupted part restoration");
            UNIT_ASSERT(injectedFault);
            if (deviceReadError) {
                UNIT_ASSERT(wholeRecordError);
                UNIT_ASSERT(siblingRangeRead);
            }
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.size(), 1);
            const auto& item = result->Get()->Items.front();
            UNIT_ASSERT_VALUES_EQUAL(item.Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(item.GetPartData(TLogoBlobID(check.Id, 1)).ConvertToString(), check.Parts[0]);
        }
    }

    PARITY_BLOCK_TEST(PlacementBlobIsRecoverableRestoredPartNotWritten) {
        TCheckIntegrityEnvBlock42 check(erasure, true);

        check.PutCorruptedPart(check.VDisks[0], 1);
        for (ui32 i = 1; i < erasure.TotalPartCount(); ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Parts[i]);
        }

        // the restored part doesn't get to the disk, like on an overloaded VDisk that postpones writes and then fails them
        bool dropRewrites = true;
        ui32 droppedRewrites = 0;
        ui32 passedRewrites = 0;
        bool reportedToScrub = false;
        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut && ev->Get<TEvBlobStorage::TEvVPut>()->RewriteBlob) {
                ++(dropRewrites ? droppedRewrites : passedRewrites);
                return !dropRewrites;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvNonrestoredCorruptedBlobNotify) {
                for (const auto& item : ev->Get<TEvNonrestoredCorruptedBlobNotify>()->Items) {
                    reportedToScrub |= item.BlobId == check.Id;
                }
            }
            return true;
        };

        auto result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
        UNIT_ASSERT_C(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE, result->ToString());
        UNIT_ASSERT(droppedRewrites);
        UNIT_ASSERT(reportedToScrub);

        // the first attempt of the scrub actor fails the same way, and the next one restores the part without any reads
        check.Env.Sim(TDuration::Minutes(1));
        dropRewrites = false;
        check.Env.Sim(TDuration::Minutes(4));
        UNIT_ASSERT(passedRewrites);

        result = check.Request();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, NKikimrProto::OK, result->ErrorReason);
        UNIT_ASSERT_C(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK, result->ToString());
    }
}

#undef PARITY_BLOCK_TEST

Y_UNIT_TEST_SUITE(CheckIntegrityMirror3dc) {

    Y_UNIT_TEST(PlacementOk) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    Y_UNIT_TEST(PlacementOkHandoff) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i + 3], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    Y_UNIT_TEST(PlacementMissingParts) {
        TCheckIntegrityEnvMirror3dc check;

        check.Env.PutBlob(check.VDisks[0], TLogoBlobID(check.Id, 1), check.Data);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    Y_UNIT_TEST(PlacementBlobIsLost) {
        TCheckIntegrityEnvMirror3dc check;

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_LOST);
    }

    Y_UNIT_TEST(PlacementDisintegrated) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        THashSet<TVDiskID> errorDisks;
        for (ui32 i = 4; i < 9; ++i) {
            errorDisks.insert(check.VDisks[i]);
        }

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::ERROR);
        Cerr << result->ErrorReason << Endl;
    }

    Y_UNIT_TEST(PlacementOkWithErrors) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[5]);
        errorDisks.insert(check.VDisks[7]);
        errorDisks.insert(check.VDisks[8]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    Y_UNIT_TEST(PlacementOkWithErrorsOnBlobDisks) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        THashSet<TVDiskID> errorDisks;
        errorDisks.insert(check.VDisks[0]);
        errorDisks.insert(check.VDisks[1]);

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    Y_UNIT_TEST(DataOk) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_OK);

        Cerr << result->DataInfo << Endl;
    }

    Y_UNIT_TEST(DataErrorOneCopy) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 2; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }
        check.Env.PutBlob(check.VDisks[2], TLogoBlobID(check.Id, 3), check.ErrorData);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    Y_UNIT_TEST(DataErrorManyCopies) {
        TCheckIntegrityEnvMirror3dc check;

        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i], TLogoBlobID(check.Id, i + 1), check.Data);
        }
        for (ui32 i = 0; i < 3; ++i) {
            check.Env.PutBlob(check.VDisks[i + 3], TLogoBlobID(check.Id, i + 1), check.ErrorData);
        }

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
        UNIT_ASSERT(result->DataStatus == TEvBlobStorage::TEvCheckIntegrityResult::DS_ERROR);

        Cerr << result->DataInfo << Endl;
    }

    Y_UNIT_TEST(HeaderOnlyGapIsWrittenBack) {
        TCheckIntegrityEnvMirror3dc check(4055);

        const TVDiskID& vdiskId = check.VDisks[0];
        check.Env.PutBlob(vdiskId, TLogoBlobID(check.Id, 1), check.Data);
        const TActorId actorId = check.Info->GetActorId(TVDiskIdShort(vdiskId));
        check.Env.CompactVDisk(actorId);
        const auto layout = check.Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        std::optional<TDiskPart> location;
        for (const auto& item : layout->Layout) {
            if (item.Database == TEvBlobStorage::TEvCaptureVDiskLayoutResult::EDatabase::LogoBlobs
                    && item.BlobId.FullID() == check.Id) {
                UNIT_ASSERT(item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::InplaceBlob);
                UNIT_ASSERT(!location);
                location = item.Location;
            }
        }
        UNIT_ASSERT(location);

        const ui32 headerSize = TDiskBlob::GetBlobHeaderSize(EBlobHeaderMode::OLD_HEADER);
        UNIT_ASSERT_VALUES_EQUAL(location->Size, headerSize + check.Data.size());
        bool injectedGap = false;
        bool rewriteAttempted = false;
        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NPDisk::TEvChunkReadResult::EventType) {
                auto *msg = ev->Get<NPDisk::TEvChunkReadResult>();
                if (msg->Status == NKikimrProto::OK && msg->ChunkIdx == location->ChunkIdx
                        && msg->Offset == location->Offset) {
                    msg->Data.AddGap(location->Offset, location->Offset + headerSize);
                    injectedGap = true;
                }
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut && ev->Get<TEvBlobStorage::TEvVPut>()->RewriteBlob) {
                rewriteAttempted = true;
                return false;
            }
            return true;
        };

        auto result = check.RestorePart(vdiskId, 1, *location, true);
        UNIT_ASSERT_C(result, "Timed out waiting for corrupted part restoration");
        UNIT_ASSERT(injectedGap);
        UNIT_ASSERT(rewriteAttempted);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.front().Status, NKikimrProto::DEADLINE);
    }
}

Y_UNIT_TEST_SUITE(CheckIntegrityMirror3of4) {

    Y_UNIT_TEST(PlacementOk) {
        TCheckIntegrityEnvMirror3of4 check;

        check.Env.PutBlob(check.VDisks[0], TLogoBlobID(check.Id, 1), check.Data);
        check.Env.PutBlob(check.VDisks[1], TLogoBlobID(check.Id, 2), check.Data);
        check.Env.PutBlob(check.VDisks[2], TLogoBlobID(check.Id, 1), check.Data);
        check.Env.PutBlob(check.VDisks[4], TLogoBlobID(check.Id, 3), {});
        check.Env.PutBlob(check.VDisks[5], TLogoBlobID(check.Id, 3), {});

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_OK);
    }

    Y_UNIT_TEST(PlacementMissingParts) {
        TCheckIntegrityEnvMirror3of4 check;

        check.Env.PutBlob(check.VDisks[0], TLogoBlobID(check.Id, 1), check.Data);

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE);
    }

    Y_UNIT_TEST(PlacementBlobIsLost) {
        TCheckIntegrityEnvMirror3of4 check;

        check.Env.PutBlob(check.VDisks[4], TLogoBlobID(check.Id, 3), {});
        check.Env.PutBlob(check.VDisks[5], TLogoBlobID(check.Id, 3), {});

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::OK);
        UNIT_ASSERT(result->PlacementStatus == TEvBlobStorage::TEvCheckIntegrityResult::PS_BLOB_IS_LOST);
    }

    Y_UNIT_TEST(MetadataDoesNotRestoreDataPart) {
        TCheckIntegrityEnvMirror3of4 check(4_MB);

        const TVDiskID& vdiskId = check.VDisks[4];
        check.Env.PutBlob(vdiskId, TLogoBlobID(check.Id, 3), {});
        check.Env.PutBlob(vdiskId, TLogoBlobID(check.Id, 1), check.Data);
        const TActorId actorId = check.Info->GetActorId(TVDiskIdShort(vdiskId));
        check.Env.CompactVDisk(actorId);

        const auto layout = check.Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        std::optional<TDiskPart> corruptedPart;
        for (const auto& item : layout->Layout) {
            if (item.Database == TEvBlobStorage::TEvCaptureVDiskLayoutResult::EDatabase::LogoBlobs
                    && item.BlobId.FullID() == check.Id) {
                UNIT_ASSERT(item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::HugeBlob);
                UNIT_ASSERT(!corruptedPart);
                corruptedPart = item.Location;
            }
        }
        UNIT_ASSERT(corruptedPart);
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(actorId);
        const auto& state = check.Env.PDiskMockStates.at({nodeId, pdiskId});
        state->SetCorruptedArea(corruptedPart->ChunkIdx, corruptedPart->Offset,
            corruptedPart->Offset + corruptedPart->Size, true);

        auto result = check.RestorePart(vdiskId, 1, *corruptedPart);
        UNIT_ASSERT_C(result, "Timed out waiting for corrupted part restoration");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Items.front().Status, NKikimrProto::DEADLINE);
    }

    Y_UNIT_TEST(PlacementDisintegrated) {
        TCheckIntegrityEnvMirror3of4 check;

        THashSet<TVDiskID> errorDisks;
        for (ui32 i = 5; i < 8; ++i) {
            errorDisks.insert(check.VDisks[i]);
        }

        check.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return check.InjectError(NKikimrProto::ERROR, errorDisks, ev);
        };

        auto result = check.Request();
        UNIT_ASSERT(result->Status == NKikimrProto::ERROR);
        Cerr << result->ErrorReason << Endl;
    }
}
