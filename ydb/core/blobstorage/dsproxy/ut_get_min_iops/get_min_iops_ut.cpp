#include "../ut/dsproxy_vdisk_mock_ut.h"

#include <ydb/core/blobstorage/dsproxy/dsproxy_get_impl.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_strategy_get_min_iops_block.h>

#include <util/string/join.h>

namespace NKikimr {
namespace {

struct TReadScenario {
    // All disk numbers below are zero-based blob subgroup indices:
    // 0..5 are primaries for parts 1..6; 6 and 7 are handoffs.
    // Expected reads map a disk index to one-based part IDs. Every subrequest
    // reads [0, 1024), i.e. a full part of the 4096-byte block-4-2 blob.
    using TExpectedReads = TMap<ui32, TVector<ui32>>;

    TActorSystemStub ActorSystemStub;
    TGroupMock Group{0, TErasureType::Erasure4Plus2Block, 8, 1, 1};
    TIntrusivePtr<TBlobStorageGroupInfo> Info = Group.GetInfo();
    TIntrusivePtr<TGroupQueues> Queues = Group.MakeGroupQueues();
    TLogoBlobID Blob{1, 1, 1, 0, 4096, 0};
    TString Data = TString::Uninitialized(Blob.BlobSize());
    TArrayHolder<TEvBlobStorage::TEvGet::TQuery> Queries{new TEvBlobStorage::TEvGet::TQuery[1]};
    std::unique_ptr<TEvBlobStorage::TEvGet> Request;
    std::unique_ptr<TGetImpl> Impl;
    TLogContext LogCtx{NKikimrServices::BS_PROXY_GET, false};
    TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> Pending;
    TDeque<std::unique_ptr<TEvBlobStorage::TEvVPut>> Puts;
    TAutoPtr<TEvBlobStorage::TEvGetResult> Result;

    TReadScenario() {
        for (size_t i = 0; i < Data.size(); ++i) {
            Data[i] = static_cast<char>(i * 37 + i / 257);
        }
        for (ui32 part = 1; part <= 6; ++part) {
            Group.PutPartAtSlot(Blob, part - 1, part, Data);
        }
        for (ui32 disk = 0; disk < 8; ++disk) {
            // Initially avoid the primary for part 3 and one handoff.
            Group.GetVDiskInSubgroup(Blob, disk).SetPredictedDelayNs(
                disk == 2 || disk == 6 ? 10'000'000 : 100'000);
        }
        Queries[0].Id = Blob;
        Queries[0].Shift = 0;
        Queries[0].Size = Blob.BlobSize();
        Request = std::make_unique<TEvBlobStorage::TEvGet>(
            Queries, 1, TInstant::Max(), NKikimrBlobStorage::AsyncRead, false, false);
        Impl = std::make_unique<TGetImpl>(Info, Queues, Request.get(), nullptr, TAccelerationParams{});
        Impl->GenerateInitialRequests(LogCtx, Pending);
    }

    ui32 Disk(const TEvBlobStorage::TEvVGet& get) const {
        return Info->GetIdxInSubgroup(VDiskIDFromVDiskID(get.Record.GetVDiskID()), Blob.Hash());
    }

    void AssertReads(const TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>>& gets,
            const TExpectedReads& expected) const {
        TExpectedReads actual;
        for (const auto& get : gets) {
            auto& parts = actual[Disk(*get)];
            for (const auto& query : get->Record.GetExtremeQueries()) {
                const auto id = LogoBlobIDFromLogoBlobID(query.GetId());
                UNIT_ASSERT_VALUES_EQUAL(id.FullID(), Blob);
                UNIT_ASSERT_VALUES_EQUAL(query.GetShift(), 0);
                UNIT_ASSERT_VALUES_EQUAL(query.GetSize(), 1024);
                parts.push_back(id.PartId());
            }
            std::sort(parts.begin(), parts.end());
        }
        const auto describe = [](const TExpectedReads& reads) -> TString {
            TStringBuilder out;
            for (const auto& [disk, parts] : reads) {
                out << "disk " << disk << ": [" << JoinSeq(", ", parts) << "]; ";
            }
            return out;
        };
        UNIT_ASSERT_VALUES_EQUAL(describe(actual), describe(expected));
        // Exactly one VGet per listed disk, regardless of its subrequest count.
        UNIT_ASSERT_VALUES_EQUAL(gets.size(), expected.size());
    }

    void Append(TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>>& gets) {
        while (!gets.empty()) {
            Pending.push_back(std::move(gets.front()));
            gets.pop_front();
        }
    }

    void Reply(ui32 disk, const TExpectedReads& expectedNewReads) {
        auto it = std::find_if(Pending.begin(), Pending.end(), [&](const auto& get) {
            return Disk(*get) == disk;
        });
        UNIT_ASSERT_C(it != Pending.end(), "No pending request for subgroup disk " << disk);
        auto get = std::move(*it);
        Pending.erase(it);
        TEvBlobStorage::TEvVGetResult reply;
        Group.OnVGet(*get, reply);
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> next;
        Impl->OnVGetResult(LogCtx, reply, next, Puts, Result);
        AssertReads(next, expectedNewReads);
        UNIT_ASSERT(Puts.empty());
        Append(next);
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TMinIopsBlockGet) {
    Y_UNIT_TEST(ReadParityWithOneErrorAndTwoOutstandingDisks) {
        TReadScenario s;
        s.AssertReads(s.Pending, {{0, {1}}, {1, {2}}, {3, {4}}, {7, {1, 2, 3, 4}}});
        // Ordinary responses keep waiting for the already requested fast
        // sources; no reads are sent to slow primary 2 or slow handoff 6.
        s.Reply(0, {}); // Part 1 arrives; no new requests.
        s.Reply(1, {}); // Part 2 arrives; no new requests.
        s.Reply(3, {}); // Part 4 arrives; no new requests.
        // Predictions may change while the initial requests are in flight.
        // The ordinary step keeps the direct path; acceleration below uses
        // the outstanding mask rather than these prediction values.
        for (ui32 disk : {2u, 6u}) {
            s.Group.GetVDiskInSubgroup(s.Blob, disk).SetPredictedDelayNs(100'000);
        }
        s.Group.GetVDiskInSubgroup(s.Blob, 7).SetError(NKikimrProto::ERROR);
        // With predictions now fast, the failed handoff leaves part 3 missing.
        s.Reply(7, {{2, {3}}, {6, {3}}});
        UNIT_ASSERT(!s.Result);
        s.AssertReads(s.Pending, {{2, {3}}, {6, {3}}});
        ui32 outstanding = 0;
        for (const auto& get : s.Pending) {
            const ui32 disk = s.Disk(*get);
            outstanding |= 1u << s.Info->GetOrderNumber(s.Group.GetVDiskInSubgroup(s.Blob, disk).GetVDiskId());
        }

        // Excluding both outstanding disks exceeds the failure model together
        // with the real ERROR. It still leaves enough readable parts to recover.
        TDeque<std::unique_ptr<TEvBlobStorage::TEvVGet>> accelerated;
        s.Impl->AccelerateGet(s.LogCtx, outstanding, accelerated, s.Puts);
        // Ask the parity-5 primary (disk 4) and handoff 7. Part 5 remains
        // Unknown on that handoff: its earlier ERROR concerned only data parts.
        s.AssertReads(accelerated, {{4, {5}}, {7, {5}}});
        UNIT_ASSERT(s.Puts.empty());
        s.Append(accelerated);
        s.Reply(7, {}); // Parity probe on the failed handoff also fails.
        UNIT_ASSERT(!s.Result);
        s.Reply(4, {}); // Primary returns part 5; decode without further reads.

        UNIT_ASSERT(s.Result);
        UNIT_ASSERT_VALUES_EQUAL(s.Result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(s.Result->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(s.Result->Responses[0].Buffer.ConvertToString(), s.Data);
        // Neither original read of part 3 has been answered.
        s.AssertReads(s.Pending, {{2, {3}}, {6, {3}}});
        UNIT_ASSERT(s.Puts.empty());
    }

    Y_UNIT_TEST(OnlyAccelerationFallsBackWhenFastPlanOnlyWaitsForAlreadyRequestedData) {
        TReadScenario s;
        s.AssertReads(s.Pending, {{0, {1}}, {1, {2}}, {3, {4}}, {7, {1, 2, 3, 4}}});
        s.Group.GetVDiskInSubgroup(s.Blob, 2).SetPredictedDelayNs(100'000);
        TMinIopsBlockStrategy strategy;
        for (auto mode : {TBlackboard::AccelerationModeSkipNSlowest, TBlackboard::AccelerationModeSkipMarked}) {
            TBlobState state;
            state.Init(s.Blob, *s.Info);
            state.AddNeeded(0, s.Blob.BlobSize());
            for (auto& disk : state.Disks) {
                for (auto& part : disk.DiskParts) {
                    part.Situation = TBlobState::ESituation::Absent;
                }
            }
            for (ui32 part : {0u, 1u, 3u}) {
                state.Parts[part].Data.Write(0, TRope(TString(1024, 'x')));
                state.Disks[part].DiskParts[part].Situation = TBlobState::ESituation::Present;
            }
            // The fast main is already being read. Slow handoff 6 can also be
            // asked for part 3, but only explicit acceleration should do that.
            state.Disks[2].DiskParts[2].Situation = TBlobState::ESituation::Unknown;
            state.Disks[2].DiskParts[2].Requested.Add(0, 1024);
            state.Disks[6].DiskParts[2].Situation = TBlobState::ESituation::Unknown;
            state.Disks[6].IsSlow = true;
            TBlackboard blackboard(s.Info, s.Queues, NKikimrBlobStorage::UserData, NKikimrBlobStorage::FastRead);
            blackboard.AccelerationMode = mode;
            UNIT_ASSERT(strategy.Process(s.LogCtx, state, *s.Info, blackboard,
                blackboard.GroupDiskRequests, TAccelerationParams{}).Value == EStrategyOutcome::IN_PROGRESS);
            const auto& gets = blackboard.GroupDiskRequests.GetsPending;
            if (mode == TBlackboard::AccelerationModeSkipNSlowest) {
                UNIT_ASSERT(gets.empty()); // Normal processing waits for primary 2.
            } else {
                // Acceleration adds exactly part 3 at [0, 1024) on handoff 6.
                UNIT_ASSERT_VALUES_EQUAL(gets.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(gets.front().OrderNumber, state.Disks[6].OrderNumber);
                UNIT_ASSERT_VALUES_EQUAL(gets.front().Id.PartId(), 3);
                UNIT_ASSERT_VALUES_EQUAL(gets.front().Shift, 0);
                UNIT_ASSERT_VALUES_EQUAL(gets.front().Size, 1024);
            }
        }
    }

    Y_UNIT_TEST(RestorationNeedsEnoughDistinctPartsAtEveryOffset) {
        TReadScenario s;
        s.AssertReads(s.Pending, {{0, {1}}, {1, {2}}, {3, {4}}, {7, {1, 2, 3, 4}}});
        TMinIopsBlockStrategy strategy;
        for (ui32 split : {16u, 512u}) {
            TBlobState state;
            state.Init(s.Blob, *s.Info);
            state.AddNeeded(0, s.Blob.BlobSize());
            for (auto& disk : state.Disks) {
                for (auto& part : disk.DiskParts) {
                    part.Situation = TBlobState::ESituation::Absent;
                }
            }
            for (ui32 part : {0u, 1u, 2u}) {
                state.Parts[part].Data.Write(0, TRope(TString(1024, 'x')));
            }
            // Four distinct parts cover every byte, but the fourth part differs.
            // A split inside an erasure block cannot be used for restoration.
            state.Parts[3].Data.Write(0, TRope(TString(split, 'x')));
            state.Parts[4].Data.Write(split, TRope(TString(1024 - split, 'x')));
            state.Disks[0].IsSlow = true; // Already received bytes are still usable.
            UNIT_ASSERT_VALUES_EQUAL(strategy.IsRestorationPossibleWithoutSlowDisks(state, *s.Info), split == 512);
            state.Parts[4].Data = {};
            UNIT_ASSERT(!strategy.IsRestorationPossibleWithoutSlowDisks(state, *s.Info));
        }
    }

    Y_UNIT_TEST(RealDisintegratedLayoutStillReturnsError) {
        TReadScenario s;
        s.AssertReads(s.Pending, {{0, {1}}, {1, {2}}, {3, {4}}, {7, {1, 2, 3, 4}}});
        // Unlike the successful-read test, part 1 is still missing after disk 0 fails.
        // The failed primary plus two predicted slow disks make the fast plan
        // impossible under the failure model. The ordinary fallback must still
        // ask handoff 6 for all data parts and primary 2 for part 3.
        // The next two real failures generate no further reads.
        s.Group.GetVDiskInSubgroup(s.Blob, 0).SetError(NKikimrProto::ERROR);
        s.Reply(0, {{2, {3}}, {6, {1, 2, 3, 4}}});
        s.Group.GetVDiskInSubgroup(s.Blob, 1).SetError(NKikimrProto::ERROR);
        s.Reply(1, {});
        s.Group.GetVDiskInSubgroup(s.Blob, 3).SetError(NKikimrProto::ERROR);
        s.Reply(3, {});
        UNIT_ASSERT(s.Result);
        UNIT_ASSERT_VALUES_EQUAL(s.Result->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(s.Result->Responses[0].Status, NKikimrProto::ERROR);
    }
}

} // NKikimr
