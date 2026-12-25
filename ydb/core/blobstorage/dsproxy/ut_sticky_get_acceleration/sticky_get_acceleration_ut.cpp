#include "get_env.h"

#include <util/random/fast.h>

namespace NKikimr {
namespace {

using TRead = TGetEnv::TRead;
using TReply = TGetEnv::TReply;
using TResult = TGetEnv::TResult;

constexpr TDuration Prediction = TDuration::MilliSeconds(5);
constexpr TDuration Rtt = TDuration::MicroSeconds(500);
constexpr TDuration Disconnect = TDuration::MilliSeconds(4900);

enum EMode : ui32 {
    Legacy,
    Sticky,
};

struct TStickyEnv : TGetEnv {
    TStickyEnv()
        : TGetEnv({MakeSetup(false), MakeSetup(true)})
    {}

    static TSetup MakeSetup(bool sticky) {
        return [=](TBlobStorageProxyControlWrappers& controls) {
            controls.EnableStickyGetAcceleration = TControlWrapper(sticky, false, true);
        };
    }
};

// Disks and parts here are numbered from 0 in the subgroup of the blob: 0-3 data, 4-5 parity, 6-7 handoff.
struct TGroup {
    std::array<ui32, 8> PartMask = {1, 2, 4, 8, 16, 32, 0, 0}; // parts each disk has
    std::array<TDuration, 8> Delay;
    ui32 PredictedSlowMask = 0; // the disks that are left out of the first wave
    ui32 SilentMask = 0; // the disks whose sessions are lost: requests fail at Disconnect

    TGroup() {
        Delay.fill(Rtt);
    }

    TResult Get(TGetEnv& env, EMode mode, const TLogoBlobID& id) const {
        const auto subgroup = env.GetSubgroup(id);
        std::array<TDuration, 8> predictions;
        predictions.fill(Prediction);
        for (ui32 disk = 0; disk < 8; ++disk) {
            if (PredictedSlowMask >> disk & 1) {
                predictions[subgroup[disk]] = 10 * Prediction;
            }
        }
        auto result = env.Get(mode, id, 0, id.BlobSize(), predictions, [&](const TRead& read) {
            const ui32 disk = Find(subgroup, read.Disk) - subgroup.begin();
            if (SilentMask >> disk & 1) {
                return TReply{.RepliedAt = Max(read.SentAt + Rtt, Disconnect), .Error = true, .Statuses = {}};
            }
            TReply reply{.RepliedAt = read.SentAt + Delay[disk], .Error = false, .Statuses = {}};
            for (const auto& item : read.Items) {
                reply.Statuses.push_back(PartMask[disk] >> (item.Part - 1) & 1 ? NKikimrProto::OK : NKikimrProto::NODATA);
            }
            return reply;
        });
        for (auto& read : result.Reads) {
            read.Disk = Find(subgroup, read.Disk) - subgroup.begin();
        }
        return result;
    }
};

TLogoBlobID MakeId(ui32 step) {
    return TLogoBlobID(1, 1, step, 0, 262144, 0);
}

void CheckNoRepeatedReads(const TResult& result) {
    std::set<std::tuple<ui32, ui32, ui32>> seen;
    for (const auto& read : result.Reads) {
        for (const auto& item : read.Items) {
            UNIT_ASSERT_C(seen.emplace(read.Disk, item.Part, item.Shift).second,
                "repeated read of part " << item.Part << " from disk " << read.Disk);
        }
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TStickyGetAcceleration) {
    // The disk with part 2 is silent, part 5 has never been written, and one of the handoffs is not read at first because it is
    // predicted to be slow. The first acceleration reads that handoff, the second one immediately follows and looks for part 5.
    // Part 6 is what remains to read when they both find nothing, but there are no more accelerations.
    Y_UNIT_TEST(ReadsLastParityWithoutWaitingForSilentDisk) {
        TStickyEnv env;
        TGroup group;
        group.PartMask[4] = 0;
        group.PredictedSlowMask = 1 << 7;
        group.SilentMask = 1 << 1;
        for (ui32 step = 1; step <= 20; ++step) {
            const auto before = group.Get(env, Legacy, MakeId(step));
            UNIT_ASSERT(before.Finished && before.DataIsCorrect);
            UNIT_ASSERT_C(before.Duration >= Disconnect, before.Duration);

            const auto after = group.Get(env, Sticky, MakeId(step));
            UNIT_ASSERT(after.Finished && after.DataIsCorrect);
            UNIT_ASSERT_C(after.Duration < TDuration::MilliSeconds(20), after.Duration);
            UNIT_ASSERT_VALUES_EQUAL(after.CountReads(5, 6), 1);
            CheckNoRepeatedReads(after);
        }
    }

    // Nothing changes until the acceleration takes place.
    Y_UNIT_TEST(DoesNotAffectFastGets) {
        TStickyEnv env;
        TGroup group;
        group.PartMask[2] = 0;
        group.PartMask[6] = 4; // part 3 on handoff
        for (ui32 step = 1; step <= 20; ++step) {
            const auto before = group.Get(env, Legacy, MakeId(step));
            const auto after = group.Get(env, Sticky, MakeId(step));
            UNIT_ASSERT(after.Finished && after.DataIsCorrect);
            UNIT_ASSERT_VALUES_EQUAL(before.Duration, after.Duration);
            UNIT_ASSERT_VALUES_EQUAL(before.Reads.size(), after.Reads.size());
        }
    }

    // When the blob can't be read around the silent disks, the Get has to wait for them and must not come up with a verdict.
    Y_UNIT_TEST(WaitsWhenThereIsNoWayAround) {
        TStickyEnv env;
        TGroup group;
        group.PartMask[4] = group.PartMask[5] = 0;
        group.Delay[1] = TDuration::Seconds(3);
        for (ui32 step = 1; step <= 20; ++step) {
            const auto result = group.Get(env, Sticky, MakeId(step));
            UNIT_ASSERT(result.Finished && result.DataIsCorrect);
            UNIT_ASSERT_VALUES_EQUAL(result.Duration, group.Delay[1]);
            CheckNoRepeatedReads(result);
        }
    }

    // Random layouts and delays: the result is the same as without the flag, and no read is issued twice.
    Y_UNIT_TEST(KeepsResultOnRandomGroups) {
        TStickyEnv env;
        TReallyFastRng32 rng(1);
        ui32 faster = 0, slower = 0, okay = 0;
        for (ui32 step = 1; step <= 5000; ++step) {
            TGroup group;
            for (ui32 disk = 0; disk < 8; ++disk) {
                group.PartMask[disk] = disk < 6
                    ? (rng.Uniform(5) ? 1 << disk : 0)
                    : (rng.Uniform(3) ? 0 : 1 << rng.Uniform(6));
                switch (rng.Uniform(6)) {
                    case 0: group.Delay[disk] = TDuration::MilliSeconds(1 + rng.Uniform(30)); break;
                    case 1: group.Delay[disk] = TDuration::MilliSeconds(100 + rng.Uniform(3000)); break;
                    default: group.Delay[disk] = TDuration::MicroSeconds(100 + rng.Uniform(2000)); break;
                }
            }
            if (rng.Uniform(2)) {
                group.SilentMask |= 1 << rng.Uniform(8);
            }
            const auto before = group.Get(env, Legacy, MakeId(step));
            const auto after = group.Get(env, Sticky, MakeId(step));
            UNIT_ASSERT(before.Finished && after.Finished);
            CheckNoRepeatedReads(after);
            if (before.Status == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL_C(after.Status, NKikimrProto::OK, "step# " << step);
            }
            if (after.Status == NKikimrProto::OK) {
                UNIT_ASSERT(after.DataIsCorrect);
                ++okay;
                // The attempts are not made back to back anymore, so the Get may lose the interval between them, but not more.
                UNIT_ASSERT_C(after.Duration < before.Duration + Prediction, "step# " << step << " before# " << before.Duration
                    << " after# " << after.Duration);
                faster += after.Duration < before.Duration;
                slower += after.Duration > before.Duration;
            } else {
                // an unreadable blob is reported in the same way
                UNIT_ASSERT_VALUES_EQUAL_C(before.Status, after.Status, "step# " << step);
            }
        }
        Cerr << "okay# " << okay << " faster# " << faster << " slower# " << slower << Endl;
        UNIT_ASSERT(faster > slower);
    }
}

} // NKikimr
