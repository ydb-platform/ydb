#include "yellow_stop.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/random/fast.h>
#include <util/string/builder.h>

namespace NKikimr {

    namespace {

        // No LightYellowMove here: the tablet has to stop on its own, not to
        // get other groups from Hive
        TStorageStatusFlags WithYellowStop(TStorageStatusFlags flags) {
            // Merge ignores flags without StatusIsValid
            flags.Merge(ui32(NKikimrBlobStorage::StatusIsValid) | ui32(NKikimrBlobStorage::StatusDiskSpaceYellowStop));
            UNIT_ASSERT(flags.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop));
            return flags;
        }

        // The flags of a result are constant, so the result is replaced by a new one
        template <typename TEvResult>
        void ReplaceResult(typename TEvResult::TPtr& ev, std::unique_ptr<TEvResult> result) {
            TEvResult* msg = ev->Get();
            result->ErrorReason = msg->ErrorReason;
            result->ExecutionRelay = std::move(msg->ExecutionRelay);
            result->RacingGeneration = msg->RacingGeneration;
            result->Orbit = std::move(msg->Orbit);
            ev.Reset(static_cast<TEventHandle<TEvResult>*>(new IEventHandle(ev->Recipient, ev->Sender,
                result.release(), ev->Flags, ev->Cookie, nullptr, std::move(ev->TraceId))));
        }

        bool IsSameMailbox(const TActorId& a, const TActorId& b) {
            return a.NodeId() == b.NodeId() && a.PoolID() == b.PoolID() && a.Hint() == b.Hint();
        }

    } // namespace

    TYellowStopSimulator::TYellowStopSimulator(TTestActorRuntime& runtime, ui64 tabletId)
        : Runtime(runtime)
        , TabletId(tabletId)
    {
        PrevRegistrationObserver = Runtime.SetRegistrationObserverFunc(
            [this](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                if (Executor && IsSameMailbox(parentId, Executor)) {
                    Children.insert(actorId);
                }
                PrevRegistrationObserver(runtime, parentId, actorId);
            });
        CommitResultObserver = Runtime.AddObserver<TEvTablet::TEvCommitResult>([this](TEvTablet::TEvCommitResult::TPtr& ev) {
            if (ev->Get()->TabletID == TabletId) {
                Executor = ev->Recipient;
            }
        });
        PutObserver = Runtime.AddObserver<TEvBlobStorage::TEvPut>([this](TEvBlobStorage::TEvPut::TPtr& ev) {
            const TEvBlobStorage::TEvPut* msg = ev->Get();
            if (msg->Id.TabletID() == TabletId) {
                SentData.push_back(TRope(msg->Buffer).ConvertToString());
            }
        });
        PutResultObserver = Runtime.AddObserver<TEvBlobStorage::TEvPutResult>([this](TEvBlobStorage::TEvPutResult::TPtr& ev) {
            const TEvBlobStorage::TEvPutResult* msg = ev->Get();
            if (Enabled && msg->Id.TabletID() == TabletId) {
                std::unique_ptr<TEvBlobStorage::TEvPutResult> result = std::make_unique<TEvBlobStorage::TEvPutResult>(
                    msg->Status, msg->Id, WithYellowStop(msg->StatusFlags), msg->GroupId,
                    msg->ApproximateFreeSpaceShare, msg->StorageId);
                result->WrittenBeyondBarrier = msg->WrittenBeyondBarrier;
                ReplaceResult(ev, std::move(result));
                ++FlaggedWrites;
            }
        });
        PatchObserver = Runtime.AddObserver<TEvBlobStorage::TEvPatch>([this](TEvBlobStorage::TEvPatch::TPtr& ev) {
            const TEvBlobStorage::TEvPatch* msg = ev->Get();
            if (msg->PatchedId.TabletID() == TabletId) {
                for (ui32 i = 0; i < msg->DiffCount; ++i) {
                    SentData.push_back(TRope(msg->Diffs[i].Buffer).ConvertToString());
                }
            }
        });
        PatchResultObserver = Runtime.AddObserver<TEvBlobStorage::TEvPatchResult>([this](TEvBlobStorage::TEvPatchResult::TPtr& ev) {
            const TEvBlobStorage::TEvPatchResult* msg = ev->Get();
            if (Enabled && msg->Id.TabletID() == TabletId) {
                ReplaceResult(ev, std::make_unique<TEvBlobStorage::TEvPatchResult>(msg->Status, msg->Id,
                    WithYellowStop(msg->StatusFlags), msg->GroupId, msg->ApproximateFreeSpaceShare));
                ++FlaggedWrites;
            }
        });
        StatusResultObserver = Runtime.AddObserver<TEvBlobStorage::TEvStatusResult>([this](TEvBlobStorage::TEvStatusResult::TPtr& ev) {
            if (!IsRequestedByTablet(ev->Recipient)) {
                return;
            }
            TEvBlobStorage::TEvStatusResult* msg = ev->Get();
            if (StatusReply == EStatusReply::Lost) {
                ev.Reset();
            } else if (StatusReply == EStatusReply::Error) {
                msg->Status = NKikimrProto::ERROR;
                msg->StatusFlags = TStorageStatusFlags();
            } else if (Enabled) {
                msg->StatusFlags = WithYellowStop(msg->StatusFlags);
            }
        });
        StatusCheckObserver = Runtime.AddObserver<TEvTablet::TEvCheckBlobstorageStatusResult>(
            [this](TEvTablet::TEvCheckBlobstorageStatusResult::TPtr& ev) {
                if (ev->Recipient == Executor) {
                    ++StatusChecks;
                }
            });
    }

    TYellowStopSimulator::~TYellowStopSimulator() {
        Runtime.SetRegistrationObserverFunc(PrevRegistrationObserver);
    }

    bool TYellowStopSimulator::IsRequestedByTablet(const TActorId& requester) const {
        // The status is requested by a separate actor, which is registered either
        // by the tablet or by its executor. Both of them live in the same mailbox.
        return Children.contains(requester);
    }

    void TYellowStopSimulator::TurnOn() {
        Enabled = true;
    }

    void TYellowStopSimulator::TurnOff() {
        Enabled = false;
    }

    void TYellowStopSimulator::SetStatusReply(EStatusReply reply) {
        StatusReply = reply;
    }

    void TYellowStopSimulator::WaitStatusCheck() {
        // The tablet checks the status every 15 seconds
        const size_t seen = StatusChecks;
        Runtime.WaitFor(TStringBuilder() << "a status check of tablet " << TabletId,
            [&] { return StatusChecks > seen; }, TDuration::Seconds(60));
    }

    bool TYellowStopSimulator::WasSentToStorage(const TString& bytes) const {
        for (const TString& data : SentData) {
            if (data.Contains(bytes)) {
                return true;
            }
        }
        return false;
    }

    namespace {

        // Random letters: there is nothing to compress in them, so they get to
        // the storage as is even as a part of the compressed tablet log
        TString MakeMarker(ui32 seed) {
            TFastRng64 rng(seed);
            TString result;
            for (ui32 i = 0; i < 32; ++i) {
                result.push_back('a' + rng.Uniform(26));
            }
            return result;
        }

    } // namespace

    void CheckUserWritesStopOnYellowStop(TTestActorRuntime& runtime, ui64 tabletId, const TYellowStopScenario& scenario) {
        TYellowStopSimulator simulator(runtime, tabletId);

        ui32 markers = 0;
        const auto nextMarker = [&]() -> TString {
            return MakeMarker(++markers);
        };

        // Everything works while there is enough space. This also proves that
        // the checks below are able to notice the data.
        {
            const TString marker = nextMarker();
            UNIT_ASSERT_C(scenario.Write(marker), "a write is refused while there is enough space");
            UNIT_ASSERT_C(scenario.Read(marker), "written data is not visible");
            UNIT_ASSERT_C(simulator.WasSentToStorage(marker), "written data is not found in the writes to the storage");
        }

        // The tablet learns about the lack of space from the answer to its own
        // write. The groups still accept this write, so either result is fine.
        simulator.TurnOn();
        scenario.Write(nextMarker());
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(simulator.GetFlaggedWrites() > 0, "the tablet has not written anything");

        TVector<TString> refused;
        const auto checkRefused = [&](ui32 count, TStringBuf when) {
            // Try all the writes before failing: a tablet which misses the
            // first of them differs from a tablet which never stops
            TStringBuilder accepted;
            for (ui32 i = 1; i <= count; ++i) {
                const TString marker = nextMarker();
                if (scenario.Write(marker)) {
                    accepted << "; write " << i << " of " << count << " is accepted, its data is "
                        << (scenario.Read(marker) ? "visible" : "not visible")
                        << (simulator.WasSentToStorage(marker) ? ", sent to the storage" : ", not sent to the storage");
                } else {
                    refused.push_back(marker);
                }
            }
            UNIT_ASSERT_C(accepted.empty(), "tablet " << tabletId << " accepts new writes " << when << accepted);
        };
        const auto checkNothingWritten = [&](TStringBuf when) {
            for (const TString& marker : refused) {
                UNIT_ASSERT_C(!simulator.WasSentToStorage(marker), "data of a refused write is sent to the storage " << when);
                UNIT_ASSERT_C(!scenario.Read(marker), "data of a refused write is visible " << when);
            }
        };

        checkRefused(3, "after yellow stop");
        checkNothingWritten("after yellow stop");

        // The groups still report yellow stop, nothing may change
        for (ui32 i = 0; i < 2; ++i) {
            simulator.WaitStatusCheck();
            checkRefused(2, "while the groups keep reporting yellow stop");
        }
        checkNothingWritten("while the groups keep reporting yellow stop");

        // A failed check tells nothing about the space, so the tablet has to
        // stay in the same state and to keep checking
        simulator.TurnOff();
        using EStatusReply = TYellowStopSimulator::EStatusReply;
        for (const EStatusReply reply : {EStatusReply::Error, EStatusReply::Lost}) {
            simulator.SetStatusReply(reply);
            for (ui32 i = 0; i < 2; ++i) {
                simulator.WaitStatusCheck();
                checkRefused(1, reply == EStatusReply::Error
                    ? "while the groups reply with errors" : "while the groups do not reply");
            }
        }
        simulator.SetStatusReply(EStatusReply::Normal);

        // Some tablets only notice the change while handling a request, so the
        // first requests may still be refused
        simulator.WaitStatusCheck();
        bool recovered = false;
        for (ui32 i = 0; i < 5 && !recovered; ++i) {
            const TString marker = nextMarker();
            recovered = scenario.Write(marker);
            if (recovered) {
                UNIT_ASSERT_C(scenario.Read(marker), "data written after the recovery is not visible");
            } else {
                refused.push_back(marker);
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
        }
        UNIT_ASSERT_C(recovered, "tablet " << tabletId << " refuses writes after the groups have stopped reporting yellow stop");
        checkNothingWritten("after the recovery");
    }

} // namespace NKikimr
