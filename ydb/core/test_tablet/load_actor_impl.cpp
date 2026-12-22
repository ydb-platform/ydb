#include "load_actor_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT TEST_SHARD

namespace NKikimr::NTestShard {

    TLoadActor::TLoadActor(ui64 tabletId, ui32 generation, TActorId tablet,
            const NKikimrClient::TTestShardControlRequest::TCmdInitialize& settings)
        : TActor(&TThis::StateFunc)
        , TabletId(tabletId)
        , Generation(generation)
        , Tablet(tablet)
        , Settings(settings)
    {}

    TLoadActor::~TLoadActor() {
        ClearKeys();
    }

    void TLoadActor::Registered(TActorSystem *sys, const TActorId& owner) {
        TActor::Registered(sys, owner);
        TabletActorId = owner;
        TAutoPtr<IEventHandle> ev = IEventHandle::Create(TEvents::TSystem::Bootstrap, 0, SelfId(), owner, nullptr, 0);
        if (Settings.HasSecondsBeforeLoadStart()) {
            sys->Schedule(TDuration::Seconds(Settings.GetSecondsBeforeLoadStart()), ev);
        } else {
            sys->Send(ev);
        }

        auto *appData = AppData();
        TControlBoard::RegisterSharedControl(DisableWrites, appData->Icb->TestShardControls.DisableWrites);
    }

    void TLoadActor::ClearKeys() {
        for (auto& [key, info] : Keys) {
            auto makeError = [&] {
                TStringBuilder sb;
                sb << "Key# " << key << " ConfirmedKeyIndex# " << info.ConfirmedKeyIndex
                    << " ConfirmedState# " << info.ConfirmedState << " PendingState# " << info.PendingState;
                if (info.ConfirmedKeyIndex != Max<size_t>()) {
                    sb << " KeyByIndex# " << ConfirmedKeys[info.ConfirmedKeyIndex];
                }
                return TString(sb);
            };
            // every pending transition from CONFIRMED state immediately sets ConfirmedKeyIndex -> Max<size_t>()
            const bool shouldBeConfirmed = info.ConfirmedState == ::NTestShard::TStateServer::CONFIRMED
                && info.PendingState == ::NTestShard::TStateServer::CONFIRMED;
            Y_VERIFY_S(shouldBeConfirmed
                ? info.ConfirmedKeyIndex < ConfirmedKeys.size() && ConfirmedKeys[info.ConfirmedKeyIndex] == key
                : info.ConfirmedKeyIndex == Max<size_t>(), makeError());
            info.ConfirmedKeyIndex = Max<size_t>();
        }
        Keys.clear();
        ConfirmedKeys.clear();
    }

    void TLoadActor::Bootstrap() {
        YDB_LOG_DEBUG("TLoadActor::Bootstrap",
            {"marker", "TS31"},
            {"tabletId", TabletId});
        if (Settings.HasStorageServerHost()) {
            Send(MakeStateServerInterfaceActorId(), NActors::NewEvent<TEvStateServerConnect>(Settings.GetStorageServerHost(),
                Settings.GetStorageServerPort()));
            Send(TabletActorId, NActors::NewEvent<TTestShard::TEvSwitchMode>(TTestShard::EMode::STATE_SERVER_CONNECT));
            IssuedConnect = true;
        } else {
            RunValidation(true);
        }
        NextWriteTimestamp = TActivationContext::Monotonic();
    }

    void TLoadActor::PassAway() {
        if (IssuedConnect) {
            Send(MakeStateServerInterfaceActorId(), NActors::NewEvent<TEvStateServerDisconnect>());
        }
        if (ValidationActorId) {
            TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, ValidationActorId, SelfId(), nullptr, 0));
        }
        TActor::PassAway();
    }

    void TLoadActor::HandleWakeup() {
        YDB_LOG_ERROR("Voluntary restart",
            {"marker", "TS00"},
            {"tabletId", TabletId});
        TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, Tablet, TabletActorId, nullptr, 0));
    }

    void TLoadActor::Action() {
        if (ValidationActorId) { // do nothing while validation is in progress
            return;
        }
        if (Settings.HasStallCounter() && StallCounter > Settings.GetStallCounter()) {
            if (WritesInFlight.empty() && PatchesInFlight.empty() && DeletesInFlight.empty() && ReadsInFlight.empty() &&
                    TransitionInFlight.empty()) {
                StallCounter = 0;
            } else {
                return;
            }
        }
        ui64 barrier = 2 * Settings.GetMaxDataBytes();
        if (Settings.HasValidateAfterBytes()) {
            barrier = Settings.GetValidateAfterBytes();
        }
        if (BytesProcessed > barrier) { // time to perform validation
            if (WritesInFlight.empty() && PatchesInFlight.empty() && DeletesInFlight.empty() && ReadsInFlight.empty() &&
                    TransitionInFlight.empty()) {
                RunValidation(false);
            }
        } else { // resume load
            const TMonotonic now = TActivationContext::Monotonic();

            bool canWriteMore = false;
            if (WritesInFlight.size() + PatchesInFlight.size() < Settings.GetMaxInFlight() && !DisableWrites && BytesOfData <= Settings.GetMaxDataBytes()) {
                if (NextWriteTimestamp <= now) {
                    if (Settings.HasPatchRequestsFractionPPM() && !ConfirmedKeys.empty() &&
                            RandomNumber(1'000'000u) < Settings.GetPatchRequestsFractionPPM()) {
                        if (!IssuePatch()) {
                            IssueWrite();
                        }
                    } else {
                        IssueWrite();
                    }
                    if (WritesInFlight.size() + PatchesInFlight.size() < Settings.GetMaxInFlight() || !Settings.GetResetWritePeriodOnFull()) {
                        NextWriteTimestamp += GenerateRandomInterval(Settings.GetWritePeriods());
                        canWriteMore = NextWriteTimestamp <= now && BytesOfData <= Settings.GetMaxDataBytes();
                    } else {
                        NextWriteTimestamp = TMonotonic::Max();
                    }
                } else if (!WriteOnTimeScheduled) {
                    Y_ABORT_UNLESS(NextWriteTimestamp != TMonotonic::Max());
                    TActivationContext::Schedule(NextWriteTimestamp, IEventHandle::Create(EvWriteOnTime, 0, SelfId(), {}, nullptr, 0));
                    WriteOnTimeScheduled = true;
                }
            }

            bool canReadMore = false;
            if (ReadsInFlight.size() < Settings.GetMaxReadsInFlight()) {
                canReadMore = IssueRead();
            }

            if (BytesOfData > Settings.GetMaxDataBytes()) { // delete some data if needed
                IssueDelete();
            }

            if (!DoSomeActionInFlight && (canWriteMore || canReadMore)) {
                TActivationContext::Send(IEventHandle::Create(EvDoSomeAction, 0, SelfId(), {}, nullptr, 0));
                DoSomeActionInFlight = true;
            }

            if (!DoSomeActionInFlight && ReadsInFlight.empty() && WritesInFlight.empty() && PatchesInFlight.empty() &&
                    DeletesInFlight.empty() && TransitionInFlight.empty()) {
                TActivationContext::Schedule(TDuration::Seconds(1), IEventHandle::Create(EvDoSomeAction, 0, SelfId(), {}, nullptr, 0));
                DoSomeActionInFlight = true;
            }
        }
    }

    void TLoadActor::HandleDoSomeAction() {
        Y_ABORT_UNLESS(DoSomeActionInFlight);
        DoSomeActionInFlight = false;
        Action();
    }

    void TLoadActor::HandleWriteOnTime() {
        Y_ABORT_UNLESS(WriteOnTimeScheduled);
        WriteOnTimeScheduled = false;
        Action();
    }

    void TLoadActor::Handle(TEvStateServerStatus::TPtr ev) {
        if (ev->Get()->Connected) {
            RunValidation(true);
        } else {
            YDB_LOG_ERROR("State server not connected",
                {"marker", "TS33"},
                {"tabletId", TabletId});
            TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, TabletActorId, SelfId(), nullptr, 0));
            PassAway();
        }
    }

    TDuration TLoadActor::GenerateRandomInterval(const NKikimrClient::TTestShardControlRequest::TTimeInterval& interval) {
        Y_ABORT_UNLESS(interval.HasFrequency() && interval.HasMaxIntervalMs());
        const double frequency = interval.GetFrequency();
        const double xMin = exp(-frequency * interval.GetMaxIntervalMs() * 1e-3);
        const double x = Max(xMin, RandomNumber<double>());
        return TDuration::Seconds(-log(x) / frequency);
    }

    TDuration TLoadActor::GenerateRandomInterval(const google::protobuf::RepeatedPtrField<NKikimrClient::TTestShardControlRequest::TTimeInterval>& intervals) {
        return intervals.empty()
            ? TDuration::Zero()
            : GenerateRandomInterval(intervals[intervals.size() == 1 ? 0 : PickInterval(intervals)]);
    }

    size_t TLoadActor::GenerateRandomSize(const google::protobuf::RepeatedPtrField<NKikimrClient::TTestShardControlRequest::TSizeInterval>& intervals,
            bool *isInline) {
        Y_ABORT_UNLESS(!intervals.empty());
        const auto& interval = intervals[PickInterval(intervals)];
        Y_ABORT_UNLESS(interval.HasMin() && interval.HasMax() && interval.GetMin() <= interval.GetMax());
        *isInline = interval.GetInline();
        return interval.GetMin() + RandomNumber<size_t>(interval.GetMax() - interval.GetMin() + 1);
    }

    std::unique_ptr<TEvKeyValue::TEvRequest> TLoadActor::CreateRequest() {
        auto request = std::make_unique<TEvKeyValue::TEvRequest>();
        auto& r = request->Record;
        r.SetTabletId(TabletId);
        r.SetCookie(++LastCookie);
        ++StallCounter;
        return request;
    }

    void TLoadActor::Handle(TEvKeyValue::TEvResponse::TPtr ev) {
        Y_ABORT_UNLESS(!ValidationActorId); // no requests during validation
        auto& record = ev->Get()->Record;
        if (record.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
            YDB_LOG_ERROR("TEvKeyValue::TEvRequest failed",
                {"marker", "TS26"},
                {"tabletId", TabletId},
                {"status", record.GetStatus()},
                {"errorReason", record.GetErrorReason()});
            if (const auto it = WritesInFlight.find(record.GetCookie()); it != WritesInFlight.end()) {
                WriteCounters.RecordFail(it->second.KeysInQuery.size());
                for (const TString& key : it->second.KeysInQuery) {
                    const auto it = Keys.find(key);
                    Y_VERIFY_S(it != Keys.end(), "Key# " << key << " not found in Keys dict");
                    YDB_LOG_WARN("Write failed",
                        {"marker", "TS27"},
                        {"tabletId", TabletId},
                        {"key", key});
                    RegisterTransition(*it, ::NTestShard::TStateServer::WRITE_PENDING, ::NTestShard::TStateServer::DELETED);
                }
                WritesInFlight.erase(it);
            }
            if (auto nh = PatchesInFlight.extract(record.GetCookie())) {
                PatchCounters.RecordFail();
                const TString& key = nh.mapped();
                const auto it = Keys.find(key);
                Y_VERIFY_S(it != Keys.end(), "Key# " << key << " not found in Keys dict");
                YDB_LOG_WARN("Patch failed",
                    {"marker", "TS34"},
                    {"tabletId", TabletId},
                    {"key", key});
                RegisterTransition(*it, ::NTestShard::TStateServer::WRITE_PENDING, ::NTestShard::TStateServer::DELETED);
            }
            if (const auto it = DeletesInFlight.find(record.GetCookie()); it != DeletesInFlight.end()) {
                DeleteCounters.RecordFail(it->second.KeysInQuery.size());
                for (const TString& key : it->second.KeysInQuery) {
                    const auto it = Keys.find(key);
                    Y_VERIFY_S(it != Keys.end(), "Key# " << key << " not found in Keys dict");
                    YDB_LOG_WARN("Delete failed",
                        {"marker", "TS28"},
                        {"tabletId", TabletId},
                        {"key", key});
                    RegisterTransition(*it, ::NTestShard::TStateServer::DELETE_PENDING, ::NTestShard::TStateServer::CONFIRMED);
                    BytesOfData += it->second.Len;
                }
                DeletesInFlight.erase(it);
            }
            if (const auto it = ReadsInFlight.find(record.GetCookie()); it != ReadsInFlight.end()) {
                ReadCounters.RecordFail();
                const auto& [key, timestamp, payloadInResponse, items] = it->second;
                const auto jt = KeysBeingRead.find(key);
                Y_ABORT_UNLESS(jt != KeysBeingRead.end() && jt->second);
                if (!--jt->second) {
                    KeysBeingRead.erase(jt);
                }
                ReadsInFlight.erase(it);
            }
        } else {
            auto makeResponse = [&] {
                NKikimrClient::TResponse copy;
                copy.CopyFrom(record);
                for (auto& m : *copy.MutableReadResult()) {
                    if (m.HasValue()) {
                        m.SetValue(TStringBuilder() << m.GetValue().size() << " bytes of data");
                    }
                }
                return SingleLineProto(copy);
            };
            YDB_LOG_INFO("TEvKeyValue::TEvResponse",
                {"marker", "TS04"},
                {"tabletId", TabletId},
                {"msg", makeResponse()});
            ProcessWriteResult(record.GetCookie(), record.GetWriteResult());
            ProcessPatchResult(record.GetCookie(), record.GetPatchResult());
            ProcessDeleteResult(record.GetCookie(), record.GetDeleteRangeResult());
            ProcessReadResult(record.GetCookie(), record.GetReadResult(), *ev->Get());
        }
        if (WritesInFlight.size() + PatchesInFlight.size() != Settings.GetMaxInFlight() && NextWriteTimestamp == TMonotonic::Max()) {
            NextWriteTimestamp = TMonotonic::Now() + GenerateRandomInterval(Settings.GetWritePeriods());
        }
        Action();
    }

    void TTestShard::StartActivities() {
        if (!ActivityActorId && Settings) {
            ActivityActorId = Register(new TLoadActor(TabletID(), Executor()->Generation(), Tablet(), *Settings),
                TMailboxType::ReadAsFilled, AppData()->UserPoolId);
        }
    }

    void TTestShard::PassAway() {
        TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, ActivityActorId, {}, {}, 0));
        TKeyValueFlat::PassAway();
    }

} // NKikimr::NTestShard
