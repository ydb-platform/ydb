#pragma once

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/lwtrace/all.h>
#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/singleton.h>
#include <util/generic/vector.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/thread.h>

#include <atomic>
#include <exception>
#include <vector>

namespace NActors::NV2SessionTest {

    template <typename TCallback>
    void WaitFor(TDuration timeout, TCallback&& cb, TStringBuf what) {
        const TInstant deadline = TInstant::Now() + timeout;
        while (TInstant::Now() < deadline) {
            if (cb()) {
                return;
            }
            Sleep(TDuration::MilliSeconds(10));
        }
        UNIT_FAIL(TStringBuilder() << "condition not met: " << what);
    }

    // Counts disconnect notifications for a peer, re-subscribing after each one.
    class TConnectionMonitorActor : public TActorBootstrapped<TConnectionMonitorActor> {
    public:
        explicit TConnectionMonitorActor(ui32 peerNodeId)
            : PeerNodeId(peerNodeId)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Subscribe();
        }

        size_t Connects() const { return ConnectCount.load(std::memory_order_acquire); }
        size_t Disconnects() const { return DisconnectCount.load(std::memory_order_acquire); }

    private:
        STRICT_STFUNC(StateFunc,
            cFunc(TEvInterconnect::TEvNodeConnected::EventType, HandleConnected)
            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, HandleDisconnected)
        )

        void Subscribe() {
            Send(TActivationContext::ActorSystem()->InterconnectProxy(PeerNodeId), NActors::NewEvent<TEvInterconnect::TEvConnectNode>());
        }

        void HandleConnected() {
            ConnectCount.fetch_add(1, std::memory_order_release);
        }

        void HandleDisconnected() {
            DisconnectCount.fetch_add(1, std::memory_order_release);
            Subscribe();
        }

        const ui32 PeerNodeId;
        std::atomic<size_t> ConnectCount = 0;
        std::atomic<size_t> DisconnectCount = 0;
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // LWTrace

    struct TIoRecord {
        ui64 Cycles = 0;
        TThread::TId Tid = 0;
        ui64 Session = 0; // 0 for ring-level records
        TString Operation;
        bool Xdc = false;
        i64 Size = 0;

        bool IsCompress() const {
            return Operation == "compress-main" || Operation == "compress-xdc" || Operation == "compress-xdc-miss";
        }
    };

    // Keep application and state history separate from the busier IO probes.
    class TLoadTrace {
    public:
        explicit TLoadTrace(ui32 ioLogSize = 2048)
            : Manager(*Singleton<NLWTrace::TProbeRegistry>(), false)
        {
            NLWTrace::TQuery progress;
            progress.SetPerThreadLogSize(8192);
            AddGroup(&progress, "ICV2Load");
            AddGroup(&progress, "ICV2State");
            Manager.New("progress", progress);
            NLWTrace::TQuery io;
            io.SetPerThreadLogSize(ioLogSize);
            AddGroup(&io, "ICV2IO");
            Manager.New("io", io);
        }

        void Stop() {
            Manager.Stop("progress");
            Manager.Stop("io");
        }

        void Dump(IOutputStream *out) {
            Stop();
            TTextReader reader;
            Manager.ReadLog("progress", reader);
            Manager.ReadLog("io", reader);
            StableSortBy(reader.Rows, [](const auto& row) { return row.first; });
            *out << "LWTrace bounded per-thread tails; earlier events may have been overwritten.\n";
            for (const auto& row : reader.Rows) {
                *out << row.second << '\n';
            }
        }

        // IO probe records of all threads in timestamp order.
        std::vector<TIoRecord> ReadIo() {
            return ReadIo(Manager, "io");
        }

        static std::vector<TIoRecord> ReadIo(NLWTrace::TManager& manager, const TString& query) {
            TIoReader reader;
            manager.ReadLog(query, reader);
            StableSortBy(reader.Records, [](const TIoRecord& r) { return r.Cycles; });
            return std::move(reader.Records);
        }

    private:
        static void AddGroup(NLWTrace::TQuery *query, const TString& group) {
            auto *block = query->AddBlocks();
            block->MutableProbeDesc()->SetGroup(group);
            block->AddAction()->MutableLogAction()->SetLogTimestamp(true);
        }

        struct TTextReader {
            TVector<std::pair<ui64, TString>> Rows;

            void Push(TThread::TId tid, const NLWTrace::TLogItem& item) {
                TStringStream line;
                line << item.Timestamp << " cycles=" << item.TimestampCycles << " tid=" << tid << ' '
                    << item.Probe->Event.Name;
                TString values[LWTRACE_MAX_PARAMS];
                item.Probe->Event.Signature.SerializeParams(item.Params, values);
                for (size_t i = 0; i < item.SavedParamsCount; ++i) {
                    line << ' ' << item.Probe->Event.Signature.ParamNames[i] << '=' << values[i];
                }
                Rows.emplace_back(item.TimestampCycles, line.Str());
            }
        };

        struct TIoReader {
            std::vector<TIoRecord> Records;

            void Push(TThread::TId tid, const NLWTrace::TLogItem& item) {
                if (TStringBuf(item.Probe->Event.Name) != "IO") {
                    return;
                }
                // IO(session, operation, xdc, resultOrSize, unsent)
                TString values[LWTRACE_MAX_PARAMS];
                item.Probe->Event.Signature.SerializeParams(item.Params, values);
                Records.push_back(TIoRecord{
                    .Cycles = item.TimestampCycles,
                    .Tid = tid,
                    .Session = FromString<ui64>(values[0]),
                    .Operation = values[1],
                    .Xdc = values[2] == "1" || values[2] == "true",
                    .Size = FromString<i64>(values[3]),
                });
            }
        };

        NLWTrace::TManager Manager;
    };

    // Declare after the cluster so the trace captures a failure before teardown.
    class TTraceOnFailure {
    public:
        TTraceOnFailure(TLoadTrace *trace, const TString& testName, TStringBuf suite = "InterconnectSessionV2")
            : Trace(trace)
            , TestName(TString(suite) + "." + testName)
            , Exceptions(std::uncaught_exceptions())
        {}

        ~TTraceOnFailure() {
            try {
                Trace->Stop();
                if (std::uncaught_exceptions() > Exceptions) {
                    const auto path = GetOutputPath() / (TestName + ".lwtrace.log");
                    path.Parent().MkDirs();
                    TFileOutput output(path.GetPath());
                    Trace->Dump(&output);
                    output.Finish();
                    Cerr << TestName << " failed; LWTrace: " << path.GetPath() << Endl;
                }
            } catch (const std::exception& error) {
                Cerr << "Failed to save " << TestName << " LWTrace: " << error.what() << Endl;
            }
        }

    private:
        TLoadTrace *const Trace;
        const TString TestName;
        const int Exceptions;
    };

} // namespace NActors::NV2SessionTest
