#include "log.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/cast.h>

#include <ydb/library/actors/struct_log/create_message.h>
#include <ydb/library/actors/struct_log/log_sink.h>
#include <ydb/library/actors/struct_log/structured_message.h>

#include <ydb/library/actors/core/event_bundle.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/testlib/test_runtime.h>

using namespace NMonitoring;
using namespace NActors;
using namespace NActors::NLog;
using namespace NActors::NStructuredLog;

namespace {
    const TString& ServiceToString(int) {
        static const TString FAKE{"FAKE"};
        return FAKE;
    }

    TIntrusivePtr<TSettings> DefaultSettings() {
        auto loggerId = TActorId{0, "Logger"};
        auto s = MakeIntrusive<TSettings>(loggerId, 0, EPriority::PRI_TRACE);
        s->SetAllowDrop(false);
        s->Append(0, 1, ServiceToString);
        return s;
    }

    TIntrusivePtr<TSettings> DroppingSettings(ui64 timeThresholdMs) {
        auto loggerId = TActorId{0, "Logger"};
        auto s = MakeIntrusive<TSettings>(
            loggerId,
            0,
            EPriority::PRI_TRACE,
            EPriority::PRI_DEBUG,
            (ui32)0,
            timeThresholdMs,
            (ui64)0);
        s->Append(0, 1, ServiceToString);
        return s;
    }

    TIntrusivePtr<TSettings> BufferSettings(ui64 bufferSizeLimitBytes) {
        auto loggerId = TActorId{0, "Logger"};
        auto s = MakeIntrusive<TSettings>(
            loggerId,
            0,
            EPriority::PRI_TRACE,
            EPriority::PRI_DEBUG,
            (ui32)0,
            (ui32)0,
            bufferSizeLimitBytes);
        s->Append(0, 1, ServiceToString);
        s->SetAllowDrop(true);
        return s;
    }

    TIntrusivePtr<TSettings> NoBufferSettings() {
        return BufferSettings(0);
    }

    class TMockBackend: public TLogBackend {
    public:
        using TWriteImpl = std::function<void(const TLogRecord&)>;
        using TReopenImpl = std::function<void()>;

        static void REOPEN_NOP() { }

        TMockBackend(TWriteImpl writeImpl, TReopenImpl reopenImpl = REOPEN_NOP)
             : WriteImpl_{writeImpl}
             , ReopenImpl_{reopenImpl}
         {
         }

        void WriteData(const TLogRecord& r) override {
            WriteImpl_(r);
        }

        void ReopenLog() override { }

        void SetWriteImpl(TWriteImpl writeImpl) {
            WriteImpl_ = writeImpl;
        }

    private:
        TWriteImpl WriteImpl_;
        TReopenImpl ReopenImpl_;
    };

    void ThrowAlways(const TLogRecord&) {
        ythrow yexception();
    };

    struct TFixture {
        TFixture(
            TIntrusivePtr<TSettings> settings,
            TMockBackend::TWriteImpl writeImpl = ThrowAlways) : Settings(settings)
        {
            Runtime.Initialize();
            LogBackend.reset(new TMockBackend{writeImpl});
            LoggerActor = Runtime.Register(new TLoggerActor{settings, LogBackend, Counters});
            Runtime.SetScheduledEventFilter([] (auto&&, auto&&, auto&&, auto) {
                return false;
            });
        }

        TFixture(
            TIntrusivePtr<TSettings> settings,
            std::shared_ptr<ILogSink> sink) : Settings(settings)
        {
            Runtime.Initialize();
            LogBackend.reset(new TMockBackend{ThrowAlways});
            NLog::TSettings::TLogSinkMap sinks{{"", sink}};
            settings->Sinks.atomic_store(MakeTrueAtomicShared<NLog::TSettings::TLogSinkMap>(std::move(sinks)));
            auto logger = new TLoggerActor{settings, LogBackend, Counters};
            LoggerActor = Runtime.Register(logger);
            Runtime.SetScheduledEventFilter([] (auto&&, auto&&, auto&&, auto) {
                return false;
            });
        }

        TFixture(TMockBackend::TWriteImpl writeImpl = ThrowAlways)
            : TFixture(DefaultSettings(), writeImpl)
        {}

        // Emulate log context
        NLog::TSettings* LoggerSettings() {
            return Settings.Get();
        }

        void Send(TAutoPtr<IEventHandle> ev, ui32 senderNodeIndex = 0, bool viaActorSystem = false) {
            auto logEvent = ev->StaticCastAsLocal<TEvLog>();

            auto ts  = Runtime.GetCurrentTime() - TDuration::Seconds(10);
            TStructuredMessage structuredMessage;
            if (logEvent->StructuredMessage.Defined()) {
                structuredMessage = logEvent->StructuredMessage.GetRef();
            }
            Runtime.Send(IEventHandle::New(LoggerActor, {},
                NActors::NewEvent<TEvLog>(
                    static_cast<EPriority>(logEvent->Level.ToPrio()),
                    logEvent->Component,
                    logEvent->FileName,
                    logEvent->LineNumber,
                    logEvent->Line,
                    std::move(structuredMessage),
                    ts)),
                senderNodeIndex, viaActorSystem);
        }

        void WriteLog() {
            Runtime.Send(IEventHandle::New(LoggerActor, {}, NActors::NewEvent<TEvLog>(TInstant::Zero(), TLevel{EPrio::Emerg}, 0, "foo")));
        }

        void WriteLog(TInstant ts, EPrio prio = EPrio::Emerg, TString msg = "foo") {
            Runtime.Send(IEventHandle::New(LoggerActor, {}, NActors::NewEvent<TEvLog>(ts, TLevel{prio}, 0, msg)));
        }

        void FlushLogBuffer() {
            Runtime.Send(IEventHandle::New(LoggerActor, {}, NActors::NewEvent<TFlushLogBuffer>()));
        }

        void Wakeup() {
            Runtime.Send(IEventHandle::New(LoggerActor, {}, NActors::NewEvent<TEvents::TEvWakeup>()));
        }

        void StartAccumulateMessages(TSettings::ELogFormat format, bool emulateBackendError = false) {
            Settings->Format = format;
            Settings->Append(1000, 1002,
            [](EComponent comp) ->const TString& {
                static const std::vector<TString> names{"A","B","C"};
                return names[comp - 1000];
            });

            unsigned callNum = 0;
            auto acceptWrites = [&, emulateBackendError, callNum] (const TLogRecord& r) mutable {
                if (emulateBackendError && callNum++ == 1) {
                    ythrow yexception();
                } else {
                    Cerr << Endl;
                }

                TReceivedMessage received;
                received.Text = TString(r.Data, r.Len);
                received.MetaFlags = r.MetaFlags;
                ReceivedMessages.push_back(received);

                TStringBuilder flagsString;
                bool first = true;
                flagsString << "{";
                for(auto& flag: r.MetaFlags) {
                    if (first) {
                        first = false;
                    } else {
                        flagsString << ", ";
                    }

                    flagsString << "\"" << flag.first << "\":\"" << flag.second << "\"";
                }
                flagsString << "}";

                Cerr << received.Text << " " << flagsString << Endl;
            };
            LogBackend->SetWriteImpl(acceptWrites);

            Wakeup();
            Runtime.AdvanceCurrentTime(TDuration::Days(1));
        }

        void FetchMessage(const TString& text) {
            UNIT_ASSERT(!ReceivedMessages.empty());
            ReceivedMessages[0].Check(text);
            ReceivedMessages.erase(begin(ReceivedMessages), begin(ReceivedMessages) + 1);
        }

        void FetchMeta(const TLogRecord::TMetaFlags& metaFlags) {
            UNIT_ASSERT(!ReceivedMessages.empty());
            ReceivedMessages[0].Check(metaFlags);
            ReceivedMessages.erase(begin(ReceivedMessages), begin(ReceivedMessages) + 1);
        }

        TIntrusivePtr<TDynamicCounters> Counters{MakeIntrusive<TDynamicCounters>()};
        std::shared_ptr<TMockBackend> LogBackend;
        TActorId LoggerActor;
        TTestActorRuntimeBase Runtime;
        TIntrusivePtr<NLog::TSettings> Settings;

        struct TReceivedMessage {
            TString Text;
            TLogRecord::TMetaFlags MetaFlags;

            void Check(const TString& text) const {
                UNIT_ASSERT_VALUES_EQUAL(Text, text);
            }

            void Check(const TLogRecord::TMetaFlags& metaFlags) const {
                UNIT_ASSERT_VALUES_EQUAL(MetaFlags, metaFlags);
            }
        };
        std::vector<TReceivedMessage> ReceivedMessages;
    };
}


Y_UNIT_TEST_SUITE(TLoggerActorTest) {
    Y_UNIT_TEST(NoCrashOnWriteFailure) {
        TFixture test;
        test.WriteLog();
        // everything is okay as long as we get here
    }

    Y_UNIT_TEST(SubsequentWritesAreIgnored) {
        size_t count{0};
        auto countWrites = [&count] (auto&& r) {
            count++;
            ThrowAlways(r);
        };

        TFixture test{countWrites};
        test.WriteLog();
        UNIT_ASSERT_VALUES_EQUAL(count, 1);

        // at this point we should have started dropping messages
        for (auto i = 0; i < 5; ++i) {
            test.WriteLog();
        }

        UNIT_ASSERT_VALUES_EQUAL(count, 1);
    }

    Y_UNIT_TEST(LoggerCanRecover) {
        TFixture test;
        test.WriteLog();

        TVector<TString> messages;
        auto acceptWrites = [&] (const TLogRecord& r) {
            messages.emplace_back(r.Data, r.Len);
        };

        auto scheduled = test.Runtime.CaptureScheduledEvents();
        UNIT_ASSERT_VALUES_EQUAL(scheduled.size(), 1);

        test.LogBackend->SetWriteImpl(acceptWrites);
        test.Wakeup();

        const auto COUNT = 10;
        for (auto i = 0; i < COUNT; ++i) {
            test.WriteLog();
        }

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), COUNT);
    }

    Y_UNIT_TEST(ShouldObeyTimeThresholdMsWhenOverloaded) {
        TFixture test{DroppingSettings(5000)};

        TVector<TString> messages;
        auto acceptWrites = [&] (const TLogRecord& r) {
            messages.emplace_back(r.Data, r.Len);
        };

        test.LogBackend->SetWriteImpl(acceptWrites);
        test.Wakeup();

        const auto COUNT = 11;
        for (auto i = 0; i < COUNT; ++i) {
            test.WriteLog();
        }

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), COUNT);

        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(20));
        auto now = test.Runtime.GetCurrentTime();

        test.WriteLog(now - TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), COUNT + 1);

        test.WriteLog(now - TDuration::Seconds(6));

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), COUNT + 1);
    }

    int BufferTest(TFixture &test, const int COUNT) {
        TVector<TString> messages;
        auto acceptWrites = [&] (const TLogRecord& r) {
            messages.emplace_back(r.Data, r.Len);
        };

        test.LogBackend->SetWriteImpl(acceptWrites);
        test.Wakeup();
        test.Runtime.AdvanceCurrentTime(TDuration::Days(1));
        auto now = test.Runtime.GetCurrentTime();

        for (auto i = 0; i < COUNT; ++i) {
            test.WriteLog(now - TDuration::Seconds(10), EPrio::Debug, std::to_string(i));
        }

        for (auto i = 0; i < COUNT; ++i) {
            test.FlushLogBuffer();
        }

        for (ui64 i = 0; i < messages.size(); ++i) {
            Cerr << messages[i] << Endl;
        }

        return messages.size();
    }

    Y_UNIT_TEST(LogBufferChargesDetachedEnvelopeUntilPop) {
        TLoggerCounters counters(MakeIntrusive<TDynamicCounters>());
        const TString line = "short";
        const size_t plain = sizeof(TEvLog) + line.size();
        const size_t bundled = plain + NEventBundle::PayloadOffset(alignof(TEvLog));
        auto settings = BufferSettings(bundled - 1);
        TLogBuffer buffer(counters, *settings);
        auto enqueue = [&] {
            auto event = MakeBundled<TEvLog>({.Recipient = {}}, EPriority::PRI_DEBUG, 0, line);
            auto payload = event->Release<TEvLog>();
            event.reset();
            buffer.AddLog(payload.Release());
        };
        enqueue();
        UNIT_ASSERT(buffer.IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(buffer.GetIgnoredCount(), 1);
        settings->BufferSizeLimitBytes = bundled;
        enqueue();
        UNIT_ASSERT(!buffer.IsEmpty());
        delete buffer.Pop();
        settings->BufferSizeLimitBytes = plain;
        buffer.AddLog(new TEvLog(EPriority::PRI_DEBUG, 0, line));
        UNIT_ASSERT(!buffer.IsEmpty());
        delete buffer.Pop();
        UNIT_ASSERT_VALUES_EQUAL(buffer.GetIgnoredCount(), 1);
    }

    Y_UNIT_TEST(ShouldUseLogBufferWhenOverloaded) {
        TFixture test{BufferSettings(1024 * 1024 * 300)};
        const auto LOG_COUNT = 100;
        auto outputLogSize = BufferTest(test, LOG_COUNT);

        UNIT_ASSERT_VALUES_EQUAL(outputLogSize, LOG_COUNT);
    }

    Y_UNIT_TEST(ShouldLoseLogsIfBufferZeroSize) {
        TFixture test{NoBufferSettings()};
        const auto LOG_COUNT = 100;
        auto outputLogSize = BufferTest(test, LOG_COUNT);

        UNIT_ASSERT(outputLogSize < LOG_COUNT);
    }
}

// Record the expansion line of each logging macro alongside the call.
#define LOG_AND_GET_LINE(...)        \
    [&] {                            \
        __VA_ARGS__;                 \
        return ToString(__LINE__);   \
    }()

Y_UNIT_TEST_SUITE(TWriteJsonValuesInMessageLogTest) {

    Y_UNIT_TEST(MemLogAdapter) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message");
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message1", YDB_LOG_CREATE_MESSAGE({"value1", 1}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value2", 2}));

        env.FlushLogBuffer();

        UNIT_ASSERT_VALUES_EQUAL(env.ReceivedMessages.size(), 3);
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE",)"
                         R"-("tag":"KIKIMR","revision":-1,"message":"My log message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE",)"
                         R"-("tag":"KIKIMR","revision":-1,"message":"My log message1 (value1=1)"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE",)"
                         R"-("tag":"KIKIMR","revision":-1,"message":"My log message2 (value2=2)"})-");
    }

    Y_UNIT_TEST(WriteSimple) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        const auto simpleLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message"));
        const auto dataLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}));
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + simpleLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + dataLine + R"-(","message":"Test message with data (value=1)"})-");
    }

    Y_UNIT_TEST(WritePriority) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        const auto emergLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
        const auto alertLine = LOG_AND_GET_LINE(YDB_LOG_ALERT_CTX_COMP(env, 1, "Test message"));
        const auto critLine = LOG_AND_GET_LINE(YDB_LOG_CRIT_CTX_COMP(env, 1, "Test message"));
        const auto errorLine = LOG_AND_GET_LINE(YDB_LOG_ERROR_CTX_COMP(env, 1, "Test message"));
        const auto warnLine = LOG_AND_GET_LINE(YDB_LOG_WARN_CTX_COMP(env, 1, "Test message"));
        const auto noticeLine = LOG_AND_GET_LINE(YDB_LOG_NOTICE_CTX_COMP(env, 1, "Test message"));
        const auto infoLine = LOG_AND_GET_LINE(YDB_LOG_INFO_CTX_COMP(env, 1, "Test message"));
        const auto debugLine = LOG_AND_GET_LINE(YDB_LOG_DEBUG_CTX_COMP(env, 1, "Test message"));
        const auto traceLine = LOG_AND_GET_LINE(YDB_LOG_TRACE_CTX_COMP(env, 1, "Test message"));

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + emergLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"ALERT","npriority":1,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + alertLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"CRIT","npriority":2,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + critLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"ERROR","npriority":3,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + errorLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"WARN","npriority":4,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + warnLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"NOTICE","npriority":5,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + noticeLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"INFO","npriority":6,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + infoLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + debugLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"TRACE","npriority":8,"component":"FAKE","tag":"KIKIMR",)"
                         R"-("revision":-1,"location":"log_ut.cpp:)-" + traceLine + R"-(","message":"Test message ()"})-");
    }

    Y_UNIT_TEST(WriteComponent) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        const auto firstLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1000, "Test message"));
        const auto secondLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1001, "Test message"));
        const auto thirdLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1002, "Test message"));

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"","cluster":"",)"
                         R"("database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"A","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + firstLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"","cluster":"",)"
                         R"("database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"B","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + secondLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"","cluster":"",)"
                         R"("database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"C","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + thirdLine + R"-(","message":"Test message ()"})-");
    }

    Y_UNIT_TEST(WriteWithoutComponent) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

#define YDB_LOG_THIS_FILE_COMPONENT 1000
        const auto firstLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX(env, "Test message"));
#undef YDB_LOG_THIS_FILE_COMPONENT

#define YDB_LOG_THIS_FILE_COMPONENT 1001
        const auto secondLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX(env, "Test message"));
#undef YDB_LOG_THIS_FILE_COMPONENT

#define YDB_LOG_THIS_FILE_COMPONENT 1002
        const auto thirdLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX(env, "Test message"));
#undef YDB_LOG_THIS_FILE_COMPONENT

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"A","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + firstLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"B","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + secondLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"C","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + thirdLine + R"-(","message":"Test message ()"})-");
    }

    Y_UNIT_TEST(WriteWithContext) {
        using namespace NActors::NStructuredLog;

        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        {
            TLogStack::TLogGuard g;
            YDB_LOG_UPDATE_CONTEXT({"context", 1});
            const auto contextLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
            const auto contextDataLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100}));

            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + contextLine + R"-(","message":"Test message (context=1)"})-");
            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + contextDataLine + R"-(","message":"Test message (context=1 value=100)"})-");
        }

        {
            TLogStack::TLogGuard g;
            YDB_LOG_UPDATE_CONTEXT({"context", 2});
            const auto contextLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
            const auto contextDataLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100}));

            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + contextLine + R"-(","message":"Test message (context=2)"})-");
            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + contextDataLine + R"-(","message":"Test message (context=2 value=100)"})-");
            {
                TLogStack::TLogGuard g2;
                YDB_LOG_UPDATE_CONTEXT({"context", 3}, {"subcontext", 4});
                const auto nestedLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
                const auto nestedDataLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100}));

                env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                                 R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                                 R"-("location":"log_ut.cpp:)-" + nestedLine + R"-(","message":"Test message (context=3 subcontext=4)"})-");
                env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                                 R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                                 R"-("location":"log_ut.cpp:)-" + nestedDataLine + R"-(","message":"Test message (context=3 subcontext=4 value=100)"})-");
            }

            const auto restoredLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
            const auto restoredDataLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100}));

            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + restoredLine + R"-(","message":"Test message (context=2)"})-");
            env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                             R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                             R"-("location":"log_ut.cpp:)-" + restoredDataLine + R"-(","message":"Test message (context=2 value=100)"})-");
        }

        const auto plainLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message"));
        const auto plainDataLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100}));

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + plainLine + R"-(","message":"Test message ()"})-");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
                         R"-("location":"log_ut.cpp:)-" + plainDataLine + R"-(","message":"Test message (value=100)"})-");
    }

    Y_UNIT_TEST(WriteJson) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        const auto emptyLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message with json"));
        const auto oneLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message with json", {"value1", 1}));
        const auto twoLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message with json", {"value1", 1}, {"value2", 2}));
        const auto threeLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message with json", {"value1", 1}, {"value2", 2}, {"value3", 3}));
        const auto componentLine = LOG_AND_GET_LINE(YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message with json", {"component", "MY"}));

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
            R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
            R"-("location":"log_ut.cpp:)-" + emptyLine + R"-(","message":"Test message with json ()"})-");

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
            R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
            R"-("location":"log_ut.cpp:)-" + oneLine + R"-(","message":"Test message with json (value1=1)"})-");

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
            R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
            R"-("location":"log_ut.cpp:)-" + twoLine + R"-(","message":"Test message with json (value1=1 value2=2)"})-");

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
            R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
            R"-("location":"log_ut.cpp:)-" + threeLine + R"-(","message":"Test message with json (value1=1 value2=2 value3=3)"})-");

        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
            R"("cluster":"","database":"static","node_id":0,"priority":"EMERG","npriority":0,"component":"FAKE","tag":"KIKIMR","revision":-1,)"
            R"-("location":"log_ut.cpp:)-" + componentLine + R"-(","message":"Test message with json (component=MY)"})-");
    }
}


Y_UNIT_TEST_SUITE(TWriteMetaLogTest) {

    Y_UNIT_TEST(MemLogAdapter) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_FULL_FORMAT);

        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message");
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message1", YDB_LOG_CREATE_MESSAGE({"value1", 1}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value2", 2}));

        env.FlushLogBuffer();

        UNIT_ASSERT_VALUES_EQUAL(env.ReceivedMessages.size(), 3);

        env.FetchMeta({});
        env.FetchMeta({{"meta.value1","1"}});
        env.FetchMeta({{"meta.value2","2"}});
    }

    Y_UNIT_TEST(WriteSimple) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_FULL_FORMAT);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message");
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}, {"value2", 2});
        env.FetchMeta({});
        env.FetchMeta({{"meta.value","1"}});
        env.FetchMeta({{"meta.value","1"}, {"meta.value2","2"}});
    }

    Y_UNIT_TEST(WriteWithContext) {
        using namespace NActors::NStructuredLog;

        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_FULL_FORMAT);

        {
            TLogStack::TLogGuard g;
            YDB_LOG_UPDATE_CONTEXT({"context", 1});
            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message");
            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100});

            env.FetchMeta({{"meta.context", "1"}});
            env.FetchMeta({{"meta.context", "1"}, {"meta.value", "100"}});
        }

        {
            TLogStack::TLogGuard g;
            YDB_LOG_UPDATE_CONTEXT({"context", 2});
            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message");
            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100});

            env.FetchMeta({{"meta.context", "2"}});
            env.FetchMeta({{"meta.context", "2"}, {"meta.value", "100"}});
            {
                TLogStack::TLogGuard g2;
                YDB_LOG_UPDATE_CONTEXT({"context", 3}, {"subcontext", 4});
                YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message");
                YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100});

                env.FetchMeta({{"meta.context", "3"}, {"meta.subcontext", "4"}});
                env.FetchMeta({{"meta.context", "3"}, {"meta.subcontext", "4"}, {"meta.value", "100"}});
            }

            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message");
            YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100});

            env.FetchMeta({{"meta.context", "2"}});
            env.FetchMeta({{"meta.context", "2"}, {"meta.value", "100"}});
        }

        YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message");
        YDB_LOG_EMERG_CTX_COMP(env, 1, "Test message", {"value", 100});

        env.FetchMeta({});
        env.FetchMeta({{"meta.value", "100"}});
    }
}

Y_UNIT_TEST_SUITE(TWriteTextLogTest) {

    Y_UNIT_TEST(MemLogAdapter) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_FULL_FORMAT);

        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message");
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message1", YDB_LOG_CREATE_MESSAGE({"value1", 1}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value2", 2}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value1", 1}, {"value2", 2}));

        env.FlushLogBuffer();

        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: My log message ");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: My log message1 value1=1");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: My log message2 value2=2");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: My log message2 value1=1 value2=2");
    }

    Y_UNIT_TEST(WriteSimple) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_FULL_FORMAT);

        const auto simpleLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message"));
        const auto oneLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}));
        const auto twoLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}, {"value2", 2}));
        const auto textLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text"}));
        const auto multilineLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text\nnew\nline"}, {"value2", 2}));

        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: log_ut.cpp:" + simpleLine + ": Test message ");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: log_ut.cpp:" + oneLine + ": Test message with data value=1");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: log_ut.cpp:" + twoLine + ": Test message with data value=1 value2=2");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: log_ut.cpp:" + textLine + ": Test message with data value=text");
        env.FetchMessage("1970-01-01T23:59:50.000000Z :FAKE DEBUG: log_ut.cpp:" + multilineLine + ": Test message with data value=\"text\\nnew\\nline\" value2=2");
    }
}

Y_UNIT_TEST_SUITE(TWriteShortTextLogTest) {

    Y_UNIT_TEST(MemLogAdapter) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_SHORT_FORMAT);

        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message");
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message1", YDB_LOG_CREATE_MESSAGE({"value1", 1}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value2", 2}));
        MemStructLogAdapter(env, NLog::EPriority::PRI_DEBUG, 0, nullptr, 0, "My log message2", YDB_LOG_CREATE_MESSAGE({"value1", 1}, {"value2", 2}));

        env.FlushLogBuffer();

        env.FetchMessage("FAKE: My log message ");
        env.FetchMessage("FAKE: My log message1 value1=1");
        env.FetchMessage("FAKE: My log message2 value2=2");
        env.FetchMessage("FAKE: My log message2 value1=1 value2=2");
    }

    Y_UNIT_TEST(WriteSimple) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_SHORT_FORMAT);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message");
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}, {"value2", 2});

        env.FetchMessage("FAKE: Test message ");
        env.FetchMessage("FAKE: Test message with data value=1");
        env.FetchMessage("FAKE: Test message with data value=1 value2=2");
    }

    Y_UNIT_TEST(WriteEscaped) {
        TFixture env{NoBufferSettings()};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_SHORT_FORMAT);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text"});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text with space"});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text_with_new_line\n"});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text_with_quotation'"});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text_with_double_quotation\""});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "text_with_equal="});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", R"("QuotedValue")"});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", R"(\"EscapedQuotedValue\")"});

        env.FetchMessage(R"(FAKE: Test message with data value=text)");
        env.FetchMessage(R"(FAKE: Test message with data value="text with space")");
        env.FetchMessage(R"(FAKE: Test message with data value="text_with_new_line\n")");
        env.FetchMessage(R"(FAKE: Test message with data value="text_with_quotation'")");
        env.FetchMessage(R"(FAKE: Test message with data value="text_with_double_quotation\"")");
        env.FetchMessage(R"(FAKE: Test message with data value="text_with_equal=")");
        env.FetchMessage(R"(FAKE: Test message with data value="\"QuotedValue\"")");
        env.FetchMessage(R"(FAKE: Test message with data value="\\\"EscapedQuotedValue\\\"")");
    }
}

Y_UNIT_TEST_SUITE(TLogEscaping) {

    Y_UNIT_TEST(Escape) {
        std::vector<std::pair<TString, TString>> samples = {
            {"text", "text"},
            {"text with space", "\"text with space\""},
            {"text with new line\n", "\"text with new line\\n\""},
            {"text with slash\\", "\"text with slash\\\\\""},
            {"text with double quote\"", "\"text with double quote\\\"\""}
        };

        for(const auto& sample: samples) {
            auto escaped = TTextWriter::EscapeFieldValue(sample.first);
            UNIT_ASSERT_STRINGS_EQUAL(sample.second, escaped);
        }
    }

    Y_UNIT_TEST(Unescape) {
        struct TSample {
            TString Escaped;
            std::string::size_type StartPos;
            TMaybe<TString> Unescaped;
            std::string::size_type FinishPos{0};
        };
        std::vector<TSample> samples = {
            {"text", 0, "text", 4},
            {"text next", 0, "text", 4},
            {"\"text with space\"", 0, "text with space", 17},
            {"\"text with space", 0, {}},
            {"\"unknown escape char\\q", 0, {}},
            {"\"text with new line\\n\"", 0, "text with new line\n", 22},
            {"\"text with slash\\\\\"", 0, "text with slash\\", 19},
            {"\"text with double quote\\\"\"", 0, "text with double quote\"", 26},
            {"abcd text", 5, "text", 9},
            {"abcd text next", 5, "text", 9},
            {"abcd \"text with space\"", 5, "text with space", 22},
            {"abcd \"text with space", 5, {}},
            {"abcd \"unknown escape char\\q", 5, {}},
            {"abcd \"text with new line\\n\"", 5, "text with new line\n", 27},
            {"abcd \"text with slash\\\\\"", 5, "text with slash\\", 24},
            {"abcd \"text with double quote\\\"\"", 5, "text with double quote\"", 31}
        };

        for(const auto& sample: samples) {
            auto pos = sample.StartPos;
            auto unescaped = TTextWriter::UnescapeFieldValue(sample.Escaped, pos);
            UNIT_ASSERT_EQUAL(sample.Unescaped, unescaped);
            if (unescaped.Defined()) {
                UNIT_ASSERT_EQUAL(sample.FinishPos, pos);
            }

        }
    }
}

Y_UNIT_TEST_SUITE(TWriteJsonValuesInJsonLogTest) {

    Y_UNIT_TEST(WriteJson) {
        TFixture env{NoBufferSettings()};
        env.Settings->EnableStructuredLogInJson = true;
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        const auto simpleLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message"));
        const auto dataLine = LOG_AND_GET_LINE(YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", "1"}));
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE","tag":"KIKIMR",)"
                         R"("revision":-1,"location":"log_ut.cpp:)" + simpleLine + R"(","message":"Test message"})");
        env.FetchMessage(R"({"@timestamp":"1970-01-01T23:59:50.000000Z","@log_type":"debug","microseconds":86390000000,"host":"",)"
                         R"("cluster":"","database":"static","node_id":0,"priority":"DEBUG","npriority":7,"component":"FAKE","tag":"KIKIMR",)"
                         R"("revision":-1,"location":"log_ut.cpp:)" + dataLine + R"(","message":"Test message with data","value":"1"})");
    }

    Y_UNIT_TEST(WriteMeta) {
        TFixture env{NoBufferSettings()};
        env.Settings->EnableStructuredLogInJson = true;
        env.StartAccumulateMessages(TSettings::ELogFormat::JSON_FORMAT);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message");
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1});
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with data", {"value", 1}, {"value2", 2});
        env.FetchMeta({});
        env.FetchMeta({{"meta.value","1"}});
        env.FetchMeta({{"meta.value","1"}, {"meta.value2","2"}});
    }
}

#undef LOG_AND_GET_LINE

Y_UNIT_TEST_SUITE(TWriteLogSink) {
    class TTestLogSink : public NStructuredLog::ILogSink {
    public:
        std::vector<TLogMessage> Calls;

        void Write(const TLogMessage& message) override {
            Calls.push_back(message);
        }

        void Stop() override {}
    };

    Y_UNIT_TEST(WriteMessage) {
        auto sink = std::make_shared<TTestLogSink>();
        TFixture env{NoBufferSettings(), sink};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_SHORT_FORMAT);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message");
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message with value", {"value", "text"});

        auto& calls = sink->Calls;
        UNIT_ASSERT_VALUES_EQUAL(calls.size(), 2);

        UNIT_ASSERT_VALUES_EQUAL(calls[0].TextMessage, "Test message");
        UNIT_ASSERT_VALUES_EQUAL(calls[1].TextMessage, "Test message with value");
    }

    Y_UNIT_TEST(WriteDroppedMessage) {
        auto sink = std::make_shared<TTestLogSink>();
        TFixture env{NoBufferSettings(), sink};
        env.StartAccumulateMessages(TSettings::ELogFormat::PLAIN_SHORT_FORMAT, true);

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message1 (passed with backend exception)",
            {"value", "1"});

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message2 (trigger log become defunct)",
            {"value", "2"});

        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message3 (dropped)",
            {"value", "3"});

        env.Runtime.SimulateSleep(TDuration::Seconds(10));
        YDB_LOG_CTX_COMP(env, PRI_DEBUG, 1, "Test message4 (passed)",
            {"value", "4"});

        auto& calls = sink->Calls;
        UNIT_ASSERT_VALUES_EQUAL(calls.size(), 4);

        // Check sink messages
        UNIT_ASSERT_VALUES_EQUAL(calls[0].TextMessage, "Test message1 (passed with backend exception)");
        UNIT_ASSERT_VALUES_EQUAL(calls[1].TextMessage, "Test message2 (trigger log become defunct)");
        UNIT_ASSERT_VALUES_EQUAL(calls[2].TextMessage, "Test message3 (dropped)");
        UNIT_ASSERT_VALUES_EQUAL(calls[3].TextMessage, "Test message4 (passed)");

        // Check backend messages
        env.FetchMeta({{"meta.value", "1"}});
        env.FetchMeta({{"meta.value", "4"}});
    }
}

namespace {
    void CheckRuntimeMessage(TFixture& env, EPriority priority, EComponent component,
                             bool expected, ui64 key = 0) {
        const auto before = env.ReceivedMessages.size();
        YDB_LOG_CTX_COMP_SAMPLED_BY(env, priority, component, key, "runtime settings message");
        UNIT_ASSERT_VALUES_EQUAL(env.ReceivedMessages.size(), before + expected);
        if (expected) {
            UNIT_ASSERT_VALUES_EQUAL(env.ReceivedMessages.back().Text, "FAKE: runtime settings message ");
        }
    }
}

Y_UNIT_TEST_SUITE(TLoggingRuntimeSettingsTest) {
    Y_UNIT_TEST(LevelBoundariesAndValidation) {
        TFixture env;
        env.StartAccumulateMessages(TSettings::PLAIN_SHORT_FORMAT);
        TString explanation;
        for (int level = PRI_EMERG; level <= PRI_TRACE; ++level) {
            const auto priority = static_cast<EPriority>(level);
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(priority, 0, explanation), 0);
            UNIT_ASSERT(explanation.Contains("Priority for the component FAKE has been changed from "));
            for (int message = PRI_EMERG; message <= PRI_TRACE; ++message) {
                CheckRuntimeMessage(env, static_cast<EPriority>(message), 0, message <= level);
                CheckRuntimeMessage(env, static_cast<EPriority>(message), 1, true);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(PRI_INFO, 0, explanation), 0);
        for (int invalid : {-1, PRI_TRACE + 1, 255}) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(static_cast<EPriority>(invalid), 0, explanation), 1);
            UNIT_ASSERT_VALUES_EQUAL(explanation, "Invalid priority");
            CheckRuntimeMessage(env, PRI_INFO, 0, true);
            CheckRuntimeMessage(env, PRI_DEBUG, 0, false);
        }
        // Includes a hole between appended component ranges and both bounds.
        for (int component : {-2, 2, 999, 1003}) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(PRI_EMERG, component, explanation), 1);
            UNIT_ASSERT_VALUES_EQUAL(explanation, "Invalid component");
            CheckRuntimeMessage(env, PRI_INFO, 0, true);
            CheckRuntimeMessage(env, PRI_DEBUG, 1, true);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(PRI_EMERG, 1002, explanation), 0);
        UNIT_ASSERT(env.Settings->Satisfies(PRI_EMERG, 1002));
        UNIT_ASSERT(!env.Settings->Satisfies(PRI_ALERT, 1002));
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(PRI_WARN, InvalidComponent, explanation), 0);
        UNIT_ASSERT_VALUES_EQUAL(explanation, "Priority for all components has been changed to WARN");
        for (int component : {0, 1, 1000, 1002}) {
            UNIT_ASSERT(env.Settings->Satisfies(PRI_WARN, component));
            UNIT_ASSERT(!env.Settings->Satisfies(PRI_NOTICE, component));
        }
        CheckRuntimeMessage(env, PRI_WARN, 0, true);
        CheckRuntimeMessage(env, PRI_NOTICE, 1, false);
    }

    Y_UNIT_TEST(SamplingBoundariesAndValidation) {
        TFixture env;
        env.StartAccumulateMessages(TSettings::PLAIN_SHORT_FORMAT);
        TString explanation;
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetLevel(PRI_EMERG, InvalidComponent, explanation), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(1, 0, explanation), 0);
        UNIT_ASSERT_VALUES_EQUAL(explanation, "Sampling rate for the component FAKE has been changed from 0 to 1");
        for (int level = PRI_EMERG; level <= PRI_TRACE; ++level) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingLevel(static_cast<EPriority>(level), 0, explanation), 0);
            for (int message = PRI_EMERG; message <= PRI_TRACE; ++message) {
                CheckRuntimeMessage(env, static_cast<EPriority>(message), 0, message <= level, 42);
                CheckRuntimeMessage(env, static_cast<EPriority>(message), 1, message == PRI_EMERG, 42);
            }
        }
        for (int invalid : {-1, PRI_TRACE + 1, 255}) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingLevel(static_cast<EPriority>(invalid), 0, explanation), 1);
            UNIT_ASSERT_VALUES_EQUAL(explanation, "Invalid sampling priority");
            CheckRuntimeMessage(env, PRI_TRACE, 0, true, 42);
        }
        for (int component : {-2, 2, 999, 1003}) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingLevel(PRI_EMERG, component, explanation), 1);
            UNIT_ASSERT_VALUES_EQUAL(explanation, "Invalid component");
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(0, component, explanation), 1);
            UNIT_ASSERT_VALUES_EQUAL(explanation, "Invalid component");
            CheckRuntimeMessage(env, PRI_TRACE, 0, true, 42);
            CheckRuntimeMessage(env, PRI_DEBUG, 1, false, 42);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(0, 0, explanation), 0);
        CheckRuntimeMessage(env, PRI_EMERG, 0, true, 42);
        CheckRuntimeMessage(env, PRI_DEBUG, 0, false, 42);
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(1, 0, explanation), 0);
        CheckRuntimeMessage(env, PRI_TRACE, 0, true); // key zero is deterministic at rate one
        // Explicit keys exercise both residues without random-number sampling.
        for (ui32 rate : {2u, Max<ui32>()}) {
            UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(rate, 0, explanation), 0);
            for (ui64 key = 1; key <= 32; ++key) {
                const bool accepted = MurmurHash<ui32>((const char*)&key, sizeof(key)) % rate == 0;
                CheckRuntimeMessage(env, PRI_DEBUG, 0, accepted, key);
                CheckRuntimeMessage(env, PRI_EMERG, 0, true, key);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingLevel(PRI_DEBUG, InvalidComponent, explanation), 0);
        UNIT_ASSERT_VALUES_EQUAL(explanation, "Sampling priority for all components has been changed to DEBUG");
        UNIT_ASSERT_VALUES_EQUAL(env.Settings->SetSamplingRate(1, InvalidComponent, explanation), 0);
        UNIT_ASSERT_VALUES_EQUAL(explanation, "Sampling rate for all components has been changed to 1");
        for (int component : {0, 1, 1000, 1002}) {
            UNIT_ASSERT(env.Settings->Satisfies(PRI_DEBUG, component, 42));
            UNIT_ASSERT(!env.Settings->Satisfies(PRI_TRACE, component, 42));
        }
        CheckRuntimeMessage(env, PRI_DEBUG, 1, true, 42);
        CheckRuntimeMessage(env, PRI_TRACE, 1, false, 42);
    }

    Y_UNIT_TEST(ActorLevelRequestChangesSubsequentFiltering) {
        TFixture env;
        env.StartAccumulateMessages(TSettings::PLAIN_SHORT_FORMAT);
        const auto edge = env.Runtime.AllocateEdgeActor();
        auto change = [&](EPriority priority, EComponent component, int code, const TString& explanation) {
            env.Runtime.Send(IEventHandle::New(env.LoggerActor, edge,
                NActors::NewEvent<TLogComponentLevelRequest>(priority, component)));
            auto response = env.Runtime.GrabEdgeEvent<TLogComponentLevelResponse>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetCode(), code);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetExplanation(), explanation);
        };
        CheckRuntimeMessage(env, PRI_DEBUG, 0, true);
        change(PRI_INFO, 0, 0, "Priority for the component FAKE has been changed from TRACE to INFO");
        // Send only after the reply confirms the logger completed the update.
        CheckRuntimeMessage(env, PRI_INFO, 0, true);
        CheckRuntimeMessage(env, PRI_DEBUG, 0, false);
        CheckRuntimeMessage(env, PRI_DEBUG, 1, true);
        change(static_cast<EPriority>(PRI_TRACE + 1), 0, 1, "Invalid priority");
        CheckRuntimeMessage(env, PRI_INFO, 0, true);
        CheckRuntimeMessage(env, PRI_DEBUG, 0, false);
        change(PRI_EMERG, 2, 1, "Invalid component");
        CheckRuntimeMessage(env, PRI_INFO, 0, true);
        CheckRuntimeMessage(env, PRI_DEBUG, 0, false);
        CheckRuntimeMessage(env, PRI_DEBUG, 1, true);
        change(PRI_WARN, InvalidComponent, 0, "Priority for all components has been changed to WARN");
        CheckRuntimeMessage(env, PRI_WARN, 0, true);
        CheckRuntimeMessage(env, PRI_INFO, 0, false);
        CheckRuntimeMessage(env, PRI_WARN, 1, true);
        CheckRuntimeMessage(env, PRI_INFO, 1, false);
    }
}
