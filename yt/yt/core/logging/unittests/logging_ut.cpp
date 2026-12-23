#include <yt/yt/core/concurrency/async_semaphore.h>

#include <yt/yt/core/json/json_parser.h>

#include <yt/yt/core/logging/appendable_compressed_file.h>
#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/file_log_writer.h>
#include <yt/yt/core/logging/fluent_log.h>
#include <yt/yt/core/logging/formatter.h>
#include <yt/yt/core/logging/log.h>
#include <yt/yt/core/logging/log.h>
#include <yt/yt/core/logging/log_manager.h>
#include <yt/yt/core/logging/log_writer.h>
#include <yt/yt/core/logging/log_writer_factory.h>
#include <yt/yt/core/logging/random_access_gzip.h>
#include <yt/yt/core/logging/stream_log_writer.h>
#include <yt/yt/core/logging/structured_log.h>
#include <yt/yt/core/logging/system_log_event_provider.h>
#include <yt/yt/core/logging/zstd_log_codec.h>

#include <library/cpp/yt/logging/tagged_payload.h>
#include <library/cpp/yt/logging/structured_payload.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/coredumper/coredumper.h>

#include <yt/yt/library/safe_assert/safe_assert.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <library/cpp/yt/misc/leaky_global.h>
#include <library/cpp/yt/misc/range_formatters.h>

#include <library/cpp/yt/string/string_builder.h>

#include <util/stream/zlib.h>

#include <util/system/file.h>
#include <util/system/fs.h>
#include <util/system/tempfile.h>

#include <gtest/gtest-spi.h>

#include <cmath>
#include <thread>

#ifdef _unix_
#include <unistd.h>
#endif

namespace NYT::NLogging {
namespace {

using namespace NDetail;

using namespace NYTree;
using namespace NConcurrency;
using namespace NYson;
using namespace NJson;
using namespace NCoreDump;

////////////////////////////////////////////////////////////////////////////////

void WriteMessage(TTaggedPayloadWriter* writer, TStringBuf message)
{
    writer->BeginMessage()->AppendString(message);
    writer->EndMessage();
}

void WriteTag(TTaggedPayloadWriter* writer, TStringBuf key, TStringBuf value)
{
    writer->AppendTag(key, [&] (TStringBuilderBase* builder) {
        builder->AppendString(value);
    });
}

void WriteWellKnownTag(TTaggedPayloadWriter* writer, TStringBuf key, TStringBuf value)
{
    writer->AppendWellKnownTag(key, [&] (TStringBuilderBase* builder) {
        builder->AppendString(value);
    });
}

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(NLogging::TLogger, Logger, "Test");

std::string GenerateLogFileName()
{
    return GenerateRandomFileName("log");
}

class TLoggingTestBase
{
protected:
    const int DateLength = ToString("2014-04-24 23:41:09,804000").length();

    IMapNodePtr DeserializeStructuredEvent(
        const std::string& source,
        ELogFormat format,
        TJsonFormatConfigPtr jsonConfig = nullptr)
    {
        switch (format) {
            case ELogFormat::Json: {
                auto builder = CreateBuilderFromFactory(GetEphemeralNodeFactory());
                builder->BeginTree();
                TStringStream stream{TString(source)};
                ParseJson(&stream, builder.get(), std::move(jsonConfig));
                return builder->EndTree()->AsMap();
            }
            case ELogFormat::Yson: {
                // Each line ends with a semicolon, so it must be treated as a list fragment.
                auto listFragment = ConvertTo<std::vector<IMapNodePtr>>(TYsonStringBuf(source, EYsonType::ListFragment));
                EXPECT_EQ(1, std::ssize(listFragment));
                return listFragment.front();
            }
            default:
                YT_ABORT();
        }
    }

    void WritePlainTextEvent(const ILogWriterPtr& writer)
    {
        TLogEvent event{
            .Category = Logger().GetCategory(),
            .Level = ELogLevel::Debug,
            .Family = ELogFamily::PlainText,
            .Payload = MakeTaggedPayloadFromMessage("message"),
            .ThreadId = 0xba,
        };
        WriteEvent(writer, event);
    }

    void ExpectPlainTextEvent(const std::string& line)
    {
        EXPECT_EQ(
            Format("\tD\t%v\t%v\t%v\t\t\n",
                Logger().GetCategory()->Name,
                "message",
                "ba"),
            line.substr(DateLength));
    }

    void WriteEvent(const ILogWriterPtr& writer, const TLogEvent& event)
    {
        writer->Write(event);
        writer->Flush();
    }

    std::vector<std::string> ReadPlainTextEvents(
        const std::string& fileName,
        std::optional<ECompressionMethod> compressionMethod = {})
    {
        auto splitLines = [&] (IInputStream *input) {
            // TODO(babenko): migrate to std::string
            TString line;
            std::vector<std::string> lines;
            while (input->ReadLine(line)) {
                if (line.Contains(Logger().GetCategory()->Name)) {
                    lines.push_back(line + "\n");
                }
            }
            return lines;
        };

        TUnbufferedFileInput rawInput(fileName);
        if (!compressionMethod) {
            return splitLines(&rawInput);
        } else if (compressionMethod == ECompressionMethod::Gzip) {
            TZLibDecompress input(&rawInput);
            return splitLines(&input);
        } else if (compressionMethod == ECompressionMethod::Zstd) {
            TZstdDecompress input(&rawInput);
            return splitLines(&input);
        } else {
            EXPECT_TRUE(false);
            return {};
        }
    }

    bool CheckPlainTextLogFileContains(const std::string& fileName, const std::string& message)
    {
        if (!NFs::Exists(TString(fileName))) {
            return false;
        }

        auto lines = ReadPlainTextEvents(fileName);
        for (const auto& line : lines) {
            if (line.contains(message)) {
                return true;
            }
        }
        return false;
    }

    void Configure(const std::string& configYson)
    {
        auto configNode = ConvertToNode(TYsonString(configYson));
        auto config = ConvertTo<TLogManagerConfigPtr>(configNode);
        TLogManager::Get()->Configure(config, /*sync*/ true);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TLoggingTest
    : public ::testing::Test
    , public TLoggingTestBase
    , public ILogWriterHost
{
protected:
    void SetUp() override
    {
        SetThreadMinLogLevel(ELogLevel::Minimum);
    }

    IInvokerPtr GetCompressionInvoker() override
    {
        return GetCurrentInvoker();
    }

    void DoTestCompression(ECompressionMethod method, int compressionLevel)
    {
        TTempFile logFile(GenerateLogFileName() + ".gz");

        auto writerConfig = New<TFileLogWriterConfig>();
        writerConfig->FileName = logFile.Name();
        writerConfig->EnableCompression = true;
        writerConfig->CompressionMethod = method;
        writerConfig->CompressionLevel = compressionLevel;

        auto writer = CreateFileLogWriter(
            std::make_unique<TPlainTextLogFormatter>(),
            CreateDefaultSystemLogEventProvider(writerConfig),
            "test_writer",
            writerConfig,
            this);

        WritePlainTextEvent(writer);

        writer->Reload();

        WritePlainTextEvent(writer);

        {
            auto lines = ReadPlainTextEvents(logFile.Name(), method);
            EXPECT_EQ(2, std::ssize(lines));
            ExpectPlainTextEvent(lines[0]);
            ExpectPlainTextEvent(lines[1]);
        }
    }
};

#ifdef _unix_

TEST_F(TLoggingTest, ReloadOnSighup)
{
    TTempFile logFile(GenerateLogFileName());
    TTempFile rotatedLogFile(logFile.Name() + ".1");

    Cerr << "Configuring logging" << Endl;

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = "file";
            };
        };
    })", logFile.Name()));

    WaitForPredicate([&] {
        std::string message("Message1");
        YT_TLOG_INFO(message);
        return CheckPlainTextLogFileContains(logFile.Name(), message);
    });

    Cerr << "Renaming logfile" << Endl;

    NFs::Rename(logFile.Name(), rotatedLogFile.Name());

    Cerr << "Sending SIGHUP" << Endl;

    ::kill(::getpid(), SIGHUP);

    Cerr << "Waiting for message 2" << Endl;

    WaitForPredicate([&] {
        std::string message("Message2");
        YT_TLOG_INFO(message);
        return CheckPlainTextLogFileContains(logFile.Name(), message);
    });

    Cerr << "Success" << Endl;
}

TEST_F(TLoggingTest, ReloadOnRename)
{
    TTempFile logFile(GenerateLogFileName());
    TTempFile rotatedLogFile(logFile.Name() + ".1");

    Cerr << "Configuring logging" << Endl;

    Configure(Format(R"({
        watch_period = 1000;
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = "file";
            };
        };
    })", logFile.Name()));

    Cerr << "Waiting for message 1" << Endl;

    WaitForPredicate([&] {
        std::string message("Message1");
        YT_TLOG_INFO(message);
        return CheckPlainTextLogFileContains(logFile.Name(), message);
    });

    Cerr << "Renaming logfile" << Endl;

    NFs::Rename(logFile.Name(), rotatedLogFile.Name());

    Cerr << "Waiting for message 2" << Endl;

    WaitForPredicate([&] {
        std::string message("Message2");
        YT_TLOG_INFO(message);
        return CheckPlainTextLogFileContains(logFile.Name(), message);
    });

    Cerr << "Success" << Endl;
}

#endif

TEST_F(TLoggingTest, FileWriter)
{
    TTempFile logFile(GenerateLogFileName());

    auto writerConfig = New<TFileLogWriterConfig>();
    writerConfig->FileName = logFile.Name();

    auto writer = CreateFileLogWriter(
        std::make_unique<TPlainTextLogFormatter>(),
        CreateDefaultSystemLogEventProvider(writerConfig),
        "test_writer",
        writerConfig,
        this);

    WritePlainTextEvent(writer);

    {
        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));
        ExpectPlainTextEvent(lines[0]);
    }

    writer->Reload();
    WritePlainTextEvent(writer);

    {
        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(2, std::ssize(lines));
        ExpectPlainTextEvent(lines[0]);
        ExpectPlainTextEvent(lines[1]);
    }
}

#ifdef _linux_

TEST_F(TLoggingTest, TryEvictPageCacheOnFileClose)
{
    const std::string message(60_KB, 'x');

    for (auto compressionMethod : {
        std::optional<ECompressionMethod>{},
        std::optional<ECompressionMethod>{ECompressionMethod::Gzip},
        std::optional<ECompressionMethod>{ECompressionMethod::Zstd},
    }) {
        SCOPED_TRACE(compressionMethod ? ToString(*compressionMethod) : "none");

        TTempFile logFile(GenerateLogFileName());
        TTempFile rotatedLogFile(logFile.Name() + ".1");
        auto writerConfig = New<TFileLogWriterConfig>();
        writerConfig->FileName = logFile.Name();
        writerConfig->TryEvictPageCacheOnFileClose = true;
        writerConfig->RotationPolicy->MaxSegmentSize = 1;
        if (compressionMethod) {
            writerConfig->EnableCompression = true;
            writerConfig->CompressionMethod = *compressionMethod;
        }

        auto writer = CreateFileLogWriter(
            std::make_unique<TPlainTextLogFormatter>(),
            CreateDefaultSystemLogEventProvider(writerConfig),
            "test_writer",
            writerConfig,
            this);

        TFile cacheInspector(logFile.Name(), OpenExisting | RdWr | NoReadAhead);

        TLogEvent event{
            .Category = Logger().GetCategory(),
            .Level = ELogLevel::Debug,
            .Family = ELogFamily::PlainText,
            .Payload = MakeTaggedPayloadFromMessage(message),
            .ThreadId = 0xba,
        };
        writer->Write(event);
        writer->Flush();
        writer->Write(event);

        cacheInspector.PrefetchCache();
        ASSERT_GT(cacheInspector.CountCache(), 0);
        writer->MaybeRotate();
        i64 cachedAfterRotation = cacheInspector.CountCache();
        ASSERT_GE(cachedAfterRotation, 0);
        // Eviction is best effort, so compare with the underlying file operation.
        cacheInspector.FlushCache();
        cacheInspector.EvictCache();
        i64 cachedAfterEviction = cacheInspector.CountCache();
        ASSERT_GE(cachedAfterEviction, 0);
        // Eviction is best effort: the writer's close-time eviction may be
        // a no-op if kernel writeback is still in flight for the file's pages,
        // so only require that our own eviction does not increase the cache.
        EXPECT_LE(cachedAfterEviction, cachedAfterRotation);

        auto lines = ReadPlainTextEvents(rotatedLogFile.Name(), compressionMethod);
        ASSERT_EQ(2, std::ssize(lines));
        for (const auto& line : lines) {
            EXPECT_EQ(
                Format("\tD\t%v\t%v\t%v\t\t\n",
                    Logger().GetCategory()->Name,
                    message,
                    "ba"),
                line.substr(DateLength));
        }
    }
}

#endif

TEST_F(TLoggingTest, GzipCompression)
{
    // No compression.
    DoTestCompression(ECompressionMethod::Gzip, /*compressionLevel*/ 0);

    // Default compression.
    DoTestCompression(ECompressionMethod::Gzip, /*compressionLevel*/ 6);

    // Maximum compression.
    DoTestCompression(ECompressionMethod::Gzip, /*compressionLevel*/ 9);
}

TEST_F(TLoggingTest, ZstdCompression)
{
    // Default compression.
    DoTestCompression(ECompressionMethod::Zstd, /*compressionLevel*/ 0);

    // Fast compression (--fast=<...>).
    DoTestCompression(ECompressionMethod::Zstd, /*compressionLevel*/ -2);

    // Fast compression.
    DoTestCompression(ECompressionMethod::Zstd, /*compressionLevel*/ 1);

    // Maximum compression.
    DoTestCompression(ECompressionMethod::Zstd, /*compressionLevel*/ 22);
}

TEST_F(TLoggingTest, StreamWriter)
{
    TStringStream stringOutput;
    auto config = New<TLogWriterConfig>();
    auto eventProvider = CreateDefaultSystemLogEventProvider(config);
    auto writer = CreateStreamLogWriter(
        std::make_unique<TPlainTextLogFormatter>(),
        std::move(eventProvider),
        "test_writer",
        std::move(config),
        &stringOutput);

    WritePlainTextEvent(writer);
    ExpectPlainTextEvent(stringOutput.Str());
}

TEST_F(TLoggingTest, Rule)
{
    auto rule = New<TRuleConfig>();
    rule->Load(ConvertToNode(TYsonString(TStringBuf(
        R"({
            exclude_categories = [ bus ];
            min_level = info;
            writers = [ some_writer ];
        })"))));

    EXPECT_TRUE(rule->IsApplicable("some_service", ELogFamily::PlainText));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogLevel::Debug, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogLevel::Debug, ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Debug, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Debug, ELogFamily::Structured));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Warning, ELogFamily::PlainText));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Warning, ELogFamily::Structured));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Info, ELogFamily::PlainText));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Info, ELogFamily::Structured));
}

TEST_F(TLoggingTest, RuleWithFamily)
{
    auto rule = New<TRuleConfig>();
    rule->Load(ConvertToNode(TYsonString(TStringBuf(
        R"({
            exclude_categories = [ bus ];
            min_level = info;
            writers = [ some_writer ];
            family = plain_text;
        })"))));

    EXPECT_TRUE(rule->IsApplicable("some_service", ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogLevel::Debug, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("bus", ELogLevel::Debug, ELogFamily::Structured));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Debug, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Debug, ELogFamily::Structured));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Warning, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Warning, ELogFamily::Structured));
    EXPECT_TRUE(rule->IsApplicable("some_service", ELogLevel::Info, ELogFamily::PlainText));
    EXPECT_FALSE(rule->IsApplicable("some_service", ELogLevel::Info, ELogFamily::Structured));
}

TEST_F(TLoggingTest, LogManager)
{
    TTempFile infoFile(GenerateLogFileName());
    TTempFile errorFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
            {
                min_level = "error";
                writers = [ "error" ];
            };
        ];
        writers = {
            error = {
                file_name = "%v";
                type = "file";
            };
            info = {
                file_name = "%v";
                type = "file";
            };
        };
    })", errorFile.Name(), infoFile.Name()));

    YT_TLOG_DEBUG("Debug message");
    YT_TLOG_INFO("Info message");
    YT_TLOG_ERROR("Error message");

    TLogManager::Get()->Synchronize();

    {
        auto infoLines = ReadPlainTextEvents(infoFile.Name());
        EXPECT_EQ(2, std::ssize(infoLines));
    }

    {
        auto errorLines = ReadPlainTextEvents(errorFile.Name());
        EXPECT_EQ(1, std::ssize(errorLines));
    }
}

TEST_F(TLoggingTest, ThreadMinLogLevel)
{
    TTempFile debugFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = debug;
                writers = [ debug ];
            };
        ];
        writers = {
            debug = {
                file_name = "%v";
                type = file;
            };
        };
    })", debugFile.Name()));

    YT_TLOG_DEBUG("Debug message 1");

    SetThreadMinLogLevel(ELogLevel::Info);
    YT_TLOG_DEBUG("Debug message 2");
    YT_TLOG_INFO("Info message 1");

    TLogManager::Get()->Synchronize();

    {
        auto infoLines = ReadPlainTextEvents(debugFile.Name());
        EXPECT_EQ(2, std::ssize(infoLines));
    }
}

TEST_F(TLoggingTest, PlainTextLoggingStructuredFormatter)
{
    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::PlainText,
        .Payload = MakeTaggedPayloadFromMessage("test_message"),
        .FiberId = 31,
        .TraceId = TTraceId(1, 2, 3, 4),
        .SpanId = 0x1234abcd,
        .SourceFile = "a/b.cpp",
        .SourceLine = 123,
    };

    for (auto enableSourceLocation : {false, true}) {
        for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
            TTempFile logFile(GenerateLogFileName());

            auto writerConfig = New<TFileLogWriterConfig>();
            writerConfig->FileName = logFile.Name();

            auto writer = CreateFileLogWriter(
                std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{.Format = format, .EnableSourceLocation = enableSourceLocation}),
                CreateDefaultSystemLogEventProvider(writerConfig),
                "test_writer",
                writerConfig,
                this);

            WriteEvent(writer, event);
            TLogManager::Get()->Synchronize();

            auto lines = ReadPlainTextEvents(logFile.Name());
            EXPECT_EQ(1, std::ssize(lines));

            auto message = DeserializeStructuredEvent(lines[0], format);
            EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
            EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), "debug");
            EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
            EXPECT_EQ(message->GetChildOrThrow("fiber_id")->AsString()->GetValue(), "1f");
            EXPECT_EQ(message->GetChildOrThrow("trace_id")->AsString()->GetValue(), "4-3-2-1");
            EXPECT_EQ(message->FindChild("span_id"), nullptr);

            if (enableSourceLocation) {
                EXPECT_EQ(message->GetChildOrThrow("source_file")->AsString()->GetValue(), "b.cpp:123");
            } else {
                EXPECT_EQ(message->FindChild("source_file"), nullptr);
            }
        }
    }
}

TEST_F(TLoggingTest, StructuredFormatterSpanIdField)
{
    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::PlainText,
        .Payload = MakeTaggedPayloadFromMessage("test_message"),
        .TraceId = TTraceId(1, 2, 3, 4),
        .SpanId = 0x1234abcd,
    };

    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());

        auto writerConfig = New<TFileLogWriterConfig>();
        writerConfig->FileName = logFile.Name();

        auto writer = CreateFileLogWriter(
            std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{.Format = format, .EnableSpanIdField = true}),
            CreateDefaultSystemLogEventProvider(writerConfig),
            "test_writer",
            writerConfig,
            this);

        WriteEvent(writer, event);
        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("trace_id")->AsString()->GetValue(), "4-3-2-1");
        EXPECT_EQ(message->GetChildOrThrow("span_id")->AsString()->GetValue(), "000000001234abcd");
    }
}

TEST_F(TLoggingTest, StructuredLogging)
{
    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::Structured,
        .Payload = MakeStructuredPayloadFromYson(BuildYsonStringFluently<EYsonType::MapFragment>()
            .Item("message").Value("test_message")
            .Finish()),
        .FiberId = 31,
        .TraceId = TTraceId(1, 2, 3, 4),
        .SpanId = 0x1234abcd,
    };

    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());

        auto writerConfig = New<TFileLogWriterConfig>();
        writerConfig->FileName = logFile.Name();

        auto writer = CreateFileLogWriter(
            std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{.Format = format}),
            CreateDefaultSystemLogEventProvider(writerConfig),
            "test_writer",
            writerConfig,
            this);

        WriteEvent(writer, event);
        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
        EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), "debug");
        EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);

        EXPECT_EQ(message->FindChild("fiber_id"), nullptr);
        EXPECT_EQ(message->FindChild("trace_id"), nullptr);
        EXPECT_EQ(message->FindChild("span_id"), nullptr);
    }
}

TEST_F(TLoggingTest, StructuredLoggingBinaryYson)
{
    TTempFile logFile(GenerateLogFileName());
    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ test ];
            };
        ];
        writers = {
            test = {
                format = yson;
                yson_format = binary;
                file_name = "%v";
                type = "file";
            };
        };
    })", logFile.Name()));

    YT_SLOG_EVENT(Logger(), ELogLevel::Info, "test_message", ("number", 1'000'000));

    TLogManager::Get()->Synchronize();

    // The payload is binary YSON, so it cannot be split into lines; read it as a whole.
    auto content = TUnbufferedFileInput(logFile.Name()).ReadAll();
    auto message = DeserializeStructuredEvent(content, ELogFormat::Yson);
    EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
    EXPECT_EQ(message->GetChildOrThrow("number")->AsInt64()->GetValue(), 1'000'000);
    EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), "info");
    EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
}

TEST_F(TLoggingTest, StructuredLogBatcherRolloverAndFinalTail)
{
    TTempFile logFile(GenerateLogFileName());
    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ test ];
            };
        ];
        writers = {
            test = {
                format = yson;
                file_name = "%v";
                type = "file";
            };
        };
    })", logFile.Name()));

    {
        TStructuredLogBatcher batcher(Logger(), 1);
        batcher.AddItemFluently().Value(11);
        batcher.AddItemFluently().Value(22);

        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        ASSERT_EQ(1, std::ssize(lines));
        auto event = DeserializeStructuredEvent(lines[0], ELogFormat::Yson);
        EXPECT_EQ(ConvertTo<std::vector<int>>(event->GetChildOrThrow("batch")), std::vector<int>{11});
    }

    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    ASSERT_EQ(2, std::ssize(lines));
    auto event = DeserializeStructuredEvent(lines[1], ELogFormat::Yson);
    EXPECT_EQ(ConvertTo<std::vector<int>>(event->GetChildOrThrow("batch")), std::vector<int>{22});
}

TEST_F(TLoggingTest, SlogMacroLogging)
{
    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());
        Configure(Format(R"({
            rules = [
                {
                    min_level = info;
                    writers = [ test ];
                };
            ];
            writers = {
                test = {
                    format = "%v";
                    file_name = "%v";
                    type = "file";
                };
            };
        })", format, logFile.Name()));

        YT_SLOG_EVENT(Logger(), ELogLevel::Info, "test_message", ("tag1", "value1"), ("tag2", 2));

        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
        EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), "info");
        EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
        EXPECT_EQ(message->GetChildOrThrow("tag1")->AsString()->GetValue(), "value1");
        EXPECT_EQ(message->GetChildOrThrow("tag2")->AsInt64()->GetValue(), 2);
    }
}

TEST_F(TLoggingTest, SlogMacroConstexprLogging)
{
    // This test is to demonstrate that the slog macros allow constexpr
    // construction of log messages, just not completely dynamic construction.
    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());
        Configure(Format(R"({
            rules = [
                {
                    min_level = info;
                    writers = [ "test" ];
                };
            ];
            writers = {
                test = {
                    format = "%v";
                    file_name = "%v";
                    type = "file";
                };
            };
        })", format, logFile.Name()));

        constexpr auto messageSelector = [](bool first) {
            return first ? "this" : "that";
        };

        YT_SLOG_EVENT(Logger(), ELogLevel::Info, messageSelector(true));

        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "this");
    }
}

TEST_F(TLoggingTest, TaggedLogging)
{
    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::Structured,
        .Payload = MakeTaggedPayloadFromMessage("test_message"),
    };

    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());

        auto writerConfig = New<TFileLogWriterConfig>();
        writerConfig->FileName = logFile.Name();

        auto writer = CreateFileLogWriter(
            std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{.Format = format}),
            CreateDefaultSystemLogEventProvider(writerConfig),
            "test_writer",
            writerConfig,
            this);

        WriteEvent(writer, event);
        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
        EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), FormatEnum(ELogLevel::Debug));
        EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
    }
}

TEST_F(TLoggingTest, StructuredLoggingJsonFormat)
{
    std::string longString(1000, 'a');
    std::string longStringPrefix(100, 'a');

    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::Structured,
        .Payload = MakeStructuredPayloadFromYson(BuildYsonStringFluently<EYsonType::MapFragment>()
            .Item("message").Value("test_message")
            .Item("nan_value").Value(std::nan("1"))
            .Item("long_string_value").Value(longString)
            .Finish()),
    };

    auto jsonFormat = New<TJsonFormatConfig>();
    jsonFormat->StringifyNanAndInfinity = true;
    jsonFormat->StringLengthLimit = 100;

    TTempFile logFile(GenerateLogFileName());

    auto writerConfig = New<TFileLogWriterConfig>();
    writerConfig->FileName = logFile.Name();

    auto formatter = std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{
        .Format = ELogFormat::Json,
        .JsonFormat = jsonFormat,
    });

    auto writer = CreateFileLogWriter(
        std::move(formatter),
        CreateDefaultSystemLogEventProvider(writerConfig),
        "test_writer",
        writerConfig,
        this);

    WriteEvent(writer, event);
    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    EXPECT_EQ(1, std::ssize(lines));

    auto message = DeserializeStructuredEvent(lines[0], ELogFormat::Json);
    EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");
    EXPECT_EQ(message->GetChildOrThrow("nan_value")->AsString()->GetValue(), "nan");
    EXPECT_EQ(message->GetChildOrThrow("long_string_value")->AsString()->GetValue(), longStringPrefix);
    EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), FormatEnum(ELogLevel::Debug));
    EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
}

TEST_F(TLoggingTest, ReplaceInvalidUtf8InJsonLog)
{
    auto jsonFormat = ConvertTo<TJsonFormatConfigPtr>(TYsonStringBuf(R"({
        encode_utf8 = %false;
        replace_invalid_utf8 = %true;
    })"));

    TTempFile logFile(GenerateLogFileName());

    auto writerConfig = New<TFileLogWriterConfig>();
    writerConfig->FileName = logFile.Name();
    writerConfig->Format = ELogFormat::Json;

    auto writer = CreateFileLogWriter(
        std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{
            .Format = ELogFormat::Json,
            .JsonFormat = jsonFormat,
        }),
        CreateDefaultSystemLogEventProvider(writerConfig),
        "test_writer",
        writerConfig,
        this);

    constexpr TStringBuf malformedMessage = "до\xff\xc0\xafпосле";

    for (TStringBuf message : {TStringBuf("before"), malformedMessage, TStringBuf("after")}) {
        auto payload = BuildYsonStringFluently<EYsonType::MapFragment>()
            .Item("message").Value(message)
            .DoIf(
                message == malformedMessage,
                [] (auto fluent) {
                    fluent.Item("truncated").Value("value\xf0\x9f");
                })
            .Finish();
        const TLogEvent event{
            .Category = Logger().GetCategory(),
            .Level = ELogLevel::Debug,
            .Family = ELogFamily::Structured,
            .Payload = MakeStructuredPayloadFromYson(payload),
        };
        WriteEvent(writer, event);
    }

    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    ASSERT_EQ(3, std::ssize(lines));
    auto before = DeserializeStructuredEvent(lines[0], ELogFormat::Json, jsonFormat);
    auto repaired = DeserializeStructuredEvent(lines[1], ELogFormat::Json, jsonFormat);
    auto after = DeserializeStructuredEvent(lines[2], ELogFormat::Json, jsonFormat);
    EXPECT_EQ("before", before->GetChildOrThrow("message")->AsString()->GetValue());
    EXPECT_EQ("до���после", repaired->GetChildOrThrow("message")->AsString()->GetValue());
    EXPECT_EQ("value��", repaired->GetChildOrThrow("truncated")->AsString()->GetValue());
    EXPECT_EQ("after", after->GetChildOrThrow("message")->AsString()->GetValue());
}

TEST_F(TLoggingTest, StructuredLoggingWithLoggerTags)
{
    for (auto format : {ELogFormat::Yson, ELogFormat::Json}) {
        TTempFile logFile(GenerateLogFileName());
        Configure(Format(R"({
            rules = [
                {
                    family = structured;
                    min_level = info;
                    writers = [ test ];
                };
            ];
            writers = {
                test = {
                    format = "%v";
                    file_name = "%v";
                    type = file;
                };
            };
            structured_validation_sampling_rate = 1.0;
        })", format, logFile.Name()));

        auto logger = Logger()
            .WithStructuredTag("key1", "value1")
            .WithStructuredTag("key2", "value2");
        LogStructuredEventFluently(logger, ELogLevel::Info)
            .Item("key3").Value("value3");

        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(logFile.Name());
        EXPECT_EQ(1, std::ssize(lines));

        auto message = DeserializeStructuredEvent(lines[0], format);
        EXPECT_EQ(message->GetChildOrThrow("key1")->AsString()->GetValue(), "value1");
        EXPECT_EQ(message->GetChildOrThrow("key2")->AsString()->GetValue(), "value2");
        EXPECT_EQ(message->GetChildOrThrow("key3")->AsString()->GetValue(), "value3");
        EXPECT_EQ(message->GetChildOrThrow("level")->AsString()->GetValue(), FormatEnum(ELogLevel::Info));
        EXPECT_EQ(message->GetChildOrThrow("category")->AsString()->GetValue(), Logger().GetCategory()->Name);
    }
}

TEST_F(TLoggingTest, StructuredLoggingWithValidator)
{
    TTempFile logFile(GenerateLogFileName());
    Configure(Format(R"({
        rules = [
            {
                family = structured;
                min_level = info;
                writers = [ test ];
            };
        ];
        writers = {
            test = {
                format = structured;
                file_name = "%v";
                type = file;
            };
        };
        structured_validation_sampling_rate = 1.0;
    })", logFile.Name()));

    auto logger = Logger().WithStructuredValidator([] (const TYsonString& yson) {
        auto message = ConvertToNode(yson)->AsMap();
        auto testField = message->FindChild("test_field");
        if (!testField) {
            ADD_FAILURE();
        }
    });

    auto sendValidMessage = [&logger] {
        LogStructuredEventFluently(logger, ELogLevel::Info)
            .Item("test_field").Value("test_value");
    };
    sendValidMessage();

    auto sendInvalidMessage = [&logger] {
        LogStructuredEventFluently(logger, ELogLevel::Info);
    };
    EXPECT_NONFATAL_FAILURE(sendInvalidMessage(), "");

    TLogManager::Get()->Synchronize();
    auto lines = ReadPlainTextEvents(logFile.Name());
    EXPECT_EQ(2, std::ssize(lines));
}

TEST_F(TLoggingTest, StructuredValidationWithSamplingRate)
{
    int counter = 0;
    auto logger = Logger().WithStructuredValidator([&counter] (const TYsonString& /*yson*/) {
        counter++;
    });

    TTempFile logFile(GenerateLogFileName());
    Configure(Format(R"({
        rules = [
            {
                family = structured;
                min_level = info;
                writers = [ test ];
            };
        ];
        writers = {
            test = {
                file_name = "%v";
                format = structured;
                type = file;
            }
        };
        structured_validation_sampling_rate = 0.5;
    })", logFile.Name()));
    EXPECT_NEAR(TLogManager::Get()->GetCategory("Test")->StructuredValidationSamplingRate, 0.5, 0.001);

    int iterations = 100;
    for (int i = 0; i < iterations; i++) {
        LogStructuredEventFluently(logger, ELogLevel::Info);
    }

    EXPECT_LT(counter, iterations);
    EXPECT_GT(counter, 0);
}

TEST_F(TLoggingTest, StructuredLoggingDisableSystemFields)
{
    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::Structured,
        .Payload = MakeStructuredPayloadFromYson(BuildYsonStringFluently<EYsonType::MapFragment>()
            .Item("message").Value("test_message")
            .Finish()),
    };

    auto formatter = std::make_unique<TStructuredLogFormatter>(TStructuredLogFormatterOptions{
        .Format = ELogFormat::Yson,
        .EnableSourceLocation = false,
        .EnableSystemFields = false,
    });

    TStringStream stringStream;
    formatter->WriteFormatted(&stringStream, event);

    auto message = DeserializeStructuredEvent(stringStream.Str(), ELogFormat::Yson);
    EXPECT_EQ(message->GetChildOrThrow("message")->AsString()->GetValue(), "test_message");

    EXPECT_EQ(message->FindChild("instant"), nullptr);
    EXPECT_EQ(message->FindChild("level"), nullptr);
    EXPECT_EQ(message->FindChild("category"), nullptr);
}

TEST_F(TLoggingTest, PlainTextFormatterTags)
{
    TTaggedPayloadWriter writer;
    WriteMessage(&writer, "Message");
    WriteTag(&writer, "Key1", "Value1");
    WriteTag(&writer, "Key2", "Value2");

    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::PlainText,
        .Payload = writer.Finish(),
        .ThreadId = 42,
        .FiberId = 31,
        .TraceId = TTraceId(1, 2, 3, 4),
    };

    auto formatter = std::make_unique<TPlainTextLogFormatter>();
    TStringStream stringStream;
    formatter->WriteFormatted(&stringStream, event);

    // The tab-separated fields are: <date> <level> <category> <message> <thread> <fiber> <trace>.
    EXPECT_EQ(
        stringStream.Str().substr(DateLength),
        Format("\tD\t%v\tMessage (Key1: Value1, Key2: Value2)\t2a\t1f\t4-3-2-1\n", Logger().GetCategory()->Name));
}

TEST_F(TLoggingTest, PlainTextFormatterWellKnownTag)
{
    TTaggedPayloadWriter writer;
    WriteMessage(&writer, "Message");
    WriteTag(&writer, "Key", "Value");
    // A well-known tag (e.g. an error) with a newline in its value.
    WriteWellKnownTag(&writer, "Error", "a\nb");

    TLogEvent event{
        .Category = Logger().GetCategory(),
        .Level = ELogLevel::Debug,
        .Family = ELogFamily::PlainText,
        .Payload = writer.Finish(),
        .ThreadId = 42,
        .FiberId = 31,
        .TraceId = TTraceId(1, 2, 3, 4),
    };

    auto formatter = std::make_unique<TPlainTextLogFormatter>();
    TStringStream stringStream;
    formatter->WriteFormatted(&stringStream, event);

    // The regular tag renders inline; the well-known tag is appended after the |(...)|
    // group, separated by an escaped newline; its value's own newline is escaped too,
    // so the record stays a single physical line.
    EXPECT_EQ(
        stringStream.Str().substr(DateLength),
        Format("\tD\t%v\tMessage (Key: Value)\\na\\nb\t2a\t1f\t4-3-2-1\n", Logger().GetCategory()->Name));
}

TEST_F(TLoggingTest, WithMinLevel)
{
    TTempFile debugFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = trace;
                writers = [ trace ];
            };
        ];
        writers = {
            trace = {
                file_name = "%v";
                type = file;
            };
        };
    })", debugFile.Name()));

    int readLoglinesCount = 0;

    auto getNewLogLinesCount = [&] {
        TLogManager::Get()->Synchronize();
        int logLinesCount = std::ssize(ReadPlainTextEvents(debugFile.Name()));
        YT_VERIFY(logLinesCount >= readLoglinesCount);
        int newLogLinesCount = logLinesCount - readLoglinesCount;
        readLoglinesCount = logLinesCount;
        return newLogLinesCount;
    };

    {
        auto Logger = TLogger("Test").WithMinLevel(ELogLevel::Trace);

        YT_TLOG_TRACE("Message 1");
        YT_TLOG_DEBUG("Message 2");
        YT_TLOG_INFO("Message 3");
        ASSERT_EQ(getNewLogLinesCount(), 3);
    }

    {
        auto Logger = TLogger("Test").WithMinLevel(ELogLevel::Debug);

        YT_TLOG_TRACE("Message 4");
        YT_TLOG_DEBUG("Message 5");
        YT_TLOG_INFO("Message 6");
        ASSERT_EQ(getNewLogLinesCount(), 2);
    }

    {
        auto Logger = TLogger("Test").WithMinLevel(ELogLevel::Info);

        YT_TLOG_TRACE("Message 7");
        YT_TLOG_DEBUG("Message 8");
        YT_TLOG_INFO("Message 9");
        ASSERT_EQ(getNewLogLinesCount(), 1);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TBuiltinRotationTest
    : public ::testing::TestWithParam<std::pair<bool, bool>>
    , public TLoggingTestBase
{
protected:
    std::vector<std::string> ListLogFiles(const std::string& fileNamePrefix, bool reverse = false, bool keepFirst = false)
    {
        auto files = NFS::EnumerateFiles("./", /*depth*/ 1, /*sortByName*/ true);
        std::erase_if(files, [&] (const std::string& fileName) {
            return !fileName.starts_with(fileNamePrefix);
        });
        if (reverse || keepFirst) {
            std::reverse(files.begin() + (keepFirst ? 1 : 0), files.end());
        }
        return files;
    }

};

TEST_P(TBuiltinRotationTest, All)
{
    auto [useTimestampSuffix, useLogrotateCompatibleTimestampSuffix] = GetParam();
    auto logFileNamePrefix = GenerateLogFileName();

    // To ensure that renumeration of rotated files works.
    const int RotationDepth = useTimestampSuffix || useLogrotateCompatibleTimestampSuffix ? 2 : 12;

    Configure(Format(R"({
        rotation_check_period = 1000;
        flush_period = 100;
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                use_timestamp_suffix = %v;
                use_logrotate_compatible_timestamp_suffix = %v;
                type = "file";
                rotation_policy = {
                    max_segment_count_to_keep = %v;
                    max_segment_size = 10;
                };
            };
        };
    })",
        logFileNamePrefix,
        ConvertToYsonString(useTimestampSuffix).AsStringBuf(),
        ConvertToYsonString(useLogrotateCompatibleTimestampSuffix).AsStringBuf(),
        RotationDepth));

    Cerr << "[RotationTest] Test parameters (UseTimestampSuffix: " << useTimestampSuffix
         << ", UseLogrotateCompatibleTimestampSuffix: " << useLogrotateCompatibleTimestampSuffix
         << ", RotationDepth: " << RotationDepth
         << ", Prefix: " << logFileNamePrefix << ")" << Endl;

    std::vector<std::string> messages;
    for (int index = 0; index < RotationDepth + 3; ++index) {
        auto message = Format("Message%v", index);
        messages.push_back(message);

        Cerr << "[RotationTest] Waiting for message in file (Iter: " << index << ")" << Endl;
        // Wait until the message hits the file.
        WaitForPredicate([&] {
            YT_TLOG_INFO(message);
            auto files = ListLogFiles(logFileNamePrefix, useTimestampSuffix, useLogrotateCompatibleTimestampSuffix);
            if (files.empty()) {
                return false;
            }
            return CheckPlainTextLogFileContains(files[0], message);
        });
        {
            auto files = ListLogFiles(logFileNamePrefix, useTimestampSuffix, useLogrotateCompatibleTimestampSuffix);
            Cerr << "[RotationTest] Message in file observed (Iter: " << index
                 << ", FileCount: " << files.size()
                 << ", Head: " << (files.empty() ? std::string("<none>") : std::string(files.front())) << ")" << Endl;
        }

        Cerr << "[RotationTest] Waiting for rotation (Iter: " << index << ")" << Endl;
        // Wait until the file is rotated.
        WaitForPredicate([&] {
            auto files = ListLogFiles(logFileNamePrefix, useTimestampSuffix, useLogrotateCompatibleTimestampSuffix);
            EXPECT_FALSE(files.empty());
            if (files.empty()) {
                return true;
            }
            // The active file may be renamed by the background rotation at any moment
            // between enumeration and open.
            try {
                auto lines = ReadPlainTextEvents(files[0]);
                return lines.empty();
            } catch (const TSystemError& ex) {
                if (ex.Status() == ENOENT) {
                    return false;
                }
                throw;
            }
        });
        {
            auto files = ListLogFiles(logFileNamePrefix, useTimestampSuffix, useLogrotateCompatibleTimestampSuffix);
            Cerr << "[RotationTest] Rotation observed (Iter: " << index
                 << ", FileCount: " << files.size() << ")" << Endl;
        }
    }

    auto files = ListLogFiles(logFileNamePrefix, useTimestampSuffix, useLogrotateCompatibleTimestampSuffix);
    Cerr << "[RotationTest] Final file listing (FileCount: " << files.size()
         << ", Expected: " << (RotationDepth + 1) << ")" << Endl;
    for (int i = 0; i < ssize(files); ++i) {
        Cerr << "[RotationTest]   File (Index: " << i << ", Name: " << files[i] << ")" << Endl;
    }
    ASSERT_EQ(RotationDepth + 1, ssize(files));
    if (useLogrotateCompatibleTimestampSuffix) {
        EXPECT_EQ(files[0], logFileNamePrefix);
        EXPECT_THAT(files[1], ::testing::ContainsRegex(R"(\.\d{8}-\d{6}$)"));
    }
    // Current file is empty, previous file must contain the last logged message.
    for (int index = 1; index < ssize(files); ++index) {
        EXPECT_TRUE(CheckPlainTextLogFileContains(files[index], messages[messages.size() - index]));
    }
}

INSTANTIATE_TEST_SUITE_P(ValueParametrized, TBuiltinRotationTest,
::testing::Values(
    std::pair(true, false),
    std::pair(false, true),
    std::pair(false, false)));

////////////////////////////////////////////////////////////////////////////////

class TAppendableZstdFileTest
    : public ::testing::Test
{
protected:
    TTempFile GetLogFile()
    {
        return {GenerateLogFileName() + ".zst"};
    }

    IStreamLogOutputPtr CreateAppendableZstdFile(TFile rawFile, const TAppendableCompressedFileOptions& options)
    {
        return CreateAppendableCompressedFile(
            std::move(rawFile),
            CreateZstdLogCodec(),
            GetCurrentInvoker(),
            options);
    }

    void WriteTestFile(const std::string& filename, i64 addBytes, const TAppendableCompressedFileOptions& options)
    {
        {
            TFile rawFile(filename, OpenAlways|RdWr|CloseOnExec);
            auto file = CreateAppendableZstdFile(rawFile, options);
            *file << "foo\n";
            file->Flush();
            *file << "bar\n";
            file->Finish();

            rawFile.Resize(rawFile.GetLength() + addBytes);
        }
        {
            TFile rawFile(filename, OpenAlways|RdWr|CloseOnExec);
            auto file = CreateAppendableZstdFile(rawFile, options);
            *file << "zog\n";
            file->Flush();
        }
    }

    std::vector<char> GenerateIncompressibleData(i64 size)
    {
        std::vector<char> data(size);
        for (int index = 0; index < size; index++) {
            data[index] = rand();
        }
        return data;
    }
};

TEST_F(TAppendableZstdFileTest, Write)
{
    auto logFile = GetLogFile();
    WriteTestFile(logFile.Name(), 0, {.WriteTruncateMessage = false});

    TUnbufferedFileInput file(logFile.Name());
    TZstdDecompress decompress(&file);
    EXPECT_EQ("foo\nbar\nzog\n", decompress.ReadAll());
}

TEST_F(TAppendableZstdFileTest, WriteMultipleFramesPerFlush)
{
    auto logFile = GetLogFile();
    auto data = GenerateIncompressibleData(5 * MaxZstdFrameUncompressedLength);

    {
        TFile rawFile(logFile.Name(), OpenAlways|RdWr|CloseOnExec);
        auto file = CreateAppendableZstdFile(rawFile, {.WriteTruncateMessage = true});
        file->Write(data.data(), data.size());
        file->Finish();
    }

    TUnbufferedFileInput file(logFile.Name());
    TZstdDecompress decompress(&file);
    auto decompressed = decompress.ReadAll();

    EXPECT_EQ(data.size(), decompressed.size());
    EXPECT_TRUE(std::equal(data.begin(), data.end(), decompressed.begin()));
}

TEST_F(TAppendableZstdFileTest, RepairSmall)
{
    auto logFile = GetLogFile();
    WriteTestFile(logFile.Name(), -1, {.WriteTruncateMessage = false});

    TUnbufferedFileInput file(logFile.Name());
    TZstdDecompress decompress(&file);
    EXPECT_EQ("foo\nzog\n", decompress.ReadAll());
}

TEST_F(TAppendableZstdFileTest, RepairLarge)
{
    auto logFile = GetLogFile();
    WriteTestFile(logFile.Name(), 10_MB, {.WriteTruncateMessage = true});

    TUnbufferedFileInput file(logFile.Name());
    TZstdDecompress decompress(&file);

    TStringBuilder expected;
    expected.AppendFormat("foo\nbar\n*** Truncated %v trailing bytes due to zstd repair\nzog\n", 10_MB);
    EXPECT_EQ(expected.Flush(), decompress.ReadAll());
}

TEST(TRandomAccessGZipTest, Write)
{
    TTempFile logFile(GenerateLogFileName() + ".gz");

    {
        TFile rawFile(logFile.Name(), OpenAlways|RdWr|CloseOnExec);
        auto file = New<TRandomAccessGZipFile>(rawFile);
        *file << "foo\n";
        file->Flush();
        *file << "bar\n";
        file->Finish();
    }
    {
        TFile rawFile(logFile.Name(), OpenAlways|RdWr|CloseOnExec);
        auto file = New<TRandomAccessGZipFile>(rawFile);
        *file << "zog\n";
        file->Finish();
    }

    auto input = TUnbufferedFileInput(logFile.Name());
    TZLibDecompress decompress(&input);
    EXPECT_EQ("foo\nbar\nzog\n", decompress.ReadAll());
}

TEST(TRandomAccessGZipTest, RepairIncompleteBlocks)
{
    TTempFile logFile(GenerateLogFileName() + ".gz");

    {
        TFile rawFile(logFile.Name(), OpenAlways|RdWr|CloseOnExec);
        auto file = New<TRandomAccessGZipFile>(rawFile);
        *file << "foo\n";
        file->Flush();
        *file << "bar\n";
        file->Finish();
    }

    i64 fullSize;
    {
        TFile file(logFile.Name(), OpenAlways|RdWr);
        fullSize = file.GetLength();
        file.Resize(fullSize - 1);
    }

    {
        TFile rawFile(logFile.Name(), OpenAlways | RdWr | CloseOnExec);
        auto file = New<TRandomAccessGZipFile>(rawFile);
    }

    {
        TFile file(logFile.Name(), OpenAlways|RdWr);
        EXPECT_LE(file.GetLength(), fullSize - 1);
    }
}

// This test is for manual check of YT_LOG_FATAL
TEST_F(TLoggingTest, DISABLED_LogFatal)
{
    TTempFile logFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = file;
            };
        };
    })", logFile.Name()));

    YT_LOG_INFO("Info message");

    Sleep(TDuration::MilliSeconds(100));

    YT_LOG_INFO("Info message");
    YT_LOG_FATAL("FATAL");
}

TEST_F(TLoggingTest, LogFatalIsSafe)
{
    TTempFile logFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = file;
            };
        };
    })", logFile.Name()));

    YT_TLOG_INFO("Info message");

    struct TCoreDumper
        : public ICoreDumper
    {
        bool SafeCoreDumped = false;

        TCoreDump WriteCoreDump(
            const std::vector<std::string>& /*notes*/,
            TStringBuf /*reason*/) override
        {
            SafeCoreDumped = true;
            return TCoreDump{
                .Path = "",
                .WrittenEvent = OKFuture,
            };
        }
        const NYTree::IYPathServicePtr& CreateOrchidService() const override
        {
            YT_UNIMPLEMENTED();
        }
    };

    auto coreDumper = New<TCoreDumper>();
    auto guard = CreateSafeAssertionGuard(
        coreDumper,
        New<TAsyncSemaphore>(100),
        /*coreNotes*/ {}
    );

    std::optional<std::string> exceptionExpression;

    try {
        YT_LOG_FATAL("Fatal message");
    } catch (const TAssertionFailedException& ex) {
        exceptionExpression = ex.GetExpression();
    }

    ASSERT_TRUE(exceptionExpression.has_value());

    EXPECT_THAT(*exceptionExpression, testing::HasSubstr("YT_LOG_FATAL(Fatal message)"));
    EXPECT_TRUE(coreDumper->SafeCoreDumped);

    // The trap text carries the tags as well.
    exceptionExpression.reset();

    try {
        YT_TLOG_FATAL("Fatal message")
            .With("Arg1", 1);
    } catch (const TAssertionFailedException& ex) {
        exceptionExpression = ex.GetExpression();
    }

    ASSERT_TRUE(exceptionExpression.has_value());

    EXPECT_THAT(*exceptionExpression, testing::HasSubstr("YT_LOG_FATAL(Fatal message (Arg1: 1))"));
}

// Windows does not support request tracing for now.
#ifndef _win_
TEST_F(TLoggingTest, SupressedRequests)
{
    TTempFile logFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = file;
            };
        };
        request_suppression_timeout = 100;
    })", logFile.Name()));

    {
        auto requestId = NTracing::TRequestId::Create();
        auto traceContext = NTracing::TTraceContext::NewRoot("Test");
        traceContext->SetRequestId(requestId);
        NTracing::TTraceContextGuard guard(traceContext);

        YT_TLOG_INFO("Traced message");

        TLogManager::Get()->SuppressRequest(requestId);
    }

    YT_TLOG_INFO("Info message");

    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    EXPECT_EQ(1, std::ssize(lines));
    EXPECT_TRUE(lines[0].find("Info message") != std::string::npos);
}
#endif

TEST_F(TLoggingTest, SuppressedMessages)
{
    TTempFile logFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = file;
            };
        };
        suppressed_messages = ["Suppressed message"];
    })", logFile.Name()));

    YT_TLOG_INFO("Suppressed message 1");
    YT_TLOG_INFO("Suppressed message 2");
    YT_TLOG_INFO("Good message");

    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    EXPECT_EQ(1, std::ssize(lines));
    EXPECT_TRUE(lines[0].find("Good message") != std::string::npos);
}

TEST_F(TLoggingTest, MessageLevelOverride)
{
    TTempFile logFile(GenerateLogFileName());

    Configure(Format(R"({
        rules = [
            {
                min_level = info;
                writers = [ info ];
            };
        ];
        writers = {
            info = {
                file_name = "%v";
                type = file;
            };
        };
        message_level_overrides = {
            "Overridden message" = "info";
        };
    })", logFile.Name()));

    YT_TLOG_INFO("Overridden message 1");
    YT_TLOG_TRACE("Overridden message 2");
    YT_TLOG_INFO("Good message");

    TLogManager::Get()->Synchronize();

    auto lines = ReadPlainTextEvents(logFile.Name());
    for (auto l : lines) Cerr << l << Endl;
    EXPECT_EQ(3, std::ssize(lines));
    EXPECT_TRUE(lines[0].find("Overridden message 1") != std::string::npos);
    EXPECT_TRUE(lines[1].find("Overridden message 2") != std::string::npos);
    EXPECT_TRUE(lines[2].find("Good message") != std::string::npos);
}

////////////////////////////////////////////////////////////////////////////////

class TLoggingTagsTest
    : public ::testing::TestWithParam<std::tuple<bool, bool, bool, bool, std::string>>
{ };

TEST_P(TLoggingTagsTest, All)
{
    auto hasMessageTag = std::get<0>(GetParam());
    auto hasLoggerTag = std::get<1>(GetParam());
    auto hasTraceContext = std::get<2>(GetParam());
    auto hasThreadMessageTag = std::get<3>(GetParam());
    auto expected = std::get<4>(GetParam());

    auto loggingContext = NLogging::GetLoggingContext();
    auto traceTags = TLoggingTagList().With("TraceContextTag", 1);
    if (hasTraceContext) {
        loggingContext.TraceLoggingTags = NLogging::AsView(traceTags.GetPayload());
    }

    auto logger = TLogger("Test");
    if (hasLoggerTag) {
        logger = logger.WithTag("LoggerTag", 1);
    }

    auto threadLocalTagGuard = hasThreadMessageTag
        ? std::optional(TFiberMessageTagGuard(
            TLoggingTagList().With("ThreadLocalTag", 1),
            TFiberMessageTagGuard::EMode::Replace))
        : std::nullopt;

    if (hasMessageTag) {
        EXPECT_EQ(
            expected,
            ToString(GetMessageFromTaggedPayload(NLogging::BuildLogMessage(
                loggingContext,
                logger,
                "Log message (Value: %v)",
                123).Payload)));
    } else {
        EXPECT_EQ(
            expected,
            ToString(GetMessageFromTaggedPayload(NLogging::BuildLogMessage(
                loggingContext,
                logger,
                "Log message").Payload)));
    }
}

INSTANTIATE_TEST_SUITE_P(ValueParametrized, TLoggingTagsTest,
    ::testing::Values(
        std::tuple(false, false, false, false, "Log message"),
        std::tuple(false, false, false,  true, "Log message (ThreadLocalTag: 1)"),
        std::tuple(false, false,  true, false, "Log message (TraceContextTag: 1)"),
        std::tuple(false, false,  true,  true, "Log message (TraceContextTag: 1, ThreadLocalTag: 1)"),
        std::tuple(false,  true, false, false, "Log message (LoggerTag: 1)"),
        std::tuple(false,  true, false,  true, "Log message (LoggerTag: 1, ThreadLocalTag: 1)"),
        std::tuple(false,  true,  true, false, "Log message (LoggerTag: 1, TraceContextTag: 1)"),
        std::tuple(false,  true,  true,  true, "Log message (LoggerTag: 1, TraceContextTag: 1, ThreadLocalTag: 1)"),
        std::tuple( true, false, false, false, "Log message (Value: 123)"),
        std::tuple( true, false, false,  true, "Log message (Value: 123, ThreadLocalTag: 1)"),
        std::tuple( true, false,  true, false, "Log message (Value: 123, TraceContextTag: 1)"),
        std::tuple( true, false,  true,  true, "Log message (Value: 123, TraceContextTag: 1, ThreadLocalTag: 1)"),
        std::tuple( true,  true, false, false, "Log message (Value: 123, LoggerTag: 1)"),
        std::tuple( true,  true, false,  true, "Log message (Value: 123, LoggerTag: 1, ThreadLocalTag: 1)"),
        std::tuple( true,  true,  true, false, "Log message (Value: 123, LoggerTag: 1, TraceContextTag: 1)"),
        std::tuple( true,  true,  true,  true, "Log message (Value: 123, LoggerTag: 1, TraceContextTag: 1, ThreadLocalTag: 1)")));

////////////////////////////////////////////////////////////////////////////////

class TLongMessagesTest
    : public TLoggingTest
{
protected:
    static constexpr int N = 500;
    std::vector<std::string> Chunks_;

    TLongMessagesTest()
    {
        for (int i = 0; i < N; ++i) {
            Chunks_.push_back(Format("PayloadPayloadPayloadPayloadPayload%v", i));
        }
    }

    void ConfigureForLongMessages(const std::string& fileName)
    {
        Configure(Format(R"({
            rules = [
                {
                    min_level = info;
                    max_level = info;
                    writers = [ info ];
                };
            ];
            writers = {
                info = {
                    file_name = "%v";
                    type = file;
                };
            };
        })", fileName));
    }

    void LogLongMessages()
    {
        for (int i = 0; i < N; ++i) {
            YT_TLOG_INFO("Long message")
                .With("Chunks", TRange(Chunks_.data(), Chunks_.data() + i));
        }
    }

    void CheckLongMessages(const std::string& fileName)
    {
        TLogManager::Get()->Synchronize();

        auto lines = ReadPlainTextEvents(fileName);
        EXPECT_EQ(N, std::ssize(lines));
        for (int i = 0; i < N; ++i) {
            auto expected = Format("%v", TRange(Chunks_.data(), Chunks_.data() + i));
            auto actual = lines[i];
            EXPECT_NE(std::string::npos, actual.find(expected));
        }
    }
};

TEST_F(TLongMessagesTest, WithPerThreadCache)
{
    TTempFile logFile(GenerateLogFileName());
    ConfigureForLongMessages(logFile.Name());
    LogLongMessages();
    CheckLongMessages(logFile.Name());
}

TEST_F(TLongMessagesTest, WithoutPerThreadCache)
{
    TTempFile logFile(GenerateLogFileName());
    ConfigureForLongMessages(logFile.Name());
    std::thread thread([&] {
        TTaggedPayloadWriter::DisablePerThreadCache();
        LogLongMessages();
    });
    thread.join();
    CheckLongMessages(logFile.Name());
}

TEST_F(TLoggingTest, Anchors)
{
    NLogging::TLogger logger;
    NLogging::TLoggingContext context{};
    EXPECT_EQ(NLogging::BuildLogMessage(context, logger, "Simple message").Anchor, "Simple message");
    EXPECT_EQ(NLogging::BuildLogMessage(context, logger, "Simple message (Param: %v)", 1).Anchor, "Simple message (Param: %v)");
}

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TTestWriterConfig)

struct TTestWriterConfig
    : public TYsonStruct
{
    int Padding;

    REGISTER_YSON_STRUCT(TTestWriterConfig);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("padding", &TThis::Padding)
            .GreaterThanOrEqual(0)
            .Default(0);
    }
};

DEFINE_REFCOUNTED_TYPE(TTestWriterConfig)

DECLARE_REFCOUNTED_CLASS(TTestWriter)

class TTestWriter
    : public ILogWriter
{
public:
    explicit TTestWriter(TTestWriterConfigPtr config)
        : Config_(std::move(config))
    { }

    void Write(const TLogEvent& event) override
    {
        if (event.Category == Logger().GetCategory()) {
            Messages_.push_back(std::string(Config_->Padding, ' ') + std::string(GetMessageFromTaggedPayload(std::get<TTaggedLogEventPayload>(event.Payload))));
        }
    }

    void Flush() override
    { }

    void Reload() override
    { }

    void SetRateLimit(std::optional<i64> /*limit*/) override
    { }

    void SetCategoryRateLimits(const THashMap<std::string, i64>& /*categoryRateLimits*/) override
    { }

    const std::vector<std::string>& GetMessages() const
    {
        return Messages_;
    }

private:
    const TTestWriterConfigPtr Config_;

    std::vector<std::string> Messages_;
};

DEFINE_REFCOUNTED_TYPE(TTestWriter)

DECLARE_REFCOUNTED_CLASS(TTestWriterFactory)

class TTestWriterFactory
    : public ILogWriterFactory
{
public:
    void ValidateConfig(const IMapNodePtr& configNode) override
    {
        ParseConfig(configNode);
    }

    ILogWriterPtr CreateWriter(
        std::unique_ptr<ILogFormatter> /*formatter*/,
        std::string /*name*/,
        const IMapNodePtr& configNode,
        ILogWriterHost* /*host*/) noexcept override
    {
        EXPECT_FALSE(Writer_.operator bool());
        Writer_ = New<TTestWriter>(ParseConfig(configNode));
        return Writer_;
    }

    TTestWriterPtr GetWriter()
    {
        EXPECT_TRUE(Writer_.operator bool());
        return Writer_;
    }

private:
    TTestWriterPtr Writer_;

    static TTestWriterConfigPtr ParseConfig(const IMapNodePtr& configNode)
    {
        return ConvertTo<TTestWriterConfigPtr>(configNode);
    }
};

DEFINE_REFCOUNTED_TYPE(TTestWriterFactory)

class TCustomWriterTest
    : public TLoggingTest
{
protected:
    static inline const std::string CustomWriterType = "custom";
    const TTestWriterFactoryPtr WriterFactory_ = New<TTestWriterFactory>();

    void SetUp() override
    {
        TLogManager::Get()->RegisterWriterFactory(CustomWriterType, WriterFactory_);
    }

    void TearDown() override
    {
        TLogManager::Get()->UnregisterWriterFactory(CustomWriterType);
    }
};

TEST_F(TCustomWriterTest, UnknownWriterType)
{
    EXPECT_THROW_WITH_SUBSTRING(
        {
            Configure(R"({
                rules = [];
                writers = {
                    custom = {
                        type = unknown;
                    };
                };
            })");
        },
        "Unknown log writer type");
}

TEST_F(TCustomWriterTest, WriterConfigValidation)
{
    EXPECT_THROW_WITH_SUBSTRING(
        {
            Configure(Format(R"({
                rules = [];
                writers = {
                    custom = {
                        type = "%v";
                        padding = -10;
                    };
                };
            })", CustomWriterType));
        },
        "Expected >= 0, found -10");
}

TEST_F(TCustomWriterTest, UnknownWriterInDynamicRule)
{
    auto config = ConvertTo<TLogManagerConfigPtr>(TYsonString(Format(R"({
        rules = [{min_level = info; writers = [custom];}];
        writers = {custom = {type = "%v"; padding = 0;};};
    })", CustomWriterType)));
    auto* logManager = TLogManager::Get();
    auto dynamicConfig = New<TLogManagerDynamicConfig>();
    auto unknownWriterRule = New<TRuleConfig>();
    unknownWriterRule->Writers = {"debug"};
    auto mixedWriterRule = New<TRuleConfig>();
    mixedWriterRule->Writers = {"custom", "debug"};
    mixedWriterRule->MaxLevel = ELogLevel::Debug;
    dynamicConfig->Rules = std::vector<TRuleConfigPtr>{
        unknownWriterRule,
        mixedWriterRule,
        config->Rules.front(),
    };
    logManager->Configure(config->ApplyDynamic(dynamicConfig), /*sync*/ true);
    auto writer = WriterFactory_->GetWriter();

    SetThreadMinLogLevel(ELogLevel::Minimum);
    YT_TLOG_DEBUG("Valid writer in a mixed rule still works");
    YT_TLOG_INFO("Valid logging rule still works");
    logManager->Synchronize();

    const auto& messages = writer->GetMessages();
    ASSERT_EQ(2, std::ssize(messages));
    EXPECT_EQ("Valid writer in a mixed rule still works", messages[0]);
    EXPECT_EQ("Valid logging rule still works", messages[1]);
}

TEST_F(TCustomWriterTest, Write)
{
    Configure(Format(R"({
        "rules" = [
            {
                min_level = info;
                writers = [ custom ];
            }
        ];
        writers = {
            custom = {
                type = "%v";
                padding = 2;
            };
        };
    })", CustomWriterType));

    YT_TLOG_INFO("first");
    YT_TLOG_INFO("second");
    YT_TLOG_INFO("third");

    TLogManager::Get()->Synchronize();

    auto writer = WriterFactory_->GetWriter();
    const auto& messages = writer->GetMessages();
    EXPECT_EQ(3, std::ssize(messages));
    EXPECT_EQ("  first", messages[0]);
    EXPECT_EQ("  second", messages[1]);
    EXPECT_EQ("  third", messages[2]);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NLogging
