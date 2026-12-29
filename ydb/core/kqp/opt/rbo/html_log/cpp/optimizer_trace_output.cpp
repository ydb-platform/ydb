#include "optimizer_trace_output.h"

#include <library/cpp/http/misc/parsed_request.h>
#include <library/cpp/http/server/http.h>
#include <library/cpp/http/server/response.h>

#include <util/datetime/base.h>
#include <util/folder/path.h>
#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/string/builder.h>
#include <util/random/random.h>
#include <util/stream/file.h>
#include <util/stream/output.h>
#include <util/system/atexit.h>
#include <util/system/file_lock.h>
#include <util/system/tempfile.h>
#include <util/system/getpid.h>
#include <util/system/thread.h>
#include <util/system/types.h>

#include <algorithm>
#include <exception>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace optimizer_trace {

namespace {

std::string MakeRandomBase64UrlSuffix();

// Revision 5 adds dictionary-backed field lists and their descriptions.
// This format revision identifies the viewer's payload capabilities as well as
// the append protocol. Old writers reject its trailer, and new writers keep
// incompatible archives intact.
constexpr std::string_view Doctype = "<!doctype html>\n";
constexpr std::string_view ArchiveHeader = "<!doctype html>\n<!-- ydb-rbo-archive-v7 -->\n";
constexpr std::string_view Checkpoint = "<!-- ydb-rbo-records-v7 -->\n";
constexpr std::string_view ArchiveEnd = "</template>\n<!-- ydb-rbo-archive-end-v7 -->\n";
constexpr std::string_view HtmlEnd = "</body></html>\n";

struct TTraceHttpEndpoint {
    std::string Host;
    ui16 Port = 0;
    std::string Url;
};

bool ParsePort(std::string_view value, ui16& port) {
    if (value.empty()) {
        return false;
    }

    ui32 parsed = 0;
    for (const char ch : value) {
        if (ch < '0' || ch > '9') {
            return false;
        }

        parsed = parsed * 10 + static_cast<ui32>(ch - '0');
        if (parsed > 65535) {
            return false;
        }
    }

    if (parsed == 0) {
        return false;
    }

    port = static_cast<ui16>(parsed);
    return true;
}

std::string FormatHttpUrlHost(std::string_view host) {
    if (host.find(':') != std::string_view::npos) {
        std::ostringstream out;
        out << "[" << host << "]";
        return out.str();
    }

    return std::string(host);
}

bool ParseHostPort(std::string_view raw, std::string& host, ui16& port) {
    if (raw.empty()) {
        return false;
    }

    if (raw.front() == '[') {
        const auto bracket = raw.find(']');
        if (bracket == std::string_view::npos || bracket == 1 ||
            bracket + 1 >= raw.size() || raw[bracket + 1] != ':') {
            return false;
        }

        host = std::string(raw.substr(1, bracket - 1));
        return ParsePort(raw.substr(bracket + 2), port);
    }

    const auto colon = raw.rfind(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 == raw.size()) {
        return false;
    }

    host = std::string(raw.substr(0, colon));
    return ParsePort(raw.substr(colon + 1), port);
}

std::optional<TTraceHttpEndpoint> TryParseTraceHttpEndpoint(const std::string& value) {
    if (value.find('/') != std::string::npos || value.find('\\') != std::string::npos) {
        return std::nullopt;
    }

    std::string host;
    ui16 port = 0;
    if (!ParseHostPort(value, host, port)) {
        return std::nullopt;
    }

    TTraceHttpEndpoint endpoint;
    endpoint.Host = std::move(host);
    endpoint.Port = port;
    std::ostringstream url;
    url << "http://" << FormatHttpUrlHost(endpoint.Host) << ":" << endpoint.Port << "/";
    endpoint.Url = url.str();
    return endpoint;
}

class TTraceHttpFile {
public:
    TTempFile File{MakeTempName()};
#ifdef _win_
    TTempFile LockFile{File.Name() + ".lock"};
#endif

    TString Snapshot() const {
        return TFileInput(File.Name()).ReadAll();
    }

    i64 Size() const {
        return TFile(File.Name(), OpenExisting | RdOnly).GetLength();
    }
};

class TTraceHttpCallback final : public THttpServer::ICallBack {
    class TRequest final : public TRequestReplier {
    public:
        TRequest(std::shared_ptr<TTraceHttpFile> sink, std::string title, std::string emptyMessage)
            : Sink_(std::move(sink))
            , Title_(std::move(title))
            , EmptyMessage_(std::move(emptyMessage))
        {
        }

        bool DoReply(const TReplyParams& params) override {
            THttpResponse response;
            response.AddOrReplaceHeader("Cache-Control", "no-store");

            try {
                const TParsedHttpFull parsed(params.Input.FirstLine());
                const TStringBuf path = parsed.Path;

                if (path == "/" || path == "/trace.html") {
                    TString content = Sink_->Snapshot();
                    if (content.empty()) {
                        content = TStringBuilder()
                            << "<!DOCTYPE html><html><head><meta charset=\"UTF-8\">"
                            << "<meta http-equiv=\"refresh\" content=\"1\">"
                            << "<title>" << Title_ << "</title></head><body>"
                            << EmptyMessage_
                            << "</body></html>\n";
                    }
                    response.SetContent(std::move(content), "text/html; charset=utf-8");
                } else if (path == "/status") {
                    TString status = TStringBuilder()
                        << "ready=" << (Sink_->Size() > 0 ? "true" : "false")
                        << "\nbytes=" << Sink_->Size()
                        << "\n";
                    response.SetContent(std::move(status), "text/plain; charset=utf-8");
                } else {
                    response.SetHttpCode(HTTP_NOT_FOUND)
                        .SetContent("not found\n", "text/plain; charset=utf-8");
                }
            } catch (...) {
                response.SetHttpCode(HTTP_BAD_REQUEST)
                    .SetContent("bad request\n", "text/plain; charset=utf-8");
            }

            response.OutTo(params.Output);
            params.Output.Finish();
            return true;
        }

    private:
        std::shared_ptr<TTraceHttpFile> Sink_;
        std::string Title_;
        std::string EmptyMessage_;
    };

public:
    TTraceHttpCallback(std::shared_ptr<TTraceHttpFile> sink, std::string title, std::string emptyMessage)
        : Sink_(std::move(sink))
        , Title_(std::move(title))
        , EmptyMessage_(std::move(emptyMessage))
    {
    }

    TClientRequest* CreateClient() override {
        return new TRequest(Sink_, Title_, EmptyMessage_);
    }

private:
    std::shared_ptr<TTraceHttpFile> Sink_;
    std::string Title_;
    std::string EmptyMessage_;
};

THttpServer::TOptions MakeTraceHttpOptions(const TTraceHttpEndpoint& endpoint, const std::string& threadNamePrefix) {
    THttpServer::TOptions options;
    options.AddBindAddress(TString(endpoint.Host.data(), endpoint.Host.size()), endpoint.Port);
    options.SetThreads(1);
    options.SetMaxConnections(32);
    options.SetMaxQueueSize(32);
    options.EnableKeepAlive(true);

    const TString prefix(threadNamePrefix.data(), threadNamePrefix.size());
    options.SetThreadsName(
        TStringBuilder() << prefix << "-listen",
        TStringBuilder() << prefix << "-http",
        TStringBuilder() << prefix << "-http-fail");
    return options;
}

struct TTraceLogSession {
    TTraceLogSession(const TTraceHttpEndpoint& endpoint, const TraceOutputOptions& options)
        : Url(endpoint.Url)
        , BackingFile(std::make_shared<TTraceHttpFile>())
        , HttpCallback(std::make_unique<TTraceHttpCallback>(
            BackingFile,
            options.httpTitle,
            options.emptyHttpMessage))
        , HttpServer(std::make_unique<THttpServer>(
            HttpCallback.get(),
            MakeTraceHttpOptions(endpoint, options.httpThreadNamePrefix)))
    {
        if (!HttpServer->Start()) {
            std::ostringstream error;
            error << "failed to bind " << endpoint.Host << ":" << endpoint.Port
                  << ": " << HttpServer->GetError();
            throw std::runtime_error(error.str());
        }
    }

    std::string Url;
    std::shared_ptr<TTraceHttpFile> BackingFile;
    std::unique_ptr<TTraceHttpCallback> HttpCallback;
    std::unique_ptr<THttpServer> HttpServer;
};

std::mutex TraceLogSessionsMutex;
THashMap<std::string, std::shared_ptr<TTraceLogSession>> TraceLogSessions;

void WaitForTraceHttpServer(const std::shared_ptr<TTraceLogSession>& session) {
    if (!session) {
        return;
    }

    Cerr << "Optimizer trace is available at "
         << session->Url << "trace.html"
         << "; press Ctrl+C to stop serving it" << Endl;
    for (;;) {
        Sleep(TDuration::Seconds(3600));
    }
}

void WaitForTraceHttpServerAtExit(void* ctx) {
    std::unique_ptr<std::shared_ptr<TTraceLogSession>> session(
        static_cast<std::shared_ptr<TTraceLogSession>*>(ctx)
    );
    WaitForTraceHttpServer(*session);
}

void RegisterTraceHttpServerAtExit(const std::shared_ptr<TTraceLogSession>& session) {
    AtExit(WaitForTraceHttpServerAtExit, new std::shared_ptr<TTraceLogSession>(session));
}

bool EndsWith(std::string_view value, std::string_view suffix) {
    return value.size() >= suffix.size() &&
        value.substr(value.size() - suffix.size()) == suffix;
}

std::string NormalizeTracePath(const std::string& path) {
    std::string result = path;
    if (!EndsWith(result, ".html") && !EndsWith(result, ".htm")) {
        result += ".html";
    }
    return result;
}

void EnsureParentDir(const std::string& filename) {
    const TFsPath parent = TFsPath(filename).Parent();
    if (parent && !parent.Exists()) {
        parent.MkDirs();
    }
}

bool IsDirectoryOutputPath(std::string_view path) {
    return EndsWith(path, "/") || EndsWith(path, "\\");
}

std::string MakeTraceFileName() {
    const TString timestamp = TInstant::Now().FormatLocalTime("%Y%m%d-%H%M%S");
    std::ostringstream out;
    out << "rbo-trace-"
        << timestamp.c_str()
        << "-" << GetPID()
        << "-" << MakeRandomBase64UrlSuffix()
        << ".html";
    return out.str();
}

std::string MakeTraceFileInDirectory(const TFsPath& directory) {
    for (ui32 attempt = 0; attempt < 16; ++attempt) {
        const TFsPath candidate = directory / MakeTraceFileName();
        if (!candidate.Exists()) {
            return candidate.GetPath();
        }
    }

    return (directory / MakeTraceFileName()).GetPath();
}

std::string MakeFallbackSuffix(const std::string& suffix) {
    std::ostringstream out;
    out << GetPID()
        << "." << TThread::CurrentThreadNumericId();
    if (!suffix.empty()) {
        out << "." << suffix;
    } else {
        out << "." << RandomNumber<ui64>();
    }
    return out.str();
}

std::string MakeFallbackTracePath(const std::string& aggregatePath, const std::string& suffix) {
    std::string stem = aggregatePath;
    if (EndsWith(stem, ".html")) {
        stem.resize(stem.size() - std::string_view(".html").size());
    } else if (EndsWith(stem, ".htm")) {
        stem.resize(stem.size() - std::string_view(".htm").size());
    }

    std::ostringstream out;
    out << stem << ".fallback." << MakeFallbackSuffix(suffix) << ".html";
    return out.str();
}

std::shared_ptr<TTraceLogSession> TryPrepareTraceHttpLog(
    const TTraceHttpEndpoint& endpoint,
    const TraceOutputOptions& options)
{
    std::lock_guard<std::mutex> lock(TraceLogSessionsMutex);
    if (auto it = TraceLogSessions.find(endpoint.Url); it != TraceLogSessions.end()) {
        return it->second;
    }

    auto session = std::make_shared<TTraceLogSession>(endpoint, options);
    TraceLogSessions.emplace(endpoint.Url, session);
    RegisterTraceHttpServerAtExit(session);
    return session;
}

std::string MakeRandomBase64UrlSuffix() {
    static constexpr char Alphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        "abcdefghijklmnopqrstuvwxyz"
        "0123456789-_";

    ui64 value = RandomNumber<ui64>();
    std::string suffix;
    suffix.reserve(8);
    for (ui32 i = 0; i < 8; ++i) {
        suffix.push_back(Alphabet[value & 0x3F]);
        value >>= 6;
    }

    return suffix;
}

} // anonymous namespace

struct TraceOutput::Impl {
    explicit Impl(const TraceOutputOptions& options)
        : Quality(options.brotliQuality)
        , Observer(options.observer)
    {
        try {
            if (options.output.empty() && Observer) {
                Path = "KQP Node";
                StartDocument();
                return;
            }
            if (options.output.empty()) {
                Error = "Empty trace destination";
                return;
            }
            if (auto endpoint = TryParseTraceHttpEndpoint(options.output)) {
                Http = TryPrepareTraceHttpLog(*endpoint, options);
                Path = Http->Url;
                OpenArchive(std::string(Http->BackingFile->File.Name()));
                return;
            }
            const TFsPath rawPath(options.output);
            if (rawPath.IsDirectory() || IsDirectoryOutputPath(options.output)) {
                rawPath.MkDirs();
                Path = MakeTraceFileInDirectory(rawPath);
                OpenArchive(Path);
                return;
            }
            Path = NormalizeTracePath(options.output);
            EnsureParentDir(Path);
            try {
                OpenArchive(Path);
            } catch (const TBusyArchive&) {
                ReleaseArchive();
                Path = MakeFallbackTracePath(Path, options.fallbackSuffix);
                OpenArchive(Path);
            } catch (const TIncompatibleArchive&) {
                ReleaseArchive();
                // Repeated captures targeting a legacy archive share one
                // compatible sibling, including across cooperating processes.
                const auto original = Path;
                Path = original.substr(0, original.rfind('.')) + ".fallback.v7.html";
                try {
                    OpenArchive(Path);
                } catch (const TArchiveUnavailable&) {
                    ReleaseArchive();
                    Path = MakeFallbackTracePath(original, options.fallbackSuffix);
                    OpenArchive(Path);
                }
            }
        } catch (const std::exception& e) {
            Error = e.what();
        }
    }

    ~Impl() {
        // Preserve earlier queries and allow another capture after a failed optimization.
        // The abandoned document has no completion record and is displayed as incomplete.
        if (ArchiveStarted && !ArchiveClosed) {
            try {
                CloseArchive();
            } catch (const std::exception&) {
                // A later writer retries recovery from the last checkpoint.
            }
        }
    }

    struct TArchiveUnavailable : std::runtime_error {
        using std::runtime_error::runtime_error;
    };
    struct TBusyArchive : TArchiveUnavailable {
        using TArchiveUnavailable::TArchiveUnavailable;
    };
    struct TIncompatibleArchive : TArchiveUnavailable {
        using TArchiveUnavailable::TArchiveUnavailable;
    };

    void ReleaseArchive() {
        Writer.reset();
        Archive.reset();
        FileLock.reset();
        ArchiveOffset = CommittedOffset = 0;
    }

    bool Observe(TraceEvent event, std::string_view block = {}) {
        if (!Observer) return true;
        try {
            if (Observer(event, block)) return true;
        } catch (const std::exception&) {
            // A failed preview must never interrupt the file archive.
        }
        Observer = {};
        return Archive.has_value();
    }

    void CloseArchive(bool completed = false) {
        if (completed) Observe(TraceEvent::Complete);
        if (!Archive) {
            ArchiveClosed = true;
            return;
        }
        if (!completed) {
            // A short Pwrite can advance the kernel EOF before it throws.
            // Roll back to the last complete tile before sealing an abandoned query.
            if (Archive->GetLength() != CommittedOffset) Archive->Resize(CommittedOffset);
            ArchiveOffset = CommittedOffset;
        }
        Append(ArchiveEnd);
        Append(HtmlEnd);
        Archive->Flush();
        ArchiveClosed = true;
    }

    bool EndsAt(i64 end, std::string_view expected) const {
        if (end < static_cast<i64>(expected.size())) return false;
        std::string bytes(expected.size(), ' ');
        Archive->Pload(bytes.data(), bytes.size(), end - expected.size());
        return bytes == expected;
    }

    void RecoverArchive() {
        // A writer killed before finish may leave an arbitrary suffix. Scan
        // backwards under the writer lock. Checkpoint strings cannot occur in
        // escaped JSON records or in the base64url payload.
        const auto overlap = std::max(ArchiveEnd.size(), Checkpoint.size()) - 1;
        for (i64 end = ArchiveOffset; end > 0;) {
            const i64 begin = std::max<i64>(0, end - 65536);
            std::string bytes(end - begin, ' ');
            Archive->Pload(bytes.data(), bytes.size(), begin);
            const auto closed = bytes.rfind(ArchiveEnd);
            const auto checkpoint = bytes.rfind(Checkpoint);
            if (closed != bytes.npos || checkpoint != bytes.npos) {
                if (closed != bytes.npos && (checkpoint == bytes.npos || closed > checkpoint)) {
                    ArchiveOffset = begin + closed + ArchiveEnd.size();
                    Archive->Resize(ArchiveOffset);
                    Append(HtmlEnd);
                } else {
                    CommittedOffset = begin + checkpoint + Checkpoint.size();
                    CloseArchive();
                    ArchiveClosed = false;
                }
                return;
            }
            if (!begin) break;
            end = begin + overlap;
        }
        // Only the signed v7 prologue and part of the very first shell exist.
        Archive->Resize(0);
        ArchiveOffset = 0;
    }

    void OpenArchive(const std::string& path) {
        // Windows locks the first byte against reads and writes by other handles.
        // Lock a sibling there so a browser can still read the live HTML.
#ifdef _win_
        FileLock.emplace(TString(path) + ".lock");
#else
        FileLock.emplace(TString(path));
#endif
        // Never block a compilation actor on the lifetime of another query.
        if (!FileLock->TryAcquire()) {
            throw TBusyArchive("RBO archive is already being written");
        }
        Archive.emplace(TString(path), OpenAlways | RdWr);
        ArchiveOffset = Archive->GetLength();
        if (ArchiveOffset < 0) {
            throw std::runtime_error("Cannot determine trace archive size");
        }
        if (ArchiveOffset) {
            const auto trailer = std::string(ArchiveEnd) + std::string(HtmlEnd);
            if (ArchiveOffset < static_cast<i64>(ArchiveHeader.size()) || !EndsAt(ArchiveHeader.size(), ArchiveHeader)) {
                throw TIncompatibleArchive("Incompatible viewer or archive format");
            }
            if (!EndsAt(ArchiveOffset, trailer)) RecoverArchive();
            if (ArchiveOffset) ArchiveOffset -= HtmlEnd.size();
        }

        StartDocument();
    }

    void StartDocument() {
        WriterOptions options;
        options.brotliQuality = Quality;
        const auto result = StreamWriter::openRecords([this](std::string_view block) {
            if (Archive) Append(block);
            return Observe(TraceEvent::Record, block);
        }, Writer, options);
        if (!result) throw std::runtime_error(result.error);
        constexpr std::string_view start = "<template class=\"rbo-query\">\n";
        if (!Observe(TraceEvent::Begin)) throw std::runtime_error("Trace monitor is full");
        if (!Archive) {
            ArchiveStarted = true;
            return;
        }

        const i64 previousEnd = ArchiveOffset;
        try {
            if (!ArchiveOffset) {
                const auto shell = StreamWriter::writeViewerShell([this](std::string_view chunk) {
                    if (!ArchiveOffset && chunk != Doctype) return false;
                    Append(ArchiveOffset ? chunk : ArchiveHeader);
                    return true;
                });
                if (!shell) throw std::runtime_error(shell.error);
            }
            Append(start);
            Append(Checkpoint);
            CommittedOffset = ArchiveOffset;
        } catch (...) {
            Archive->Resize(previousEnd);
            ArchiveOffset = previousEnd;
            if (previousEnd) Append(HtmlEnd);
            throw;
        }
        ArchiveStarted = true;
    }

    // Keep the archive lock across parts. The finished document remains
    // recoverable until the next template and its checkpoint are in place.
    Result ContinueDocument() {
        Writer.reset();
        if (Archive) ArchiveOffset -= HtmlEnd.size();
        ArchiveStarted = ArchiveClosed = false;
        StageName.reset();
        GroupName.reset();
        StartDocument();
        auto metadata = Metadata;
        metadata.title += " · Part " + std::to_string(++Part);
        return Writer->declareTrace(std::move(metadata), Trace);
    }

    Result AppendTile(const std::string& stage, const Tile& tile) {
        if (StageName != stage) {
            auto result = Writer->declareStage(Trace, stage, Stage);
            if (!result) return result;
            StageName = stage;
            GroupName.reset();
        }
        if (GroupName != tile.title) {
            auto result = Writer->declareGroup(Stage, tile.title, Group);
            if (!result) return result;
            GroupName = tile.title;
        }
        return Writer->append(Group, tile);
    }

    void Append(std::string_view bytes) {
        Archive->Pwrite(bytes.data(), bytes.size(), ArchiveOffset);
        ArchiveOffset += bytes.size();
    }

    Result CommitTile() {
        // Every complete tile is visible to the kernel immediately. Only the
        // small checkpoint commits it. Flush to stable storage once per query.
        try {
            if (Archive) {
                Append(Checkpoint);
                CommittedOffset = ArchiveOffset;
            }
            if (!Observe(TraceEvent::Checkpoint)) return Result::failure("Trace monitor is closed");
            return Result::success();
        } catch (const std::exception& e) {
            return Result::failure(e.what());
        }
    }

    Result FinishPart() {
        auto result = Writer->finish();
        if (!result) return result;
        try {
            // A torn final write rolls back to the last tile, without a
            // completion record, unless the archive trailer made it to disk.
            CloseArchive(true);
            return Result::success();
        } catch (const std::exception& e) {
            return Result::failure(e.what());
        }
    }

    std::string Path;
    std::string Error;
    std::shared_ptr<TTraceLogSession> Http;
    std::optional<TFileLock> FileLock;
    std::optional<TFile> Archive;
    const int Quality;
    TraceObserver Observer;
    std::unique_ptr<StreamWriter> Writer;
    bool ArchiveStarted = false;
    bool ArchiveClosed = false;
    i64 CommittedOffset = 0;
    i64 ArchiveOffset = 0;
    TraceMetadata Metadata;
    size_t Part = 1;
    TraceHandle Trace;
    StageHandle Stage;
    GroupHandle Group;
    std::optional<std::string> StageName;
    std::optional<std::string> GroupName;
};

TraceOutput::TraceOutput(TraceOutputOptions options)
    : Impl_(std::make_unique<Impl>(std::move(options)))
{
}

TraceOutput::~TraceOutput() = default;
TraceOutput::TraceOutput(TraceOutput&&) noexcept = default;
TraceOutput& TraceOutput::operator=(TraceOutput&&) noexcept = default;

bool TraceOutput::isOpen() const {
    return Impl_ && Impl_->Writer && !Impl_->ArchiveClosed && Impl_->Error.empty();
}

bool TraceOutput::httpMode() const {
    return Impl_ && Impl_->Http;
}

const std::string& TraceOutput::output() const {
    static const std::string Empty;
    return Impl_ ? Impl_->Path : Empty;
}

std::string TraceOutput::traceUrl() const {
    if (!httpMode()) {
        return {};
    }
    return Impl_->Http->Url + "trace.html";
}

const std::string& TraceOutput::error() const {
    static const std::string Empty;
    return Impl_ ? Impl_->Error : Empty;
}

Result TraceOutput::begin(TraceMetadata metadata) {
    if (!isOpen()) return Result::failure("Trace output is closed");
    Impl_->Metadata = std::move(metadata);
    auto result = Impl_->Writer->declareTrace(Impl_->Metadata, Impl_->Trace);
    if (!result) Impl_->Error = result.error;
    return result;
}

Result TraceOutput::submit(const std::string& stage, Tile tile) {
    if (!isOpen()) return Result::failure("Trace output is closed");
    auto& out = *Impl_;
    auto result = out.AppendTile(stage, tile);
    if (!result && result.reason == Result::Failure::DocumentFull) {
        // A valid tile is smaller than the document budget. Retry it exactly
        // once in a fresh document, without dropping any optimizer steps.
        result = out.FinishPart();
        if (result) {
            try {
                result = out.ContinueDocument();
            } catch (const std::exception& e) {
                result = Result::failure(e.what());
            }
        }
        if (result) result = out.AppendTile(stage, tile);
    }
    if (result) result = out.CommitTile();
    if (!result) out.Error = result.error;
    return result;
}

Result TraceOutput::finish() {
    if (!isOpen()) return Result::failure("Trace output is closed");
    auto& out = *Impl_;
    auto result = out.FinishPart();
    if (!result) {
        out.Error = result.error;
    } else {
        out.Archive.reset();
        out.FileLock.reset();
    }
    return result;
}

std::string MakeDefaultTraceTitle() {
    const TString timestamp = TInstant::Now().FormatLocalTime("%Y-%m-%d %H:%M:%S");
    std::ostringstream out;
    out << timestamp.c_str() << " #" << MakeRandomBase64UrlSuffix();
    return out.str();
}

} // namespace optimizer_trace
