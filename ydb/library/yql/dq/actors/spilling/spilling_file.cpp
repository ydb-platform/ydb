#include "spilling.h"
#include "spilling_file.h"

#include <format>
#include <ydb/library/services/services.pb.h>
#include <yql/essentials/utils/yql_panic.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/events.h>
#include <library/cpp/monlib/service/pages/templates.h>

#include <util/folder/path.h>
#include <util/stream/file.h>
#include <util/thread/pool.h>
#include <util/generic/guid.h>
#include <util/folder/iterator.h>
#include <util/generic/deque.h>
#include <util/generic/vector.h>
#include <util/folder/dirut.h>
#include <util/generic/scope.h>
#include <util/system/error.h>
#include <util/system/sysstat.h>
#include <util/system/user.h>

#ifdef _linux_
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE
#endif

namespace NYql::NDq {

using namespace NActors;

namespace {

// Read, write, and execute by owner only
constexpr int DIR_MODE = S_IRWXU;

#ifdef _linux_
constexpr int SHARED_ROOT_MODE = MODE0777 | S_ISVTX;

void MoveDirNoReplace(int fromDirFd, int toDirFd, const TFsPath& dir) {
    constexpr unsigned int renameNoReplace = 1;
    const TString name = dir.GetName();
    if (syscall(SYS_renameat2, fromDirFd, name.c_str(), toDirFd, name.c_str(), renameNoReplace) == 0) {
        return;
    }
    if (LastSystemError() == EEXIST) {
        return;
    }
    if (LastSystemError() == EINVAL) {
        ythrow TIoSystemError() << "could not create " << dir
            << ": the file system does not support RENAME_NOREPLACE, create the directory manually";
    }
    ythrow TIoSystemError() << "could not move directory to " << dir;
}

int OpenDir(int dirFd, const TString& name, int flags) {
    const int fd = openat(dirFd, name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | flags);
    if (fd < 0) {
        ythrow TIoSystemError() << "could not open directory " << name;
    }
    return fd;
}

void MakeDirWithMode(const TFsPath& dir, int mode) {
    const TFsPath parent = dir.Parent();
    const int parentFd = OpenDir(AT_FDCWD, parent.GetPath(), O_PATH);
    Y_DEFER {
        close(parentFd);
    };

    const TString stagingName = ".spilling-" + CreateGuidAsString();
    if (mkdirat(parentFd, stagingName.c_str(), S_IRWXU) != 0) {
        ythrow TIoSystemError() << "could not create directory " << parent / stagingName;
    }
    Y_DEFER {
        unlinkat(parentFd, stagingName.c_str(), AT_REMOVEDIR);
    };

    const int stagingFd = OpenDir(parentFd, stagingName, O_NOFOLLOW);
    Y_DEFER {
        close(stagingFd);
    };
    struct stat stagingStat;
    if (fstat(stagingFd, &stagingStat) != 0) {
        ythrow TIoSystemError() << "could not stat directory " << parent / stagingName;
    }
    if (stagingStat.st_uid != geteuid() || (stagingStat.st_mode & (S_IRWXG | S_IRWXO)) != 0) {
        ythrow TIoException() << parent / stagingName << " was replaced during creation of " << dir;
    }

    const TString name = dir.GetName();
    if (mkdirat(stagingFd, name.c_str(), mode) != 0) {
        ythrow TIoSystemError() << "could not create directory " << dir;
    }
    Y_DEFER {
        unlinkat(stagingFd, name.c_str(), AT_REMOVEDIR);
    };

    const int dirFd = OpenDir(stagingFd, name, O_NOFOLLOW);
    Y_DEFER {
        close(dirFd);
    };
    if (fchmod(dirFd, mode) != 0) {
        ythrow TIoSystemError() << "could not change mode of directory " << dir;
    }

    MoveDirNoReplace(stagingFd, parentFd, dir);
}

void MakeDirsWithMode(const TFsPath& dir, int mode, int parentMode) {
    if (dir.Exists()) {
        return;
    }
    MakeDirsWithMode(dir.Parent(), parentMode, parentMode);
    MakeDirWithMode(dir, mode);
}

void CreateSpillingRoot(const TFsPath& root) {
    MakeDirsWithMode(root, SHARED_ROOT_MODE, MODE0755);
}
#else
void CreateSpillingRoot(const TFsPath& root) {
    if (!root.IsDirectory()) {
        ythrow yexception() << "spilling root " << root << " does not exist, create it before the node starts";
    }
}
#endif

#define REMOVE_FILES 1

// Local File Storage Events
struct TEvDqSpillingLocalFile {
    enum EEv {
        EvOpenFile = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvCloseFile,

        LastEvent = EvCloseFile
    };

    struct TEvOpenFile : public TEventLocal<TEvOpenFile, EvOpenFile> {
        TTxId TxId;
        TString Description; // for viewer & logs only
        bool RemoveBlobsAfterRead;
        ESpillingType SpillingType;

        TEvOpenFile(TTxId txId, const TString& description, bool removeBlobsAfterRead, ESpillingType spillingType)
            : TxId(txId), Description(description), RemoveBlobsAfterRead(removeBlobsAfterRead), SpillingType(spillingType) {}
    };

    struct TEvCloseFile : public TEventLocal<TEvCloseFile, EvCloseFile> {
        TMaybe<TString> Error;

        TEvCloseFile() = default;
        TEvCloseFile(const TString& error)
            : Error(error) {}
    };
};


// It is a simple proxy between client and spilling service with one feature --
// it provides human-readable description for logs and viewer.
class TDqLocalFileSpillingActor : public TActorBootstrapped<TDqLocalFileSpillingActor> {
public:
    TDqLocalFileSpillingActor(TTxId txId, const TString& details, const TActorId& client, bool removeBlobsAfterRead, ESpillingType spillingType)
        : TxId_(txId)
        , Details_(details)
        , ClientActorId_(client)
        , RemoveBlobsAfterRead_(removeBlobsAfterRead)
        , SpillingType_(spillingType)
    {}

    void Bootstrap() {
        ServiceActorId_ = MakeDqLocalFileSpillingServiceID(SelfId().NodeId());
        YQL_ENSURE(ServiceActorId_);

        YDB_LOG_DEBUG("Register LocalFileSpillingActor at service",
            {"selfId", SelfId()},
            {"serviceActorId", ServiceActorId_});
        Send(ServiceActorId_, new TEvDqSpillingLocalFile::TEvOpenFile(TxId_, Details_, RemoveBlobsAfterRead_, SpillingType_), NActors::IEventHandle::FlagTrackDelivery);

        Become(&TDqLocalFileSpillingActor::WorkState);
    }

    static constexpr char ActorName[] = "DQ_LOCAL_FILE_SPILLING";

private:
    STRICT_STFUNC(WorkState,
        hFunc(TEvDqSpilling::TEvWrite, HandleWork)
        hFunc(TEvDqSpilling::TEvWriteResult, HandleWork)
        hFunc(TEvDqSpilling::TEvRead, HandleWork)
        hFunc(TEvDqSpilling::TEvReadResult, HandleWork)
        hFunc(TEvDqSpilling::TEvError, HandleWork)
        sFunc(NActors::TEvents::TEvUndelivered, HandleUndelivered)
        hFunc(TEvents::TEvPoison, HandleWork)
    );

    void HandleWork(TEvDqSpilling::TEvWrite::TPtr& ev) {
        ValidateSender(ev->Sender);

        Send(ServiceActorId_, ev->Release().Release(), NActors::IEventHandle::FlagTrackDelivery);
    }

    void HandleWork(TEvDqSpilling::TEvWriteResult::TPtr& ev) {
        if (!Send(ClientActorId_, ev->Release().Release())) {
            ClientLost();
        }
    }

    void HandleWork(TEvDqSpilling::TEvRead::TPtr& ev) {
        ValidateSender(ev->Sender);

        Send(ServiceActorId_, ev->Release().Release(), NActors::IEventHandle::FlagTrackDelivery);
    }

    void HandleWork(TEvDqSpilling::TEvReadResult::TPtr& ev) {
        if (!Send(ClientActorId_, ev->Release().Release())) {
            ClientLost();
        }
    }

    void HandleWork(TEvDqSpilling::TEvError::TPtr& ev) {
        Send(ClientActorId_, ev->Release().Release());
    }

    void HandleWork(TEvents::TEvPoison::TPtr& ev) {
        ValidateSender(ev->Sender);

        Send(ServiceActorId_, new TEvDqSpillingLocalFile::TEvCloseFile, NActors::IEventHandle::FlagTrackDelivery);
        PassAway();
    }

    void HandleUndelivered() {
        Send(ClientActorId_, new TEvDqSpilling::TEvError("Spilling Service not started"));
    }

private:
    void ValidateSender(const TActorId& sender) {
        YQL_ENSURE(ClientActorId_ == sender, "" << ClientActorId_ << " != " << sender);
    }

    void ClientLost() {
        Send(ServiceActorId_, new TEvDqSpillingLocalFile::TEvCloseFile("Client lost"), NActors::IEventHandle::FlagTrackDelivery);
        PassAway();
    }

private:
    const TTxId TxId_;
    const TString Details_;
    const TActorId ClientActorId_;
    const bool RemoveBlobsAfterRead_;
    const ESpillingType SpillingType_;
    TActorId ServiceActorId_;
};

class TDqLocalFileSpillingService : public TActorBootstrapped<TDqLocalFileSpillingService> {
private:
    struct TEvPrivate {
        enum EEv {
            EvCloseFileResponse = TEvDqSpillingLocalFile::EEv::LastEvent + 1,
            EvWriteFileResponse,
            EvReadFileResponse,
            EvRemoveOldTmp,
            EvRetryStart,
            EvDeleteFiles,

            LastEvent
        };

        static_assert(EEv::LastEvent - EventSpaceBegin(TEvents::ES_PRIVATE) < 16);

        struct TEvCloseFileResponse : public TEventLocal<TEvCloseFileResponse, EvCloseFileResponse> {
            TActorId Client;
            TDuration WaitTime;
            TDuration WorkTime;
        };

        struct TEvWriteFileResponse : public TEventLocal<TEvWriteFileResponse, EvWriteFileResponse> {
            TActorId Client;
            TDuration WaitTime;
            TDuration WorkTime;
            ui64 BlobId = 0;
            THolder<TFileHandle> NewFileHandle;
            TMaybe<TString> Error;
        };

        struct TEvReadFileResponse : public TEventLocal<TEvReadFileResponse, EvReadFileResponse> {
            TActorId Client;
            TDuration WaitTime;
            TDuration WorkTime;
            ui64 BlobId = 0;
            TBuffer Blob;
            bool Removed = false;
            TMaybe<TString> Error;
        };

        struct TEvRemoveOldTmp : public TEventLocal<TEvRemoveOldTmp, EvRemoveOldTmp> {
            TFsPath TmpRoot;
            ui32 NodeId;
            TString Username;
            TString SpillingSessionId;

            TEvRemoveOldTmp(TFsPath tmpRoot, ui32 nodeId, TString username, TString spillingSessionId)
                : TmpRoot(std::move(tmpRoot))
                , NodeId(nodeId)
                , Username(std::move(username))
                , SpillingSessionId(std::move(spillingSessionId))
            {}
        };

        struct TEvRetryStart : public TEventLocal<TEvRetryStart, EvRetryStart> {
            ui32 RetriesLeft;

            explicit TEvRetryStart(ui32 retriesLeft)
                : RetriesLeft(retriesLeft) {}
        };

        struct TEvDeleteFiles : public TEventLocal<TEvDeleteFiles, EvDeleteFiles> {
        };
    };

    struct TFileDesc;
    using TFilesIt = __yhashtable_iterator<std::pair<const TActorId, TFileDesc>>;

public:
    TDqLocalFileSpillingService(const TFileSpillingServiceConfig& config,
        TIntrusivePtr<TSpillingCounters> counters, THolder<IThreadPool> ioThreadPool)
        : Config_(config)
        , Counters_(counters)
        , IoThreadPool_(std::move(ioThreadPool))
    {
        if (!IoThreadPool_) {
            IoThreadPool_ = CreateThreadPool(Config_.IoThreadPoolWorkersCount,
                Config_.IoThreadPoolQueueSize, IThreadPool::TParams().SetThreadNamePrefix("DqSpilling"));
        }
    }

    void Bootstrap() {
        SpillingRoot_ = Config_.Root ? TFsPath(Config_.Root) : GetDefaultSpillingRoot();
        SessionRoot_ = SpillingRoot_ / MakeSpillingNodeDirName(SelfId().NodeId(), Username_, Config_.SpillingSessionId);
        YDB_LOG_INFO("Init DQ local file spilling service",
            {"sessionRoot", SessionRoot_},
            {"actor", SelfId()});

        CreateSessionRoot(MaxStartupRetries);
    }

    static constexpr char ActorName[] = "DQ_LOCAL_FILE_SPILLING_SERVICE";

protected:
    void PassAway() override {
        Stopping_ = true;
        IoThreadPool_->Stop();
        UnlinkFilesNow();
        IActor::PassAway();
        if (Config_.CleanupOnShutdown) {
            SessionRoot_.ForceDelete();
        }
    }

private:
    void ReplyError(const TActorId& to, const TString& message, TSpillingCounters::TTypeCounters& tc) {
        Send(to, new TEvDqSpilling::TEvError(message));
        tc.Errors->Inc();
    }

    void CreateSessionRoot(ui32 retriesLeft) {
        try {
            if (SessionRoot_.IsSymlink()) {
                throw TIoException() << SessionRoot_ << " is a symlink, can not start Spilling Service";
            }
            SessionRoot_.ForceDelete();
            if (!Config_.RequireExistingRoot) {
                CreateSpillingRoot(SessionRoot_.Parent());
            }
            SessionRoot_.MkDir(DIR_MODE);
        } catch (const yexception& e) {
            const TString root = SessionRoot_.GetPath();
            Counters_->StartupErrors->Inc();
            if (retriesLeft > 0) {
                YDB_LOG_ERROR("Cannot start DQ local file spilling service at Retry / in s",
                    {"root", root},
                    {"#_e.what", e.what()},
                    {"#_(MaxStartupRetries - retriesLeft + 1)", (MaxStartupRetries - retriesLeft + 1)},
                    {"maxStartupRetries", MaxStartupRetries},
                    {"#_StartupRetryDelay.Seconds", StartupRetryDelay.Seconds()});
                Schedule(StartupRetryDelay, new TEvPrivate::TEvRetryStart(retriesLeft - 1));
                Become(&TDqLocalFileSpillingService::BrokenState);
                return;
            }
            Y_ABORT("Cannot start DQ local file spilling service at %s: %s", root.c_str(), e.what());
        }

        Send(SelfId(), MakeHolder<TEvPrivate::TEvRemoveOldTmp>(
            SpillingRoot_, SelfId().NodeId(), Username_, Config_.SpillingSessionId));

        Become(&TDqLocalFileSpillingService::WorkState);
    }

    STFUNC(BrokenState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NMon::TEvHttpInfo, HandleWork);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            case TEvPrivate::TEvRetryStart::EventType:
                CreateSessionRoot(ev->Get<TEvPrivate::TEvRetryStart>()->RetriesLeft);
                break;
            default:
                YDB_LOG_ERROR("DQ local file spilling service is not started, send error to client",
                    {"#_ev->Sender", ev->Sender});
                Send(ev->Sender, new TEvDqSpilling::TEvError("Spilling service is not started"));
                Counters_->ServiceNotStarted->Inc();
        }
    }

    STRICT_STFUNC(WorkState,
        hFunc(TEvDqSpillingLocalFile::TEvOpenFile, HandleWork)
        hFunc(TEvDqSpillingLocalFile::TEvCloseFile, HandleWork)
        hFunc(TEvPrivate::TEvCloseFileResponse, HandleWork)
        hFunc(TEvDqSpilling::TEvWrite, HandleWork)
        hFunc(TEvPrivate::TEvWriteFileResponse, HandleWork)
        hFunc(TEvDqSpilling::TEvRead, HandleWork)
        hFunc(TEvPrivate::TEvReadFileResponse, HandleWork)
        hFunc(TEvPrivate::TEvRemoveOldTmp, HandleWork)
        hFunc(TEvPrivate::TEvDeleteFiles, HandleWork)
        hFunc(NMon::TEvHttpInfo, HandleWork)
        cFunc(TEvents::TEvPoison::EventType, PassAway)
    );

    void HandleWork(TEvDqSpillingLocalFile::TEvOpenFile::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[OpenFile]",
            {"txId", msg.TxId},
            {"desc", msg.Description},
            {"from", ev->Sender},
            {"removeBlobsAfterRead", msg.RemoveBlobsAfterRead});

        auto it = Files_.find(ev->Sender);
        if (it != Files_.end()) {
            YDB_LOG_ERROR("[OpenFile] Can not open file: already exists",
                {"txId", msg.TxId},
                {"desc", msg.Description});

            auto& tc = Counters_->GetTypeCounters(it->second.SpillingType);
            ReplyError(ev->Sender, "File already exists", tc);
            return;
        }

        auto& fd = Files_[ev->Sender];
        fd.TxId = msg.TxId;
        fd.Description = std::move(msg.Description);
        fd.RemoveBlobsAfterRead = msg.RemoveBlobsAfterRead;
        fd.SpillingType = msg.SpillingType;
        fd.OpenAt = TInstant::Now();
    }

    void HandleWork(TEvDqSpillingLocalFile::TEvCloseFile::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[CloseFile]",
            {"from", ev->Sender},
            {"error", msg.Error});

        auto it = Files_.find(ev->Sender);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[CloseFile] Can not close file: not found",
                {"from", ev->Sender},
                {"error", msg.Error});
            return;
        }

        if (it->second.CloseAt) {
            YDB_LOG_ERROR("[CloseFile] Can not close file: closing",
                {"from", ev->Sender},
                {"error", msg.Error});
            return;
        }

        CloseFile(it, msg.Error);
    }

    void CloseFile(TFilesIt it, TMaybe<TString>& error) {
        auto& fd = it->second;

        fd.CloseAt = TInstant::Now();
        fd.Error.Swap(error);

        if (!fd.PartsList.empty()) {
            auto closeOp = MakeHolder<TCloseFileOp>();
            closeOp->Client = it->first;
            closeOp->Service = SelfId();
            closeOp->ActorSystem = TlsActivationContext->ActorSystem();
            closeOp->FilesToDelete = &FilesToDelete_;
            closeOp->Stopping = &Stopping_;
            closeOp->FileHandles.reserve(fd.PartsList.size());
            closeOp->FileNames.reserve(fd.PartsList.size());
            for (auto& fp : fd.PartsList) {
                closeOp->FileHandles.emplace_back(std::move(fp.FileHandle));
                closeOp->FileNames.emplace_back(std::move(fp.FileName));
            }

            if (!RunOp("CloseFile", std::move(closeOp), fd)) {
                YDB_LOG_ERROR("[CloseFile] Can not run operation");
                FinishClose(it);
            }
        } else {
            MoveFileToClosed(it);
        }
        EnqueueFileDeletes();
    }

    void HandleWork(TEvPrivate::TEvCloseFileResponse::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[CloseFileResponse]",
            {"from", msg.Client});

        auto it = Files_.find(msg.Client);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[CloseFileResponse] Can not find file",
                {"from", msg.Client});
            return;
        }

        FinishClose(it);
    }

    void HandleWork(TEvDqSpilling::TEvWrite::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[Write]",
            {"from", ev->Sender},
            {"blobId", msg.BlobId},
            {"bytes", msg.Blob.Size()});

        auto it = Files_.find(ev->Sender);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[Write] File not found",
                {"from", ev->Sender},
                {"blobId", msg.BlobId},
                {"bytes", msg.Blob.Size()});

            Send(ev->Sender, new TEvDqSpilling::TEvError("File not found"));
            return;
        }

        auto& fd = it->second;
        auto& tc = Counters_->GetTypeCounters(fd.SpillingType);

        if (fd.CloseAt) {
            YDB_LOG_ERROR("[Write] File already closed",
                {"from", ev->Sender},
                {"blobId", msg.BlobId},
                {"bytes", msg.Blob.Size()});

            ReplyError(ev->Sender, "File already closed", tc);
            return;
        }

        if (Config_.MaxFileSize && fd.TotalSize + msg.Blob.Size() > Config_.MaxFileSize) {
            YDB_LOG_ERROR("[Write] File size limit exceeded",
                {"from", ev->Sender},
                {"blobId", msg.BlobId},
                {"bytes", msg.Blob.Size()});

            const auto usedMb = (fd.TotalSize + msg.Blob.Size()) / 1024 / 1024;
            const auto limitMb = Config_.MaxFileSize / 1024 / 1024;

            ReplyError(ev->Sender, std::format("File size limit exceeded: {}/{}Mb", usedMb, limitMb), tc);
            tc.TooBigFileErrors->Inc();
            return;
        }

        if (Config_.MaxTotalSize && TotalSize_ + msg.Blob.Size() > Config_.MaxTotalSize) {
            YDB_LOG_ERROR("[Write] Total size limit exceeded",
                {"from", ev->Sender},
                {"blobId", msg.BlobId},
                {"bytes", msg.Blob.Size()});

            const auto usedMb = (TotalSize_ + msg.Blob.Size()) / 1024 / 1024;
            const auto limitMb = Config_.MaxTotalSize / 1024 / 1024;
            ReplyError(ev->Sender, std::format("Total size limit exceeded: {}/{}Mb", usedMb, limitMb), tc);
            tc.NoSpaceErrors->Inc();
            return;
        }

        fd.TotalSize += msg.Blob.Size();
        TotalSize_ += msg.Blob.Size();

        TFileDesc::TFilePart* fp = fd.PartsList.empty() ? nullptr : &fd.PartsList.back();

        bool newFile = false;
        if (!fp || (fd.RemoveBlobsAfterRead && (Config_.MaxFilePartSize && fp->Size + msg.Blob.Size() > Config_.MaxFilePartSize))) {
            if (!fd.PartsList.empty()) {
                fd.PartsList.back().Last = false;
            }

            fd.PartsList.push_back({});
            fp = &fd.PartsList.back();
            fd.Parts.emplace(msg.BlobId, fp);

            auto fname = TStringBuilder() << fd.TxId << "_" << fd.Description << "_" << fd.NextPartListIndex++;
            fp->FileName = (SessionRoot_ / fname).GetPath();

            YDB_LOG_DEBUG("[Write] create new FilePart",
                {"#_fp->FileName", fp->FileName});
            newFile = true;
        } else {
            fd.Parts.emplace(msg.BlobId, fp);
        }

        auto& blobDesc = fp->Blobs[msg.BlobId];
        blobDesc.Size = msg.Blob.Size();
        blobDesc.Offset = fp->Size;

        fp->Size += blobDesc.Size;

        auto writeOp = MakeHolder<TWriteFileOp>();
        writeOp->Client = ev->Sender;
        writeOp->Service = SelfId();
        writeOp->ActorSystem = TlsActivationContext->ActorSystem();
        writeOp->FileName = fp->FileName;
        writeOp->CreateFile = newFile;
        writeOp->BlobId = msg.BlobId;
        writeOp->Blob = std::move(msg.Blob);

        if (!RunOp("Write", std::move(writeOp), fd)) {
            TString error = "[Write] Can not run operation";
            YDB_LOG_ERROR("",
                {"error", error});

            ReplyError(ev->Sender, error, tc);
            tc.QueueOverflowErrors->Inc();
        }
    }

    void HandleWork(TEvPrivate::TEvWriteFileResponse::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[WriteFileResponse]",
            {"from", msg.Client},
            {"blobId", msg.BlobId},
            {"error", msg.Error});

        auto it = Files_.find(msg.Client);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[WriteFileResponse] Can not write file: not found",
                {"from", msg.Client},
                {"blobId", msg.BlobId},
                {"error", msg.Error});

            Send(msg.Client, new TEvDqSpilling::TEvError("Internal error"));
            return;
        }

        auto& fd = it->second;

        if (msg.Error) {
            Counters_->GetTypeCounters(fd.SpillingType).IoErrors->Inc();
        }

        fd.Error = std::move(msg.Error);
        fd.TotalWaitTime += msg.WaitTime;
        fd.TotalWorkTime += msg.WorkTime;

        auto& tc = Counters_->GetTypeCounters(fd.SpillingType);

        if (auto* fp = fd.Parts[msg.BlobId]) {
            auto& blobDesc = fp->Blobs[msg.BlobId];

            fp->WaitTime += msg.WaitTime;
            fp->WorkTime += msg.WorkTime;
            fp->WriteBytes += blobDesc.Size;

            fd.TotalWriteBytes += blobDesc.Size;

            tc.StoredBlobs->Inc();
            tc.TotalSpaceUsed->Add(blobDesc.Size);
            ++fp->StoredBlobs;
            fp->StoredSize += blobDesc.Size;

            if (msg.NewFileHandle) {
                tc.FileDescriptors->Inc();
                fp->Opened = true;
                fp->FileHandle.Swap(msg.NewFileHandle);
            }
        } else {
            YDB_LOG_ERROR("[WriteFileResponse] File part not found",
                {"from", msg.Client},
                {"blobId", msg.BlobId});
            if (!fd.Error) {
                fd.Error = "File part not found";
            }
        }

        if (fd.Error) {
            ReplyError(msg.Client, *fd.Error, tc);

            fd.Ops.clear();
            fd.HasActiveOp = false;
            CloseFile(it, fd.Error);
            return;
        }

        tc.WriteBlobs->Inc();

        if (RunNextOp(fd)) {
            Send(msg.Client, new TEvDqSpilling::TEvWriteResult(msg.BlobId));
        } else {
            TString error = "[WriteFileResponse] Can not run operation";
            YDB_LOG_ERROR("",
                {"error", error});

            ReplyError(msg.Client, error, tc);
            tc.QueueOverflowErrors->Inc();
            if (fd.CloseAt) {
                FinishClose(it);
            }
            return;
        }
    }

    void HandleWork(TEvDqSpilling::TEvRead::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[Read]",
            {"from", ev->Sender},
            {"blobId", msg.BlobId});

        auto it = Files_.find(ev->Sender);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[Read] Can not read file: not found",
                {"from", ev->Sender},
                {"blobId", msg.BlobId});

            Send(ev->Sender, new TEvDqSpilling::TEvError("File not found"));
            return;
        }

        auto& fd = it->second;
        auto& tc = Counters_->GetTypeCounters(fd.SpillingType);

        if (fd.CloseAt) {
            YDB_LOG_ERROR("[Read] Can not read file: closed",
                {"from", ev->Sender},
                {"blobId", msg.BlobId});

            ReplyError(ev->Sender, "Closed", tc);
            return;
        }

        auto partIt = fd.Parts.find(msg.BlobId);
        if (partIt == fd.Parts.end()) {
            YDB_LOG_ERROR("[Read] Can not read file: part not found",
                {"from", ev->Sender},
                {"blobId", msg.BlobId});

            ReplyError(ev->Sender, "File part not found", tc);

            fd.Ops.clear();
            TMaybe<TString> err = "Part not found";
            CloseFile(it, err);
            return;
        }

        auto& fp = partIt->second;

        auto blobIt = fp->Blobs.find(msg.BlobId);
        if (blobIt == fp->Blobs.end()) {
            YDB_LOG_ERROR("[Read] Can not read file: blob not found in the part",
                {"from", ev->Sender},
                {"blobId", msg.BlobId});

            ReplyError(ev->Sender, "Blob not found in the file part", tc);

            fd.Ops.clear();
            TMaybe<TString> err = "Blob not found in the file part";
            CloseFile(it, err);
            return;
        }

        blobIt->second.Read = true;

        bool remove = false;
        if (fd.RemoveBlobsAfterRead && !fp->Last) {
            remove = true;
            for (auto& b: partIt->second->Blobs) {
                if (!b.second.Read) {
                    remove = false;
                    break;
                }
            }
        }

        auto readOp = MakeHolder<TReadFileOp>();
        readOp->Client = ev->Sender;
        readOp->Service = SelfId();
        readOp->ActorSystem = TlsActivationContext->ActorSystem();
        readOp->FileName = partIt->second->FileName;
        readOp->BlobId = msg.BlobId;
        readOp->Offset = blobIt->second.Offset;
        readOp->Size = blobIt->second.Size;
        if (remove) {
            readOp->RemoveFile = std::move(fp->FileHandle);
        }

        if (!RunOp("Read", std::move(readOp), fd)) {
            TString error = "[Read] Can not run operation";
            YDB_LOG_ERROR("",
                {"error", error});

            ReplyError(ev->Sender, error, tc);
            tc.QueueOverflowErrors->Inc();
        }
    }

    void HandleWork(TEvPrivate::TEvReadFileResponse::TPtr& ev) {
        auto& msg = *ev->Get();
        YDB_LOG_DEBUG("[ReadFileResponse]",
            {"from", msg.Client},
            {"blobId", msg.BlobId},
            {"removed", msg.Removed},
            {"error", msg.Error});

        auto it = Files_.find(msg.Client);
        if (it == Files_.end()) {
            YDB_LOG_ERROR("[ReadFileResponse] Can not read file: not found",
                {"from", msg.Client},
                {"blobId", msg.BlobId},
                {"error", msg.Error});

            Send(msg.Client, new TEvDqSpilling::TEvError("Internal error"));
            return;
        }

        auto& fd = it->second;

        if (msg.Error) {
            Counters_->GetTypeCounters(fd.SpillingType).IoErrors->Inc();
        }

        fd.Error = std::move(msg.Error);
        fd.TotalWaitTime += msg.WaitTime;
        fd.TotalWorkTime += msg.WorkTime;
        fd.TotalReadBytes += msg.Blob.size();

        auto& tc = Counters_->GetTypeCounters(fd.SpillingType);

        auto* fp = fd.Parts[msg.BlobId];
        if (fp) {
            fp->Blobs[msg.BlobId].Read = true;
            fp->WaitTime += msg.WaitTime;
            fp->WorkTime += msg.WorkTime;
            fp->ReadBytes += msg.Blob.size();

            if (msg.Removed) {
                fd.TotalSize -= fp->Size;
                TotalSize_ -= fp->Size;

                fp->SubStored(tc);

                fd.Parts.erase(msg.BlobId);
                fd.PartsList.remove_if([fp](const auto& x) { return &x == fp; });
            }
        } else {
            if (!fd.Error) {
                fd.Error = "Internal error";
            }
        }

        if (fd.Error) {
            ReplyError(msg.Client, *fd.Error, tc);

            fd.Ops.clear();
            fd.HasActiveOp = false;
            CloseFile(it, fd.Error);
            return;
        }

        tc.ReadBlobs->Inc();

        if (RunNextOp(fd)) {
            Send(msg.Client, new TEvDqSpilling::TEvReadResult(msg.BlobId, std::move(msg.Blob)));
        } else {
            TString error = "[ReadFileResponse] Can not run operation";
            YDB_LOG_ERROR("",
                {"error", error});

            ReplyError(msg.Client, error, tc);
            tc.QueueOverflowErrors->Inc();
            if (fd.CloseAt) {
                FinishClose(it);
            }
            return;
        }
    }

    void HandleWork(NMon::TEvHttpInfo::TPtr& ev) {
        TStringStream s;

        TMap<TTxId, TVector<const TFileDesc*>> byTx;
        for (const auto& fd : Files_) {
            byTx[fd.second.TxId].push_back(&fd.second);
        }

        HTML(s) {
            TAG(TH2) { s << "Configuration"; }
            PRE() {
                s << "  - Root: " << Config_.Root << Endl;
                s << "  - MaxTotalSize: " << Config_.MaxTotalSize << Endl;
                s << "  - MaxFileSize: " << Config_.MaxFileSize << Endl;
                s << "  - MaxFilePartSize: " << Config_.MaxFilePartSize << Endl;
                s << "  - IO thread pool, workers: " << Config_.IoThreadPoolWorkersCount
                    << ", queue: " << Config_.IoThreadPoolQueueSize << Endl;
            }

            TAG(TH2) { s << "Active files"; }
            PRE() { s << "Used space: " << TotalSize_ << Endl; }
            PRE() { s << "Used file descriptors (compute): " << Counters_->ComputeSpilling.FileDescriptors->Val() << Endl; }
            PRE() { s << "Used file descriptors (channel): " << Counters_->ChannelSpilling.FileDescriptors->Val() << Endl; }
            PRE() { s << "IO queue size: " << Counters_->SpillingIOQueueSize->Val() << Endl; }

            for (const auto& tx : byTx) {
                TAG(TH2) { s << "Transaction " << tx.first; }
                s << "Open files:" << Endl;
                UL() {
                    for (const auto* fd : tx.second) {
                        LI() { s << fd->Description; }
                        PRE() {
                            s << "  Remove blobs after read: " << fd->RemoveBlobsAfterRead << Endl;
                            s << "  Open at: " << fd->OpenAt << Endl;
                            s << "  Error: " << fd->Error << Endl;
                            s << "  Total size: " << fd->TotalSize << Endl;
                            s << "  Total work time: " << fd->TotalWorkTime << Endl;
                            s << "  Total wait time: " << fd->TotalWaitTime << Endl;
                            s << "  Total write bytes: " << fd->TotalWriteBytes << Endl;
                            s << "  Total read bytes: " << fd->TotalReadBytes << Endl;
                            ui64 blobs = 0;
                            for (const auto& fp : fd->PartsList) {
                                blobs += fp.Blobs.size();
                            }
                            s << "  Total blobs: " << blobs << Endl;
                            s << "  Total files: " << fd->PartsList.size() << Endl;
                            s << "  Files:" << Endl;
                            for (const auto& fp : fd->PartsList) {
                                s << "    - " << fp.FileName << Endl;
                                s << "      Size: " << fp.Size << Endl;
                                s << "      Blobs: " << fp.Blobs.size() << Endl;
                                s << "      Write bytes: " << fp.WriteBytes << Endl;
                                s << "      Read bytes: " << fp.WriteBytes << Endl;
                            }
                        }
                    }
                }
            }

            TAG(TH2) { s << "Last closed files"; }
            UL() {
                for (auto it = ClosedFiles_.rbegin(); it != ClosedFiles_.rend(); ++it) {
                    auto& fd = *it;
                    LI() { s << "Transaction: " << fd.TxId << ", " << fd.Description; }
                    PRE() {
                        s << "  Remove blobs after read: " << fd.RemoveBlobsAfterRead << Endl;
                        s << "  Open at: " << fd.OpenAt << Endl;
                        s << "  Close at: " << fd.CloseAt << Endl;
                        s << "  Error: " << fd.Error << Endl;
                        s << "  Total work time: " << fd.WorkTime << Endl;
                        s << "  Total wait time: " << fd.WaitTime << Endl;
                        s << "  Total write bytes: " << fd.WriteBytes << Endl;
                        s << "  Total read bytes: " << fd.ReadBytes << Endl;
                    }
                }
            }

        }

        Send(ev->Sender, new NMon::TEvHttpInfoRes(s.Str()));
    }

    void HandleWork(TEvPrivate::TEvRemoveOldTmp::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& root = msg.TmpRoot;

        YDB_LOG_INFO("[RemoveOldTmp] removing",
            {"root", root});

        try {
            // Current format: <root>/spilling-tmp-<nodeId>-<sessionId>-<username>.
            RemoveOwnDirs(root, msg);

            // Old format with a configured Root: <root>/node_<nodeId>_<sessionId>.
            RemoveOwnOldFormatDirs(root, msg.NodeId);

            // Old format with an empty Root: $TMP/spilling-tmp-<username>/node_<nodeId>_<sessionId>.
            RemoveOwnOldFormatDirs(
                GetDefaultSpillingRoot() / (TStringBuilder() << SpillingDirPrefix << msg.Username), msg.NodeId);
        } catch (const yexception& e) {
            YDB_LOG_ERROR("[RemoveOldTmp] removing failed due",
                {"to", e.what()});
        }
    }

    void RemoveOwnDirs(const TFsPath& root, const TEvPrivate::TEvRemoveOldTmp& msg) {
        const TString prefix = TStringBuilder() << SpillingDirPrefix << msg.NodeId << "-";
        const TString suffix = TStringBuilder() << "-" << msg.Username;
        const TString currentDirName = MakeSpillingNodeDirName(msg.NodeId, msg.Username, msg.SpillingSessionId);

        RemoveMatchingChildren(root, [&](TStringBuf dirName) {
            TStringBuf sessionId = dirName;
            if (!sessionId.SkipPrefix(prefix) || !sessionId.ChopSuffix(suffix)) {
                return false;
            }

            TGUID guid;
            return GetGuid(sessionId, guid) && dirName != currentDirName;
        });
    }

    void RemoveOwnOldFormatDirs(const TFsPath& dir, ui32 nodeId) {
        const TString prefix = TStringBuilder() << "node_" << nodeId << "_";

        RemoveMatchingChildren(dir, [&](TStringBuf dirName) {
            TStringBuf sessionId = dirName;
            if (!sessionId.SkipPrefix(prefix)) {
                return false;
            }

            TGUID guid;
            return GetGuid(sessionId, guid);
        });
    }

    template <typename TPredicate>
    void RemoveMatchingChildren(const TFsPath& dir, const TPredicate& shouldRemove) {
        if (!dir.IsDirectory()) {
            return;
        }

        TDirIterator iter(dir, TDirIterator::TOptions().SetMaxLevel(1));

        TVector<TString> toRemove;
        for (const auto& dirEntry : iter) {
            if (dirEntry.fts_info == FTS_DP) {
                continue;
            }

            const TStringBuf dirName = dirEntry.fts_name;
            if (shouldRemove(dirName)) {
                YDB_LOG_DEBUG("[RemoveOldTmp] found old temporary",
                    {"#_(dir / dirName)", (dir / dirName)});
                toRemove.emplace_back(dirName);
            }
        }

        for (const auto& dirName : toRemove) {
            try {
                (dir / dirName).ForceDelete();
            } catch (const yexception& e) {
                YDB_LOG_ERROR("[RemoveOldTmp] failed to remove",
                    {"#_(dir / dirName)", (dir / dirName)},
                    {"#_e.what", e.what()});
            }
        }
    }

private:

    bool RunOp(TStringBuf opName, THolder<IObjectInQueue> op, TFileDesc& fd) {
        if (fd.HasActiveOp) {
            fd.Ops.emplace_back(opName, std::move(op));
            return true;
        }

        if (!IoThreadPool_->AddAndOwn(std::move(op))) {
            Counters_->SpillingIOQueueSize->Set(IoThreadPool_->Size());
            EnqueueFileDeletes();
            return false;
        }

        fd.HasActiveOp = true;
        Counters_->SpillingIOQueueSize->Set(IoThreadPool_->Size());
        return true;
    }

    bool RunNextOp(TFileDesc& fd) {
        fd.HasActiveOp = false;
        if (fd.Ops.empty()) {
            return true;
        }
        auto op = std::move(fd.Ops.front().second);
        auto opName = fd.Ops.front().first;
        fd.Ops.pop_front();

        return RunOp(opName, std::move(op), fd);
    }

    void FinishClose(TFilesIt it) {
        auto& tc = Counters_->GetTypeCounters(it->second.SpillingType);
        for (const auto& fp : it->second.PartsList) {
            fp.SubStored(tc);
        }

        MoveFileToClosed(it);
        EnqueueFileDeletes();
    }

    void HandleWork(TEvPrivate::TEvDeleteFiles::TPtr&) {
        DeleteFilesScheduled_ = false;
        EnqueueFileDeletes();
    }

    void EnqueueFileDeletes() {
        if (Stopping_) {
            return;
        }

        while (!FilesToDelete_.empty()) {
            auto op = MakeHolder<TDeleteFileOp>();
            op->FileName = FilesToDelete_.front();
            if (!IoThreadPool_->AddAndOwn(std::move(op))) {
                break;
            }
            FilesToDelete_.pop_front();
        }

        if (!FilesToDelete_.empty() && !DeleteFilesScheduled_) {
            DeleteFilesScheduled_ = true;
            Schedule(DeleteRetryDelay, new TEvPrivate::TEvDeleteFiles);
        }
    }

    void UnlinkFilesNow() {
        for (const auto& name : FilesToDelete_) {
#ifdef REMOVE_FILES
            if (name) {
                ::unlink(name.c_str());
            }
#endif
        }
        FilesToDelete_.clear();
    }

    void MoveFileToClosed(TFilesIt it) {
        TotalSize_ -= it->second.TotalSize;
        ClosedFiles_.emplace_back(TClosedFileDesc(std::move(it->second)));
        while (ClosedFiles_.size() > 100) {
            ClosedFiles_.pop_front();
        }
        Files_.erase(it);
    }

private:
    struct TDeleteFileOp : public IObjectInQueue {
        TString FileName;

        void Process(void*) override {
#ifdef REMOVE_FILES
            if (FileName) {
                ::unlink(FileName.c_str());
            }
#endif
        }
    };

    struct TCloseFileOp : public IObjectInQueue {
        TActorId Client;
        TActorId Service;
        TActorSystem* ActorSystem;
        TDeque<TString>* FilesToDelete = nullptr;
        bool* Stopping = nullptr;
        TVector<THolder<TFileHandle>> FileHandles;
        TVector<TString> FileNames;
        TInstant Ts = TInstant::Now();

        ~TCloseFileOp() override {
            for (auto& handle : FileHandles) {
                handle.Reset();
            }
            FileHandles.clear();
            if (FileNames.empty()) {
                return;
            }
            if (Stopping && *Stopping) {
                UnlinkFiles();
                return;
            }
            if (FilesToDelete) {
                for (auto& name : FileNames) {
                    if (name) {
                        FilesToDelete->push_back(std::move(name));
                    }
                }
            }
            FileNames.clear();
        }

        void Process(void*) override {
            auto now = TInstant::Now();

            auto resp = MakeHolder<TEvPrivate::TEvCloseFileResponse>();
            resp->Client = Client;
            resp->WaitTime = now - Ts;

            YDB_LOG_DEBUG_CTX(*ActorSystem, "[CloseFile async]",
                {"from", Client},
                {"waitTime", resp->WaitTime});

            for (auto& handle : FileHandles) {
                handle.Reset();
            }
            FileHandles.clear();
            UnlinkFiles();
            resp->WorkTime = TInstant::Now() - now;

            ActorSystem->Send(Service, resp.Release());
        }

        void UnlinkFiles() {
#ifdef REMOVE_FILES
            for (const auto& name : FileNames) {
                if (name) {
                    ::unlink(name.c_str());
                }
            }
#endif
            FileNames.clear();
        }
    };

    struct TWriteFileOp : public IObjectInQueue {
        TActorId Client;
        TActorId Service;
        TActorSystem* ActorSystem;
        TString FileName;
        bool CreateFile = false;
        ui64 BlobId = 0;
        TChunkedBuffer Blob;
        TInstant Ts = TInstant::Now();

        void Process(void*) override {
            auto now = TInstant::Now();
            YDB_LOG_DEBUG_CTX(*ActorSystem, "[Write async]",
                {"file", FileName},
                {"blobId", BlobId},
                {"bytes", Blob.Size()},
                {"offset", (CreateFile ? 0 : GetFileLength(FileName))});

            auto resp = MakeHolder<TEvPrivate::TEvWriteFileResponse>();
            resp->Client = Client;
            resp->WaitTime = now - Ts;
            resp->BlobId = BlobId;

            try {
                TFile file;
                if (CreateFile) {
                    file = TFile(FileName, CreateAlways | WrOnly);
                    resp->NewFileHandle = MakeHolder<TFileHandle>(FileName, OpenExisting | RdWr);
                } else {
                    file = TFile::ForAppend(FileName);
                }
                TUnbufferedFileOutput fout(file);
                Blob.CopyTo(fout);
            } catch (const yexception& e) {
                YDB_LOG_ERROR_CTX(*ActorSystem, "[Write async] io",
                    {"file", FileName},
                    {"error", e.what()});
                resp->Error = e.what();
            }
            resp->WorkTime = TInstant::Now() - now;

            ActorSystem->Send(Service, resp.Release());
        }
    };

    struct TReadFileOp : public IObjectInQueue {
        TActorId Client;
        TActorId Service;
        TActorSystem* ActorSystem;
        TString FileName;
        ui64 BlobId;
        ui64 Offset;
        ui64 Size;
        THolder<TFileHandle> RemoveFile;
        TInstant Ts = TInstant::Now();

        void Process(void*) override {
            auto now = TInstant::Now();
            YDB_LOG_DEBUG_CTX(*ActorSystem, "[Read async]",
                {"file", FileName},
                {"blobId", BlobId},
                {"offset", Offset},
                {"size", Size},
                {"remove", (bool) RemoveFile});

            auto resp = MakeHolder<TEvPrivate::TEvReadFileResponse>();
            resp->Client = Client;
            resp->WaitTime = now - Ts;
            resp->BlobId = BlobId;

            try {
                resp->Blob.Resize(Size);

                TFile f(FileName, OpenExisting | RdOnly);
                f.Seek(Offset, SeekDir::sSet);

                auto read = f.Read(resp->Blob.Data(), Size);
                YQL_ENSURE(read == Size, "" << read << " != " << Size);
                YQL_ENSURE(resp->Blob.size() == Size);

                if (RemoveFile) {
                    f.Close();
                    RemoveFile.Reset();
#ifdef REMOVE_FILES
                    ::unlink(FileName.c_str());
#endif
                    resp->Removed = true;
                }
            } catch (const yexception& e) {
                YDB_LOG_ERROR_CTX(*ActorSystem, "[Read async]",
                    {"file", FileName},
                    {"blobId", BlobId},
                    {"offset", Offset},
                    {"error", e.what()});
                resp->Error = e.what();
            }
            resp->WorkTime = TInstant::Now() - now;

            ActorSystem->Send(Service, resp.Release());
        }
    };

private:
    struct TFileDesc {
        TTxId TxId;
        TString Description;
        bool RemoveBlobsAfterRead = false;
        ESpillingType SpillingType = ESpillingType::Compute;
        TInstant OpenAt;

        TInstant CloseAt;
        TMaybe<TString> Error;

        struct TBlobDesc {
            ui64 Offset = 0;
            ui64 Size = 0;
            bool Read = false;
        };

        struct TFilePart {
            TString FileName;
            THolder<TFileHandle> FileHandle;

            THashMap<ui64, TBlobDesc> Blobs;

            ui64 WriteBytes = 0;
            ui64 ReadBytes = 0;
            ui64 Size = 0; // also it is an offset for the next blob
            ui64 StoredSize = 0;
            ui64 StoredBlobs = 0;
            bool Opened = false;
            TDuration WorkTime;
            TDuration WaitTime;
            bool Last = true;

            void SubStored(TSpillingCounters::TTypeCounters& tc) const {
                tc.TotalSpaceUsed->Sub(StoredSize);
                tc.StoredBlobs->Sub(StoredBlobs);
                if (Opened) {
                    tc.FileDescriptors->Dec();
                }
            }
        };

        ui64 TotalSize = 0;

        TDuration TotalWorkTime;
        TDuration TotalWaitTime;
        ui64 TotalWriteBytes = 0;
        ui64 TotalReadBytes = 0;

        THashMap<ui64, TFilePart*> Parts;
        TList<TFilePart> PartsList;
        ui32 NextPartListIndex = 0;

        TList<std::pair<TString, THolder<IObjectInQueue>>> Ops;
        bool HasActiveOp = false;
    };

    struct TClosedFileDesc {
        TTxId TxId;
        TString Description;
        bool RemoveBlobsAfterRead;
        TInstant OpenAt;
        TInstant CloseAt;
        TDuration WorkTime;
        TDuration WaitTime;
        ui64 WriteBytes;
        ui64 ReadBytes;
        TMaybe<TString> Error;

        TClosedFileDesc(TFileDesc&& fd)
            : TxId(fd.TxId)
            , Description(std::move(fd.Description))
            , RemoveBlobsAfterRead(fd.RemoveBlobsAfterRead)
            , OpenAt(fd.OpenAt)
            , CloseAt(fd.CloseAt)
            , WorkTime(fd.TotalWorkTime)
            , WaitTime(fd.TotalWaitTime)
            , WriteBytes(fd.TotalWriteBytes)
            , ReadBytes(fd.TotalReadBytes)
            , Error(std::move(fd.Error))
        {}
    };

private:
    static constexpr ui32 MaxStartupRetries = 2;
    static constexpr TDuration StartupRetryDelay = TDuration::Seconds(1);
    static constexpr TDuration DeleteRetryDelay = TDuration::Seconds(1);

    const TFileSpillingServiceConfig Config_;
    const TString Username_ = GetUsername();
    // Root of all spilling directories, either configured or the default one.
    TFsPath SpillingRoot_;
    // Directory of this Spilling Service session inside SpillingRoot_, where the spilling files go.
    TFsPath SessionRoot_;
    TIntrusivePtr<TSpillingCounters> Counters_;

    THolder<IThreadPool> IoThreadPool_;
    TDeque<TString> FilesToDelete_;
    bool Stopping_ = false;
    bool DeleteFilesScheduled_ = false;
    THashMap<TActorId, TFileDesc> Files_;
    TList<const TClosedFileDesc> ClosedFiles_;
    ui64 TotalSize_ = 0;
};

} // anonymous namespace

TFsPath GetDefaultSpillingRoot() {
    return TFsPath{GetSystemTempDir()};
}

IActor* CreateDqLocalFileSpillingActor(TTxId txId, const TString& details, const TActorId& client,
    bool removeBlobsAfterRead, ESpillingType spillingType)
{
    return new TDqLocalFileSpillingActor(txId, details, client, removeBlobsAfterRead, spillingType);
}

IActor* CreateDqLocalFileSpillingService(const TFileSpillingServiceConfig& config, TIntrusivePtr<TSpillingCounters> counters,
    THolder<IThreadPool> ioThreadPool)
{
    return new TDqLocalFileSpillingService(config, counters, std::move(ioThreadPool));
}

} // namespace NYql::NDq
