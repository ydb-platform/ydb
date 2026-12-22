#include "connection.h"

#include "config.h"
#include "local_bypass.h"
#include "dispatcher_impl.h"

#include <yt/yt/core/bus/message_handler.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>
#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/net/local_address.h>
#include <yt/yt/core/net/socket.h>
#include <yt/yt/core/net/dialer.h>

#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/profiling/timing.h>

#include <library/cpp/yt/misc/enum.h>

#include <library/cpp/yt/system/handle_eintr.h>

#include <util/system/error.h>
#include <util/system/guard.h>

#ifdef __linux__
#include <netinet/tcp.h>
#endif

#include <openssl/err.h>
#include <openssl/ssl.h>

#include <cerrno>

namespace NYT::NBus::NTcp {

using namespace NConcurrency;
using namespace NCrypto;
using namespace NFS;
using namespace NNet;
using namespace NYTree;
using namespace NYson;
using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

static constexpr size_t ReadBufferSize = 16_KB;
static constexpr size_t MaxBatchReadSize = 64_KB;
static constexpr auto ReadTimeWarningThreshold = TDuration::MilliSeconds(100);

static constexpr size_t WriteBufferSize = 16_KB;
static constexpr size_t MaxBatchWriteSize = 64_KB;
static constexpr size_t MaxWriteCoalesceSize = 1_KB;
static constexpr auto WriteTimeWarningThreshold = TDuration::MilliSeconds(100);

static constexpr auto HandshakePacketId = TPacketId(1, 0, 0, 0);
static constexpr auto SslAckPacketId = TPacketId(2, 0, 0, 0);

static constexpr i64 PendingOutBytesFlushThreshold = 1_MBs;

////////////////////////////////////////////////////////////////////////////////

struct TServerConnectionReadBufferTag { };
struct TServerConnectionWriteBufferTag { };

struct TClientConnectionReadBufferTag { };
struct TClientConnectionWriteBufferTag { };

////////////////////////////////////////////////////////////////////////////////

bool TConnection::TPacket::MarkEncoded()
{
    auto expected = EPacketState::Queued;
    return State.compare_exchange_strong(expected, EPacketState::Encoded);
}

void TConnection::TPacket::OnCancel(const TError& /*error*/)
{
    auto expected = EPacketState::Queued;
    if (!State.compare_exchange_strong(expected, EPacketState::Canceled)) {
        return;
    }

    Message.Reset();
    if (Connection) {
        Connection->DecrementPendingOut(PacketSize);
    }
}

void TConnection::TPacket::EnableCancel(TConnectionPtr connection)
{
    Connection = std::move(connection);
    if (!Promise.OnCanceled(BIND(&TPacket::OnCancel, MakeWeak(this)))) {
        OnCancel(TError());
    }
}

////////////////////////////////////////////////////////////////////////////////

TConnection::TConnection(
    TBusConfigPtr config,
    EConnectionType connectionType,
    TConnectionId id,
    SOCKET socket,
    EMultiplexingBand multiplexingBand,
    const std::string& endpointDescription,
    const IAttributeDictionary& endpointAttributes,
    const TNetworkAddress& endpointNetworkAddress,
    const std::optional<std::string>& endpointAddress,
    const std::optional<std::string>& unixDomainSocketPath,
    IMessageHandlerPtr handler,
    IPollerPtr poller,
    IPacketTranscoderFactory* packetTranscoderFactory,
    IMemoryUsageTrackerPtr memoryUsageTracker,
    bool rejectConnectionOnMemoryOvercommit)
    : Config_(std::move(config))
    , ConnectionType_(connectionType)
    , Id_(id)
    , EndpointDescription_(endpointDescription)
    , EndpointAttributes_(endpointAttributes.Clone())
    , EndpointNetworkAddress_(endpointNetworkAddress)
    , EndpointAddress_(endpointAddress)
    , UnixDomainSocketPath_(unixDomainSocketPath)
    , Handler_(std::move(handler))
    , Poller_(std::move(poller))
    , Logger(BusLogger()
        .WithTag("ConnectionId", Id_)
        .WithTag("Endpoint", EndpointDescription_))
    , GenerateChecksums_(Config_->GenerateChecksums)
    , Socket_(socket)
    , MultiplexingBand_(multiplexingBand)
    , Decoder_(packetTranscoderFactory->CreateDecoder(Logger, Config_->VerifyChecksums))
    , ReadStallTimeout_(NProfiling::DurationToCpuDuration(Config_->ReadStallTimeout))
    , Encoder_(packetTranscoderFactory->CreateEncoder(Logger))
    , WriteStallTimeout_(NProfiling::DurationToCpuDuration(Config_->WriteStallTimeout))
    , EncryptionMode_(Config_->EncryptionMode)
    , VerificationMode_(Config_->VerificationMode)
    , MemoryUsageTracker_(std::move(memoryUsageTracker))
    , RejectConnectionOnMemoryOvercommit_(rejectConnectionOnMemoryOvercommit)
{ }

TConnection::~TConnection()
{
    Close();
}

void TConnection::Close()
{
    CloseSslSession(ESslState::Closed);

    {
        auto guard = Guard(Lock_);

        if (Error_.IsOK()) {
            Error_ = TError(NBus::EErrorCode::TransportError, "Bus terminated")
                .With(*EndpointAttributes_);
        }

        if (State_ == EState::Open) {
            UpdateConnectionCount(-1);
        }

        UpdateTcpStatistics();

        UnarmPoller();

        CloseSocket();

        State_ = EState::Closed;
        PendingControl_.store(static_cast<ui64>(EPollControl::Offline));
    }

    DiscardOutcomingMessages();
    DiscardUnackedMessages();

    while (!QueuedPackets_.empty()) {
        const auto& packet = QueuedPackets_.front();
        if (packet->Connection) {
            packet->OnCancel(TError());
        } else {
            DecrementPendingOut(packet->PacketSize);
        }
        QueuedPackets_.pop();
    }

    while (!EncodedPackets_.empty()) {
        const auto& packet = EncodedPackets_.front();
        DecrementPendingOut(packet->PacketSize);
        EncodedPackets_.pop();
    }

    EncodedFragments_.clear();

    ILocalMessageHandlerPtr localBypassHandler;
    {
        auto guard = Guard(Lock_);
        FlushStatistics();
        localBypassHandler = LocalBypassHandler_;
    }

    if (localBypassHandler) {
        localBypassHandler->UnsubscribeTerminated(LocalBypassTerminatedCallback_);
    }
}

void TConnection::Start()
{
    YT_TLOG_DEBUG("Starting TCP connection")
        .With("ConnectionType", ConnectionType_)
        .With("EncryptionMode", Config_->EncryptionMode)
        .With("VerificationMode", Config_->VerificationMode);

    // Offline in PendingControl_ prevents retrying events until end of Open().
    YT_VERIFY(Any(static_cast<EPollControl>(PendingControl_.load()) & EPollControl::Offline));

    if (AbortIfNetworkingDisabled()) {
        return;
    }

    if (!Poller_->TryRegister(this)) {
        auto error = TError(NBus::EErrorCode::TransportError, "Cannot register connection pollable");
        Abort(error, NLogging::ELogLevel::Warning);
        return;
    }

    TDispatcher::TImpl::Get()->RegisterConnection(this);

    try {
        InitBuffers();
    } catch (const std::exception& ex) {
        auto error = TError(NBus::EErrorCode::TransportError, "I/O buffers allocation error").With(ex);
        Abort(error, NLogging::ELogLevel::Warning);
        return;
    }

    if (Config_->ConnectionStartDelay) {
        YT_TLOG_WARNING("Delay in opening activation of the test connection")
            .With("Delay", Config_->ConnectionStartDelay);
        TDelayedExecutor::WaitForDuration(Config_->ConnectionStartDelay.value());
    }

    switch (ConnectionType_) {
        case EConnectionType::Client:
            YT_VERIFY(Socket_ == INVALID_SOCKET);
            State_ = EState::Resolving;
            ResolveAddress();
            break;

        case EConnectionType::Server: {
            auto guard = Guard(Lock_);
            YT_VERIFY(Socket_ != INVALID_SOCKET);
            State_ = EState::Opening;
            SetupNetwork(EndpointNetworkAddress_);
            Open(guard);
            break;
        }

        default:
            YT_ABORT();
    }
}

void TConnection::RunPeriodicCheck()
{
    if (State_ != EState::Open) {
        return;
    }

    {
        auto guard = Guard(Lock_);
        FlushStatistics();
    }

    auto now = NProfiling::GetCpuInstant();

    if (LastIncompleteWriteTime_.load(std::memory_order::relaxed) < now - WriteStallTimeout_) {
        UpdateBusCounter(&TBusNetworkBandCounters::StalledWrites, 1);
        Terminate(TError(
            NBus::EErrorCode::TransportError,
            "Socket write stalled")
            .With("timeout", Config_->WriteStallTimeout)
            .With("pending_control", static_cast<EPollControl>(PendingControl_.load())));
        return;
    }

    if (LastIncompleteReadTime_.load(std::memory_order::relaxed) < now - ReadStallTimeout_) {
        UpdateBusCounter(&TBusNetworkBandCounters::StalledReads, 1);
        Terminate(TError(
            NBus::EErrorCode::TransportError,
            "Socket read stalled")
            .With("timeout", Config_->ReadStallTimeout)
            .With("pending_control", static_cast<EPollControl>(PendingControl_.load())));
        return;
    }
}

const NLogging::TLoggingTagList& TConnection::GetLoggingTags() const
{
    return Logger.GetTags();
}

void TConnection::TryEnqueueHandshake()
{
    if (std::exchange(HandshakeEnqueued_, true)) {
        return;
    }

    NProto::THandshake handshake;
    ToProto(handshake.mutable_connection_id(), Id_);
    if (ConnectionType_ == EConnectionType::Client) {
        handshake.set_multiplexing_band(ToProto(MultiplexingBand_.load()));
    }
    handshake.set_encryption_mode(ToProto(EncryptionMode_));
    handshake.set_verification_mode(ToProto(VerificationMode_));

    auto message = MakeHandshakeMessage(handshake);
    auto messageSize = GetByteSize(message);

    EnqueuePacket(
        // COMPAT(babenko)
        EPacketType::Message,
        EPacketFlags::None,
        1,
        HandshakePacketId,
        std::move(message),
        messageSize);

    YT_TLOG_DEBUG("Handshake enqueued");
}

TSharedRefArray TConnection::MakeHandshakeMessage(const NProto::THandshake& handshake)
{
    auto protoSize = handshake.ByteSizeLong();
    auto totalSize = sizeof(HandshakeMessageSignature) + protoSize;

    TSharedRefArrayBuilder builder(1, totalSize);
    auto ref = builder.AllocateAndAdd(totalSize);
    char* ptr = ref.Begin();

    *reinterpret_cast<ui32*>(ptr) = HandshakeMessageSignature;
    ptr += sizeof(ui32);

    SerializeProtoToRef(handshake, TMutableRef(ptr, protoSize));
    ptr += protoSize;

    return builder.Finish();
}

std::optional<NProto::THandshake> TConnection::TryParseHandshakeMessage(const TSharedRefArray& message)
{
    if (message.Size() != 1) {
        YT_TLOG_ERROR("Handshake packet contains invalid number of parts")
            .With("PartCount", message.Size());
        return {};
    }

    const auto& part = message[0];
    if (part.Size() < sizeof(HandshakeMessageSignature)) {
        YT_TLOG_ERROR("Handshake packet size is too small")
            .With("Size", part.Size());
        return {};
    }

    auto signature = *reinterpret_cast<const ui32*>(part.Begin());
    if (signature != HandshakeMessageSignature) {
        YT_TLOG_ERROR("Invalid handshake packet signature")
            .WithFormat("Expected", "%x", HandshakeMessageSignature)
            .WithFormat("Actual", "%x", signature);
        return {};
    }

    NProto::THandshake handshake;
    if (!TryDeserializeProto(&handshake, part.Slice(sizeof(HandshakeMessageSignature), part.Size()))) {
        YT_TLOG_ERROR("Error deserializing handshake packet");
        return {};
    }

    return handshake;
}

void TConnection::UpdateConnectionCount(int delta)
{
    switch (ConnectionType_) {
        case EConnectionType::Client:
            UpdateBusCounter(&TBusNetworkBandCounters::ClientConnections, delta);
            break;

        case EConnectionType::Server:
            UpdateBusCounter(&TBusNetworkBandCounters::ServerConnections, delta);
            break;

        default:
            YT_ABORT();
    }
}

void TConnection::IncrementPendingOut(i64 packetSize)
{
    UpdateBusCounter(&TBusNetworkBandCounters::PendingOutPackets, +1);
    if (UpdateBusCounter(&TBusNetworkBandCounters::PendingOutBytes, packetSize) > PendingOutBytesFlushThreshold) {
        FlushBusStatistics();
    }
}

void TConnection::DecrementPendingOut(i64 packetSize)
{
    UpdateBusCounter(&TBusNetworkBandCounters::PendingOutPackets, -1);
    UpdateBusCounter(&TBusNetworkBandCounters::PendingOutBytes, -packetSize);
}

TConnectionId TConnection::GetId() const
{
    return Id_;
}

void TConnection::Open(TGuard<TSpinLock>& guard)
{
    State_ = EState::Open;

    YT_TLOG_DEBUG("TCP connection has been established")
        .With("LocalPort", GetSocketPort());

    if (LastIncompleteWriteTime_ != std::numeric_limits<NProfiling::TCpuInstant>::max()) {
        // Rewind stall detection if already armed by pending send
        LastIncompleteWriteTime_ = NProfiling::GetCpuInstant();
    }

    UpdateConnectionCount(+1);
    FlushStatistics();

    // Go online and start event processing.
    auto previousPendingControl = static_cast<EPollControl>(PendingControl_.fetch_and(~static_cast<ui64>(EPollControl::Offline)));

    ArmPoller();

    guard.Release();

    // Something might be pending already, for example Terminate.
    if (Any(previousPendingControl & ~EPollControl::Offline)) {
        YT_TLOG_TRACE("Retrying event processing for Open")
            .With("PendingControl", previousPendingControl);
        Poller_->Retry(this);
    }
}

void TConnection::ResolveAddress()
{
    if (UnixDomainSocketPath_) {
        if (!IsLocalBusTransportEnabled()) {
            Abort(TError(NBus::EErrorCode::TransportError, "Local bus transport is not available"));
            return;
        }

        NetworkName_ = LocalNetworkName;
        EndpointHostName_ = NNet::GetLocalHostName();

        // NB(gritukan): Unix domain socket path cannot be longer than 108 symbols, so let's try to shorten it.
        OnAddressResolved(
            TNetworkAddress::CreateUnixDomainSocketAddress(GetShortestPath(*UnixDomainSocketPath_)));
    } else {
        TStringBuf hostName;
        try {
            ParseServiceAddress(*EndpointAddress_, &hostName, &Port_);
        } catch (const std::exception& ex) {
            Abort(TError(ex).SetCode(NBus::EErrorCode::TransportError));
            return;
        }

        EndpointHostName_ = hostName;

        TAddressResolver::Get()->Resolve(std::string(hostName)).Subscribe(
            BIND(&TConnection::OnAddressResolveFinished, MakeStrong(this))
                .Via(Poller_->GetInvoker()));
    }
}

void TConnection::OnAddressResolveFinished(const TErrorOr<TNetworkAddress>& result)
{
    if (!result.IsOK()) {
        Abort(result);
        return;
    }

    TNetworkAddress address(result.Value(), Port_);
    YT_TLOG_DEBUG("Connection network address resolved")
        .With("Address", address)
        .With("NetworkName", NetworkName_);

    OnAddressResolved(address);
}

void TConnection::OnAddressResolved(const TNetworkAddress& address)
{
    State_ = EState::Opening;

    SetupNetwork(address);

    if (Config_->EnableLocalBypass) {
        if (auto localHandler = TDispatcher::TImpl::Get()->FindLocalBypassMessageHandler(address)) {
            InitLocalBypass(std::move(localHandler), address);
            return;
        }
    }

    ConnectSocket(address);
}

void TConnection::SetupNetwork(const TNetworkAddress& address)
{
    NetworkName_ = TDispatcher::TImpl::Get()->GetNetworkNameForAddress(address);
    NetworkCounters_ = TDispatcher::TImpl::Get()->GetCounters(NetworkName_, IsEncrypted());

    // Suppress checksum generation for local traffic.
    if (NetworkName_ == LocalNetworkName) {
        GenerateChecksums_ = false;
    }
}

void TConnection::Abort(const TError& error, NLogging::ELogLevel logLevel)
{
    AbortSslSession();

    // Fast path.
    if (State_ == EState::Aborted || State_ == EState::Closed) {
        return;
    }

    // Construct a detailed error.
    YT_VERIFY(!error.IsOK());
    auto detailedError = error.With(*EndpointAttributes_);
    if (PeerAttributes_) {
        detailedError.Add(*PeerAttributes_);
    }

    {
        auto guard = Guard(Lock_);

        if (State_ == EState::Aborted || State_ == EState::Closed) {
            return;
        }

        UnarmPoller();

        if (State_ == EState::Open) {
            UpdateConnectionCount(-1);
        }

        State_ = EState::Aborted;
        Error_ = detailedError;

        // Prevent starting new OnSocketRead/OnSocketWrite and Retry.
        // Already running will continue, Unregister will drain them.
        PendingControl_.fetch_or(static_cast<ui64>(EPollControl::Shutdown));
    }

    YT_TLOG_EVENT(Logger, logLevel, "Connection aborted")
        .With(detailedError);

    // OnShutdown() will be called after draining events from thread pools.
    YT_UNUSED_FUTURE(Poller_->Unregister(this));

    ReadyPromise_.TrySet(detailedError);
}

bool TConnection::AbortIfNetworkingDisabled()
{
    if (!TDispatcher::Get()->IsNetworkingDisabled()) {
        return false;
    }

    YT_TLOG_DEBUG("Aborting connection since networking is disabled");

    Abort(TError(NBus::EErrorCode::TransportError, "Networking is disabled"));
    return true;
}

void TConnection::InitBuffers()
{
    ReadBuffer_ = TMemoryTrackedBlob::Build(
        MemoryUsageTracker_,
        ConnectionType_ == EConnectionType::Server
            ? GetRefCountedTypeCookie<TServerConnectionReadBufferTag>()
            : GetRefCountedTypeCookie<TClientConnectionReadBufferTag>());

    if (RejectConnectionOnMemoryOvercommit_) {
        ReadBuffer_
            .TryResize(
                ReadBufferSize,
                /*initializeStorage*/ false)
            .ThrowOnError();
    } else {
        ReadBuffer_.Resize(
            ReadBufferSize,
            /*initializeStorage*/ false);
    }

    auto trackedBlob = TMemoryTrackedBlob::Build(
        MemoryUsageTracker_,
        ConnectionType_ == EConnectionType::Server
            ? GetRefCountedTypeCookie<TServerConnectionWriteBufferTag>()
            : GetRefCountedTypeCookie<TClientConnectionWriteBufferTag>());

    if (RejectConnectionOnMemoryOvercommit_) {
        trackedBlob
            .TryReserve(WriteBufferSize)
            .ThrowOnError();
    } else {
        trackedBlob.Reserve(WriteBufferSize);
    }

    WriteBuffers_.push_back(std::move(trackedBlob));
}

int TConnection::GetSocketPort()
{
    TNetworkAddress address;
    auto* sockAddr = address.GetSockAddr();
    socklen_t sockAddrLen = address.GetLength();
    int result = getsockname(Socket_, sockAddr, &sockAddrLen);
    if (result < 0) {
        return -1;
    }

    switch (sockAddr->sa_family) {
        case AF_INET:
            return ntohs(reinterpret_cast<sockaddr_in*>(sockAddr)->sin_port);

        case AF_INET6:
            return ntohs(reinterpret_cast<sockaddr_in6*>(sockAddr)->sin6_port);

        default:
            return -1;
    }
}

void TConnection::InitLocalBypass(
    ILocalMessageHandlerPtr localBypassHandler,
    const NNet::TNetworkAddress& address)
{
    {
        auto guard = Guard(Lock_);

        if (State_ != EState::Opening) {
            return;
        }

        State_ = EState::Open;

        LocalBypassHandler_ = std::move(localBypassHandler);

        LocalBypassReplyBus_ = CreateLocalBypassReplyBus(
            address,
            LocalBypassHandler_,
            Handler_);

        LocalBypassTerminatedCallback_ = BIND(&TConnection::OnLocalBypassHandlerTerminated, MakeWeak(this));
        LocalBypassHandler_->SubscribeTerminated(LocalBypassTerminatedCallback_);

        UpdateConnectionCount(+1);

        LocalBypassActive_.store(true, std::memory_order::release);

        YT_TLOG_DEBUG("Local bypass activated");
    }

    ReadyPromise_.TrySet();

    FlushQueuedMessagesToLocalBypass();
}

void TConnection::OnLocalBypassHandlerTerminated(const TError& error)
{
    Abort(error);
}

void TConnection::FlushQueuedMessagesToLocalBypass()
{
    QueuedMessages_.DequeueAll(
        /*reverse*/ true,
        [&] (auto& queuedMessage) {
            // Log first to avoid producing weird traces.
            YT_TLOG_DEBUG("Queued message sent via local bypass")
                .With("PacketId", queuedMessage.PacketId)
                .With("RequestId", queuedMessage.RequestId);
            LocalBypassHandler_->HandleMessage(std::move(queuedMessage.Message), LocalBypassReplyBus_, nullptr, queuedMessage.PacketId);

            if (queuedMessage.Promise) {
                queuedMessage.Promise.TrySet();
            }
        });
}

void TConnection::ConnectSocket(const TNetworkAddress& address)
{
    auto dialer = CreateAsyncDialer(
        Config_,
        Poller_,
        Logger);
    DialerSession_ = dialer->CreateSession(
        address,
        BIND(&TConnection::OnDialerFinished, MakeWeak(this)));
    DialerSession_->Dial();
}

void TConnection::OnDialerFinished(const TErrorOr<TFileDescriptor>& fdOrError)
{
    YT_TLOG_DEBUG("Dialer finished");

    DialerSession_.Reset();

    if (!fdOrError.IsOK()) {
        Abort(TError(
            NBus::EErrorCode::TransportError,
            "Error connecting to %v",
            EndpointDescription_)
            .With(fdOrError));
        return;
    }

    {
        auto guard = Guard(Lock_);

        if (State_ != EState::Opening) {
            return;
        }

        Socket_ = fdOrError.Value();

        auto tosLevel = TosLevel_.load();
        if (tosLevel != DefaultTosLevel) {
            try {
                InitSocketTosLevel(tosLevel);
            } catch (const TErrorException& ex) {
                guard.Release();
                Abort(ex.Error());
                return;
            }
        }

        Open(guard);
    }
}

const std::string& TConnection::GetEndpointDescription() const
{
    return EndpointDescription_;
}

const IAttributeDictionary& TConnection::GetEndpointAttributes() const
{
    return *EndpointAttributes_;
}

const std::string& TConnection::GetEndpointAddress() const
{
    if (EndpointAddress_) {
        return *EndpointAddress_;
    } else {
        static const std::string EmptyAddress;
        return EmptyAddress;
    }
}

const TNetworkAddress& TConnection::GetEndpointNetworkAddress() const
{
    return EndpointNetworkAddress_;
}

bool TConnection::IsEndpointLocal() const
{
    return false;
}

bool TConnection::IsEncrypted() const
{
    return SslState_ != ESslState::None;
}

TBusNetworkStatistics TConnection::GetNetworkStatistics() const
{
    if (auto networkCounters = NetworkCounters_.AcquireHazard()) {
        return networkCounters->ToStatistics();
    } else {
        return {};
    }
}

TBusNetworkStatistics TConnection::GetBusStatistics() const
{
    return BusCounters_.ToStatistics();
}

TFuture<void> TConnection::GetReadyFuture() const
{
    return ReadyPromise_.ToFuture();
}

TFuture<void> TConnection::Send(TSharedRefArray message, const TSendOptions& options)
{
    if (TDispatcher::Get()->IsNetworkingDisabled()) {
        return MakeFuture(TError(NBus::EErrorCode::TransportError, "Networking is disabled"));
    }

    if (message.Size() > MaxMessagePartCount) {
        return MakeFuture<void>(TError(
            NRpc::EErrorCode::TransportError,
            "Message exceeds part count limit: %v > %v",
            message.Size(),
            MaxMessagePartCount));
    }

    for (size_t index = 0; index < message.Size(); ++index) {
        const auto& part = message[index];
        if (part.Size() > MaxMessagePartSize) {
            return MakeFuture<void>(TError(
                NRpc::EErrorCode::TransportError,
                "Message part %v exceeds size limit: %v > %v",
                index,
                part.Size(),
                MaxMessagePartSize));
        }
    }

    // Fast path for bypass.
    if (LocalBypassActive_.load(std::memory_order::acquire)) {
        return SendViaLocalBypass(std::move(message), options);
    }

    // Slow path.
    return SendViaSocket(std::move(message), options);
}

void TConnection::SetTosLevel(TTosLevel tosLevel)
{
    if (TosLevel_.load() == tosLevel) {
        return;
    }

    {
        auto guard = Guard(Lock_);
        if (Socket_ != INVALID_SOCKET) {
            try {
                InitSocketTosLevel(tosLevel);
            } catch (const TErrorException& ex) {
                guard.Release();
                Terminate(ex.Error());
                return;
            }
        }

        TosLevel_.store(tosLevel);
    }
}

void TConnection::Terminate(const TError& error)
{
    // Construct a detailed error.
    YT_VERIFY(!error.IsOK());
    auto detailedError = error.With(*EndpointAttributes_);
    if (PeerAttributes_) {
        detailedError.Add(*PeerAttributes_);
    }

    auto guard = Guard(Lock_);

    if (!Error_.IsOK() ||
        State_ == EState::Aborted ||
        State_ == EState::Closed)
    {
        YT_TLOG_DEBUG("Connection is already terminated, termination request ignored")
            .With("State", State_.load())
            .With("PendingControl", static_cast<EPollControl>(PendingControl_.load()))
            .With("PendingOutPayloadBytes", PendingOutPayloadBytes_.load());
        return;
    }

    YT_TLOG_DEBUG("Sending termination request");

    // Save error for OnTerminate().
    Error_ = detailedError;

    // Arm calling OnTerminate() from OnEvent().
    auto previousPendingControl = static_cast<EPollControl>(PendingControl_.fetch_or(static_cast<ui64>(EPollControl::Terminate)));

    guard.Release();

    // To recover from bogus state always retry processing unless socket is offline
    if (None(previousPendingControl & EPollControl::Offline)) {
        YT_TLOG_TRACE("Retrying event processing for Terminate")
            .With("PendingControl", previousPendingControl);
        Poller_->Retry(this);
    }
}

void TConnection::SubscribeTerminated(const TCallback<void(const TError&)>& callback)
{
    Terminated_.Subscribe(callback);
}

void TConnection::UnsubscribeTerminated(const TCallback<void(const TError&)>& callback)
{
    Terminated_.Unsubscribe(callback);
}

void TConnection::OnEvent(EPollControl control)
{
    EPollControl action;
    {
        auto rawPendingControl = PendingControl_.load(std::memory_order::acquire);
        while (true) {
            auto pendingControl = static_cast<EPollControl>(rawPendingControl);
            // New events could come while previous handler is still running.
            if (Any(pendingControl & (EPollControl::Running | EPollControl::Shutdown))) {
                if (!PendingControl_.compare_exchange_weak(rawPendingControl, static_cast<ui64>(pendingControl | control))) {
                    continue;
                }
                // CAS succeeded, bail out.
                YT_TLOG_TRACE("Event handler is already running")
                    .With("PendingControl", pendingControl);
                return;
            }

            action = pendingControl | control;

            // Clear Read/Write before operation. Consequent event will raise it
            // back and retry handling. OnSocketRead() always consumes all backlog
            // or aborts connection if something went wrong, otherwise if something
            // left then handling should raise Read in PendingControl_ back.
            if (!PendingControl_.compare_exchange_weak(rawPendingControl, static_cast<ui64>(EPollControl::Running))) {
                continue;
            }

            // CAS succeeded, bail out.
            break;
        }
    }

    // OnEvent should never be called for an offline socket.
    YT_VERIFY(None(action & EPollControl::Offline));

    if (AbortIfNetworkingDisabled()) {
        return;
    }

    if (Any(action & EPollControl::Terminate)) {
        OnTerminate();
        // Leave Running flag set in PendingControl_ to drain further events and
        // prevent Retry which could race with Unregister()/OnShutdown().
        return;
    }

    YT_TLOG_TRACE("Event processing started");

    // Update execution pool if needed.
    if (auto multiplexingBand = MultiplexingBand_.load();
        multiplexingBand != ActualMultiplexingBand_ ||
        NeedResetInvoker_.exchange(false))
    {
        Poller_->SetExecutionPool(this, FormatEnum(multiplexingBand));
        ActualMultiplexingBand_ = multiplexingBand;
    }

    // Proceed with pending ssl handshake prior to reads or writes.
    if (PendingSslHandshake_) {
        PendingSslHandshake_ = DoSslHandshake();
    }

    // NB: Try to read from the socket before writing into it to avoid
    // getting SIGPIPE when the other party closes the connection.
    if (Any(action & EPollControl::Read)) {
        OnSocketRead();
    }

    if (State_ == EState::Open) {
        if (ConnectionType_ == EConnectionType::Client) {
            // Client initiates a handshake.
            TryEnqueueHandshake();
        }

        // We should not process messages unless all handshakes have been performed.
        bool sslHandshakeImminent = EstablishSslSession_ && SslState_ == ESslState::None;
        if (HandshakeReceived_ && !sslHandshakeImminent) {
            ProcessQueuedMessages();
        }

        OnSocketWrite();
    }

    YT_TLOG_TRACE("Event processing finished")
        .With("HasUnsentData", HasUnsentData());

    FlushBusStatistics();

    // Finally, clear Running flag and recheck new pending events.
    //
    // Looping here around one pollable could cause starvation for others and
    // increase latency for events already picked by this thread. So, put it
    // away into retry queue without waking other threads. This or any other
    // thread will handle it on next iteration after handling picked events.
    //
    // Do not retry processing if socket is already started shutdown sequence.
    // Retry request could be picked by thread which already passed draining.
    {
        auto previousPendingControl = static_cast<EPollControl>(PendingControl_.fetch_and(~static_cast<ui64>(EPollControl::Running)));
        YT_ASSERT(Any(previousPendingControl & EPollControl::Running));
        if (Any(previousPendingControl & ~EPollControl::Running) && None(previousPendingControl & EPollControl::Shutdown)) {
            YT_TLOG_TRACE("Retrying event processing for OnEvent")
                .With("PendingControl", previousPendingControl);
            Poller_->Retry(this);
        }
    }
}

void TConnection::OnShutdown()
{
    // Perform the initial cleanup (the final one will be in dtor).
    Close();

    auto guard = Guard(Lock_);
    auto error = Error_;
    guard.Release();

    YT_TLOG_DEBUG("Connection terminated")
        .With(error);

    Terminated_.Fire(error);
}

void TConnection::ResetInvoker()
{
    NeedResetInvoker_ = true;
}

void TConnection::OnSocketRead()
{
    YT_TLOG_TRACE("Started serving read request");

    bool readOnlySslAckPacket = RemainingSslAckPacketBytes_ > 0;

    size_t bytesReadTotal = 0;
    while (true) {
        // Check if the decoder is expecting a chunk of large enough size.
        auto decoderChunk = Decoder_->GetFragment();
        size_t decoderChunkSize = decoderChunk.Size();

        if (decoderChunkSize >= ReadBufferSize) {
            // Read directly into the decoder buffer.
            size_t bytesToRead = std::min(decoderChunkSize, MaxBatchReadSize);

            if (RemainingSslAckPacketBytes_ > 0) {
                bytesToRead = std::min(bytesToRead, RemainingSslAckPacketBytes_);
            }

            YT_TLOG_TRACE("Reading from socket into decoder")
                .With("BytesToRead", bytesToRead);

            size_t bytesRead;
            if (!ReadSocket(decoderChunk.Begin(), bytesToRead, &bytesRead)) {
                break;
            }

            bytesReadTotal += bytesRead;

            if (RemainingSslAckPacketBytes_ > 0) {
                RemainingSslAckPacketBytes_ -= bytesRead;
            }

            if (!AdvanceDecoder(bytesRead)) {
                return;
            }
        } else {
            // Read a chunk into the read buffer.
            size_t bytesToRead = ReadBuffer_.Size();

            if (RemainingSslAckPacketBytes_ > 0) {
                bytesToRead = std::min(bytesToRead, RemainingSslAckPacketBytes_);
            }

            YT_TLOG_TRACE("Reading from socket into buffer")
                .With("BytesToRead", bytesToRead);

            size_t bytesRead;
            if (!ReadSocket(ReadBuffer_.Begin(), bytesToRead, &bytesRead)) {
                break;
            }

            bytesReadTotal += bytesRead;

            if (RemainingSslAckPacketBytes_ > 0) {
                RemainingSslAckPacketBytes_ -= bytesRead;
            }

            // Feed the read buffer to the decoder.
            const char* recvBegin = ReadBuffer_.Begin();
            size_t recvRemaining = bytesRead;
            while (recvRemaining != 0) {
                decoderChunk = Decoder_->GetFragment();
                decoderChunkSize = decoderChunk.Size();
                size_t bytesToCopy = std::min(recvRemaining, decoderChunkSize);
                YT_TLOG_TRACE("Feeding buffer into decoder")
                    .With("DecoderNeededBytes", decoderChunkSize)
                    .With("RemainingBufferBytes", recvRemaining)
                    .With("BytesToCopy", bytesToCopy);
                std::copy(recvBegin, recvBegin + bytesToCopy, decoderChunk.Begin());
                if (!AdvanceDecoder(bytesToCopy)) {
                    return;
                }
                recvBegin += bytesToCopy;
                recvRemaining -= bytesToCopy;
            }
            YT_TLOG_TRACE("Buffer exhausted");
        }

        if (readOnlySslAckPacket && RemainingSslAckPacketBytes_ == 0) {
            break;
        }
    }

    // TCP_QUICKACK is a one-shot option that the kernel clears after each ACK,
    // so it suffices to re-arm it once per read batch rather than per chunk.
    if (bytesReadTotal > 0 && Config_->EnableQuickAck) {
        Y_UNUSED(TrySetSocketEnableQuickAck(Socket_));
    }

    LastIncompleteReadTime_ = HasUnreadData()
        ? NProfiling::GetCpuInstant()
        : std::numeric_limits<NProfiling::TCpuInstant>::max();

    YT_TLOG_TRACE("Finished serving read request")
        .With("BytesReadTotal", bytesReadTotal);
}

bool TConnection::HasUnreadData() const
{
    return Decoder_->IsInProgress() || !UnackedPackets_.empty();
}

ssize_t TConnection::DoReadSocket(char* buffer, size_t size)
{
    switch (SslState_) {
        case ESslState::None:
            return HandleEintr(recv, Socket_, buffer, size, 0);
        case ESslState::Established: {
            auto result = SSL_read(Ssl_.get(), buffer, size);
            if (PendingSslHandshake_ && result > 0) {
                PendingSslHandshake_ = DoSslHandshake();
            }
            return result;
        }
        default:
            break;
    }

    return 0;
}

bool TConnection::ReadSocket(char* buffer, size_t size, size_t* bytesRead)
{
    NProfiling::TWallTimer timer;
    auto result = DoReadSocket(buffer, size);
    auto elapsed = timer.GetElapsedTime();
    if (elapsed > ReadTimeWarningThreshold) {
        YT_TLOG_DEBUG("Socket read took too long")
            .With("Elapsed", elapsed);
    }

    if (!CheckReadError(result)) {
        *bytesRead = 0;
        return false;
    }

    *bytesRead = static_cast<size_t>(result);
    UpdateBusCounter(&TBusNetworkBandCounters::InBytes, result);

    YT_TLOG_TRACE("Socket read")
        .With("BytesRead", *bytesRead);

    return true;
}

bool TConnection::CheckTcpReadError(ssize_t result)
{
    if (result == 0) {
        Abort(TError(NBus::EErrorCode::TransportError, "Socket was closed"));
        return false;
    }

    if (result < 0) {
        int error = LastSystemError();
        if (IsSocketError(error)) {
            UpdateBusCounter(&TBusNetworkBandCounters::ReadErrors, 1);
            Abort(TError(NBus::EErrorCode::TransportError, "Socket read error")
                .With(TError::FromSystem(error)));
        }
        return false;
    }

    return true;
}

bool TConnection::CheckReadError(ssize_t result)
{
    if (SslState_ == ESslState::None) {
        return CheckTcpReadError(result);
    }

    return CheckSslReadError(result);
}

bool TConnection::AdvanceDecoder(size_t size)
{
    if (!Decoder_->Advance(size)) {
        UpdateBusCounter(&TBusNetworkBandCounters::DecoderErrors, 1);
        Abort(TError(NBus::EErrorCode::TransportError, "Error decoding incoming packet"));
        return false;
    }

    if (Config_->PacketDecoderDelay) {
        YT_TLOG_WARNING("Test delay in tcp connection packet decoder")
            .With("Delay", Config_->PacketDecoderDelay);
        TDelayedExecutor::WaitForDuration(Config_->PacketDecoderDelay.value());
    }

    if (Decoder_->IsFinished()) {
        bool result = OnPacketReceived();
        Decoder_->Restart();
        return result;
    }

    return true;
}

bool TConnection::OnPacketReceived() noexcept
{
    bool packetIsHandshake = Decoder_->GetPacketId() == HandshakePacketId;
    if (HandshakeReceived_) {
        YT_VERIFY(!packetIsHandshake, "Only the first packet can be a handshake");
    } else if (!packetIsHandshake) {
        if (EncryptionMode_ == EEncryptionMode::Required) {
            Abort(TError(NBus::EErrorCode::TransportError, "Failed to negotiate TLS/SSL encryption")
                .With("mode", EncryptionMode_)
                .With("packet_id", Decoder_->GetPacketId())
                .With("packet_type", Decoder_->GetPacketType()));
            return false;
        }
        // COMPAT(dann239): Java client apparently doesn't send handshakes, so let's
        // consider the handshake performed if the client opens up with something else.
        YT_VERIFY(ConnectionType_ == EConnectionType::Server);
        HandshakeReceived_ = true;
    }

    UpdateBusCounter(&TBusNetworkBandCounters::InPackets, 1);
    switch (Decoder_->GetPacketType()) {
        case EPacketType::Ack:
            return OnAckPacketReceived();
        case EPacketType::SslAck:
            return OnSslAckPacketReceived();
        case EPacketType::Message:
            return OnMessagePacketReceived();
        default:
            YT_TLOG_ERROR("Packet of unknown type received, ignored")
                .With("PacketId", Decoder_->GetPacketId())
                .With("PacketType", Decoder_->GetPacketType());
            return true;
    }
}

bool TConnection::OnAckPacketReceived()
{
    if (UnackedPackets_.empty()) {
        Abort(TError(NBus::EErrorCode::TransportError, "Unexpected ack received"));
        return false;
    }

    auto& unackedMessage = UnackedPackets_.front();

    if (Decoder_->GetPacketId() != unackedMessage->PacketId) {
        Abort(TError(
            NBus::EErrorCode::TransportError,
            "Ack for invalid packet ID received: expected %v, found %v",
            unackedMessage->PacketId,
            Decoder_->GetPacketId()));
        return false;
    }

    YT_TLOG_DEBUG("Ack received")
        .With("PacketId", Decoder_->GetPacketId());

    if (unackedMessage->Promise) {
        unackedMessage->Promise.TrySet(TError());
    }

    UnackedPackets_.pop();

    return true;
}

bool TConnection::OnMessagePacketReceived()
{
    // COMPAT(babenko)
    if (Decoder_->GetPacketId() == HandshakePacketId) {
        return OnHandshakePacketReceived();
    }

    YT_TLOG_DEBUG("Incoming message received")
        .With("PacketId", Decoder_->GetPacketId())
        .With("PacketSize", Decoder_->GetPacketSize())
        .With("PacketFlags", Decoder_->GetPacketFlags());

    if (Any(Decoder_->GetPacketFlags() & EPacketFlags::RequestAcknowledgement)) {
        EnqueuePacket(EPacketType::Ack, EPacketFlags::None, 0, Decoder_->GetPacketId());
    }

    auto message = Decoder_->GrabMessage();
    Handler_->HandleMessage(std::move(message), this, nullptr, Decoder_->GetPacketId());

    return true;
}

bool TConnection::OnHandshakePacketReceived()
{
    YT_TLOG_DEBUG("Handshake received");

    auto optionalHandshake = TryParseHandshakeMessage(Decoder_->GrabMessage());
    if (!optionalHandshake) {
        return false;
    }

    const auto& handshake = *optionalHandshake;
    auto optionalMultiplexingBand = handshake.has_multiplexing_band()
        ? std::make_optional(FromProto<EMultiplexingBand>(handshake.multiplexing_band()))
        : std::nullopt;

    PeerAttributes_ = ConvertToAttributes(BuildYsonStringFluently()
            .BeginMap()
                .Item("peer_connection_id").Value(FromProto<TConnectionId>(handshake.connection_id()))
                .Item("peer_encryption_mode").Value(FromProto<EEncryptionMode>(handshake.encryption_mode()))
                .Item("peer_verification_mode").Value(FromProto<EVerificationMode>(handshake.verification_mode()))
            .EndMap());

    YT_TLOG_DEBUG("Handshake received")
        .With("PeerConnectionId", PeerAttributes_->Get<std::string>("peer_connection_id"))
        .With("PeerEncryptionMode", PeerAttributes_->Get<std::string>("peer_encryption_mode"))
        .With("PeerVerificationMode", PeerAttributes_->Get<std::string>("peer_verification_mode"))
        .With("MultiplexingBand", optionalMultiplexingBand);

    if (ConnectionType_ == EConnectionType::Server && optionalMultiplexingBand) {
        auto guard = Guard(Lock_);
        UpdateConnectionCount(-1);
        MultiplexingBand_.store(*optionalMultiplexingBand);
        UpdateConnectionCount(+1);
    }

    HandshakeReceived_ = true;

    if (ConnectionType_ == EConnectionType::Server) {
        // Server responds to client's handshake.
        TryEnqueueHandshake();
    }

    auto otherEncryptionMode = handshake.has_encryption_mode() ? FromProto<EEncryptionMode>(handshake.encryption_mode()) : EEncryptionMode::Disabled;

    if (EncryptionMode_ == EEncryptionMode::Required || otherEncryptionMode == EEncryptionMode::Required) {
        if (EncryptionMode_ == EEncryptionMode::Disabled || otherEncryptionMode == EEncryptionMode::Disabled) {
            if (ConnectionType_ == EConnectionType::Server) {
                // Send handshake response before abort to let client deduce reason.
                OnSocketWrite();
            }
            Abort(TError(NBus::EErrorCode::SslError, "TLS/SSL client/server encryption mode compatibility error")
                .With("mode", EncryptionMode_)
                .With("other_mode", otherEncryptionMode));
        } else {
            if (ConnectionType_ == EConnectionType::Client &&
                handshake.has_verification_mode() &&
                FromProto<EVerificationMode>(handshake.verification_mode()) != EVerificationMode::None &&
                !Config_->CertificateChain)
            {
                // Fail connection earlier to avoid wasting time on TLS handshake.
                Abort(TError(NBus::EErrorCode::SslError, "Server requested TLS/SSL client certificate for connection"));
                return true;
            }

            EstablishSslSession_ = true;
            // Expect ssl ack from the other side.
            RemainingSslAckPacketBytes_ = GetSslAckPacketSize();
            if (ConnectionType_ == EConnectionType::Client) {
                // Client initiates ssl ack.
                TryEnqueueSslAck();
            }

            // ReadyPromise_ is set either after successful establishment of ssl session or in Abort().
        }
    } else {
        ReadyPromise_.TrySet();
    }

    return true;
}

TFuture<void> TConnection::SendViaSocket(TSharedRefArray message, const TSendOptions& options)
{
    TQueuedMessage queuedMessage(std::move(message), options);
    auto promise = queuedMessage.Promise;
    auto pendingOutPayloadBytes = PendingOutPayloadBytes_.fetch_add(queuedMessage.PayloadSize);

    // Log first to avoid producing weird traces.
    YT_TLOG_DEBUG("Outcoming message enqueued")
        .With("PacketId", queuedMessage.PacketId)
        .With("RequestId", queuedMessage.RequestId)
        .With("PayloadSize", queuedMessage.PayloadSize)
        .With("PendingOutPayloadBytes", pendingOutPayloadBytes)
        .With("MultiplexingBand", MultiplexingBand_.load(std::memory_order::relaxed));

    if (LastIncompleteWriteTime_ == std::numeric_limits<NProfiling::TCpuInstant>::max()) {
        // Arm stall detection.
        LastIncompleteWriteTime_ = NProfiling::GetCpuInstant();
    }

    QueuedMessages_.Enqueue(std::move(queuedMessage));

    // Wake up the event processing if needed.
    {
        auto previousPendingControl = static_cast<EPollControl>(PendingControl_.fetch_or(static_cast<ui64>(EPollControl::Write)));
        if (None(previousPendingControl)) {
            YT_TLOG_TRACE("Retrying event processing for Send");
            Poller_->Retry(this);
        }
    }

    // Double-check the state not to leave any dangling outcoming messages.
    if (State_.load() == EState::Closed) {
        DiscardOutcomingMessages();
    }

    // Another double-check to prevent a race with bypass activation.
    if (LocalBypassActive_.load(std::memory_order::acquire)) {
        FlushQueuedMessagesToLocalBypass();
    }

    return promise;
}

TFuture<void> TConnection::SendViaLocalBypass(TSharedRefArray message, const TSendOptions& options)
{
    // No real TCP packet in local bypass, so PacketId is empty.
    YT_TLOG_DEBUG("Outcoming message sent via local bypass")
        .With("RequestId", options.RequestId);

    LocalBypassHandler_->HandleMessage(std::move(message), LocalBypassReplyBus_);

    // No delivery tracking for local bypass.
    return OKFuture;
}

TConnection::TPacket* TConnection::EnqueuePacket(
    EPacketType type,
    EPacketFlags flags,
    int checksummedPartCount,
    TPacketId packetId,
    TSharedRefArray message,
    size_t payloadSize)
{
    size_t packetSize = Encoder_->GetPacketSize(type, message, payloadSize);
    auto packetHolder = New<TPacket>(
        type,
        flags,
        checksummedPartCount,
        packetId,
        std::move(message),
        payloadSize,
        packetSize);
    auto* packet = packetHolder.Get();
    QueuedPackets_.push(std::move(packetHolder));
    IncrementPendingOut(packetSize);
    return packet;
}

void TConnection::OnSocketWrite()
{
    YT_TLOG_TRACE("Started serving write request");

    size_t bytesWrittenTotal = 0;
    int writeAttempts = 0;
    while (true) {
        if (!HasUnsentData()) {
            // Unarm stall detection at end of write
            LastIncompleteWriteTime_ = std::numeric_limits<NProfiling::TCpuInstant>::max();
            break;
        }

        if (!MaybeEncodeFragments()) {
            break;
        }

        size_t bytesWritten;
        ++writeAttempts;
        bool success = WriteFragments(&bytesWritten);
        bytesWrittenTotal += bytesWritten;

        FlushWrittenFragments(bytesWritten);
        FlushWrittenPackets(bytesWritten);

        if (bytesWritten) {
            // Rearm stall detection after progress.
            LastIncompleteWriteTime_ = NProfiling::GetCpuInstant();
        }

        if (!success) {
            break;
        }
    }

    YT_TLOG_TRACE("Finished serving write request")
        .With("BytesWrittenTotal", bytesWrittenTotal)
        .With("WriteAttempts", writeAttempts)
        .With("PendingOutPayloadBytes", PendingOutPayloadBytes_.load());
}

bool TConnection::HasUnsentData() const
{
    return !EncodedFragments_.empty() || !QueuedPackets_.empty() || !EncodedPackets_.empty();
}

ssize_t TConnection::DoWriteFragments(const std::vector<struct iovec>& vec)
{
    if (vec.empty()) {
        return 0;
    }

    switch (SslState_) {
        case ESslState::None:
            return HandleEintr(::writev, Socket_, vec.data(), vec.size());
        case ESslState::Established: {
            YT_ASSERT(vec.size() == 1);
            auto result = SSL_write(Ssl_.get(), vec[0].iov_base, vec[0].iov_len);
            if (PendingSslHandshake_ && result > 0) {
                PendingSslHandshake_ = DoSslHandshake();
            }
            return result;
        }
        default:
            break;
    }

    return 0;
}

bool TConnection::WriteFragments(size_t* bytesWritten)
{
    YT_TLOG_TRACE("Writing fragments")
        .With("EncodedFragments", EncodedFragments_.size());

    auto fragmentIt = EncodedFragments_.begin();
    auto fragmentEnd = EncodedFragments_.end();

    SendVector_.clear();
    size_t bytesAvailable = MaxBatchWriteSize;

    while (fragmentIt != fragmentEnd &&
           std::ssize(SendVector_) < MaxFragmentsPerWrite_ &&
           bytesAvailable > 0)
    {
        const auto& fragment = *fragmentIt;
        size_t size = std::min(fragment.Size(), bytesAvailable);
        struct iovec item;
        item.iov_base = const_cast<char*>(fragment.Begin());
        item.iov_len = size;
        SendVector_.push_back(item);
        EncodedFragments_.move_forward(fragmentIt);
        bytesAvailable -= size;
    }

    auto requestedBytes = MaxBatchWriteSize - bytesAvailable;
    NProfiling::TWallTimer timer;
    auto result = DoWriteFragments(SendVector_);
    auto elapsed = timer.GetElapsedTime();
    if (elapsed > WriteTimeWarningThreshold || (result <= 0 && requestedBytes > 0)) {
        YT_TLOG_DEBUG("Socket write made no progress or took too long")
            .With("Elapsed", elapsed)
            .With("RequestedBytes", requestedBytes)
            .With("Result", result)
            .With("PendingOutPayloadBytes", PendingOutPayloadBytes_.load());
    }

    *bytesWritten = result >= 0 ? static_cast<size_t>(result) : 0;
    bool isOK = CheckWriteError(result);
    if (isOK) {
        UpdateBusCounter(&TBusNetworkBandCounters::OutBytes, *bytesWritten);
        YT_TLOG_TRACE("Socket written")
            .With("BytesWritten", *bytesWritten);
    }
    return isOK;
}

void TConnection::FlushWrittenFragments(size_t bytesWritten)
{
    size_t bytesToFlush = bytesWritten;
    YT_TLOG_TRACE("Flushing fragments")
        .With("BytesWritten", bytesWritten);

    while (bytesToFlush != 0) {
        YT_ASSERT(!EncodedFragments_.empty());
        auto& fragment = EncodedFragments_.front();

        if (fragment.Size() > bytesToFlush) {
            size_t bytesRemaining = fragment.Size() - bytesToFlush;
            YT_TLOG_TRACE("Partial write")
                .With("Size", fragment.Size())
                .With("RemainingSize", bytesRemaining);
            fragment = TRef(fragment.End() - bytesRemaining, bytesRemaining);
            break;
        }

        YT_TLOG_TRACE("Full write")
            .With("Size", fragment.Size());

        bytesToFlush -= fragment.Size();
        EncodedFragments_.pop();
    }
}

void TConnection::FlushWrittenPackets(size_t bytesWritten)
{
    size_t bytesToFlush = bytesWritten;
    YT_TLOG_TRACE("Flushing packets")
        .With("BytesWritten", bytesWritten);

    while (bytesToFlush != 0) {
        YT_ASSERT(!EncodedPacketSizes_.empty());
        auto& packetSize = EncodedPacketSizes_.front();

        if (packetSize > bytesToFlush) {
            size_t bytesRemaining = packetSize - bytesToFlush;
            YT_TLOG_TRACE("Partial write")
                .With("Size", packetSize)
                .With("RemainingSize", bytesRemaining);
            packetSize = bytesRemaining;
            break;
        }

        YT_TLOG_TRACE("Full write")
            .With("Size", packetSize);

        bytesToFlush -= packetSize;
        OnPacketSent();
        EncodedPacketSizes_.pop();
    }
}

bool TConnection::MaybeEncodeFragments()
{
    if (!EncodedFragments_.empty() || QueuedPackets_.empty()) {
        return true;
    }

    // Discard all buffers except for a single one.
    WriteBuffers_.resize(1);
    auto* buffer = &WriteBuffers_.back();
    buffer->Clear();

    size_t encodedSize = 0;
    size_t coalescedSize = 0;

    auto flushCoalesced = [&] {
        if (coalescedSize > 0) {
            EncodedFragments_.push(TRef(buffer->End() - coalescedSize, coalescedSize));
            coalescedSize = 0;
        }
    };

    auto coalesce = [&] (TRef fragment) {
        if (buffer->Size() + fragment.Size() > buffer->Capacity()) {
            // Make sure we never reallocate.
            flushCoalesced();

            auto size = std::max(WriteBufferSize, fragment.Size());

            auto trackedBlob = TMemoryTrackedBlob::Build(
                MemoryUsageTracker_,
                ConnectionType_ == EConnectionType::Server
                    ? GetRefCountedTypeCookie<TServerConnectionWriteBufferTag>()
                    : GetRefCountedTypeCookie<TClientConnectionWriteBufferTag>());
            trackedBlob.Reserve(size);

            WriteBuffers_.push_back(std::move(trackedBlob));
            buffer = &WriteBuffers_.back();
        }

        buffer->Append(fragment);
        coalescedSize += fragment.Size();
    };

    while (std::ssize(EncodedFragments_) < MaxFragmentsPerWrite_ &&
           encodedSize <= MaxBatchWriteSize &&
           !QueuedPackets_.empty())
    {
        auto& queuedPacket = QueuedPackets_.front();
        YT_TLOG_TRACE("Checking packet cancel state")
            .With("PacketId", queuedPacket->PacketId);
        if (!queuedPacket->MarkEncoded()) {
            YT_TLOG_TRACE("Packet was canceled")
                .With("PacketId", queuedPacket->PacketId);
            QueuedPackets_.pop();
            continue;
        }

        // Move the packet from queued to encoded.
        if (Any(queuedPacket->Flags & EPacketFlags::RequestAcknowledgement)) {
            UnackedPackets_.push(queuedPacket);
        }
        EncodedPackets_.push(std::move(queuedPacket));
        QueuedPackets_.pop();

        const auto& packet = EncodedPackets_.back();

        // Encode the packet.
        YT_TLOG_TRACE("Starting encoding packet")
            .With("PacketId", packet->PacketId);

        bool encodeResult = Encoder_->Start(
            packet->Type,
            packet->Flags,
            GenerateChecksums_,
            packet->ChecksummedPartCount,
            packet->PacketId,
            packet->Message);
        if (!encodeResult) {
            UpdateBusCounter(&TBusNetworkBandCounters::EncoderErrors, 1);
            Abort(TError(NBus::EErrorCode::TransportError, "Error encoding outcoming packet"));
            return false;
        }

        do {
            auto fragment = Encoder_->GetFragment();
            if (!Encoder_->IsFragmentOwned() || fragment.Size() <= MaxWriteCoalesceSize) {
                coalesce(fragment);
            } else {
                flushCoalesced();
                EncodedFragments_.push(fragment);
            }
            YT_TLOG_TRACE("Fragment encoded")
                .With("Size", fragment.Size());
            Encoder_->NextFragment();
        } while (!Encoder_->IsFinished());

        EncodedPacketSizes_.push(packet->PacketSize);
        encodedSize += packet->PacketSize;

        YT_TLOG_TRACE("Finished encoding packet")
            .With("PacketId", packet->PacketId);
    }

    flushCoalesced();

    return true;
}

bool TConnection::CheckTcpWriteError(ssize_t result)
{
    if (result < 0) {
        int error = LastSystemError();
        if (IsSocketError(error)) {
            UpdateBusCounter(&TBusNetworkBandCounters::WriteErrors, 1);
            Abort(TError(NBus::EErrorCode::TransportError, "Socket write error")
                .With(TError::FromSystem(error)));
        }
        return false;
    }

    return true;
}

bool TConnection::CheckWriteError(ssize_t result)
{
    if (SslState_ == ESslState::None) {
        return CheckTcpWriteError(result);
    }

    return CheckSslWriteError(result);
}

void TConnection::OnPacketSent()
{
    const auto& packet = EncodedPackets_.front();
    switch (packet->Type) {
        case EPacketType::Ack:
            OnAckPacketSent(*packet);
            break;

        case EPacketType::SslAck:
            OnSslAckPacketSent();
            break;

        case EPacketType::Message:
            // COMPAT(babenko)
            if (packet->PacketId == HandshakePacketId) {
                OnHandshakePacketSent();
            } else {
                OnMessagePacketSent(*packet);
            }
            break;

        default:
            YT_ABORT();
    }

    DecrementPendingOut(packet->PacketSize);
    UpdateBusCounter(&TBusNetworkBandCounters::OutPackets, 1);

    EncodedPackets_.pop();
}

void  TConnection::OnAckPacketSent(const TPacket& packet)
{
    YT_TLOG_DEBUG("Ack sent")
        .With("PacketId", packet.PacketId);
}

void TConnection::OnMessagePacketSent(const TPacket& packet)
{
    YT_TLOG_DEBUG("Outcoming message sent")
        .With("PacketId", packet.PacketId)
        .With("PayloadSize", packet.PayloadSize)
        .With("PacketSize", packet.PacketSize)
        .With("PendingOutPayloadBytes", PendingOutPayloadBytes_.load())
        .With("MultiplexingBand", MultiplexingBand_.load(std::memory_order::relaxed));

    PendingOutPayloadBytes_.fetch_sub(packet.PayloadSize);

    // Arm read stall timeout for incoming ACK.
    if (Any(packet.Flags & EPacketFlags::RequestAcknowledgement) &&
        LastIncompleteReadTime_ == std::numeric_limits<NProfiling::TCpuInstant>::max())
    {
        LastIncompleteReadTime_ = NProfiling::GetCpuInstant();
    }
}

void TConnection::OnHandshakePacketSent()
{
    YT_TLOG_DEBUG("Handshake sent");

    HandshakeSent_ = true;
}

void TConnection::OnTerminate()
{
    if (State_ == EState::Aborted || State_ == EState::Closed) {
        return;
    }

    YT_TLOG_DEBUG("Termination request received");

    auto guard = Guard(Lock_);
    auto error = Error_;
    guard.Release();

    Abort(error);
}

void TConnection::ProcessQueuedMessages()
{
    QueuedMessages_.DequeueAll(
        /*reverse*/ true,
        [&] (auto& queuedMessage) {
            auto packetId = queuedMessage.PacketId;
            auto flags = queuedMessage.Options.TrackingLevel == EDeliveryTrackingLevel::Full
                ? EPacketFlags::RequestAcknowledgement
                : EPacketFlags::None;

            auto* packet = EnqueuePacket(
                EPacketType::Message,
                flags,
                GenerateChecksums_ ? queuedMessage.Options.ChecksummedPartCount : 0,
                packetId,
                std::move(queuedMessage.Message),
                queuedMessage.PayloadSize);

            packet->Promise = queuedMessage.Promise;
            if (queuedMessage.Options.EnableSendCancelation) {
                packet->EnableCancel(MakeStrong(this));
            }

            YT_TLOG_DEBUG("Outcoming message dequeued")
                .With("PacketId", packetId)
                .With("RequestId", queuedMessage.RequestId)
                .With("PacketSize", packet->PacketSize)
                .With("Flags", flags);

            if (queuedMessage.Promise && !queuedMessage.Options.EnableSendCancelation && None(flags & EPacketFlags::RequestAcknowledgement)) {
                queuedMessage.Promise.TrySet();
            }
        });
}

void TConnection::DiscardOutcomingMessages()
{
    auto guard = Guard(Lock_);
    auto error = Error_;
    auto queuedMessages = QueuedMessages_.DequeueAll();
    guard.Release();

    for (const auto& queuedMessage : queuedMessages) {
        YT_TLOG_DEBUG("Outcoming message discarded")
            .With("PacketId", queuedMessage.PacketId)
            .With("RequestId", queuedMessage.RequestId);
        if (queuedMessage.Promise) {
            queuedMessage.Promise.TrySet(error);
        }
    }
}

void TConnection::DiscardUnackedMessages()
{
    auto guard = Guard(Lock_);
    auto error = Error_;
    guard.Release();

    while (!UnackedPackets_.empty()) {
        auto& message = UnackedPackets_.front();
        if (message->Promise) {
            message->Promise.TrySet(error);
        }
        UnackedPackets_.pop();
    }
}

int TConnection::GetSocketError() const
{
    return NNet::GetSocketError(Socket_);
}

bool TConnection::IsSocketError(ssize_t result)
{
    return
        result != EWOULDBLOCK &&
        result != EAGAIN &&
        result != EINPROGRESS;
}

void TConnection::CloseSocket()
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

    if (Socket_ != INVALID_SOCKET) {
        NNet::CloseSocket(Socket_);
        Socket_ = INVALID_SOCKET;
    }
}

void TConnection::ArmPoller()
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    YT_VERIFY(Socket_ != INVALID_SOCKET);

    Poller_->Arm(Socket_, this, EPollControl::Read | EPollControl::Write | EPollControl::EdgeTriggered);
}

void TConnection::UnarmPoller()
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

    if (Socket_ != INVALID_SOCKET) {
        Poller_->Unarm(Socket_, this);
    }
}

void TConnection::InitSocketTosLevel(TTosLevel tosLevel)
{
    if (TosLevel_ == BlackHoleTosLevel && tosLevel != BlackHoleTosLevel) {
        if (!TrySetSocketInputFilter(Socket_, false)) {
            THROW_ERROR_EXCEPTION(NBus::EErrorCode::TransportError, "Failed to remove socket input filter")
                .With(TError::FromSystem());
        }
    }

    if (tosLevel == BlackHoleTosLevel) {
        if (TrySetSocketInputFilter(Socket_, true)) {
            YT_TLOG_DEBUG("Socket TOS level set to BlackHole");
        } else {
            THROW_ERROR_EXCEPTION(NBus::EErrorCode::TransportError, "Failed to attach socket input filter")
                .With(TError::FromSystem());
        }
    } else if (TrySetSocketTosLevel(Socket_, tosLevel)) {
        YT_TLOG_DEBUG("Socket TOS level set")
            .WithFormat("TosLevel", "%x", tosLevel);
    } else {
        YT_TLOG_DEBUG("Failed to set socket TOS level")
            .WithFormat("TosLevel", "%x", tosLevel)
            .With(TError::FromSystem());
    }
}

void TConnection::FlushStatistics()
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    UpdateTcpStatistics();
    FlushBusStatistics();
}

template <class T, class U>
i64 TConnection::UpdateBusCounter(T TBusNetworkBandCounters::* field, U delta)
{
    auto band = MultiplexingBand_.load(std::memory_order::relaxed);
    (BusCountersDelta_.PerBandCounters[band].*field).fetch_add(delta, std::memory_order::relaxed);
    return (BusCounters_.PerBandCounters[band].*field).fetch_add(delta, std::memory_order::relaxed) + delta;
}

void TConnection::UpdateTcpStatistics()
{
#ifdef _linux_
    if (Socket_ != INVALID_SOCKET) {
        tcp_info info;
        socklen_t len = sizeof(info);
        int ret = ::getsockopt(Socket_, IPPROTO_TCP, TCP_INFO, &info, &len);
        if (ret == 0) {
            // Handle counter overflow.
            // tcpi_total_retrans is a uint32 that wraps around. Using unsigned subtraction
            // handles the overflow case correctly without a branch: e.g. if the counter
            // wrapped from Max<ui32>() past zero, (ui32)(new - old) still gives the right delta.
            i64 delta = static_cast<ui32>(info.tcpi_total_retrans - LastRetransmitCount_);
            UpdateBusCounter(&TBusNetworkBandCounters::Retransmits, delta);
            LastRetransmitCount_ = info.tcpi_total_retrans;
        }
    }
#else
    Y_UNUSED(LastRetransmitCount_);
#endif
}

void TConnection::FlushBusStatistics()
{
    auto networkCounters = NetworkCounters_.Acquire();
    if (!networkCounters) {
        return;
    }

    for (auto band : TEnumTraits<EMultiplexingBand>::GetDomainValues()) {
#define XX(camelCaseField, snakeCaseField) networkCounters->PerBandCounters[band].camelCaseField.fetch_add(BusCountersDelta_.PerBandCounters[band].camelCaseField.exchange(0));
        ITERATE_BUS_NETWORK_STATISTICS_FIELDS(XX)
#undef XX
    }
}

////////////////////////////////////////////////////////////////////////////////

void TConnection::AbortSslSession()
{
    CloseSslSession(ESslState::Aborted);
}

bool TConnection::CheckSslReadError(ssize_t result)
{
    auto sslError = SSL_get_error(Ssl_.get(), result);
    switch (sslError) {
        case SSL_ERROR_NONE:
            return true;
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE:
            // Try again.
            break;
        case SSL_ERROR_SYSCALL:
        case SSL_ERROR_ZERO_RETURN:
            return CheckTcpReadError(result);
        case SSL_ERROR_SSL:
            // This check is probably unnecessary in new versions of openssl.
            if (errno == EINTR || errno == EWOULDBLOCK || errno == EAGAIN) {
                break;
            }
            SslState_ = ESslState::Error;
            [[fallthrough]];
        default:
            UpdateBusCounter(&TBusNetworkBandCounters::ReadErrors, 1);
            Abort(GetLastSslError("TLS/SSL read error")
                .With("ssl_error_code", sslError)
                .With("sys_error", TError::FromSystem(LastSystemError())));
            break;
    }

    return false;
}

bool TConnection::CheckSslWriteError(ssize_t result)
{
    auto sslError = SSL_get_error(Ssl_.get(), result);
    switch (sslError) {
        case SSL_ERROR_NONE:
            return true;
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE:
            // Try again.
            break;
        case SSL_ERROR_SYSCALL:
            return CheckTcpWriteError(result);
        case SSL_ERROR_SSL:
            // This check is probably unnecessary in new versions of openssl.
            if (errno == EINTR || errno == EWOULDBLOCK || errno == EAGAIN) {
                break;
            }
            SslState_ = ESslState::Error;
            [[fallthrough]];
        default:
            UpdateBusCounter(&TBusNetworkBandCounters::WriteErrors, 1);
            Abort(GetLastSslError("TLS/SSL write error")
                .With("ssl_error_code", sslError)
                .With("sys_error", TError::FromSystem(LastSystemError())));
            break;
    }

    return false;
}

void TConnection::CloseSslSession(ESslState newSslState)
{
    switch (SslState_) {
        case ESslState::None:
        case ESslState::Aborted:
        case ESslState::Closed:
            // Nothing to do.
            return;
        case ESslState::Established:
            if (!PendingSslHandshake_) {
                DoSslShutdown();
            }
            break;
        case ESslState::Error:
            break;
        default:
            YT_ABORT();
    }

    SslState_ = newSslState;
}

bool TConnection::DoSslHandshake()
{
    auto result = SSL_do_handshake(Ssl_.get());
    switch (SSL_get_error(Ssl_.get(), result)) {
        case SSL_ERROR_NONE:
            YT_TLOG_DEBUG("TLS/SSL connection has been established by SSL_do_handshake");
            if (VerificationMode_ != EVerificationMode::None) {
                NCrypto::TX509Ptr peerCertificate(SSL_get_peer_certificate(Ssl_.get()));
                if (!peerCertificate) {
                    Abort(TError(NBus::EErrorCode::SslError, "TLS/SSL peer certificate is not available"));
                    return false;
                }
                YT_TLOG_DEBUG("TLS/SSL peer certificate")
                    .With("FingerprintSHA256", NCrypto::GetFingerprintSHA256(peerCertificate));
            }
            MaxFragmentsPerWrite_ = 1;
            SslState_ = ESslState::Established;
            ReadyPromise_.TrySet();
            return false;
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE:
            MaxFragmentsPerWrite_ = 1;
            SslState_ = ESslState::Established;
            // Ssl session establishment will be finished by the following SSL_do_handshake()/SSL_read()/SSL_write() calls.
            // Since SSL handshake is pending, don't set the ReadyPromise_ yet.
            return true;
        case SSL_ERROR_ZERO_RETURN:
            // The TLS/SSL peer has closed the TLS/SSL session.
            break;
        case SSL_ERROR_SYSCALL:
        case SSL_ERROR_SSL:
            SslState_ = ESslState::Error;
            break;
        default:
            // Use default handler for other error types.
            break;
    }

    Abort(GetLastSslError("Failed to establish TLS/SSL session")
        .With("sys_error", TError::FromSystem(LastSystemError())));
    return false;
}

void TConnection::DoSslShutdown()
{
    for (int i = 0;; ++i) {
        YT_VERIFY(i < 2);

        auto result = SSL_shutdown(Ssl_.get());
        switch (result) {
            case 0:
                // SSL_shutdown may sometimes ask us to run itself a second time.
                break;
            case 1:
                // Shutdown is finished.
                YT_TLOG_DEBUG("SSL_shutdown successful");
                return;
            default:
                int error = SSL_get_error(Ssl_.get(), result);
                // We are closing connection so it is all right to ignore SSL_ERROR_WANT_{READ/WRITE}.
                if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
                    YT_TLOG_WARNING("Could not perform SSL_shutdown")
                        .With("SslErrorCode", error)
                        .With(GetLastSslError("TLS/SSL shutdown error"));
                }

                // We did our best under the circumstances.
                return;
        }
    }
}

size_t TConnection::GetSslAckPacketSize()
{
    return Encoder_->GetPacketSize(EPacketType::SslAck, {}, 0);
}

void TConnection::TryEnqueueSslAck()
{
    if (!HandshakeSent_ || !HandshakeReceived_ || !EstablishSslSession_) {
        return;
    }

    if (std::exchange(SslAckEnqueued_, true)) {
        return;
    }

    EnqueuePacket(
        // COMPAT(babenko)
        EPacketType::SslAck,
        EPacketFlags::None,
        0,
        SslAckPacketId);

    YT_TLOG_DEBUG("TLS/SSL acknowledgement enqueued");
}

void TConnection::TryEstablishSslSession()
{
    if (!SslAckReceived_ || !SslAckSent_ || Ssl_) {
        return;
    }

    YT_TLOG_DEBUG("Starting TLS/SSL connection");

    NCrypto::TCertificatePathResolver pathResolver;
    if (Config_->LoadCertsFromBusCertsDirectory) {
        // FIXME(khlebnikov): Move this and config into proper place.
        if (!TDispatcher::TImpl::Get()->GetBusCertsDirectoryPath()) {
            Abort(TError(NBus::EErrorCode::SslError, "bus_certs_directory_path is not set in tcp_dispatcher config"));
            return;
        }
        pathResolver = [&](const std::string& fileName) {
            return JoinPaths(*TDispatcher::TImpl::Get()->GetBusCertsDirectoryPath(), fileName);
        };
    }

    if (VerificationMode_ != EVerificationMode::None && !Config_->CertificateAuthority) {
        Abort(TError(NBus::EErrorCode::SslError, "CA file is not set in bus config"));
        return;
    }

    if (ConnectionType_ == EConnectionType::Server && !Config_->CertificateChain) {
        Abort(TError(NBus::EErrorCode::SslError, "Certificate chain file is not set in bus config"));
        return;
    }

    if (ConnectionType_ == EConnectionType::Server && !Config_->PrivateKey) {
        Abort(TError(NBus::EErrorCode::SslError, "The private key file is not set in bus config"));
        return;
    }

    // FIXME(khlebnikov): Stop constructing SSL context from scratch for each connection.
    auto sslContext = New<TSslContext>();

    try {
        sslContext->ApplyConfig(Config_, pathResolver);
    } catch (const std::exception& ex) {
        Abort(TError(NBus::EErrorCode::SslError, "Failed to load TLS/SSL certificates")
            .With(ex));
        return;
    }

    if (Config_->CipherList) {
        sslContext->SetCipherList(*Config_->CipherList);
    }

    sslContext->Commit();

    Ssl_ = std::move(sslContext->NewSsl());

    switch (VerificationMode_) {
        case EVerificationMode::Full:
            // Because of the implementation of check_id() from libs/openssl/crypto/x509/x509_vfy.c,
            // we can not set both IP and host checks. So we separate them as follows.
            if (Config_->PeerAlternativeHostName) {
                // Set hostname for peer certificate verification.
                if (SSL_set1_host(Ssl_.get(), EndpointHostName_.c_str()) != 1) {
                    Abort(GetLastSslError("Failed to set hostname for peer certificate verification")
                        .With("ssl_peer_hostname", EndpointHostName_));
                    return;
                }

                // Add alternative hostname for peer certificate verification.
                if (SSL_add1_host(Ssl_.get(), Config_->PeerAlternativeHostName->c_str()) != 1) {
                    Abort(GetLastSslError("Failed to add alternative hostname for peer certificate verification")
                        .With("ssl_peer_hostname", *Config_->PeerAlternativeHostName));
                    return;
                }
            } else if (auto networkAddress = TNetworkAddress::TryParse(EndpointHostName_); networkAddress.IsOK() && networkAddress.Value().IsIP()) {
                // Set IP address for peer certificate verification.
                auto address = ToString(networkAddress.Value(), {.IncludePort = false, .IncludeTcpProtocol = false});
                if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(Ssl_.get()), address.c_str()) != 1) {
                    Abort(GetLastSslError("Failed to set IP address for peer certificate verification")
                        .With("ssl_peer_address", address));
                    return;
                }
            } else {
                // Set hostname for peer certificate verification.
                if (SSL_set1_host(Ssl_.get(), EndpointHostName_.c_str()) != 1) {
                    Abort(GetLastSslError("Failed to set hostname for peer certificate verification")
                        .With("ssl_peer_hostname", EndpointHostName_));
                    return;
                }
            }
            [[fallthrough]];
        case EVerificationMode::Ca: {
            // Request and verify peer certificate, terminate connection if certificate is not provided.
            SSL_set_verify(Ssl_.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, /*callback*/ nullptr);
            break;
        }
        case EVerificationMode::None:
            break;
        default:
            YT_ABORT();
    }

    SSL_set_mode(Ssl_.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);

    if (SSL_set_fd(Ssl_.get(), Socket_) != 1) {
        Abort(GetLastSslError("Failed to bind socket to SSL handle"));
        return;
    }

    if (ConnectionType_ == EConnectionType::Server) {
        SSL_set_accept_state(Ssl_.get());

        if (SSL_check_private_key(Ssl_.get()) != 1) {
            Abort(GetLastSslError("Failed to check the consistency of a private key with the corresponding certificate"));
            return;
        }
    } else {
        SSL_set_connect_state(Ssl_.get());
    }

    PendingSslHandshake_ = DoSslHandshake();

    // Check that connection hasn't been aborted in DoSslHandshake().
    if (State_ == EState::Open) {
        UpdateConnectionCount(-1);
        FlushBusStatistics();
        NetworkCounters_.Exchange(TDispatcher::TImpl::Get()->GetCounters(NetworkName_, IsEncrypted()));
        UpdateConnectionCount(1);
    }
}

bool TConnection::OnSslAckPacketReceived()
{
    YT_TLOG_DEBUG("TLS/SSL acknowledgement received");

    SslAckReceived_ = true;

    if (ConnectionType_ == EConnectionType::Server) {
        // Server responds to client's ssl ack.
        TryEnqueueSslAck();
    }

    TryEstablishSslSession();

    return true;
}

void TConnection::OnSslAckPacketSent()
{
    YT_TLOG_DEBUG("TLS/SSL acknowledgement sent");

    SslAckSent_ = true;

    TryEstablishSslSession();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NBus::NTcp
