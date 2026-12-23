#pragma once

#include <ydb/library/actors/core/defs.h>
#include <ydb/library/actors/core/actorid.h>
#include <ydb/library/actors/core/event.h>

#include <util/generic/string.h>

namespace NActors {

    class TDisconnectReason {
        TString Text;

    private:
        explicit TDisconnectReason(TString text)
            : Text(std::move(text))
        {}

    public:
        TDisconnectReason() = default;
        TDisconnectReason(const TDisconnectReason&) = default;
        TDisconnectReason(TDisconnectReason&&) = default;

        static TDisconnectReason FromErrno(int err);

        static TDisconnectReason EndOfStream()            { return TDisconnectReason("EndOfStream"); }
        static TDisconnectReason CloseOnIdle()            { return TDisconnectReason("CloseOnIdle"); }
        static TDisconnectReason LostConnection()         { return TDisconnectReason("LostConnection"); }
        static TDisconnectReason DeadPeer()               { return TDisconnectReason("DeadPeer"); }
        static TDisconnectReason NewSession()             { return TDisconnectReason("NewSession"); }
        static TDisconnectReason HandshakeFailTransient() { return TDisconnectReason("HandshakeFailTransient"); }
        static TDisconnectReason HandshakeFailPermanent() { return TDisconnectReason("HandshakeFailPermanent"); }
        static TDisconnectReason UserRequest()            { return TDisconnectReason("UserRequest"); }
        static TDisconnectReason Debug()                  { return TDisconnectReason("Debug"); }
        static TDisconnectReason ChecksumError()          { return TDisconnectReason("ChecksumError"); }
        static TDisconnectReason FormatError()            { return TDisconnectReason("FormatError"); }
        static TDisconnectReason EventTooLarge()          { return TDisconnectReason("EventTooLarge"); }
        static TDisconnectReason QueueOverload()          { return TDisconnectReason("QueueOverload"); }
        static TDisconnectReason RdmaError()              { return TDisconnectReason("RdmaError"); }

        TString ToString() const {
            return Text;
        }

        friend bool operator ==(const TDisconnectReason& x, const TDisconnectReason& y) { return x.Text == y.Text; }

        static TVector<const char*> Reasons;
    };

    // Interconnect session implementation that carries a connection: TInterconnectSessionTCP (v1) or
    // TInterconnectSessionTCPv2 (v2, io_uring data plane).
    enum class EInterconnectSessionVersion : ui8 {
        None,
        V1,
        V2,
    };

    inline TStringBuf ToStringBuf(EInterconnectSessionVersion version) {
        switch (version) {
            case EInterconnectSessionVersion::None: return {};
            case EInterconnectSessionVersion::V1: return "v1";
            case EInterconnectSessionVersion::V2: return "v2";
        }
        return {};
    }

    struct TProgramInfo {
        ui64 PID = 0;
        ui64 StartTime = 0;
        ui64 Serial = 0;
    };

    struct TSessionParams {
        bool Encryption = {};
        bool AuthOnly = {};
        bool UseExternalDataChannel = {};
        bool UseXxhash = {};
        bool UseXdcShuffle = {};
        bool UseKernelLiveness = {};
        bool UseRdmaRead = {};
        bool ChecksumRdmaEvent = {};
        bool AllowDisablingPayloadChecksums = {};
        bool UseSessionV2 = {};
        bool AllowRdmaSendReceive = {};
        // ICv2 stream compression negotiated in the handshake (ZSTD is the only codec). XDC compression is
        // set only when UseCompressionZstd is set and both peers agreed on it; it takes effect only with an
        // active XDC socket.
        bool UseCompressionZstd = {};
        bool UseXdcCompression = {};
        TString AuthCN;
        NActors::TScopeId PeerScopeId;

        const char* GetCompressionName() const {
            return !UseCompressionZstd ? "none" : UseXdcCompression ? "zstd main+xdc" : "zstd main";
        }
    };

} // NActors

using NActors::IEventBase;
using NActors::IEventHandle;
using NActors::TActorId;
using NActors::TConstIoVec;
using NActors::TEventSerializedData;
using NActors::TSessionParams;
