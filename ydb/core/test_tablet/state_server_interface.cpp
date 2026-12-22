#include "load_actor_impl.h"

#include <ydb/library/actors/interconnect/interconnect_stream.h>
#include <util/network/address.h>

#define YDB_LOG_THIS_FILE_COMPONENT TEST_SHARD

namespace NKikimr::NTestShard {

    class TStateServerInterfaceActor : public TActor<TStateServerInterfaceActor> {
        struct TServerContext : TThrRefBase {
            TIntrusivePtr<NInterconnect::TStreamSocket> Socket;
            const TString Host;
            i32 Port;
            std::unordered_set<TActorId, THash<TActorId>> Subscribers;

            TServerContext(const TString& host, i32 port, const TActorIdentity& self)
                : Host(host)
                , Port(port)
            {
                NInterconnect::TAddress addr;
                try {
                    TNetworkAddress netAddr(host, port);
                    bool found = false;
                    for (auto it = netAddr.Begin(); it != netAddr.End(); ++it) {
                        if (it->ai_family == AF_INET6) {
                            auto* sin6 = reinterpret_cast<sockaddr_in6*>(it->ai_addr);
                            addr = NInterconnect::TAddress(sin6->sin6_addr, port);
                            found = true;
                            break;
                        } else if (it->ai_family == AF_INET) {
                            if (!found) {
                                auto* sin = reinterpret_cast<sockaddr_in*>(it->ai_addr);
                                addr = NInterconnect::TAddress(sin->sin_addr, port);
                                found = true;
                            }
                        }
                    }
                } catch (const yexception& e) {
                    YDB_LOG_WARN("Hostname resolution failed for falling back to raw address",
                        {"marker", "TS36"},
                        {"host", host},
                        {"error", e.what()});
                    addr = NInterconnect::TAddress(host, port);
                }

                int family = addr.GetFamily();
                if (family == 0) {
                    family = AF_INET6;
                }

                Socket = NInterconnect::TStreamSocket::Make(family);

                Y_ABORT_UNLESS(*Socket != INVALID_SOCKET);
                SetNonBlock(*Socket);
                SetNoDelay(*Socket, true);
                Socket->Connect(addr);
                self.Send(MakePollerActorId(), NActors::NewEvent<TEvPollerRegister>(Socket, self, self));
            }

            bool IsConnected = false;
            TPollerToken::TPtr PollerToken;
            bool NeedRead = false, NeedWrite = false;

            bool Action(TStateServerInterfaceActor *self) {
                if (IsConnected ? Read(self) && Write() : CheckConnect(self)) {
                    if (NeedRead || NeedWrite) {
                        PollerToken->Request(NeedRead, NeedWrite);
                    }
                    return true;
                } else {
                    return false;
                }
            }

            bool CheckConnect(TStateServerInterfaceActor *self) {
                NeedRead = NeedWrite = false;
                int err = Socket->GetConnectStatus();
                if (err == EAGAIN || err == EINPROGRESS) {
                    NeedWrite = true;
                } else if (!err) {
                    YDB_LOG_INFO("Successfully connected to state server",
                        {"marker", "TS06"});
                    IsConnected = true;
                    return Read(self) && Write();
                } else {
                    YDB_LOG_ERROR("Failed to establish connection to state server",
                        {"marker", "TS01"},
                        {"error", strerror(err)});
                    return false;
                }
                return true;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // read queue

            enum class EReadState {
                INITIAL,
                LENGTH,
                DATA,
            } ReadState = EReadState::INITIAL;
            ui32 ReadLength;
            TString ReadBuffer;
            char *ReadBufferPtr = nullptr;
            char *ReadBufferEnd = nullptr;

            bool Read(TStateServerInterfaceActor *self) {
                NeedRead = false;
                for (;;) {
                    if (size_t num = ReadBufferEnd - ReadBufferPtr) {
                        ssize_t read = Socket->Recv(ReadBufferPtr, num);
                        if (read > 0) {
                            ReadBufferPtr += read;
                        } else if (-read == EAGAIN || -read == EWOULDBLOCK) {
                            NeedRead = true;
                            break;
                        } else if (-read == EINTR) {
                            continue;
                        } else {
                            YDB_LOG_ERROR("Failed to receive data from state server",
                                {"marker", "TS02"},
                                {"error", strerror(-read)});
                            return false;
                        }
                    } else {
                        switch (ReadState) {
                            case EReadState::LENGTH:
                                ReadState = EReadState::DATA;
                                Y_ABORT_UNLESS(ReadLength <= 64 * 1024 * 1024);
                                ReadBuffer = TString::Uninitialized(ReadLength);
                                ReadBufferPtr = ReadBuffer.Detach();
                                ReadBufferEnd = ReadBufferPtr + ReadLength;
                                break;

                            case EReadState::DATA:
                                ProcessPacket(self);
                                [[fallthrough]];
                            case EReadState::INITIAL:
                                ReadState = EReadState::LENGTH;
                                ReadBufferPtr = reinterpret_cast<char*>(&ReadLength);
                                ReadBufferEnd = ReadBufferPtr + sizeof(ReadLength);
                                break;
                        }
                    }
                }
                return true;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // write queue

            std::deque<TString> WriteQ;
            size_t WriteOffset = 0;

            bool Write() {
                NeedWrite = false;
                while (!WriteQ.empty()) {
                    const TString& s = WriteQ.front();
                    if (WriteOffset == s.size()) {
                        WriteQ.pop_front();
                        WriteOffset = 0;
                    } else {
                        ssize_t written = Socket->Send(s.data() + WriteOffset, s.size() - WriteOffset);
                        if (written > 0) {
                            WriteOffset += written;
                        } else if (-written == EAGAIN || -written == EWOULDBLOCK) {
                            NeedWrite = true;
                            break;
                        } else if (-written == EINTR) {
                            continue;
                        } else {
                            YDB_LOG_ERROR("Failed to send data to state server",
                                {"marker", "TS03"},
                                {"error", strerror(-written)});
                            return false;
                        }
                    }
                }
                return true;
            }

            struct TResponseInfo {
                const TActorId Sender;
                const ui64 Cookie;
                const ui32 Type;
            };
            std::deque<TResponseInfo> ResponseQ;

            void Push(TEvStateServerRequest::TPtr ev) {
                auto& record = ev->Get()->Record;
                const ui32 type = record.HasWrite() || record.HasInitialize()
                                  ? TEvTestShard::EvStateServerWriteResult
                                  : record.HasRead() ? TEvTestShard::EvStateServerReadResult : 0;
                Y_ABORT_UNLESS(type);
                ResponseQ.push_back(TResponseInfo{ev->Sender, ev->Cookie, type});
                auto buffers = ev->ReleaseChainBuffer();
                Y_ABORT_UNLESS(!buffers->GetSerializationInfo().IsExtendedFormat);
                const ui32 len = buffers->GetSize();
                Y_ABORT_UNLESS(len <= 64 * 1024 * 1024);
                TString w = TString::Uninitialized(sizeof(ui32) + len);
                char *p = w.Detach();
                auto append = [&](const void *buffer, size_t len) { memcpy(std::exchange(p, p + len), buffer, len); };
                append(&len, sizeof(len));
                for (auto iter = buffers->GetBeginIter(); iter.Valid(); iter.AdvanceToNextContiguousBlock()) {
                    append(iter.ContiguousData(), iter.ContiguousSize());
                }
                WriteQ.push_back(std::move(w));
            }

            void ProcessPacket(TStateServerInterfaceActor *self) {
                Y_ABORT_UNLESS(!ResponseQ.empty());
                TResponseInfo& response = ResponseQ.front();
                TActivationContext::Send(IEventHandle::Create(response.Type, 0, response.Sender, self->SelfId(),
                    MakeIntrusive<TEventSerializedData>(std::move(ReadBuffer), TEventSerializationInfo{}),
                    response.Cookie));
                ResponseQ.pop_front();
            }

            using TPtr = TIntrusivePtr<TServerContext>;
        };

        std::unordered_map<TActorId, TServerContext::TPtr, THash<TActorId>> Servers;
        std::unordered_map<std::pair<TString, i32>, TServerContext::TPtr> HostMap;
        std::unordered_map<int, TServerContext::TPtr> SocketMap;

        TTestShardContext::TPtr Context;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::STATE_SERVER_INTERFACE_ACTOR;
        }

        TStateServerInterfaceActor(TTestShardContext::TPtr context)
            : TActor(&TThis::StateFunc)
            , Context(std::move(context))
        {}

        STRICT_STFUNC(StateFunc,
            hFunc(TEvStateServerConnect, Handle);
            hFunc(TEvStateServerDisconnect, Handle);
            hFunc(TEvPollerRegisterResult, Handle);
            hFunc(TEvPollerReady, Handle);
            hFunc(TEvStateServerRequest, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )

        void Handle(TEvStateServerConnect::TPtr ev) {
            if (Context) {
                Send(ev->Sender, NActors::NewEvent<TEvStateServerStatus>(true));
                return;
            }

            auto *msg = ev->Get();
            const auto& key = std::make_pair(msg->Host, msg->Port);
            auto& ctx = HostMap[key];
            if (!ctx) {
                ctx = MakeIntrusive<TServerContext>(msg->Host, msg->Port, SelfId());
                SocketMap.emplace(*ctx->Socket, ctx);
            }
            bool inserted = Servers.emplace(ev->Sender, ctx).second;
            Y_ABORT_UNLESS(inserted);
            if (ctx->IsConnected) {
                Send(ev->Sender, NActors::NewEvent<TEvStateServerStatus>(true));
            }
            inserted = ctx->Subscribers.insert(ev->Sender).second;
            Y_ABORT_UNLESS(inserted);
        }

        void Handle(TEvStateServerDisconnect::TPtr ev) {
            if (Context) {
                return;
            }

            const auto it = Servers.find(ev->Sender);
            Y_ABORT_UNLESS(it != Servers.end());
            const size_t num = it->second->Subscribers.erase(ev->Sender);
            Y_ABORT_UNLESS(num);
            if (it->second->Subscribers.empty()) {
                HostMap.erase(std::make_pair(it->second->Host, it->second->Port));
                SocketMap.erase(*it->second->Socket);
            }
            Servers.erase(it);
        }

        void Handle(TEvPollerRegisterResult::TPtr ev) {
            if (const auto it = SocketMap.find(ev->Get()->Socket->GetDescriptor()); it != SocketMap.end()) {
                it->second->PollerToken = std::move(ev->Get()->PollerToken);
                Action(it->second);
            }
        }

        void Handle(TEvPollerReady::TPtr ev) {
            if (const auto it = SocketMap.find(ev->Get()->Socket->GetDescriptor()); it != SocketMap.end()) {
                Action(it->second);
            }
        }

        void Action(const TServerContext::TPtr& ctx) {
            std::optional<bool> notify;
            const bool wasConnected = ctx->IsConnected;
            if (!ctx->Action(this)) {
                notify = false;
            } else if (!wasConnected && ctx->IsConnected) {
                notify = true;
            }
            if (notify) {
                for (TActorId subscriberId : ctx->Subscribers) {
                    Send(subscriberId, NActors::NewEvent<TEvStateServerStatus>(*notify));
                }
            }
        }

        void Handle(TEvStateServerRequest::TPtr ev) {
            if (Context) {
                Context->Data->Action(SelfId(), ev);
                return;
            }

            const auto it = Servers.find(ev->Sender);
            Y_ABORT_UNLESS(it != Servers.end());
            it->second->Push(ev);
            Action(it->second);
        }
    };

    IActor *CreateStateServerInterfaceActor(TTestShardContext::TPtr context) {
        return new TStateServerInterfaceActor(std::move(context));
    }

} // NKikimr::NTestShard
