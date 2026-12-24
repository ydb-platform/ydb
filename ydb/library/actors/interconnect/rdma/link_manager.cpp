#include "link_manager.h"
#include "ctx.h"
#include "ctx_impl.h"
#include <mutex>
#include <shared_mutex>

#include <ydb/library/actors/interconnect/address/interconnect_address.h>

#include <util/generic/scope.h>
#include <util/generic/string.h>
#include <util/stream/output.h>
#include <util/string/printf.h>
#include <util/string/builder.h>

#include <errno.h>

#include <memory>

#include <util/network/address.h>
#include <util/network/interface.h>

#if defined(__APPLE__) || defined(_darwin_)
/* OSX seems not to define these. */
#ifndef s6_addr16
#define s6_addr16 __u6_addr.__u6_addr16
#endif
#ifndef s6_addr32
#define s6_addr32 __u6_addr.__u6_addr32
#endif
#endif

template <>
struct std::less<ibv_gid> {
    bool operator()(const ibv_gid& a, const ibv_gid& b) const noexcept {
        return std::tie(a.global.subnet_prefix, a.global.interface_id) <
               std::tie(b.global.subnet_prefix, b.global.interface_id);
    }
};
template <>
struct std::equal_to<ibv_gid> {
    bool operator()(const ibv_gid& a, const ibv_gid& b) const noexcept {
        return a.global.interface_id == b.global.interface_id
            && a.global.subnet_prefix == b.global.subnet_prefix;
    }
};

namespace NInterconnect::NRdma::NLinkMgr {

static class TRdmaLinkManager {
public:
    const TCtxsMap& GetAllCtxs() {
        return CtxMap;
    }

    bool IsLoadFail() const noexcept {
        return LoadFail;
    }

    TRdmaCtx* GetCtx(const ibv_gid& gid) {
        auto it = std::lower_bound(
            CtxMap.begin(), CtxMap.end(),
            std::pair<ibv_gid, std::shared_ptr<NInterconnect::NRdma::TRdmaCtx>>{gid, nullptr},
            [](const auto& a, const auto& b) {
                return std::less<ibv_gid>()(a.first, b.first);
            }
        );
        if (it != CtxMap.end() && std::equal_to<ibv_gid>()(it->first, gid)) {
            return it->second.get();
        }
        Cerr << "No RDMA context found for GID: " << gid << Endl;
        return nullptr;
    }

    TRdmaLinkManager() {
        // Make sure libibverbs.so is present
        try {
            IbvDlOpen();
        } catch (std::exception& ex) {
            LoadFail = true;
            return;
        }
    }

    void ScanDevices() {
        std::lock_guard<std::mutex> lock(Mtx);
        if (Inited) {
            return;
        }
        int numDevices = 0;
        int err;
        ibv_device** deviceList = ibv_get_device_list(&numDevices);
        if (!deviceList) {
            ErrNo = errno;
            Err = TString(strerror(errno));
            return;
        }

        Y_DEFER{ ibv_free_device_list(deviceList); };

        for (int i = 0; i < numDevices; i++) {
            ibv_device* dev = deviceList[i];
            ibv_context* ctx = ibv_open_device(dev);
            if (!ctx) {
                Err = Sprintf("Failed to open ib device '%s'", ibv_get_device_name(dev));
                continue;
            }

            ibv_pd* pd = ibv_alloc_pd(ctx);
            if (!pd) {
                ibv_close_device(ctx);
                continue;
            }

            auto deviceCtx = std::make_shared<TDeviceCtx>(ctx, pd);

            ibv_device_attr devAttrs;
            err = ibv_query_device(ctx, &devAttrs);

            if (err < 0) {
                continue;
            }

            /*
             * TODO: Add ibv_query_gid_table support into arcadia ibv wrapper (contrib/libs/ibdrv) 
             * This extension allows to get type of GID index to skip unsupported RoCEv1 
             */

            for (uint8_t portNum = 1; portNum <= devAttrs.phys_port_cnt; portNum++) {
                ibv_port_attr portAttrs;
                err = ibv_query_port(ctx, portNum, &portAttrs);
                if (err == 0) {
                    if (portAttrs.state != IBV_PORT_ACTIVE) {
                        continue; //Skip non active ports
                    }

                    for (int gidIndex = 0; gidIndex < portAttrs.gid_tbl_len; gidIndex++ ) {
                        auto ctx = TRdmaCtx::Create(deviceCtx, portNum, gidIndex);
                        if (!ctx) {
                            continue;
                        }

                        CtxMap.emplace_back(ctx->GetGid(), ctx);
                    }
                }
            }
        }
        std::sort(CtxMap.begin(), CtxMap.end(),
            [](const auto& a, const auto& b) {
                if (std::equal_to<ibv_gid>()(a.first, b.first)) {
                    // Hack: Most implementations have RoCEv2 after RoCEv1, but we prefer RoCEv2 gid index 
                    return a.second->GetGidIndex() > b.second->GetGidIndex();
                }
                return std::less<ibv_gid>()(a.first, b.first);
            });

        // check for duplicates
        for (size_t i = 0; i < CtxMap.size(); ++i) {
            auto ctx = CtxMap[i].second;
            ctx->Impl->DeviceIndex = i;

            if (i > 0) {
                auto prevCtx = CtxMap[i - 1].second;
                if (std::equal_to<ibv_gid>()(prevCtx->GetGid(), ctx->GetGid())) {
                    Cerr << "Duplicate GID found: ctx1=" << prevCtx->ToString() << ", ctx2=" << ctx->ToString() << Endl;
                }
            }
        }
        Inited = true;
    }

private:
    TCtxsMap CtxMap;
    int ErrNo = 0;
    TString Err;
    std::mutex Mtx;
    bool Inited = false;
    bool LoadFail = false;

} RdmaLinkManager;

TRdmaCtx* GetCtx(int sockfd) {
    sockaddr_storage addr;
    socklen_t addrLen = sizeof(addr);
    if (getsockname(sockfd, reinterpret_cast<sockaddr*>(&addr), &addrLen) < 0) {
        Cerr << "getsockname failed: " << strerror(errno) << Endl;
        return nullptr;
    }
    sockaddr_in6* addr_in6 = (sockaddr_in6*)&addr;
    char str[INET6_ADDRSTRLEN];
    inet_ntop(AF_INET6, &addr_in6->sin6_addr, str, INET6_ADDRSTRLEN);
    return GetCtx(addr_in6->sin6_addr);
}

TRdmaCtx* GetCtx(const in6_addr& ip) {
    const ibv_gid* gid = reinterpret_cast<const ibv_gid*>(&ip);
    return RdmaLinkManager.GetCtx(*gid);
}

const TCtxsMap& GetAllCtxs() {
    return RdmaLinkManager.GetAllCtxs();
}

bool Init() {
    if (RdmaLinkManager.IsLoadFail()) {
        return false;
    }
    RdmaLinkManager.ScanDevices();
    return true;
}

#if not defined(_win32_)
in6_addr GetV6CompatAddr(const NInterconnect::TAddress& a) noexcept {
    switch (a.GetFamily()) {
        case AF_INET: {
            TAddress::TV6Addr addr;
            addr.s6_addr16[0] = 0;
            addr.s6_addr16[1] = 0;
            addr.s6_addr16[2] = 0;
            addr.s6_addr16[3] = 0;
            addr.s6_addr16[4] = 0;
            addr.s6_addr16[5] = Max<ui16>();
            addr.s6_addr16[6] = Max<ui16>();
            addr.s6_addr32[3] = a.Addr.Ipv4.sin_addr.s_addr;
            return addr;
        }
        case AF_INET6:
            return a.Addr.Ipv6.sin6_addr;
        default: {
            TAddress::TV6Addr addr;
            memset(&addr, 0, sizeof(addr));
            return addr;
        }
        break;
    }
}
#endif

TRdmaCtx* GetCtx(const NInterconnect::TAddress& addr) {
#if not defined(_win32_)
    return GetCtx(GetV6CompatAddr(addr));
#else
    return nullptr;
#endif

}

class TNetworkInterfaceCache {
public:
    TNetworkInterfaceCache() {
        Interfaces = NAddr::GetNetworkInterfaces();
        if (Interfaces.empty()) {
            Cerr << "Err: unable to get list of network interfaces." << Endl;
        }
    }
    TRdmaCtx* GetAndUpdate(const TString& interfaceName) {
        //TODO: Maybe implement invalidation and rescan ifaces
        {
            std::shared_lock lock(Mtx);
            auto it = Cache.find(interfaceName);
            if (it != Cache.end()) {
                return it->second;
            }
        }
        {
            std::unique_lock lock(Mtx);
            auto it = Cache.find(interfaceName);
            if (it != Cache.end()) {
                return it->second;
            }
            TRdmaCtx* ifaceCtx = nullptr;
            for (const auto& interface : Interfaces) {
                if (interface.Name == interfaceName) {
                    NInterconnect::TAddress address(*interface.Address);
                    if (TRdmaCtx* ctx = GetCtx(address)) {
                        if (!address.IsLinkLocal()) {
                            ifaceCtx = ctx;
                            break;
                        }
                        if (!ifaceCtx) {
                            ifaceCtx = ctx;
                        }
                    }
                }
            }
            if (ifaceCtx) {
                Cache[interfaceName] = ifaceCtx;
            }
            return ifaceCtx;
        }
    }
private:
    std::unordered_map<TString, TRdmaCtx*> Cache;
    std::shared_mutex Mtx;
    NAddr::TNetworkInterfaceList Interfaces;
};

TRdmaCtx* GetCtxByInterface(const TString& interfaceName) {
    static TNetworkInterfaceCache cache;
    return cache.GetAndUpdate(interfaceName);
}

}
