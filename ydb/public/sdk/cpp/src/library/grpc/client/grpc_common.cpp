#include "grpc_common.h"

#include <library/cpp/openssl/holders/holder.h>

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <tuple>
#include <string_view>
#include <string>

namespace NYdbGrpc {
inline namespace Dev {

namespace {

std::string DrainOpenSslErrors() {
    std::string out;
    unsigned long e = 0;
    while ((e = ERR_get_error()) != 0) {
        char buf[256];
        ERR_error_string_n(e, buf, sizeof(buf));
        if (!out.empty()) {
            out += "; ";
        }
        out += buf;
    }
    if (out.empty()) {
        return "OpenSSL error queue empty";
    }
    return out;
}

X509* ReadX509FromBio(BIO* bio) {
    return PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
}

EVP_PKEY* ReadPrivateKeyFromBio(BIO* bio) {
    return PEM_read_bio_PrivateKey(bio, nullptr, nullptr, nullptr);
}

bool ValidateRootCertificates(const std::string& pemRootCerts, std::string& errorMessage) {
    if (pemRootCerts.empty()) {
        return true;
    }

    using TBioHolder = NOpenSSL::THolder<BIO, BIO_new_mem_buf, BIO_free, const void*, int>;
    TBioHolder rootCertsBio(pemRootCerts.data(), static_cast<int>(pemRootCerts.size()));

    ERR_clear_error();
    size_t certsParsed = 0;
    while (true) {
        std::unique_ptr<X509, decltype(&X509_free)> cert(
            PEM_read_bio_X509_AUX(rootCertsBio, nullptr, nullptr, nullptr),
            &X509_free);
        if (!cert) {
            if (certsParsed == 0) {
                errorMessage = "root CA PEM: failed to parse certificate #1: " + DrainOpenSslErrors();
                return false;
            }

            // gRPC treats a read error as the end of the bundle and uses all
            // certificates parsed before it.
            ERR_clear_error();
            break;
        }

        // Match gRPC trust store semantics: with X509_V_FLAG_PARTIAL_CHAIN an
        // explicitly trusted non-CA certificate may also be a trust anchor.
        ERR_clear_error();
        ++certsParsed;
    }

    return true;
}

} // namespace

struct TEndpointGeneration::TRoute {
    using TKey = std::tuple<std::string, std::string, bool, bool, std::string_view, std::string_view, std::string_view>;
    struct TRegistry {
        const grpc::SslCredentialsOptions Plain;
        std::mutex Mutex;
        std::multimap<TKey, std::weak_ptr<TRoute>> Routes;
    };
    inline static std::atomic_uint64_t NextId = 0;
    const uint64_t Initial = ++NextId;
    std::atomic_uint64_t Current{Initial};
    std::atomic_uint64_t Removals = 0;
    std::shared_ptr<const grpc::SslCredentialsOptions> Ssl; // Owns the PEM strings in the index.
    TRegistry* Owner = nullptr;
    decltype(TRegistry::Routes)::iterator Position;

    ~TRoute() {
        if (Owner) {
            std::lock_guard guard(Owner->Mutex);
            Owner->Routes.erase(Position);
        }
    }
};

TEndpointGeneration TEndpointGeneration::Get(std::string locator, const std::string& sni, bool useXds, std::shared_ptr<const grpc::SslCredentialsOptions> ssl) {
    static auto* const registry = new TRoute::TRegistry;
    const auto& pem = ssl ? *ssl : registry->Plain;
    TRoute::TKey key{std::move(locator), sni, useXds, bool(ssl), pem.pem_root_certs, pem.pem_cert_chain, pem.pem_private_key};
    std::lock_guard guard(registry->Mutex);
    const auto [first, end] = registry->Routes.equal_range(key);
    if (first != end) {
        if (auto route = std::prev(end)->second.lock()) {
            return {route, route->Current.load()};
        }
    }
    auto route = std::make_shared<TRoute>();
    route->Ssl = std::move(ssl);
    route->Position = registry->Routes.emplace_hint(end, std::move(key), route);
    route->Owner = registry;
    return {route, route->Initial};
}

TEndpointGeneration TEndpointGeneration::Latest() const {
    return {Route, Route->Current.load()};
}

void TEndpointGeneration::Retire() const {
    ++Route->Removals;
    auto expected = Id;
    Route->Current.compare_exchange_strong(expected, ++TRoute::NextId);
}

std::string TEndpointGeneration::AddressKey() const {
    return std::get<0>(Route->Position->first) + '\0'; // A gRPC target cannot contain NUL.
}

uint64_t TEndpointGeneration::RemovalCount() const {
    return Route->Removals.load();
}

std::string TEndpointGeneration::PoolKey() const {
    return AddressKey() + std::to_string(Id);
}

std::shared_ptr<const TEndpointBinding> TEndpointBinding::Bootstrap(TEndpointGeneration generation) {
    generation.Id = generation.Route->Initial;
    return std::make_shared<TEndpointBinding>(generation, std::weak_ptr<TChannelPool>{}, generation.PoolKey());
}

void TEndpointGeneration::SetChannelArgs(grpc::ChannelArguments& args) const {
    if (Id != Route->Initial) {
        args.SetString("ydb.endpoint_generation", NYdb::TStringType{std::to_string(Id)});
    }
}

bool ValidateTlsCredentials(const grpc::SslCredentialsOptions& sslCredentials, std::string& errorMessage) {
    errorMessage.clear();

    if (!ValidateRootCertificates(sslCredentials.pem_root_certs, errorMessage)) {
        return false;
    }

    const bool hasClientCert = !sslCredentials.pem_cert_chain.empty();
    const bool hasPrivateKey = !sslCredentials.pem_private_key.empty();
    if (!hasClientCert && !hasPrivateKey) {
        return true;
    }
    if (!hasClientCert || !hasPrivateKey) {
        errorMessage = "client TLS: certificate and private key must both be set";
        return false;
    }

    using TSslCtxHolder = NOpenSSL::THolder<SSL_CTX, SSL_CTX_new, SSL_CTX_free, const SSL_METHOD*>;
    using TBioHolder = NOpenSSL::THolder<BIO, BIO_new_mem_buf, BIO_free, const void*, int>;
    using TX509Holder = NOpenSSL::THolder<X509, ReadX509FromBio, X509_free, BIO*>;
    using TPkeyHolder = NOpenSSL::THolder<EVP_PKEY, ReadPrivateKeyFromBio, EVP_PKEY_free, BIO*>;
    try {
        ERR_clear_error();
        TSslCtxHolder sslCtx(TLS_method());
        TBioHolder certBio(sslCredentials.pem_cert_chain.data(), static_cast<int>(sslCredentials.pem_cert_chain.size()));
        TX509Holder cert(certBio);
        if (SSL_CTX_use_certificate(sslCtx, cert) != 1) {
            errorMessage = "client certificate: " + DrainOpenSslErrors();
            return false;
        }
        ERR_clear_error();
        TBioHolder keyBio(sslCredentials.pem_private_key.data(), static_cast<int>(sslCredentials.pem_private_key.size()));
        TPkeyHolder privateKey(keyBio);
        if (SSL_CTX_use_PrivateKey(sslCtx, privateKey) != 1) {
            errorMessage = "client private key: " + DrainOpenSslErrors();
            return false;
        }
        ERR_clear_error();
        if (SSL_CTX_check_private_key(sslCtx) != 1) {
            errorMessage = "client cert/key: " + DrainOpenSslErrors();
            return false;
        }
    } catch (const std::exception& e) {
        ERR_clear_error();
        errorMessage = std::string("client TLS: ") + e.what();
        return false;
    }
    ERR_clear_error();
    return true;
}

}
}
