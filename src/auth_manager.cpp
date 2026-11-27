#include "auth_manager.h"

#include <nlohmann/json.hpp>
#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/core_names.h>
#include <openssl/param_build.h>
#include <openssl/bn.h>
#include <openssl/err.h>

#include <iostream>
#include <sstream>
#include <chrono>
#include <cstring>
#include <vector>
#include <stdexcept>

using json = nlohmann::json;
using namespace std::chrono;

// ─── helpers ────────────────────────────────────────────────────────────────

namespace {

uint64_t now_ms() {
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

// libcurl write callback – appends received data to a std::string
size_t curl_write_cb(char* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* s = static_cast<std::string*>(userdata);
    s->append(ptr, size * nmemb);
    return size * nmemb;
}

// libcurl header callback – looks for Cache-Control: max-age=N
// and writes the value (in ms) to the uint64_t pointed to by userdata
size_t curl_header_cb(char* buffer, size_t size, size_t nitems, void* userdata) {
    auto* out = static_cast<uint64_t*>(userdata);
    std::string line(buffer, size * nitems);
    // header format: "Cache-Control: max-age=NNN, ...\r\n"
    if (line.find("Cache-Control") != std::string::npos ||
        line.find("cache-control") != std::string::npos) {
        auto pos = line.find("max-age=");
        if (pos != std::string::npos) {
            pos += 8;
            uint64_t secs = std::stoull(line.substr(pos));
            *out = secs * 1000ULL;
        }
    }
    return size * nitems;
}

// RFC 4648 base64url decode (no padding required)
std::vector<uint8_t> base64url_decode(const std::string& in) {
    std::string s = in;
    // convert to standard base64
    for (char& c : s) {
        if (c == '-') c = '+';
        else if (c == '_') c = '/';
    }
    while (s.size() % 4 != 0) s += '=';

    std::vector<uint8_t> out;
    out.resize(s.size());   // upper bound

    // Use OpenSSL EVP base64
    BIO* b64  = BIO_new(BIO_f_base64());
    BIO* bmem = BIO_new_mem_buf(s.data(), static_cast<int>(s.size()));
    bmem = BIO_push(b64, bmem);
    BIO_set_flags(bmem, BIO_FLAGS_BASE64_NO_NL);
    int decoded_len = BIO_read(bmem, out.data(), static_cast<int>(out.size()));
    BIO_free_all(bmem);

    if (decoded_len < 0) {
        return {};
    }
    out.resize(static_cast<size_t>(decoded_len));
    return out;
}

// Split a JWT into [header, payload, signature] parts
bool split_jwt(const std::string& token,
               std::string& header_b64,
               std::string& payload_b64,
               std::string& sig_b64) {
    size_t p1 = token.find('.');
    if (p1 == std::string::npos) return false;
    size_t p2 = token.find('.', p1 + 1);
    if (p2 == std::string::npos) return false;

    header_b64  = token.substr(0, p1);
    payload_b64 = token.substr(p1 + 1, p2 - p1 - 1);
    sig_b64     = token.substr(p2 + 1);
    return true;
}

// Reconstruct an RSA EVP_PKEY from base64url-encoded n and e
// Uses the modern OpenSSL 3 EVP_PKEY_fromdata API — no deprecated RSA_* calls.
EVP_PKEY* build_rsa_public_key(const std::string& n_b64,
                               const std::string& e_b64) {
    auto n_bytes = base64url_decode(n_b64);
    auto e_bytes = base64url_decode(e_b64);
    if (n_bytes.empty() || e_bytes.empty()) return nullptr;

    BIGNUM* n_bn = BN_bin2bn(n_bytes.data(), static_cast<int>(n_bytes.size()), nullptr);
    BIGNUM* e_bn = BN_bin2bn(e_bytes.data(), static_cast<int>(e_bytes.size()), nullptr);
    if (!n_bn || !e_bn) {
        BN_free(n_bn);
        BN_free(e_bn);
        return nullptr;
    }

    OSSL_PARAM_BLD* bld = OSSL_PARAM_BLD_new();
    OSSL_PARAM_BLD_push_BN(bld, OSSL_PKEY_PARAM_RSA_N, n_bn);
    OSSL_PARAM_BLD_push_BN(bld, OSSL_PKEY_PARAM_RSA_E, e_bn);
    OSSL_PARAM* params = OSSL_PARAM_BLD_to_param(bld);
    OSSL_PARAM_BLD_free(bld);
    BN_free(n_bn);
    BN_free(e_bn);

    if (!params) return nullptr;

    EVP_PKEY_CTX* ctx = EVP_PKEY_CTX_new_from_name(nullptr, "RSA", nullptr);
    EVP_PKEY* pkey = nullptr;
    if (ctx &&
        EVP_PKEY_fromdata_init(ctx) == 1 &&
        EVP_PKEY_fromdata(ctx, &pkey, EVP_PKEY_PUBLIC_KEY, params) != 1) {
        pkey = nullptr;
    }
    EVP_PKEY_CTX_free(ctx);
    OSSL_PARAM_free(params);
    return pkey;
}

// Verify RS256 signature
// signing_input = header_b64 + "." + payload_b64  (the original bytes)
bool verify_rs256(const std::string& signing_input,
                  const std::vector<uint8_t>& signature,
                  EVP_PKEY* pkey) {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    if (!ctx) return false;

    bool ok = false;
    if (EVP_DigestVerifyInit(ctx, nullptr, EVP_sha256(), nullptr, pkey) == 1 &&
        EVP_DigestVerifyUpdate(ctx,
            reinterpret_cast<const uint8_t*>(signing_input.data()),
            signing_input.size()) == 1) {
        int rc = EVP_DigestVerifyFinal(ctx, signature.data(), signature.size());
        ok = (rc == 1);
    }
    EVP_MD_CTX_free(ctx);
    return ok;
}

} // anonymous namespace

// ─── AuthManager ────────────────────────────────────────────────────────────

AuthManager::AuthManager(std::string google_client_id)
    : google_client_id_(std::move(google_client_id)) {
    // curl global init is safe to call multiple times
    curl_global_init(CURL_GLOBAL_DEFAULT);
}

// ---- JWKS refresh (called with write-lock already held outside) -------------

bool AuthManager::refresh_jwks(std::string& error_msg) {
    std::string body;
    uint64_t max_age_ms = FALLBACK_CACHE_DURATION_MS;

    CURL* curl = curl_easy_init();
    if (!curl) {
        error_msg = "curl_easy_init failed";
        return false;
    }

    curl_easy_setopt(curl, CURLOPT_URL, JWKS_URL);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, curl_header_cb);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &max_age_ms);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 10L);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);

    CURLcode rc = curl_easy_perform(curl);
    long http_code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
    curl_easy_cleanup(curl);

    if (rc != CURLE_OK) {
        error_msg = std::string("JWKS fetch curl error: ") + curl_easy_strerror(rc);
        return false;
    }
    if (http_code != 200) {
        error_msg = "JWKS fetch returned HTTP " + std::to_string(http_code);
        return false;
    }

    // Parse JWKS JSON
    try {
        auto jwks = json::parse(body);
        // Acquire write lock before mutating cache
        std::unique_lock<std::shared_mutex> lk(jwks_mutex_);
        jwks_cache_.clear();
        for (const auto& key : jwks.at("keys")) {
            if (key.value("kty", "") != "RSA" ||
                key.value("use", "") != "sig") {
                continue;
            }
            JwkEntry entry;
            entry.kid = key.at("kid").get<std::string>();
            entry.n   = key.at("n").get<std::string>();
            entry.e   = key.at("e").get<std::string>();
            jwks_cache_[entry.kid] = std::move(entry);
        }
        cache_expires_ms_ = now_ms() + max_age_ms;
        std::cout << "[AuthManager] JWKS refreshed ("
                  << jwks_cache_.size() << " keys, expires in "
                  << max_age_ms / 1000 << "s)\n";
    } catch (const std::exception& ex) {
        error_msg = std::string("JWKS JSON parse error: ") + ex.what();
        return false;
    }
    return true;
}

std::optional<JwkEntry> AuthManager::find_key(const std::string& kid) const {
    std::shared_lock<std::shared_mutex> lk(jwks_mutex_);
    auto it = jwks_cache_.find(kid);
    if (it == jwks_cache_.end()) return std::nullopt;
    return it->second;
}

// ---- Public: verify_id_token ------------------------------------------------

bool AuthManager::verify_id_token(const std::string& token,
                                   AuthUser&          out,
                                   std::string&       error_msg) {
    // 1. Split JWT
    std::string header_b64, payload_b64, sig_b64;
    if (!split_jwt(token, header_b64, payload_b64, sig_b64)) {
        error_msg = "malformed JWT: expected 3 dot-separated parts";
        return false;
    }

    // 2. Decode header JSON → get kid
    auto header_bytes = base64url_decode(header_b64);
    if (header_bytes.empty()) {
        error_msg = "JWT header base64url decode failed";
        return false;
    }
    std::string kid;
    std::string alg;
    try {
        auto header_json = json::parse(header_bytes.begin(), header_bytes.end());
        kid = header_json.value("kid", std::string{});
        alg = header_json.value("alg", std::string{});
    } catch (...) {
        error_msg = "JWT header JSON parse failed";
        return false;
    }

    if (alg != "RS256") {
        error_msg = "unsupported JWT algorithm: " + alg;
        return false;
    }
    if (kid.empty()) {
        error_msg = "JWT header missing kid";
        return false;
    }

    // 3. Find the JWK (refresh JWKS if stale or key not found)
    bool needs_refresh = false;
    {
        std::shared_lock<std::shared_mutex> lk(jwks_mutex_);
        needs_refresh = (now_ms() >= cache_expires_ms_) ||
                        (jwks_cache_.find(kid) == jwks_cache_.end());
    }
    if (needs_refresh) {
        if (!refresh_jwks(error_msg)) {
            return false;
        }
    }

    auto jwk_opt = find_key(kid);
    if (!jwk_opt) {
        // Even after refresh we don't have this kid — token is from an unknown key
        error_msg = "no JWK found for kid=" + kid;
        return false;
    }

    // 4. Build RSA public key & verify RS256 signature
    EVP_PKEY* pkey = build_rsa_public_key(jwk_opt->n, jwk_opt->e);
    if (!pkey) {
        error_msg = "failed to reconstruct RSA public key from JWK";
        return false;
    }

    std::string signing_input = header_b64 + "." + payload_b64;
    auto sig_bytes = base64url_decode(sig_b64);
    bool sig_ok = verify_rs256(signing_input, sig_bytes, pkey);
    EVP_PKEY_free(pkey);

    if (!sig_ok) {
        error_msg = "JWT signature verification failed";
        return false;
    }

    // 5. Decode payload claims
    auto payload_bytes = base64url_decode(payload_b64);
    if (payload_bytes.empty()) {
        error_msg = "JWT payload base64url decode failed";
        return false;
    }
    json claims;
    try {
        claims = json::parse(payload_bytes.begin(), payload_bytes.end());
    } catch (...) {
        error_msg = "JWT payload JSON parse failed";
        return false;
    }

    // 6. Validate issuer
    std::string iss = claims.value("iss", std::string{});
    if (iss != "accounts.google.com" && iss != "https://accounts.google.com") {
        error_msg = "JWT issuer invalid: " + iss;
        return false;
    }

    // 7. Validate audience
    // aud can be a string or a JSON array
    bool aud_ok = false;
    if (claims.contains("aud")) {
        const auto& aud = claims["aud"];
        if (aud.is_string()) {
            aud_ok = (aud.get<std::string>() == google_client_id_);
        } else if (aud.is_array()) {
            for (const auto& a : aud) {
                if (a.is_string() && a.get<std::string>() == google_client_id_) {
                    aud_ok = true;
                    break;
                }
            }
        }
    }
    if (!aud_ok) {
        error_msg = "JWT audience does not match GOOGLE_CLIENT_ID";
        return false;
    }

    // 8. Validate expiry
    uint64_t exp = claims.value("exp", uint64_t{0});
    uint64_t now_secs = now_ms() / 1000;
    if (exp == 0 || now_secs > exp) {
        error_msg = "JWT has expired (exp=" + std::to_string(exp) + ")";
        return false;
    }

    // 9. Extract identity
    std::string sub   = claims.value("sub", std::string{});
    std::string email = claims.value("email", std::string{});

    if (sub.empty()) {
        error_msg = "JWT missing sub claim";
        return false;
    }

    out.google_subject = sub;
    out.email          = email;
    // role is NOT set here – TelemetryDB provides it
    return true;
}
