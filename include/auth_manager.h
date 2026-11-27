#pragma once

#include <string>
#include <unordered_map>
#include <shared_mutex>
#include <optional>
#include <cstdint>

// ──────────────────────────────────────────────────────────
// AuthUser: the verified identity attached to every request
// ──────────────────────────────────────────────────────────
enum class Role : uint8_t {
    viewer     = 0,
    op         = 1,   // "operator" is a reserved keyword in C++
    supervisor = 2,
    admin      = 3
};

inline const char* role_to_str(Role r) {
    switch (r) {
        case Role::viewer:     return "viewer";
        case Role::op:         return "operator";
        case Role::supervisor: return "supervisor";
        case Role::admin:      return "admin";
    }
    return "viewer";
}

inline std::optional<Role> role_from_str(const std::string& s) {
    if (s == "viewer")     return Role::viewer;
    if (s == "operator")   return Role::op;
    if (s == "supervisor") return Role::supervisor;
    if (s == "admin")      return Role::admin;
    return std::nullopt;
}

inline bool role_at_least(Role actual, Role required) {
    return static_cast<uint8_t>(actual) >= static_cast<uint8_t>(required);
}

struct AuthUser {
    std::string google_subject;   // "sub" claim – stable Google ID
    std::string email;            // "email" claim
    Role        role = Role::viewer;
};

// ──────────────────────────────────────────────────────────
// JwkEntry: one RSA public key from Google's JWKS endpoint
// ──────────────────────────────────────────────────────────
struct JwkEntry {
    std::string kid;
    std::string n;    // base64url-encoded modulus
    std::string e;    // base64url-encoded exponent
};

// ──────────────────────────────────────────────────────────
// AuthManager
//   • fetches / caches Google JWKS
//   • verifies Google ID-token JWTs (RS256, iss, aud, exp)
//   • does NOT touch the DB – role lookup is done in HTTPServer
//     using TelemetryDB after verification succeeds
// ──────────────────────────────────────────────────────────
class AuthManager {
public:
    // google_client_id: your OAuth2 client ID (aud claim must match)
    explicit AuthManager(std::string google_client_id);

    // Verify a raw Bearer token.
    // On success fills `out` with sub + email (role is NOT set here).
    // Returns false and sets error_msg on any failure.
    bool verify_id_token(const std::string& token,
                         AuthUser&          out,
                         std::string&       error_msg);

private:
    // JWKS cache
    bool refresh_jwks(std::string& error_msg);
    std::optional<JwkEntry> find_key(const std::string& kid) const;

    std::string                              google_client_id_;
    mutable std::shared_mutex                jwks_mutex_;
    std::unordered_map<std::string, JwkEntry> jwks_cache_;  // kid → entry
    uint64_t                                 cache_expires_ms_ = 0;

    static constexpr const char* JWKS_URL =
        "https://www.googleapis.com/oauth2/v3/certs";
    static constexpr uint64_t FALLBACK_CACHE_DURATION_MS = 3600 * 1000ULL; // 1 h
};
