#pragma once

#include "morphekv/morphekv.hpp"

#include <algorithm>
#include <cstdint>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace morphekv {

class Engine;

static constexpr uint32_t INTERNAL_UID = 0xFFFFFFFFu;
static constexpr uint32_t ADMIN_UID = 0u;

enum class Permission : uint8_t {
    NONE  = 0,
    READ  = 1u << 0,
    WRITE = 1u << 1,
    ADMIN = 1u << 2,
};

inline Permission operator|(Permission a, Permission b) noexcept {
    return static_cast<Permission>(static_cast<uint8_t>(a) | static_cast<uint8_t>(b));
}

inline bool operator&(Permission a, Permission b) noexcept {
    return (static_cast<uint8_t>(a) & static_cast<uint8_t>(b)) != 0;
}

struct UserIdentity {
    uint32_t uid{0};
    std::string name;
    std::string public_key;

    bool operator==(const UserIdentity& other) const = default;
    bool operator==(uint32_t id) const noexcept { return uid == id; }
    friend bool operator==(uint32_t id, const UserIdentity& u) noexcept { return u.uid == id; }
};

inline bool operator==(const std::optional<UserIdentity>& opt, uint32_t id) noexcept {
    return opt.has_value() && opt->uid == id;
}

inline bool operator==(uint32_t id, const std::optional<UserIdentity>& opt) noexcept {
    return opt.has_value() && opt->uid == id;
}

class CredentialManager {
public:
    explicit CredentialManager(Engine* engine = nullptr) noexcept : engine_(engine) {}

    bool register_user(uint32_t uid, const std::string& name, const std::string& public_key) {
        std::unique_lock lock(mutex_);
        if (users_.contains(uid)) return false;
        UserIdentity user{uid, name, public_key};
        users_[uid] = user;
        if (!public_key.empty()) {
            key_to_uid_[public_key] = uid;
        }
        return true;
    }

    std::optional<UserIdentity> get_user_by_key(const std::string& public_key) const {
        if (public_key.empty()) return std::nullopt;
        std::shared_lock lock(mutex_);
        auto it = key_to_uid_.find(public_key);
        if (it == key_to_uid_.end()) return std::nullopt;
        return users_.at(it->second);
    }

    void set_acl(uint32_t uid, const std::string& prefix, Permission perm) {
        std::unique_lock lock(mutex_);
        auto& acls = user_acls_[uid];
        acls.erase(
            std::remove_if(acls.begin(), acls.end(),
                           [&](const ACLRule& r) { return r.prefix == prefix; }),
            acls.end());
        acls.push_back({prefix, perm});
        std::sort(acls.begin(), acls.end(), [](const ACLRule& a, const ACLRule& b) {
            return a.prefix.length() > b.prefix.length();
        });
    }

    Permission check_permission(uint32_t uid, std::string_view key) const {
        if (morphekv_creds_is_privileged(uid)) return Permission::ADMIN;
        std::shared_lock lock(mutex_);
        auto it = user_acls_.find(uid);
        if (it == user_acls_.end()) return Permission::NONE;
        const telos_slice_u8 ks = as_slice(key);
        for (const auto& rule : it->second) {
            if (morphekv_creds_rule_matches(ks, as_slice(rule.prefix))) {
                return rule.perm;
            }
        }
        return Permission::NONE;
    }

private:
    struct ACLRule {
        std::string prefix;
        Permission perm;
    };

    Engine* engine_{nullptr};
    std::unordered_map<std::string, uint32_t> key_to_uid_;
    std::unordered_map<uint32_t, UserIdentity> users_;
    std::unordered_map<uint32_t, std::vector<ACLRule>> user_acls_;
    mutable std::shared_mutex mutex_;
};

} // namespace morphekv
