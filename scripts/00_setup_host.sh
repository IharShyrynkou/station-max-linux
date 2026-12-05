#!/usr/bin/env bash
# Step 00: Prepare the HOST machine (where the pipeline is run from).
#
# This installs/verifies the host-side dependencies required by the rest of
# the pipeline. It is written primarily for Debian Linux (apt-get) and keeps
# macOS fallbacks so it also works on macOS. It is idempotent: safe to re-run.
#
# Run it BEFORE full_deploy.sh / 01_setup_server.sh on a fresh Debian host:
#   ./scripts/00_setup_host.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

log()  { echo "[*] $*"; }
ok()   { echo "[+] $*"; }
warn() { echo "[!] $*"; }

# ---------------------------------------------------------------------------
# Detect host OS family
# ---------------------------------------------------------------------------
os_family() {
    if [ "$(uname -s)" = "Darwin" ]; then
        echo "macos"
        return
    fi
    if [ -f /etc/os-release ]; then
        local id=""
        id="$(. /etc/os-release 2>/dev/null && echo "${ID:-}" || true)"
        case "${id}" in
            debian|ubuntu) echo "debian"; return ;;
        esac
    fi
    echo "unknown"
}

OS="$(os_family)"
log "Detected host OS family: ${OS}"

use_apt() {
    [ "${OS}" = "debian" ] && command -v apt-get >/dev/null 2>&1
}

install_deb() {
    local pkgs=("$@")
    log "Installing Debian packages: ${pkgs[*]}"
    sudo apt-get update
    sudo apt-get install -y "${pkgs[@]}"
}

# ---------------------------------------------------------------------------
# python3 (station-stream.py, airplay2 install.py, config patches)
# ---------------------------------------------------------------------------
if command -v python3 >/dev/null 2>&1; then
    ok "python3: $(python3 --version 2>&1)"
elif use_apt; then
    install_deb python3
else
    warn "python3 not found (needed for station-stream.py / install.py)"
fi

# ---------------------------------------------------------------------------
# netcat (port checks in 03_exploit_root.sh / update.sh)
# ---------------------------------------------------------------------------
if command -v nc >/dev/null 2>&1; then
    ok "nc (netcat): $(command -v nc)"
elif use_apt; then
    install_deb netcat-openbsd
else
    warn "nc not found (used for port checks; install 'netcat-openbsd' on Debian)"
fi

# ---------------------------------------------------------------------------
# iproute2 (ip / hostname -I for automatic IP detection)
# ---------------------------------------------------------------------------
if command -v ip >/dev/null 2>&1; then
    ok "ip (iproute2): $(command -v ip)"
elif use_apt; then
    install_deb iproute2
else
    warn "ip not found (used for IP auto-detection)"
fi

# ---------------------------------------------------------------------------
# OpenSSH client (ssh / ssh-keygen to server or station)
# ---------------------------------------------------------------------------
if command -v ssh >/dev/null 2>&1 && command -v ssh-keygen >/dev/null 2>&1; then
    ok "ssh / ssh-keygen: $(command -v ssh)"
elif use_apt; then
    install_deb openssh-client
else
    warn "ssh not found (needed for server deployment; install openssh-client)"
fi

# ---------------------------------------------------------------------------
# curl / openssl (server setup, downloads)
# ---------------------------------------------------------------------------
if command -v curl >/dev/null 2>&1 && command -v openssl >/dev/null 2>&1; then
    ok "curl / openssl: present"
elif use_apt; then
    install_deb curl openssl
else
    warn "curl/openssl not found (needed for server setup)"
fi

# ---------------------------------------------------------------------------
# git (clones the upstream quasar-bridge repository in 05_deploy_bridge.sh)
# ---------------------------------------------------------------------------
if command -v git >/dev/null 2>&1; then
    ok "git: $(command -v git)"
elif use_apt; then
    install_deb git
else
    warn "git not found (needed by 05_deploy_bridge.sh to clone quasar-bridge)"
fi

# ---------------------------------------------------------------------------
# lsof / fuser (monitor OTA download progress in 02_trigger_downgrade.sh)
# ---------------------------------------------------------------------------
if command -v lsof >/dev/null 2>&1 && command -v fuser >/dev/null 2>&1; then
    ok "lsof / fuser: present"
elif use_apt; then
    install_deb lsof psmisc
else
    warn "lsof/fuser not found (used to monitor the OTA download in step 02)"
fi

# ---------------------------------------------------------------------------
# Go (optional: builds quasar-bridge from source; prebuilt binary fallback exists)
# ---------------------------------------------------------------------------
if command -v go >/dev/null 2>&1; then
    ok "go: $(go version 2>&1)"
elif use_apt; then
    log "go not found — installing (optional, only needed to build quasar-bridge from source)"
    if ! install_deb golang; then
        warn "golang install failed; quasar-bridge will use the prebuilt binary in binaries/"
    fi
else
    warn "go not found (optional; quasar-bridge falls back to the prebuilt binary)"
fi

# ---------------------------------------------------------------------------
# Android platform-tools (adb) — needed by 03_exploit_root.sh / 04_install_apps.sh
# ---------------------------------------------------------------------------
find_adb() {
    local candidates=()
    [ -n "${ANDROID_HOME:-}" ] && candidates+=("${ANDROID_HOME}/platform-tools/adb")
    candidates+=("${HOME}/Android/Sdk/platform-tools/adb")
    candidates+=("${HOME}/Library/Android/sdk/platform-tools/adb")
    local c
    for c in "${candidates[@]}"; do
        if [ -x "${c}" ]; then
            echo "${c}"
            return 0
        fi
    done
    if command -v adb >/dev/null 2>&1; then
        command -v adb
        return 0
    fi
    return 1
}

ADB="$(find_adb || true)"
if [ -n "${ADB}" ]; then
    ok "adb: ${ADB}"
else
    if use_apt; then
        warn "adb not found. On Debian, install Android platform-tools:"
        warn "  https://developer.android.com/tools/releases/platform-tools"
        warn "  or set ANDROID_HOME to your Android SDK directory."
    else
        warn "adb not found (install Android platform-tools via Android Studio)"
    fi
fi

echo ""
ok "Host preparation complete."
echo "Next steps:"
echo "  1. ./scripts/01_setup_server.sh <SERVER_IP>   (or run scripts/full_deploy.sh for the full flow)"
echo "  2. ./scripts/03_exploit_root.sh <STATION_IP>  (if not using full_deploy.sh)"
