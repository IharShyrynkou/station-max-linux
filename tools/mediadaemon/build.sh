#!/usr/bin/env bash
# Build mediaseeker.dex from MediaDaemon.java / MediaSeeker.java.
# Cross-platform: Debian/Ubuntu (Android SDK under ~/Android/Sdk, JDK via apt)
# and macOS (Android Studio JBR, ~/Library/Android/sdk).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# --- Find javac --------------------------------------------------------------
find_javac() {
    # 1) Explicit JAVA_HOME
    if [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/javac" ]; then
        echo "${JAVA_HOME}/bin/javac"
        return 0
    fi
    # 2) javac in PATH (e.g. openjdk-17-jdk-headless on Debian)
    if command -v javac >/dev/null 2>&1; then
        command -v javac
        return 0
    fi
    # 3) macOS: Android Studio embedded JBR
    if [ -x "/Applications/Android Studio.app/Contents/jbr/Contents/Home/bin/javac" ]; then
        echo "/Applications/Android Studio.app/Contents/jbr/Contents/Home/bin/javac"
        return 0
    fi
    # 4) macOS: system Java via java_home
    if [ -d "/Library/Java/JavaVirtualMachines" ]; then
        local jh
        jh="$(/usr/libexec/java_home 2>/dev/null || true)"
        if [ -n "${jh}" ] && [ -x "${jh}/bin/javac" ]; then
            echo "${jh}/bin/javac"
            return 0
        fi
    fi
    return 1
}

JAVAC="$(find_javac || true)"
if [ -z "${JAVAC}" ]; then
    echo "Error: javac not found." >&2
    echo "  Debian: sudo apt-get install -y openjdk-17-jdk-headless" >&2
    echo "  macOS:  install Android Studio or a JDK and set JAVA_HOME" >&2
    exit 1
fi
echo "[*] Using javac: ${JAVAC}"

# --- Find Android SDK root ----------------------------------------------------
find_sdk_root() {
    local candidates=()
    [ -n "${ANDROID_HOME:-}" ] && candidates+=("${ANDROID_HOME}")
    candidates+=("${HOME}/Android/Sdk")          # Linux/Debian default
    candidates+=("${HOME}/Library/Android/sdk")   # macOS default
    local c
    for c in "${candidates[@]}"; do
        if [ -d "${c}/platforms" ] || [ -d "${c}/build-tools" ]; then
            echo "${c}"
            return 0
        fi
    done
    return 1
}

SDK_ROOT="$(find_sdk_root || true)"
if [ -z "${SDK_ROOT}" ]; then
    echo "Error: Android SDK not found." >&2
    echo "  Debian: set ANDROID_HOME to your Android SDK directory" >&2
    echo "  macOS:  install the SDK via Android Studio (~/Library/Android/sdk)" >&2
    exit 1
fi
echo "[*] Using Android SDK: ${SDK_ROOT}"

# --- Find android.jar ---------------------------------------------------------
ANDROID_JAR="$(find "${SDK_ROOT}/platforms" -name "android.jar" 2>/dev/null | sort -V | tail -n 1)"
if [ -z "${ANDROID_JAR}" ]; then
    echo "Error: android.jar not found in ${SDK_ROOT}/platforms (install platform android-23 via sdkmanager)" >&2
    exit 1
fi

# --- Find d8 ------------------------------------------------------------------
D8_BIN="$(find "${SDK_ROOT}/build-tools" -name "d8" 2>/dev/null | sort -V | tail -n 1)"
if [ -z "${D8_BIN}" ]; then
    echo "Error: d8 not found in ${SDK_ROOT}/build-tools (install build-tools via sdkmanager)" >&2
    exit 1
fi

echo "[*] Compiling MediaDaemon & MediaSeeker"
echo "[*] Using android.jar: ${ANDROID_JAR}"
echo "[*] Using d8: ${D8_BIN}"

BUILD_TMP="$(mktemp -d)"
trap 'rm -rf "${BUILD_TMP}"' EXIT

"${JAVAC}" -cp "${ANDROID_JAR}" -d "${BUILD_TMP}" "${SCRIPT_DIR}/MediaDaemon.java" "${SCRIPT_DIR}/MediaSeeker.java"
"${D8_BIN}" --lib "${ANDROID_JAR}" --output "${BUILD_TMP}" "${BUILD_TMP}"/*.class

cp "${BUILD_TMP}/classes.dex" "${BASE_DIR}/binaries/mediaseeker.dex"
cp "${BUILD_TMP}/classes.dex" "${BASE_DIR}/configs/odm/mediaseeker.dex"

echo "[+] Successfully built binaries/mediaseeker.dex and configs/odm/mediaseeker.dex"
