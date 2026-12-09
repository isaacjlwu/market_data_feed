#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deps="${root}/build/deps"
packages_dir="${deps}/packages"
sysroot="${deps}/sysroot"
cppcommon="${deps}/CppCommon"
cppcommon_commit="b6b9927fc4cb3a7bcba499d7306961e720bdf59f"
with_reference=false
if [[ ${1:-} == "--with-reference" ]]; then
  with_reference=true
elif (( $# != 0 )); then
  printf 'usage: %s [--with-reference]\n' "$0" >&2
  exit 2
fi

for tool in cmake c++ python3 pkg-config dpkg-deb; do
  command -v "${tool}" >/dev/null || {
    printf 'missing required tool: %s\n' "${tool}" >&2
    exit 1
  }
done
pkg-config --exists zlib || {
  printf 'missing required development package: zlib\n' >&2
  exit 1
}

if [[ ! -f "${sysroot}/usr/include/boost/filesystem.hpp" ]]; then
  command -v apt-get >/dev/null || {
    printf 'apt-get is required to download the private Boost sysroot\n' >&2
    exit 1
  }
  mkdir -p "${packages_dir}" "${sysroot}"
  packages=(
    libboost1.83-dev
    libboost-atomic1.83.0
    libboost-chrono1.83.0t64
    libboost-date-time1.83.0
    libboost-filesystem1.83-dev
    libboost-filesystem1.83.0
    libboost-serialization1.83.0
    libboost-system1.83-dev
    libboost-system1.83.0
    libboost-thread1.83-dev
    libboost-thread1.83.0
    libfmt-dev
    libspdlog-dev
  )
  (
    cd "${packages_dir}"
    apt-get download "${packages[@]}"
    for package in ./*.deb; do
      dpkg-deb -x "${package}" "${sysroot}"
    done
  )
fi

# Ubuntu spdlog uses external fmt; WonderTrader includes the bundled layout.
if [[ ! -e "${sysroot}/usr/include/spdlog/fmt/bundled" &&
      ! -L "${sysroot}/usr/include/spdlog/fmt/bundled" ]]; then
  ln -s ../../fmt "${sysroot}/usr/include/spdlog/fmt/bundled"
fi

if [[ "${with_reference}" == true ]]; then
  command -v git >/dev/null || {
    printf 'git is required for reference dependencies\n' >&2
    exit 1
  }
  if [[ ! -d "${cppcommon}/.git" ]]; then
    git clone --no-checkout https://github.com/chronoxor/CppCommon.git "${cppcommon}"
    git -C "${cppcommon}" checkout --detach "${cppcommon_commit}"
  elif [[ $(git -C "${cppcommon}" rev-parse HEAD) != "${cppcommon_commit}" ]]; then
    printf 'CppCommon exists at a different revision; refusing to modify it\n' >&2
    exit 1
  fi
fi

printf 'dependencies ready: %s\n' "${deps}"
