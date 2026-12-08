# The oldest macOS the natives built from this tree run on: the minimum version (LC_BUILD_VERSION
# minos) of qod-node and libquackwire. native/qod-node/CMakeLists.txt and
# native/quackwire/CMakeLists.txt include this file before project(), as the compiler and the linker
# read the target from there. Left unset, they target the macOS of the Mac that builds, which is how
# the osx-aarch64 natives vendored from a host build required macOS 15 or 26 (26 from 0.15.0 to 0.16.1).
#
# 11.0 is the minimum of the official libduckdb both natives load, so no lower value could run, and
# both natives build at it with no availability error or warning.
#
# The one place the value is written. scripts/release/macos-floor.sh reads it (MACOS_FLOOR) for the
# release gate, the refresh scripts and CI, so keep the set() below on one line, the version quoted.
#
# -DCMAKE_OSX_DEPLOYMENT_TARGET=<version> overrides it. The MACOSX_DEPLOYMENT_TARGET environment
# variable does not: CMake reads it only when the cache holds no value, and this file sets one, so a
# shell setting cannot move a vendored build.
set(QOD_MACOS_DEPLOYMENT_TARGET "11.0")
set(CMAKE_OSX_DEPLOYMENT_TARGET "${QOD_MACOS_DEPLOYMENT_TARGET}" CACHE STRING
  "Minimum macOS version of the binaries (default: native/cmake/macos-deployment-target.cmake)")
