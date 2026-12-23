cmake_minimum_required(VERSION 3.20)
# The minimum macOS of the binary, before project(): see the file.
include(${CMAKE_CURRENT_LIST_DIR}/../cmake/macos-deployment-target.cmake)
project(qod_node CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

# qod-node links an official, unmodified DuckDB release library. DUCKDB_HOME (env var or
# -DDUCKDB_HOME=) points at a directory holding that library under lib/ and the FULL src/include tree
# of the same tag under include/ (the release archives carry only the C headers; qod-node uses
# DuckDB's internal C++ API). Nothing else is searched, so a system DuckDB of another version can
# never be picked up by accident.
#
#   shared (default): lib/ holds the release libduckdb (duckdb-shared-libs-<platform>.tar.gz). Linux
#                     and macOS. The .duckdb/<version>/ cache the qod CLI and run-jar.sh provision
#                     has this layout.
#   static (QOD_NODE_DUCKDB_STATIC=ON): lib/ holds duckdb-static-libs-<platform>.tar.gz, the
#                     libraries the official duckdb.exe is built from. Windows, where the release
#                     duckdb.dll does not export the internal C++ symbols qod-node uses.
option(QOD_NODE_DUCKDB_STATIC "Link the official DuckDB release static libraries" OFF)
option(QOD_NODE_RELATIVE_RPATH "Find libduckdb only in ../lib next to the binary (the builds that ship)" OFF)
option(QOD_NODE_TESTS "Build the tests (ctest)" OFF)
# The distributed engine (Linux and macOS): the exchange store and its expiry, the stage functions
# (qod_input, qod_exchange_open, qod_exchange_send, qod_exchange_close), the writer (qod_plan_write) and the
# facts call. A Windows build serves no exchange, so the manager never splits a statement on a pool holding a
# Windows node (SplitDecider.exchanges): it carries none of the engine, and refuses a handle naming a task.
if(WIN32)
  set(qod_node_engine_default OFF)
else()
  set(qod_node_engine_default ON)
endif()
option(QOD_NODE_ENGINE "Build the distributed engine (Linux and macOS)" ${qod_node_engine_default})
# The distributed engine's Flight exchange (Linux and macOS, with QOD_NODE_ENGINE): links Arrow C++ with
# Flight, static, as cmake/build-arrow-flight.sh installs it under QOD_NODE_ARROW_HOME. Without it the node
# reports exchange=false and refuses --exchange-port.
option(QOD_NODE_EXCHANGE "Serve the Flight exchange (needs QOD_NODE_ARROW_HOME)" OFF)
set(QOD_NODE_ARROW_HOME "" CACHE PATH "Where cmake/build-arrow-flight.sh installed Arrow with Flight")
# A build that ships links only what the binary reaches (cmake/build-arrow-flight.sh compiles Arrow and OpenSSL
# for that too) and leaves out local symbols and debug information, so a crash's backtrace names only exported
# functions and libduckdb's. Linux and macOS.
option(QOD_NODE_STRIP "Drop unreached code, local symbols and debug information (the builds that ship)" OFF)

# Handle and verdict protocol generation, recorded in the build marker.
set(QOD_NODE_PROTOCOL 15)

if(NOT DUCKDB_HOME)
  set(DUCKDB_HOME $ENV{DUCKDB_HOME})
endif()
find_path(DUCKDB_INCLUDE_DIR duckdb.hpp HINTS ${DUCKDB_HOME}/include NO_DEFAULT_PATH)
if(NOT DUCKDB_INCLUDE_DIR OR NOT EXISTS ${DUCKDB_INCLUDE_DIR}/duckdb/planner/planner_extension.hpp)
  message(FATAL_ERROR "DUCKDB_HOME/include must hold DuckDB's full src/include tree of the release tag")
endif()

# ---- the DuckDB library, as one interface target -----------------------------------------------
add_library(qod_node_duckdb INTERFACE)
target_include_directories(qod_node_duckdb INTERFACE ${DUCKDB_INCLUDE_DIR})
if(QOD_NODE_DUCKDB_STATIC)
  file(GLOB DUCKDB_STATIC_LIBS ${DUCKDB_HOME}/lib/*${CMAKE_STATIC_LIBRARY_SUFFIX})
  # The CLI's own library is not part of the engine.
  list(FILTER DUCKDB_STATIC_LIBS EXCLUDE REGEX "duckdb_shell")
  list(FIND DUCKDB_STATIC_LIBS
    ${DUCKDB_HOME}/lib/${CMAKE_STATIC_LIBRARY_PREFIX}duckdb_static${CMAKE_STATIC_LIBRARY_SUFFIX} core_index)
  if(core_index EQUAL -1)
    message(FATAL_ERROR "DUCKDB_HOME/lib lacks duckdb_static (unpack duckdb-static-libs-<platform>.tar.gz there)")
  endif()
  message(STATUS "qod-node: static DuckDB from ${DUCKDB_HOME}/lib")
  # DUCKDB_STATIC_BUILD: without it the headers declare every DuckDB function dllimport on Windows.
  target_compile_definitions(qod_node_duckdb INTERFACE DUCKDB_STATIC_BUILD QOD_NODE_DUCKDB_STATIC)
  if(MSVC)
    # The release static libraries use the static MSVC runtime (DuckDB's CMAKE_MSVC_RUNTIME_LIBRARY).
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded")
    target_link_libraries(qod_node_duckdb INTERFACE ${DUCKDB_STATIC_LIBS} ws2_32 rstrtmgr bcrypt)
  elseif(APPLE)
    find_package(Threads REQUIRED)
    target_link_libraries(qod_node_duckdb INTERFACE ${DUCKDB_STATIC_LIBS} Threads::Threads)
  else()
    # duckdb_static and the built-in extension libraries reference each other.
    find_package(Threads REQUIRED)
    target_link_libraries(qod_node_duckdb INTERFACE
      -Wl,--start-group ${DUCKDB_STATIC_LIBS} -Wl,--end-group Threads::Threads ${CMAKE_DL_LIBS})
  endif()
else()
  find_library(DUCKDB_LIB duckdb HINTS ${DUCKDB_HOME}/lib NO_DEFAULT_PATH)
  if(NOT DUCKDB_LIB)
    message(FATAL_ERROR "DUCKDB_HOME/lib lacks the release libduckdb (unpack duckdb-shared-libs-<platform>.tar.gz there)")
  endif()
  message(STATUS "qod-node: shared DuckDB ${DUCKDB_LIB}")
  # Named, not left to libc: before glibc 2.34 pthreads and dl are libraries of their own, and CI builds
  # the Linux binaries against 2.28 (scripts/release/glibc-floor.sh).
  find_package(Threads REQUIRED)
  target_link_libraries(qod_node_duckdb INTERFACE ${DUCKDB_LIB} Threads::Threads ${CMAKE_DL_LIBS})
endif()

# ---- build marker -------------------------------------------------------------------------------
# DuckDB version and source id: asked of the libduckdb being linked (a tiny program run at configure
# time), so the marker cannot name another DuckDB than the one the binary links. Static builds and
# cross builds pass -DQOD_NODE_DUCKDB_VERSION= and -DQOD_NODE_DUCKDB_SOURCE_ID= instead.
set(QOD_NODE_DUCKDB_VERSION "" CACHE STRING "DuckDB version the build marker records (default: probe)")
set(QOD_NODE_DUCKDB_SOURCE_ID "" CACHE STRING "DuckDB source id the build marker records (default: probe)")
set(duckdb_version "${QOD_NODE_DUCKDB_VERSION}")
set(duckdb_source "${QOD_NODE_DUCKDB_SOURCE_ID}")
if(NOT duckdb_version OR NOT duckdb_source)
  if(QOD_NODE_DUCKDB_STATIC)
    message(FATAL_ERROR "a static build must pass -DQOD_NODE_DUCKDB_VERSION= and -DQOD_NODE_DUCKDB_SOURCE_ID=")
  endif()
  try_run(probe_run probe_compiled
    ${CMAKE_BINARY_DIR}/duckdb_version_probe
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/duckdb_version_probe.cpp
    CMAKE_FLAGS "-DINCLUDE_DIRECTORIES=${DUCKDB_INCLUDE_DIR}"
    LINK_LIBRARIES ${DUCKDB_LIB}
    CXX_STANDARD 17
    COMPILE_OUTPUT_VARIABLE probe_compile_out
    RUN_OUTPUT_VARIABLE probe_out)
  if(NOT probe_compiled OR NOT probe_run EQUAL 0)
    message(FATAL_ERROR "cannot probe the version of ${DUCKDB_LIB} (compiled=${probe_compiled}, run=${probe_run}); pass -DQOD_NODE_DUCKDB_VERSION= and -DQOD_NODE_DUCKDB_SOURCE_ID=.\n${probe_compile_out}")
  endif()
  string(STRIP "${probe_out}" probe_out)
  list(LENGTH probe_out probe_len)
  if(NOT probe_len EQUAL 2)
    message(FATAL_ERROR "unexpected DuckDB version probe output: ${probe_out}")
  endif()
  list(GET probe_out 0 duckdb_version)
  list(GET probe_out 1 duckdb_source)
endif()
if(NOT duckdb_version MATCHES "^v?[0-9]+\\.[0-9]+\\.[0-9]+" OR NOT duckdb_source MATCHES "^[0-9a-f]+$")
  message(FATAL_ERROR "implausible DuckDB version/source id: '${duckdb_version}' / '${duckdb_source}'")
endif()
message(STATUS "qod-node: build marker protocol=${QOD_NODE_PROTOCOL} duckdb=${duckdb_version} duckdb_source=${duckdb_source}")

# ---- function lists the parse screen and the describer embed ----------------------------------------
# file-functions.txt (class File) and admitted-table-functions.txt (classes Allowed and Listing), written
# with the Scala classification by scripts/dev/gen-qod-node-classification.sh, become constant arrays in
# generated/file_functions.hpp. Each line must be a lowercase function name, the lines sorted.
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
  ${CMAKE_CURRENT_SOURCE_DIR}/file-functions.txt ${CMAKE_CURRENT_SOURCE_DIR}/admitted-table-functions.txt
  ${CMAKE_CURRENT_SOURCE_DIR}/init-settings.txt ${CMAKE_CURRENT_SOURCE_DIR}/init-extensions.txt)
function(qod_node_name_array file out)
  file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/${file} names)
  set(previous "")
  set(entries "")
  foreach(name IN LISTS names)
    if(NOT "${name}" MATCHES "^[a-z_][a-z0-9_]*$")
      message(FATAL_ERROR "${file}: '${name}' is not a lowercase function name")
    endif()
    if(NOT "${previous}" STREQUAL "" AND NOT "${previous}" STRLESS "${name}")
      message(FATAL_ERROR "${file}: '${name}' is out of order or repeated")
    endif()
    string(APPEND entries "    \"${name}\",\n")
    set(previous "${name}")
  endforeach()
  if("${entries}" STREQUAL "")
    message(FATAL_ERROR "${file} is empty")
  endif()
  set(${out} "${entries}" PARENT_SCOPE)
endfunction()
qod_node_name_array(file-functions.txt QOD_NODE_FILE_FUNCTIONS)
qod_node_name_array(admitted-table-functions.txt QOD_NODE_ADMITTED_TABLE_FUNCTIONS)
configure_file(cmake/file_functions.hpp.in ${CMAKE_BINARY_DIR}/generated/file_functions.hpp @ONLY)
# The tenant initSql allowlist (init_policy.cpp): settings a tenant admin's initSql may set, extensions it
# may install or load. Same shape as the lists above, written by hand.
qod_node_name_array(init-settings.txt QOD_NODE_INIT_SETTINGS)
qod_node_name_array(init-extensions.txt QOD_NODE_INIT_EXTENSIONS)
configure_file(cmake/init_policy_lists.hpp.in ${CMAKE_BINARY_DIR}/generated/init_policy_lists.hpp @ONLY)

# ---- extra extensions ---------------------------------------------------------------------------
# Extensions linked into this qod-node, loaded into its database at open: name=/path/lib<name>.a, ';'-separated.
set(QOD_EXTRA_EXTENSIONS "" CACHE STRING "Extra static extensions linked into qod-node (name=path;...)")
set(QOD_EXTRA_DECLARATIONS "")
set(QOD_EXTRA_LOADS "")
set(QOD_EXTRA_NAMES "")
set(QOD_EXTRA_LIBS "")
foreach(entry IN LISTS QOD_EXTRA_EXTENSIONS)
  string(REGEX MATCH "^([a-z0-9_]+)=(.+)$" matched "${entry}")
  if(NOT matched)
    message(FATAL_ERROR "QOD_EXTRA_EXTENSIONS entry '${entry}' is not name=path")
  endif()
  set(name "${CMAKE_MATCH_1}")
  list(APPEND QOD_EXTRA_LIBS "${CMAKE_MATCH_2}")
  string(APPEND QOD_EXTRA_DECLARATIONS "int32_t duckdb_extension_${name}_describe(duckdb_extension_descriptor *);\n")
  string(APPEND QOD_EXTRA_LOADS "\tdb.LoadStaticExtension(&duckdb_extension_${name}_describe);\n")
  if(QOD_EXTRA_NAMES)
    string(APPEND QOD_EXTRA_NAMES ",")
  endif()
  string(APPEND QOD_EXTRA_NAMES "${name}")
endforeach()
configure_file(${CMAKE_CURRENT_SOURCE_DIR}/cmake/extra_extensions.cpp.in ${CMAKE_BINARY_DIR}/generated/extra_extensions.cpp @ONLY)

# ---- qod-node -----------------------------------------------------------------------------------
set(QOD_NODE_CORE_SOURCES
  ${CMAKE_BINARY_DIR}/generated/extra_extensions.cpp
  src/authz.cpp
  src/authz_stats.cpp
  src/build_info.cpp
  src/credential_refresh.cpp
  src/credentials.cpp
  src/crypto.cpp
  src/decide_client.cpp
  src/describer.cpp
  src/function_classes.cpp
  src/linked_function_classes.cpp
  src/functions_list.cpp
  src/handle.cpp
  src/http_post.cpp
  src/init_policy.cpp
  src/init_runner.cpp
  src/json.cpp
  src/json_writer.cpp
  src/lifetime.cpp
  src/locations.cpp
  src/node_config.cpp
  src/node_hooks.cpp
  src/row_policies.cpp
  src/column_policies.cpp
  src/policy_client.cpp
  src/protected_scan.cpp
  src/remote_path_guard.cpp
  src/options.cpp
  src/screen_rules.cpp
  src/secrets.cpp
  src/settings_list.cpp
  src/socket_compat.cpp
  src/spill_dir.cpp
  src/sql_script.cpp
  src/utf8_args.cpp
  src/verdict.cpp
  src/wire_text.cpp)
if(QOD_NODE_DUCKDB_STATIC)
  list(APPEND QOD_NODE_CORE_SOURCES src/static_extensions.cpp)
endif()
if(QOD_NODE_ENGINE)
  if(WIN32)
    message(FATAL_ERROR "QOD_NODE_ENGINE: Windows builds carry no distributed engine")
  endif()
  list(APPEND QOD_NODE_CORE_SOURCES
    src/exchange_codec.cpp
    src/exchange_node.cpp
    src/exchange_store.cpp
    src/exchange_tokens.cpp
    src/facts_expressions.cpp
    src/facts_plan.cpp
    src/plan_facts.cpp
    src/plan_write.cpp
    src/share_signature.cpp
    src/shared_scans.cpp
    src/stage_functions.cpp
    src/stage_sql.cpp)
endif()
if(QOD_NODE_EXCHANGE)
  if(WIN32)
    message(FATAL_ERROR "QOD_NODE_EXCHANGE: Windows builds do not serve the exchange")
  endif()
  if(NOT QOD_NODE_ENGINE)
    message(FATAL_ERROR "QOD_NODE_EXCHANGE needs QOD_NODE_ENGINE")
  endif()
  if(NOT QOD_NODE_ARROW_HOME)
    message(FATAL_ERROR "QOD_NODE_EXCHANGE needs -DQOD_NODE_ARROW_HOME=<prefix of cmake/build-arrow-flight.sh>")
  endif()
  # Every package from the prefix, never a system one: Arrow's static config finds Arrow and OpenSSL again,
  # the static OpenSSL installed beside it.
  set(Arrow_DIR ${QOD_NODE_ARROW_HOME}/lib/cmake/Arrow)
  set(ArrowFlight_DIR ${QOD_NODE_ARROW_HOME}/lib/cmake/ArrowFlight)
  set(OPENSSL_ROOT_DIR ${QOD_NODE_ARROW_HOME}/openssl)
  set(OPENSSL_USE_STATIC_LIBS ON)
  find_package(ArrowFlight CONFIG REQUIRED NO_DEFAULT_PATH)
endif()
add_library(qod_node_core STATIC ${QOD_NODE_CORE_SOURCES})
target_include_directories(qod_node_core PUBLIC src ${CMAKE_BINARY_DIR}/generated)
target_link_libraries(qod_node_core PUBLIC qod_node_duckdb)
if(QOD_NODE_ENGINE)
  target_compile_definitions(qod_node_core PUBLIC QOD_NODE_ENGINE=1)
endif()
if(QOD_NODE_EXCHANGE)
  # The exchange's Flight side in a library of its own: Arrow's headers need C++20, which its targets
  # carry as a usage requirement, and nothing else of qod-node is built with them. PRIVATE keeps that
  # requirement inside qod_node_flight; the static archives still reach every link (LINK_ONLY).
  target_compile_definitions(qod_node_core PUBLIC QOD_NODE_EXCHANGE=1)
  add_library(qod_node_flight STATIC src/exchange_flight.cpp)
  target_link_libraries(qod_node_flight PUBLIC qod_node_core PRIVATE ArrowFlight::arrow_flight_static)
  if(APPLE)
    # The bundled Abseil reads the local time zone through CoreFoundation.
    target_link_libraries(qod_node_flight PUBLIC "-framework CoreFoundation")
  endif()
endif()
if(WIN32)
  # CommandLineToArgvW (utf8_args.cpp); Winsock (socket_compat.cpp).
  target_link_libraries(qod_node_core PUBLIC shell32 ws2_32)
endif()
target_compile_definitions(qod_node_core PRIVATE
  QOD_NODE_PROTOCOL=${QOD_NODE_PROTOCOL}
  "QOD_NODE_DUCKDB_VERSION=\"${duckdb_version}\""
  "QOD_NODE_DUCKDB_SOURCE_ID=\"${duckdb_source}\"")
if(QOD_EXTRA_NAMES)
  # Only a linked build defines it: the open build compiles exactly as before (build_info.cpp
  # falls back to "").
  target_compile_definitions(qod_node_core PRIVATE "QOD_NODE_EXTRA_EXTENSIONS=\"${QOD_EXTRA_NAMES}\"")
endif()

add_executable(qod-node src/main.cpp)
if(QOD_EXTRA_LIBS AND NOT APPLE AND NOT WIN32)
  # A symbol cycle between static archives: the generated loader in qod_node_core references each
  # extension's describe symbol, and an extension references qod_node_core (RegisterBoundedFunction,
  # RegisterLinkedFunctionClass, ...). A single-pass linker (GNU ld) resolves it only when core and
  # the extensions are rescanned together, so both go in one linker group, on qod-node only (only
  # main.cpp calls the loader). ld64 and link.exe rescan archives on their own.
  if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.24)
    list(JOIN QOD_EXTRA_LIBS "," qod_extra_group)
    target_link_libraries(qod-node PRIVATE "$<LINK_GROUP:RESCAN,qod_node_core,${qod_extra_group}>")
  else()
    target_link_libraries(qod-node PRIVATE -Wl,--start-group qod_node_core ${QOD_EXTRA_LIBS} -Wl,--end-group)
  endif()
else()
  target_link_libraries(qod-node PRIVATE qod_node_core ${QOD_EXTRA_LIBS})
endif()
if(QOD_NODE_EXCHANGE)
  target_link_libraries(qod-node PRIVATE qod_node_flight)
endif()
if(NOT QOD_NODE_DUCKDB_STATIC)
  # libduckdb is found in ../lib next to the binary: the manager installs a bundled qod-node as
  # <dir>/bin/qod-node with <dir>/lib linking to the libduckdb it loaded (QodNodeBinary.scala).
  # A development build also finds the libduckdb it was linked from, first; a build that ships
  # (QOD_NODE_RELATIVE_RPATH=ON) carries nothing of the machine that built it.
  if(APPLE)
    set(QOD_NODE_LIB_RPATH "@executable_path/../lib")
  else()
    set(QOD_NODE_LIB_RPATH "$ORIGIN/../lib")
  endif()
  get_filename_component(DUCKDB_LIB_DIR ${DUCKDB_LIB} DIRECTORY)
  if(QOD_NODE_RELATIVE_RPATH)
    # The install rpath alone: CMake would otherwise add the directory of every full-path library
    # the target links (libduckdb's, on this machine) to the build rpath.
    set_target_properties(qod-node PROPERTIES BUILD_WITH_INSTALL_RPATH ON
      INSTALL_RPATH "${QOD_NODE_LIB_RPATH}")
  else()
    set_target_properties(qod-node PROPERTIES BUILD_RPATH "${DUCKDB_LIB_DIR};${QOD_NODE_LIB_RPATH}")
  endif()
endif()
if(UNIX AND NOT APPLE)
  # Bind every symbol at load, so a libduckdb missing one fails at start, not mid-query.
  target_link_options(qod-node PRIVATE "LINKER:-z,now")
endif()
if(QOD_NODE_STRIP)
  if(WIN32)
    message(FATAL_ERROR "QOD_NODE_STRIP: Linux and macOS builds only")
  endif()
  # Each function and datum in a section of its own, so the linker drops every one nothing reaches.
  set(qod_node_stripped qod_node_core qod-node)
  if(QOD_NODE_EXCHANGE)
    list(APPEND qod_node_stripped qod_node_flight)
  endif()
  foreach(stripped IN LISTS qod_node_stripped)
    target_compile_options(${stripped} PRIVATE -ffunction-sections -fdata-sections)
  endforeach()
  if(APPLE)
    target_link_options(qod-node PRIVATE "LINKER:-dead_strip" "LINKER:-x" "LINKER:-S")
  else()
    target_link_options(qod-node PRIVATE "LINKER:--gc-sections" "LINKER:--strip-all")
  endif()
endif()

# ---- tests --------------------------------------------------------------------------------------
if(QOD_NODE_TESTS)
  enable_testing()
  # One test program per tests/<name>.cpp, linked like qod-node.
  function(qod_node_test name)
    add_executable(${name} tests/${name}.cpp)
    target_link_libraries(${name} PRIVATE qod_node_core)
    if(QOD_NODE_DUCKDB_STATIC)
      # The static extensions registered before main, as qod-node's main registers them: a source of
      # the program itself, so the linker cannot drop it as an unreferenced archive member.
      target_sources(${name} PRIVATE tests/static_registration.cpp)
    else()
      set_target_properties(${name} PROPERTIES BUILD_RPATH ${DUCKDB_LIB_DIR})
    endif()
  endfunction()
  qod_node_test(linked_function_classes_test)
  add_test(NAME linked_function_classes COMMAND linked_function_classes_test)
  qod_node_test(sql_script_test)
  add_test(NAME sql_script COMMAND sql_script_test)
  qod_node_test(crypto_test)
  add_test(NAME crypto COMMAND crypto_test)
  qod_node_test(handle_test)
  add_test(NAME handle COMMAND handle_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/handle-v13.txt
          ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/handle-v12.txt)
  qod_node_test(authz_test)
  add_test(NAME authz COMMAND authz_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/unavailable-marker-v1.txt)
  qod_node_test(authz_engine_test)
  add_test(NAME authz_engine COMMAND authz_engine_test)
  qod_node_test(column_policy_engine_test)
  add_test(NAME column_policy_engine COMMAND column_policy_engine_test)
  qod_node_test(row_policy_engine_test)
  add_test(NAME row_policy_engine COMMAND row_policy_engine_test)
  qod_node_test(protected_scan_engine_test)
  add_test(NAME protected_scan_engine COMMAND protected_scan_engine_test)
  qod_node_test(describer_test)
  add_test(NAME describer COMMAND describer_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/descriptions)
  qod_node_test(describer_extension_test)
  add_test(NAME describer_extensions COMMAND describer_extension_test)
  if(QOD_NODE_ENGINE)
    # The distributed engine's: none in a build without it (Windows).
    qod_node_test(stage_functions_engine_test)
    add_test(NAME stage_functions_engine COMMAND stage_functions_engine_test)
    qod_node_test(exchange_tokens_test)
    add_test(NAME exchange_tokens COMMAND exchange_tokens_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/exchange-tokens-v1.txt)
    qod_node_test(exchange_engine_test)
    add_test(NAME exchange_engine COMMAND exchange_engine_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/exchange-hash-v1.txt)
    if(QOD_NODE_EXCHANGE)
      # Several qod-node DuckDBs in child processes of the test, exchanging over Flight on loopback.
      qod_node_test(exchange_flight_test)
      # It also drives a raw Flight client, so it builds with Arrow's headers (C++20) itself.
      target_link_libraries(exchange_flight_test PRIVATE qod_node_flight ArrowFlight::arrow_flight_static)
      add_test(NAME exchange_flight COMMAND exchange_flight_test)
      set_tests_properties(exchange_flight PROPERTIES TIMEOUT 600)
    endif()
    qod_node_test(stage_sql_engine_test)
    add_test(NAME stage_sql_engine COMMAND stage_sql_engine_test)
    qod_node_test(plan_write_engine_test)
    add_test(NAME plan_write_engine COMMAND plan_write_engine_test)
    qod_node_test(stage_sql_tpch_test)
    add_test(NAME stage_sql_tpch COMMAND stage_sql_tpch_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/stage-sql)
    set_tests_properties(stage_sql_tpch PROPERTIES SKIP_RETURN_CODE 77)
    # Driven by the manager's EngineDifferentialSpec, which writes its inputs: no test of its own here, but
    # stage_sql_compare tests the comparisons it makes beyond SameRows (stage_diff.hpp).
    qod_node_test(stage_sql_diff_test)
    qod_node_test(stage_sql_compare_test)
    add_test(NAME stage_sql_compare COMMAND stage_sql_compare_test)
    qod_node_test(facts_plan_test)
    add_test(NAME facts_plan COMMAND facts_plan_test)
    qod_node_test(share_signature_engine_test)
    add_test(NAME share_signature_engine COMMAND share_signature_engine_test)
    qod_node_test(shared_scans_engine_test)
    add_test(NAME shared_scans_engine COMMAND shared_scans_engine_test)
    qod_node_test(plan_facts_test)
    add_test(NAME plan_facts COMMAND plan_facts_test)
    qod_node_test(plan_facts_engine_test)
    add_test(NAME plan_facts_engine COMMAND plan_facts_engine_test)
    qod_node_test(plan_facts_golden_test)
    add_test(NAME plan_facts_golden COMMAND plan_facts_golden_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/plan-facts)
  endif()
  qod_node_test(written_catalogs_test)
  add_test(NAME written_catalogs COMMAND written_catalogs_test)
  qod_node_test(reserved_catalog_engine_test)
  add_test(NAME reserved_catalog_engine COMMAND reserved_catalog_engine_test)
  set_tests_properties(describer_extensions PROPERTIES SKIP_RETURN_CODE 77)
  qod_node_test(enforcement_extension_test)
  add_test(NAME enforcement_extensions COMMAND enforcement_extension_test)
  set_tests_properties(enforcement_extensions PROPERTIES SKIP_RETURN_CODE 77)
  find_package(Threads REQUIRED)
  # A real HTTP server on 127.0.0.1 for the decide client's tests, on every platform.
  add_library(qod_node_test_http STATIC tests/test_http_server.cpp)
  target_link_libraries(qod_node_test_http PUBLIC qod_node_core Threads::Threads)
  qod_node_test(policy_client_test)
  target_link_libraries(policy_client_test PRIVATE qod_node_test_http)
  add_test(NAME policy_client COMMAND policy_client_test)
  add_test(NAME policy_wire COMMAND policy_client_test wire)
  qod_node_test(verdict_test)
  target_link_libraries(verdict_test PRIVATE Threads::Threads)
  add_test(NAME verdict COMMAND verdict_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/verdict-v1.txt)
  qod_node_test(http_post_test)
  target_link_libraries(http_post_test PRIVATE qod_node_test_http)
  add_test(NAME http_post COMMAND http_post_test)
  qod_node_test(remote_path_guard_test)
  add_test(NAME remote_path_guard COMMAND remote_path_guard_test)
  qod_node_test(decide_client_test)
  target_link_libraries(decide_client_test PRIVATE qod_node_test_http)
  add_test(NAME decide_client COMMAND decide_client_test)
  qod_node_test(locations_test)
  add_test(NAME locations COMMAND locations_test)
  qod_node_test(screen_rules_test)
  add_test(NAME screen_rules COMMAND screen_rules_test)
  qod_node_test(init_policy_test)
  add_test(NAME init_policy COMMAND init_policy_test)
  # The screen's location decisions ask a real replica.
  target_link_libraries(authz_engine_test PRIVATE qod_node_test_http)
  qod_node_test(credentials_test)
  target_link_libraries(credentials_test PRIVATE qod_node_test_http)
  add_test(NAME credentials COMMAND credentials_test)
  qod_node_test(credentials_engine_test)
  target_link_libraries(credentials_engine_test PRIVATE qod_node_test_http)
  add_test(NAME credentials_engine COMMAND credentials_engine_test)
  qod_node_test(read_only_engine_test)
  target_link_libraries(read_only_engine_test PRIVATE qod_node_test_http)
  add_test(NAME read_only_engine COMMAND read_only_engine_test)
  qod_node_test(json_writer_test)
  add_test(NAME json_writer COMMAND json_writer_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/golden/canonical-json-v1.txt)
  qod_node_test(node_config_test)
  add_test(NAME node_config COMMAND node_config_test)
  qod_node_test(spill_dir_test)
  add_test(NAME spill_dir COMMAND spill_dir_test)
  qod_node_test(credential_refresh_test)
  add_test(NAME credential_refresh COMMAND credential_refresh_test refresher)
  add_test(NAME credential_refresh_chain COMMAND credential_refresh_test chain)
  set_tests_properties(credential_refresh_chain PROPERTIES SKIP_RETURN_CODE 77)
  qod_node_test(credential_refresh_proxy_test)
  target_link_libraries(credential_refresh_proxy_test PRIVATE qod_node_test_http)
  add_test(NAME credential_refresh_proxy COMMAND credential_refresh_proxy_test s3)
  add_test(NAME credential_refresh_proxy_aws COMMAND credential_refresh_proxy_test aws)
  add_test(NAME credential_refresh_proxy_cleared COMMAND credential_refresh_proxy_test cleared)
  set_tests_properties(credential_refresh_proxy credential_refresh_proxy_aws credential_refresh_proxy_cleared
    PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)
  qod_node_test(credential_refresh_imds_test)
  target_link_libraries(credential_refresh_imds_test PRIVATE qod_node_test_http)
  add_test(NAME credential_refresh_imds COMMAND credential_refresh_imds_test)
  set_tests_properties(credential_refresh_imds PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 60)
  qod_node_test(s3_env_test)
  add_test(NAME s3_env COMMAND s3_env_test)
  # Fake credentials in this test's environment only, never in the shell's.
  set_tests_properties(s3_env PROPERTIES SKIP_RETURN_CODE 77 ENVIRONMENT
    "AWS_ACCESS_KEY_ID=AKIAQODFAKETEST00000;AWS_SECRET_ACCESS_KEY=qod-fake-secret-not-a-key;AWS_SESSION_TOKEN=qod-fake-session-token;AWS_REGION=qod-fake-region-1;DUCKDB_S3_ENDPOINT=qod-fake-endpoint.invalid;DUCKDB_S3_KMS_KEY_ID=qod-fake-kms-key")
  qod_node_test(functions_list_test)
  add_test(NAME functions_list COMMAND functions_list_test)
  if(NOT QOD_NODE_ENGINE)
    # What a build without the distributed engine (Windows) holds and refuses.
    qod_node_test(no_engine_test)
    add_test(NAME no_engine COMMAND no_engine_test)
  endif()
  qod_node_test(handle_tool)
  # Task 14's per-step timings, run by hand on a quiet machine (no add_test: timings are not tests).
  if(NOT WIN32)
    qod_node_test(authz_bench)
    target_link_libraries(authz_bench PRIVATE qod_node_test_http)
  endif()
  find_program(BASH bash)
  if(BASH AND NOT WIN32)
    # The test configures two more builds against the same shared DuckDB release.
    if(NOT QOD_NODE_DUCKDB_STATIC AND DUCKDB_HOME)
      add_test(NAME extra_extension COMMAND ${BASH} ${CMAKE_CURRENT_SOURCE_DIR}/tests/extra_extension_test.sh
        ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_BINARY_DIR}/extra-extension-test $<TARGET_FILE:qod-node> ${DUCKDB_HOME}
        ${CMAKE_COMMAND})
      # It builds a second full qod-node, past the 300 s default timeout the CI's ctest gives each test.
      set_tests_properties(extra_extension PROPERTIES TIMEOUT 900)
    endif()
    add_test(NAME process COMMAND ${BASH} ${CMAKE_CURRENT_SOURCE_DIR}/tests/process_test.sh
      $<TARGET_FILE:qod-node> $<TARGET_FILE:handle_tool>)
  endif()
endif()
