cmake_minimum_required(VERSION 3.24)
project(market_data_feed VERSION 1.0.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)
endif()

option(MD_BUILD_QUICKFIX "Build the isolated QuickFIX compatibility layer" ON)
option(MD_BUILD_WONDERTRADER "Build WonderTrader CTP/OpenCTP/XTP adapters" ON)
option(MD_BUILD_LIVE_OPENCTP "Build the standalone live OpenCTP market data process" ON)
option(MD_BUILD_REFERENCE "Build the external CppTrader ITCH reference comparison" OFF)
option(MD_BUILD_PROJECT3_SHM "Build the optional project 3 SHM publisher" OFF)
option(MD_BUILD_DPDK "Build the DPDK market-data receiver (requires libdpdk)" OFF)
option(MD_BUILD_SDK_INGRESS_BPF "Build the TC-ingress eBPF SDK latency tool (requires clang + libbpf)" OFF)
option(MD_BUILD_MOLDUDP_TOOLS "Build ITCH->MoldUDP64->pcap converter and decode tests" ON)
option(MD_BUILD_CTP_REPLAY "Build CTP frame extractor + TCP replay bridge and tests" ON)
set(MD_SANITIZER "" CACHE STRING "Sanitizer: address, undefined, or thread")
set(MD_BOOST_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/build/deps/sysroot/usr" CACHE PATH "Private or system Boost prefix")
set(MD_CPPTRADER_ROOT "" CACHE PATH "External CppTrader root used only by MD_BUILD_REFERENCE")
set(MD_CPPCOMMON_ROOT "" CACHE PATH "External CppCommon root used only by MD_BUILD_REFERENCE")
set(MD_ITCH_SAMPLE "" CACHE FILEPATH "Optional read-only ITCH sample")
set(MD_PROJECT3_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../project3_matching_backtest" CACHE PATH "Project 3 root")
set(MD_CTP_MODULE "" CACHE FILEPATH "Optional CTP 6.3.15 runtime module")
set(MD_CTP_V4_MODULE "" CACHE FILEPATH "Optional CTP 6.7.13 runtime module")
set(MD_OPENCTP_TTS_MODULE "" CACHE FILEPATH "Optional OpenCTP TTS runtime module")
set(MD_OPENCTP_MODULE "" CACHE FILEPATH "Optional OpenCTP runtime module")
set(MD_XTP_MODULE "" CACHE FILEPATH "Optional XTP runtime module")
set(MD_CTP_XTP_LIB_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../ctp_xtp_lib" CACHE PATH
    "CTP/XTP SDK bundle root")

find_package(Threads REQUIRED)
find_package(ZLIB REQUIRED)
enable_testing()

function(md_warnings target)
  target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion)
  if(MD_SANITIZER)
    if(NOT MD_SANITIZER MATCHES "^(address|undefined|thread)$")
      message(FATAL_ERROR "Unsupported MD_SANITIZER=${MD_SANITIZER}")
    endif()
    target_compile_options(${target} PRIVATE -fsanitize=${MD_SANITIZER} -fno-omit-frame-pointer)
    target_link_options(${target} PRIVATE -fsanitize=${MD_SANITIZER} -fno-omit-frame-pointer)
  endif()
endfunction()

add_library(md_core STATIC
  src/ingest/custom_protocol.cpp
  src/ingest/public_protocols.cpp
  src/ingest/custom_tcp.cpp
  src/distribution/legacy_dispatcher.cpp
  src/ingest/instrument_registry.cpp
  src/ingest/itch.cpp
  src/storage/journal.cpp
  src/storage/mmap_journal.cpp
  src/ingest/adapter.cpp
  src/ingest/source_manager.cpp
  src/ingest/raw_recorder.cpp
  src/ingest/raw_segment_sink.cpp
  src/preprocess/core.cpp
  src/preprocess/book.cpp
  src/preprocess/aggregate.cpp
  src/preprocess/trading_state.cpp
  src/distribution/runtime_tuning.cpp
  src/distribution/message_store.cpp
  src/distribution/overwrite_spsc.cpp
  src/distribution/route_table.cpp
  src/distribution/timestamp.cpp
  src/distribution/dispatcher.cpp
  src/distribution/shm_channel.cpp
  src/distribution/multicast_channel.cpp
  src/distribution/reliable_channel.cpp
  src/distribution/external_channel.cpp
  src/storage/hot_cache.cpp
  src/storage/recovery.cpp
  src/storage/external_store.cpp
  src/control/control_plane.cpp
  src/control/metrics.cpp
  src/control/alerts.cpp
)
target_include_directories(md_core PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(md_core PUBLIC Threads::Threads ZLIB::ZLIB)
md_warnings(md_core)

if(MD_BUILD_PROJECT3_SHM)
  set(SIM_BUILD_TESTING OFF CACHE BOOL "" FORCE)
  set(SIM_SANITIZER "${MD_SANITIZER}" CACHE STRING "" FORCE)
  add_subdirectory("${MD_PROJECT3_ROOT}" "${CMAKE_CURRENT_BINARY_DIR}/_deps/project3" EXCLUDE_FROM_ALL)
  add_library(md_shm STATIC src/distribution/shm_publisher.cpp)
  target_include_directories(md_shm PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
  target_link_libraries(md_shm PUBLIC sim_core)
  md_warnings(md_shm)
endif()

if(MD_BUILD_QUICKFIX)
  # QuickFIX generates headers in its source tree. Copy the vendored snapshot
  # first so the source checkout remains byte-for-byte untouched.
  set(MD_QUICKFIX_SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/third_party/quickfix")
  set(MD_QUICKFIX_COPY "${CMAKE_CURRENT_BINARY_DIR}/_deps/quickfix-src")
  file(MAKE_DIRECTORY "${MD_QUICKFIX_COPY}")
  file(COPY "${MD_QUICKFIX_SOURCE}/src" "${MD_QUICKFIX_SOURCE}/cmake"
            "${MD_QUICKFIX_SOURCE}/spec" "${MD_QUICKFIX_SOURCE}/CMakeLists.txt"
            "${MD_QUICKFIX_SOURCE}/cmake_config.h.in"
       DESTINATION "${MD_QUICKFIX_COPY}")
  set(QUICKFIX_SHARED_LIBS OFF CACHE BOOL "" FORCE)
  set(QUICKFIX_EXAMPLES OFF CACHE BOOL "" FORCE)
  set(QUICKFIX_TESTS OFF CACHE BOOL "" FORCE)
  set(HAVE_SSL OFF CACHE BOOL "" FORCE)
  set(HAVE_MYSQL OFF CACHE BOOL "" FORCE)
  set(HAVE_POSTGRESQL OFF CACHE BOOL "" FORCE)
  set(HAVE_ODBC OFF CACHE BOOL "" FORCE)
  set(QUICKFIX_LIB_OUTPUT_DIR "${CMAKE_CURRENT_BINARY_DIR}/quickfix-lib" CACHE PATH "" FORCE)
  add_subdirectory("${MD_QUICKFIX_COPY}" "${CMAKE_CURRENT_BINARY_DIR}/_deps/quickfix-build")
  set(CMAKE_CXX_STANDARD 20)
  add_library(md_fix STATIC src/ingest/fix.cpp)
  target_include_directories(md_fix PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
                                      "${MD_QUICKFIX_COPY}/src/C++")
  target_link_libraries(md_fix PUBLIC md_core quickfix)
  target_compile_definitions(md_fix PUBLIC FIX44_XML_PATH="${MD_QUICKFIX_COPY}/spec/FIX44.xml")
  md_warnings(md_fix)
endif()

if(MD_BUILD_WONDERTRADER)
  set(MD_WT_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/third_party/wondertrader/src")
  function(md_add_wt target)
    add_library(${target} STATIC src/ingest/wts_bridge.cpp src/ingest/wt_live.cpp)
    target_include_directories(${target} PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
      "${MD_WT_ROOT}/Includes" "${MD_WT_ROOT}/ParserCTP" "${MD_WT_ROOT}/ParserXTP"
      "${MD_BOOST_ROOT}/include")
    target_link_directories(${target} PUBLIC "${MD_BOOST_ROOT}/lib/x86_64-linux-gnu")
    target_link_libraries(${target} PUBLIC md_core boost_filesystem boost_system boost_thread ${CMAKE_DL_LIBS})
    target_compile_options(${target} PRIVATE -Wno-unknown-pragmas -Wno-unused-parameter -Wno-class-memaccess)
    target_compile_definitions(${target} PUBLIC FMT_CONSTEVAL=)
    md_warnings(${target})
  endfunction()
  md_add_wt(md_wt)
  md_add_wt(md_wt_ctp_v4)
  set(MD_CTP_V4_INCLUDE "${MD_WT_ROOT}/API/CTP6.7.13")
  target_compile_definitions(md_wt_ctp_v4 PRIVATE MD_CTP_API_V4=1)
  target_compile_options(md_wt_ctp_v4 PRIVATE -include "${MD_CTP_V4_INCLUDE}/ThostFtdcMdApi.h")
endif()

function(md_test name source)
  add_executable(${name} "${source}")
  target_link_libraries(${name} PRIVATE ${ARGN})
  md_warnings(${name})
  add_test(NAME ${name} COMMAND ${name})
  set_tests_properties(${name} PROPERTIES TIMEOUT 120)
endfunction()

md_test(custom_spsc_tests tests/custom_spsc_tests.cpp md_core)
md_test(itch_tests tests/itch_tests.cpp md_core)
md_test(public_protocol_tests tests/public_protocol_tests.cpp md_core)
md_test(pipeline_tests tests/pipeline_tests.cpp md_core)
md_test(hot_path_tests tests/hot_path_tests.cpp md_core)
if(MD_BUILD_MOLDUDP_TOOLS)
  md_test(moldudp_tests tests/moldudp_tests.cpp md_core)
  md_test(dpdk_decode_tests tests/dpdk_decode_tests.cpp md_core)
endif()
if(MD_BUILD_CTP_REPLAY)
  md_test(ctp_replay_tests tests/ctp_replay_tests.cpp md_core Threads::Threads)
endif()
md_test(sdk_ingress_tests tests/sdk_ingress_tests.cpp md_core)
md_test(ingest_layer_tests tests/ingest_layer_tests.cpp md_core)
md_test(preprocess_tests tests/preprocess_tests.cpp md_core)
md_test(runtime_tuning_tests tests/runtime_tuning_tests.cpp md_core)
md_test(distribution_core_tests tests/distribution_core_tests.cpp md_core)
md_test(transport_channel_tests tests/transport_channel_tests.cpp md_core)
md_test(storage_layer_tests tests/storage_layer_tests.cpp md_core)
md_test(mmap_journal_tests tests/mmap_journal_tests.cpp md_core)
md_test(control_plane_tests tests/control_plane_tests.cpp md_core)
md_test(live_shm_tests tests/live_shm_tests.cpp Threads::Threads)
target_include_directories(live_shm_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
find_package(Python3 COMPONENTS Interpreter REQUIRED)
add_test(NAME architecture_layers COMMAND "${Python3_EXECUTABLE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/architecture_layers.py")
if(MD_BUILD_PROJECT3_SHM)
  md_test(shm_publisher_tests tests/shm_publisher_tests.cpp md_shm)
endif()
if(MD_BUILD_QUICKFIX)
  md_test(fix_tests tests/fix_tests.cpp md_fix)
  md_test(fix_session_tests tests/fix_session_tests.cpp md_fix)
  set_tests_properties(fix_session_tests PROPERTIES TIMEOUT 60)
endif()
if(MD_BUILD_WONDERTRADER)
  md_test(wts_tests tests/wts_tests.cpp md_wt)
  target_sources(wts_tests PRIVATE apps/wt_live.cpp)
endif()

add_executable(itch_scan apps/itch_scan.cpp)
target_link_libraries(itch_scan PRIVATE md_core)
md_warnings(itch_scan)
add_executable(itch_journal apps/itch_journal.cpp)
target_link_libraries(itch_journal PRIVATE md_core)
md_warnings(itch_journal)
add_executable(md_inspect apps/md_inspect.cpp)
target_link_libraries(md_inspect PRIVATE md_core)
md_warnings(md_inspect)
add_executable(md_benchmark apps/benchmark.cpp)
target_link_libraries(md_benchmark PRIVATE md_core)
md_warnings(md_benchmark)
add_executable(md_acceptance apps/md_acceptance.cpp)
target_link_libraries(md_acceptance PRIVATE md_core)
md_warnings(md_acceptance)

if(MD_BUILD_MOLDUDP_TOOLS)
  add_executable(itch_to_moldudp_pcap apps/itch_to_moldudp_pcap.cpp)
  target_link_libraries(itch_to_moldudp_pcap PRIVATE md_core)
  md_warnings(itch_to_moldudp_pcap)
endif()

if(MD_BUILD_CTP_REPLAY)
  add_executable(extract_ctp_frames apps/extract_ctp_frames.cpp)
  target_link_libraries(extract_ctp_frames PRIVATE md_core)
  md_warnings(extract_ctp_frames)
  add_executable(ctp_replay_bridge apps/ctp_replay_bridge.cpp)
  target_link_libraries(ctp_replay_bridge PRIVATE md_core Threads::Threads)
  md_warnings(ctp_replay_bridge)
endif()

if(MD_BUILD_DPDK)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(DPDK REQUIRED IMPORTED_TARGET libdpdk)
  add_executable(dpdk_md_feed apps/dpdk_md_feed.cpp)
  target_link_libraries(dpdk_md_feed PRIVATE md_core PkgConfig::DPDK)
  target_include_directories(dpdk_md_feed PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
  md_warnings(dpdk_md_feed)
  message(STATUS "DPDK receiver build enabled (libdpdk ${DPDK_VERSION})")
endif()

if(MD_BUILD_SDK_INGRESS_BPF)
  find_program(CLANG_EXE NAMES clang clang-18 clang-17 clang-16 clang-15 REQUIRED)
  find_program(BPFTOOL_EXE NAMES bpftool REQUIRED)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(LIBBPF REQUIRED IMPORTED_TARGET libbpf)
  set(bpf_src "${CMAKE_CURRENT_SOURCE_DIR}/ebpf/md_ingress.bpf.c")
  set(bpf_obj "${CMAKE_CURRENT_BINARY_DIR}/md_ingress.bpf.o")
  set(bpf_skel "${CMAKE_CURRENT_BINARY_DIR}/md_ingress.skel.h")
  add_custom_command(
    OUTPUT "${bpf_obj}"
    COMMAND "${CLANG_EXE}" -target bpf -O2 -g -Wall -Werror -c "${bpf_src}" -o "${bpf_obj}"
    DEPENDS "${bpf_src}" VERBATIM)
  add_custom_command(
    OUTPUT "${bpf_skel}"
    COMMAND bash -c "\"${BPFTOOL_EXE}\" gen skeleton \"${bpf_obj}\" > \"${bpf_skel}\""
    DEPENDS "${bpf_obj}" VERBATIM)
  add_custom_target(md_ingress_bpf_skel DEPENDS "${bpf_skel}")
  add_executable(sdk_ingress_latency apps/sdk_ingress_latency.cpp)
  target_include_directories(sdk_ingress_latency PRIVATE
                             "${CMAKE_CURRENT_SOURCE_DIR}/include" "${CMAKE_CURRENT_BINARY_DIR}")
  target_link_libraries(sdk_ingress_latency PRIVATE md_core PkgConfig::LIBBPF)
  add_dependencies(sdk_ingress_latency md_ingress_bpf_skel)
  md_warnings(sdk_ingress_latency)
  message(STATUS "SDK ingress eBPF tool enabled (clang=${CLANG_EXE}, bpftool=${BPFTOOL_EXE})")
endif()

if(MD_BUILD_LIVE_OPENCTP)
  add_subdirectory("${MD_CTP_XTP_LIB_ROOT}/openctp"
                   "${CMAKE_CURRENT_BINARY_DIR}/_deps/openctp")
  if(NOT TARGET OpenCTP::TTSMd)
    message(FATAL_ERROR "OpenCTP TTS Market SDK is unavailable for this platform")
  endif()
  add_executable(openctp_md apps/openctp_md.cpp)
  target_link_libraries(openctp_md PRIVATE md_core OpenCTP::TTSMd)
  md_warnings(openctp_md)
  quantcore_openctp_stage_runtime(openctp_md OpenCTP::TTSMd)
endif()

if(MD_BUILD_REFERENCE)
  if(NOT EXISTS "${MD_CPPCOMMON_ROOT}/include/system")
    message(FATAL_ERROR "MD_BUILD_REFERENCE requires a valid MD_CPPCOMMON_ROOT")
  endif()
  if(NOT EXISTS "${MD_CPPTRADER_ROOT}/source/trader/providers/nasdaq/itch_handler.cpp")
    message(FATAL_ERROR "MD_BUILD_REFERENCE requires a valid MD_CPPTRADER_ROOT")
  endif()
  if(NOT MD_ITCH_SAMPLE OR NOT EXISTS "${MD_ITCH_SAMPLE}")
    message(FATAL_ERROR "MD_BUILD_REFERENCE requires a valid MD_ITCH_SAMPLE")
  endif()
  add_executable(itch_reference_scan apps/itch_reference_scan.cpp
    "${MD_CPPTRADER_ROOT}/source/trader/providers/nasdaq/itch_handler.cpp")
  target_include_directories(itch_reference_scan PRIVATE
    "${MD_CPPTRADER_ROOT}/include" "${MD_CPPCOMMON_ROOT}/include")
  target_compile_definitions(itch_reference_scan PRIVATE NDEBUG)
  md_warnings(itch_reference_scan)
  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  add_test(NAME itch_cross_validation COMMAND "${Python3_EXECUTABLE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/tests/cross_validate_itch.py"
    --sample "${MD_ITCH_SAMPLE}"
    --itch-scan $<TARGET_FILE:itch_scan>
    --reference-scan $<TARGET_FILE:itch_reference_scan>)
  set_tests_properties(itch_cross_validation PROPERTIES TIMEOUT 60)
endif()
if(MD_BUILD_WONDERTRADER)
  add_executable(wt_live_check apps/wt_live_check.cpp apps/wt_live.cpp)
  target_link_libraries(wt_live_check PRIVATE md_wt)
  md_warnings(wt_live_check)
  add_executable(wt_live_check_ctp_v4 apps/wt_live_check.cpp apps/wt_live.cpp)
  target_link_libraries(wt_live_check_ctp_v4 PRIVATE md_wt_ctp_v4)
  md_warnings(wt_live_check_ctp_v4)
  foreach(module_variable IN ITEMS MD_CTP_MODULE MD_CTP_V4_MODULE MD_OPENCTP_TTS_MODULE
          MD_OPENCTP_MODULE MD_XTP_MODULE)
    if(NOT "${${module_variable}}" STREQUAL "" AND NOT EXISTS "${${module_variable}}")
      message(FATAL_ERROR "${module_variable} does not exist: ${${module_variable}}")
    endif()
  endforeach()
  file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/runtime")
  set(sdk_dry_tests)
  if(MD_CTP_MODULE)
    set(config "${CMAKE_CURRENT_BINARY_DIR}/runtime/ctp.dry.ini")
    file(WRITE "${config}"
      "[parser]\ntype=ctp\nctpmodule=${MD_CTP_MODULE}\nflowdir=${CMAKE_CURRENT_BINARY_DIR}/runtime/ctp-flow\nfront=tcp://127.0.0.1:1\nbroker=\nuser=\npass=\n[instruments]\nSHFE.rb2501=100,1,0.01,10,rb\n")
    add_test(NAME ctp_sdk_dry_run COMMAND wt_live_check "${config}" --dry-run)
    list(APPEND sdk_dry_tests ctp_sdk_dry_run)
  endif()
  if(MD_CTP_V4_MODULE)
    set(config "${CMAKE_CURRENT_BINARY_DIR}/runtime/ctp.v4.dry.ini")
    file(WRITE "${config}"
      "[parser]\ntype=ctp\nctpmodule=${MD_CTP_V4_MODULE}\nflowdir=${CMAKE_CURRENT_BINARY_DIR}/runtime/ctp-v4-flow\nfront=tcp://127.0.0.1:1\nbroker=\nuser=\npass=\n[instruments]\nSHFE.rb2501=100,1,0.01,10,rb\n")
    add_test(NAME ctp_v4_sdk_dry_run COMMAND wt_live_check_ctp_v4 "${config}" --dry-run)
    list(APPEND sdk_dry_tests ctp_v4_sdk_dry_run)
  endif()
  if(MD_OPENCTP_TTS_MODULE)
    set(config "${CMAKE_CURRENT_BINARY_DIR}/runtime/openctp.tts.dry.ini")
    file(WRITE "${config}"
      "[parser]\ntype=openctp\nctpmodule=${MD_OPENCTP_TTS_MODULE}\nflowdir=${CMAKE_CURRENT_BINARY_DIR}/runtime/openctp-tts-flow\nfront=tcp://127.0.0.1:1\nbroker=\nuser=\npass=\n[instruments]\nSHFE.rb2501=100,1,0.01,10,rb\n")
    add_test(NAME openctp_tts_sdk_dry_run COMMAND wt_live_check_ctp_v4 "${config}" --dry-run)
    list(APPEND sdk_dry_tests openctp_tts_sdk_dry_run)
  endif()
  if(MD_OPENCTP_MODULE)
    set(config "${CMAKE_CURRENT_BINARY_DIR}/runtime/openctp.dry.ini")
    file(WRITE "${config}"
      "[parser]\ntype=openctp\nctpmodule=${MD_OPENCTP_MODULE}\nflowdir=${CMAKE_CURRENT_BINARY_DIR}/runtime/openctp-flow\nfront=tcp://127.0.0.1:1\nbroker=\nuser=\npass=\n[instruments]\nSHFE.rb2501=100,1,0.01,10,rb\n")
    add_test(NAME openctp_sdk_dry_run COMMAND wt_live_check "${config}" --dry-run)
    get_filename_component(openctp_module_dir "${MD_OPENCTP_MODULE}" DIRECTORY)
    set_tests_properties(openctp_sdk_dry_run PROPERTIES ENVIRONMENT
      "LD_LIBRARY_PATH=${openctp_module_dir}")
    list(APPEND sdk_dry_tests openctp_sdk_dry_run)
  endif()
  if(MD_XTP_MODULE)
    set(config "${CMAKE_CURRENT_BINARY_DIR}/runtime/xtp.dry.ini")
    file(WRITE "${config}"
      "[parser]\ntype=xtp\nxtpmodule=${MD_XTP_MODULE}\nflowdir=${CMAKE_CURRENT_BINARY_DIR}/runtime/xtp-flow\nhost=\nuser=\npass=\nclientid=1\n[instruments]\nSSE.600000=10000,1,0.0001,1,600000\n")
    add_test(NAME xtp_sdk_dry_run COMMAND wt_live_check "${config}" --dry-run)
    list(APPEND sdk_dry_tests xtp_sdk_dry_run)
  endif()
  if(sdk_dry_tests)
    set_tests_properties(${sdk_dry_tests} PROPERTIES TIMEOUT 20)
  endif()
endif()

if(MD_ITCH_SAMPLE)
  if(NOT EXISTS "${MD_ITCH_SAMPLE}")
    message(FATAL_ERROR "MD_ITCH_SAMPLE does not exist: ${MD_ITCH_SAMPLE}")
  endif()
  add_test(NAME itch_full_scan COMMAND itch_scan "${MD_ITCH_SAMPLE}")
  set_tests_properties(itch_full_scan PROPERTIES TIMEOUT 600 LABELS "full")
endif()
