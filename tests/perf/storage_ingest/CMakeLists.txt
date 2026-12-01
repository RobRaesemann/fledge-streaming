cmake_minimum_required(VERSION 3.5)

# Storage ingest benchmark harness.
#
# Measures StorageClient::readingAppend -> StorageApi -> real storage plugin
# (sqlitelb / sqlite) end to end. See README.md in this directory.
#
#   storage_ingest_bench         client compiled exactly as the product compiles
#                                it (ENABLE_STREAMING left at its default)
#   storage_ingest_bench_stream  same source, storage_client.cpp compiled with
#                                -DENABLE_STREAMING=1 (old TCP stream, reference only)
#
# Locations (all overridable on the cmake command line):
#   FLEDGE_ROOT      built Fledge tree, default $ENV{FLEDGE_ROOT}
#   BENCH_LIB_DIR    directory holding libcommon-lib.so / libservices-common-lib.so,
#                    default ${FLEDGE_ROOT}/cmake_build/C/lib
#   BENCH_REPO_ROOT  source tree whose client/server sources are compiled in,
#                    default the tree this file lives in
#   BENCH_OPT_FLAGS  optimisation flags, default "-O2 -g"
#   BENCH_HAVE_APPEND_COUNTERS=ON  StorageApi::getReadingAppendCounters() exists:
#                    copy the server decode / re-encode counters into the results
#   BENCH_HAVE_APPEND_STATS=ON     StorageClient::getLastAppendStats() exists
#   BENCH_HAVE_BINARY_DIRECT=ON    plugin_reading_append_binary exists: time it and
#                    report the arm (json / binary-envelope / binary-direct) in notes

project(storage_ingest_bench CXX)

set(BENCH_OPT_FLAGS "-O2 -g" CACHE STRING "Optimisation flags for the benchmark")
option(BENCH_HAVE_APPEND_COUNTERS "Use StorageApi::getReadingAppendCounters()" OFF)
option(BENCH_HAVE_APPEND_STATS "Use StorageClient::getLastAppendStats()" OFF)
option(BENCH_HAVE_BINARY_DIRECT "Time plugin_reading_append_binary and report the append arm" OFF)
set(CMAKE_CXX_FLAGS "-std=c++14 ${BENCH_OPT_FLAGS} -pthread")
set(CMAKE_BUILD_TYPE "" CACHE STRING "unused, flags come from BENCH_OPT_FLAGS" FORCE)

if(NOT BENCH_REPO_ROOT)
	set(BENCH_REPO_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../../..)
endif()
get_filename_component(BENCH_REPO_ROOT ${BENCH_REPO_ROOT} ABSOLUTE)

if(NOT FLEDGE_ROOT)
	set(FLEDGE_ROOT $ENV{FLEDGE_ROOT})
endif()
if(NOT BENCH_LIB_DIR)
	if(NOT FLEDGE_ROOT)
		message(FATAL_ERROR "Set FLEDGE_ROOT (environment or -DFLEDGE_ROOT=) or -DBENCH_LIB_DIR=")
	endif()
	set(BENCH_LIB_DIR ${FLEDGE_ROOT}/cmake_build/C/lib)
endif()

set(BOOST_COMPONENTS system thread)
find_package(Boost 1.53.0 COMPONENTS ${BOOST_COMPONENTS} REQUIRED)
include_directories(SYSTEM ${Boost_INCLUDE_DIR})

include_directories(${BENCH_REPO_ROOT}/C/common/include)
include_directories(${BENCH_REPO_ROOT}/C/services/common/include)
include_directories(${BENCH_REPO_ROOT}/C/services/storage/include)
include_directories(${BENCH_REPO_ROOT}/C/plugins/common/include)
include_directories(${BENCH_REPO_ROOT}/C/thirdparty/rapidjson/include)
include_directories(${BENCH_REPO_ROOT}/C/thirdparty/Simple-Web-Server)

find_library(FLEDGE_COMMON_LIB NAMES common-lib HINTS ${BENCH_LIB_DIR} NO_DEFAULT_PATH)
find_library(FLEDGE_SERVICES_COMMON_LIB NAMES services-common-lib HINTS ${BENCH_LIB_DIR} NO_DEFAULT_PATH)
if(NOT FLEDGE_COMMON_LIB OR NOT FLEDGE_SERVICES_COMMON_LIB)
	message(FATAL_ERROR "common-lib / services-common-lib not found in ${BENCH_LIB_DIR}; build Fledge first or pass -DBENCH_LIB_DIR=")
endif()
message(STATUS "storage_ingest_bench: sources from ${BENCH_REPO_ROOT}")
message(STATUS "storage_ingest_bench: linking ${FLEDGE_COMMON_LIB} and ${FLEDGE_SERVICES_COMMON_LIB}")

# The real server code under test, compiled into the executable like the
# streaming repro tests do. The definitions in the executable take precedence
# over the copies in common-lib.
set(STORAGE_SERVICE_SOURCES
	${BENCH_REPO_ROOT}/C/services/storage/storage_api.cpp
	${BENCH_REPO_ROOT}/C/services/storage/stream_handler.cpp
	${BENCH_REPO_ROOT}/C/services/storage/storage_plugin.cpp
	${BENCH_REPO_ROOT}/C/services/storage/pluginconfiguration.cpp
	${BENCH_REPO_ROOT}/C/services/storage/storage_registry.cpp
	${BENCH_REPO_ROOT}/C/services/storage/storage_stats.cpp)
set(CLIENT_SOURCE ${BENCH_REPO_ROOT}/C/common/storage_client.cpp)

# Server sources are identical for both executables: compile them once.
add_library(bench_storage_service OBJECT ${STORAGE_SERVICE_SOURCES})

# The stream variant needs storage_client.cpp compiled with a different
# definition, so each executable gets its own copy of the client object.
add_library(bench_client_default OBJECT ${CLIENT_SOURCE})
add_library(bench_client_stream OBJECT ${CLIENT_SOURCE})
target_compile_definitions(bench_client_stream PRIVATE ENABLE_STREAMING=1)

set(BENCH_SOURCES bench.cpp wire.cpp)

function(add_bench name client_objects)
	add_executable(${name} ${BENCH_SOURCES}
		$<TARGET_OBJECTS:${client_objects}>
		$<TARGET_OBJECTS:bench_storage_service>)
	target_compile_definitions(${name} PRIVATE
		BENCH_REPO_ROOT="${BENCH_REPO_ROOT}"
		BENCH_DEFAULT_FLEDGE_ROOT="${FLEDGE_ROOT}"
		BENCH_OPT_FLAGS="${BENCH_OPT_FLAGS}")
	if(BENCH_HAVE_APPEND_COUNTERS)
		target_compile_definitions(${name} PRIVATE BENCH_HAVE_APPEND_COUNTERS=1)
	endif()
	if(BENCH_HAVE_BINARY_DIRECT)
		target_compile_definitions(${name} PRIVATE BENCH_HAVE_BINARY_DIRECT=1)
	endif()
	if(BENCH_HAVE_APPEND_STATS)
		target_compile_definitions(${name} PRIVATE BENCH_HAVE_APPEND_STATS=1)
	endif()
	# Export our symbols so the dlopen()ed storage plugins bind to the same
	# Logger etc, and so product code can find storage_ingest_bench_record().
	set_target_properties(${name} PROPERTIES ENABLE_EXPORTS ON)
	target_link_libraries(${name}
		${FLEDGE_COMMON_LIB}
		${FLEDGE_SERVICES_COMMON_LIB}
		${Boost_LIBRARIES}
		pthread dl uuid crypto)
endfunction()

add_bench(storage_ingest_bench bench_client_default)
add_bench(storage_ingest_bench_stream bench_client_stream)
target_compile_definitions(storage_ingest_bench_stream PRIVATE BENCH_STREAM_CLIENT=1)
