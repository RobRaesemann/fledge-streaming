cmake_minimum_required(VERSION 3.5)

# Storage reading-stream hang reproduction tests.
#
# This target hosts the real storage service StorageApi + StreamHandler in-process,
# loads the real sqlitelb / sqlite storage plugins from $FLEDGE_ROOT/plugins/storage,
# and drives them with the real StorageClient compiled with ENABLE_STREAMING=1.
#
# The executable is deliberately NOT called RunTests: these are repro tests for
# known defects, they are expected to fail (and some take the full per-case
# timeout), so tests/unit/C/scripts/RunAllTests.sh must not run them by default.
# See STREAMING_REPRO.md in this directory.

project(RunStreamReproTests)

set(CMAKE_CXX_FLAGS "-std=c++14 -O0 -g -pthread")
set(CMAKE_CXX_FLAGS_DEBUG "-O0 -ggdb")

set(REPO_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../../../../../..)
get_filename_component(REPO_ROOT ${REPO_ROOT} ABSOLUTE)

find_package(GTest REQUIRED)
# The unit test build of common-lib does not link libpython itself
find_package(Python3 REQUIRED COMPONENTS Interpreter Development)

set(BOOST_COMPONENTS system thread)
find_package(Boost 1.53.0 COMPONENTS ${BOOST_COMPONENTS} REQUIRED)
include_directories(SYSTEM ${Boost_INCLUDE_DIR})

include_directories(${GTEST_INCLUDE_DIRS})
include_directories(${REPO_ROOT}/C/common/include)
include_directories(${REPO_ROOT}/C/services/common/include)
include_directories(${REPO_ROOT}/C/services/storage/include)
include_directories(${REPO_ROOT}/C/plugins/common/include)
include_directories(${REPO_ROOT}/C/thirdparty/rapidjson/include)
include_directories(${REPO_ROOT}/C/thirdparty/Simple-Web-Server)

# Fledge shared libraries: prefer the unit-test build (tests/unit/C/lib, produced by
# RunAllTests.sh / the top level tests/unit/C CMakeLists), fall back to the main
# product build in $FLEDGE_ROOT/cmake_build/C/lib.
set(FLEDGE_LIB_HINTS
	${REPO_ROOT}/tests/unit/C/lib
	$ENV{FLEDGE_ROOT}/cmake_build/C/lib
	${REPO_ROOT}/cmake_build/C/lib)
find_library(FLEDGE_COMMON_LIB NAMES common-lib HINTS ${FLEDGE_LIB_HINTS} NO_DEFAULT_PATH)
find_library(FLEDGE_SERVICES_COMMON_LIB NAMES services-common-lib HINTS ${FLEDGE_LIB_HINTS} NO_DEFAULT_PATH)
if(NOT FLEDGE_COMMON_LIB OR NOT FLEDGE_SERVICES_COMMON_LIB)
	message(FATAL_ERROR "common-lib / services-common-lib not found in ${FLEDGE_LIB_HINTS}; build Fledge or the unit test libraries first")
endif()
message(STATUS "Using ${FLEDGE_COMMON_LIB} and ${FLEDGE_SERVICES_COMMON_LIB}")

# The real client and server code under test.
set(CLIENT_SOURCES ${REPO_ROOT}/C/common/storage_client.cpp)
set(STORAGE_SERVICE_SOURCES
	${REPO_ROOT}/C/services/storage/storage_api.cpp
	${REPO_ROOT}/C/services/storage/stream_handler.cpp
	${REPO_ROOT}/C/services/storage/storage_plugin.cpp
	${REPO_ROOT}/C/services/storage/pluginconfiguration.cpp
	${REPO_ROOT}/C/services/storage/storage_registry.cpp
	${REPO_ROOT}/C/services/storage/storage_stats.cpp)

# Only the StorageClient in this test binary is built with streaming on. The
# definitions in this executable take precedence over the copy in common-lib.
set_source_files_properties(${CLIENT_SOURCES} PROPERTIES COMPILE_DEFINITIONS "ENABLE_STREAMING=1")

add_executable(${PROJECT_NAME} tests.cpp ${CLIENT_SOURCES} ${STORAGE_SERVICE_SOURCES})
target_compile_definitions(${PROJECT_NAME} PRIVATE STREAM_REPRO_REPO_ROOT="${REPO_ROOT}")
# Export our symbols so the dlopen()ed storage plugins bind to the same Logger etc.
set_target_properties(${PROJECT_NAME} PROPERTIES ENABLE_EXPORTS ON)

target_link_libraries(${PROJECT_NAME}
	${FLEDGE_COMMON_LIB}
	${FLEDGE_SERVICES_COMMON_LIB}
	${GTEST_LIBRARIES}
	${Boost_LIBRARIES}
	${Python3_LIBRARIES}
	pthread dl uuid crypto)
