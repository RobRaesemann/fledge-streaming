cmake_minimum_required(VERSION 3.5)

# Equivalence tests of the direct binary readings append
# (plugin_reading_append_binary, C/common/include/reading_append_binary.h):
# the same batches sent as JSON, as binary with FLEDGE_BINARY_DIRECT=0 and as
# binary to the direct entry point must leave identical rows in fresh sqlitelb
# databases. Real StorageApi instances in forked children, real sqlitelb.
#
# Like RunBinaryAppendTests the executable is deliberately NOT called RunTests:
# it needs a built sqlitelb plugin under $FLEDGE_ROOT/plugins/storage/sqlitelb,
# which the unit test tree does not build, so tests/unit/C/scripts/RunAllTests.sh
# builds but does not run it.
#
#   FLEDGE_ROOT=<tree with plugins/storage/sqlitelb/libsqlitelb.so> ./RunBinaryDirectTests

project(RunBinaryDirectTests)

set(CMAKE_CXX_FLAGS "-std=c++14 -O1 -g -pthread")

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

# common-lib must contain ReadingBinaryCodec: prefer the unit test build of this
# tree (RunAllTests.sh builds it first), then a product build of this tree.
set(FLEDGE_LIB_HINTS
	${REPO_ROOT}/tests/unit/C/lib
	${REPO_ROOT}/cmake_build/C/lib)
find_library(FLEDGE_COMMON_LIB NAMES common-lib HINTS ${FLEDGE_LIB_HINTS} NO_DEFAULT_PATH)
find_library(FLEDGE_SERVICES_COMMON_LIB NAMES services-common-lib HINTS ${FLEDGE_LIB_HINTS} NO_DEFAULT_PATH)
if(NOT FLEDGE_COMMON_LIB OR NOT FLEDGE_SERVICES_COMMON_LIB)
	message(FATAL_ERROR "common-lib / services-common-lib not found in ${FLEDGE_LIB_HINTS}")
endif()

set(STORAGE_SERVICE_SOURCES
	${REPO_ROOT}/C/services/storage/storage_api.cpp
	${REPO_ROOT}/C/services/storage/stream_handler.cpp
	${REPO_ROOT}/C/services/storage/storage_plugin.cpp
	${REPO_ROOT}/C/services/storage/pluginconfiguration.cpp
	${REPO_ROOT}/C/services/storage/storage_registry.cpp
	${REPO_ROOT}/C/services/storage/storage_stats.cpp)

add_executable(${PROJECT_NAME} tests.cpp ${REPO_ROOT}/C/common/storage_client.cpp ${STORAGE_SERVICE_SOURCES})
target_compile_definitions(${PROJECT_NAME} PRIVATE
	BINARY_DIRECT_REPO_ROOT="${REPO_ROOT}"
	BINARY_DIRECT_PLUGIN_PATH="${CMAKE_CURRENT_BINARY_DIR}/plugins")
# Export our symbols so the dlopen()ed plugin binds to the same Logger etc.
set_target_properties(${PROJECT_NAME} PROPERTIES ENABLE_EXPORTS ON)
target_link_libraries(${PROJECT_NAME}
	${FLEDGE_COMMON_LIB}
	${FLEDGE_SERVICES_COMMON_LIB}
	${GTEST_LIBRARIES}
	${Boost_LIBRARIES}
	${Python3_LIBRARIES}
	pthread dl uuid crypto)

# A storage plugin without plugin_reading_append_binary that records the
# payloads it is given. Loaded through FLEDGE_PLUGIN_PATH by one of the servers.
add_library(envelopespy SHARED spy_plugin.cpp)
set_target_properties(envelopespy PROPERTIES
	LIBRARY_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/plugins/storage/envelopespy)
add_dependencies(${PROJECT_NAME} envelopespy)
