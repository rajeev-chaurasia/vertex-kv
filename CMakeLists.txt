cmake_minimum_required(VERSION 3.16)
project(vertex-kv VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Build options
option(BUILD_TESTS "Build test suite" ON)
option(BUILD_BENCHMARKS "Build performance benchmarks" ON)

# Sanitizers. The concurrency guarantees this project claims are only as good
# as the evidence for them, and a clean ThreadSanitizer run over the test suite
# is that evidence. Use -DVERTEX_SANITIZE=thread or =address.
set(VERTEX_SANITIZE "none" CACHE STRING "Sanitizer: none, thread, address")
set_property(CACHE VERTEX_SANITIZE PROPERTY STRINGS none thread address)

if(VERTEX_SANITIZE STREQUAL "thread")
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=thread)
    message(STATUS "Building with ThreadSanitizer")
elseif(VERTEX_SANITIZE STREQUAL "address")
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=address,undefined)
    message(STATUS "Building with AddressSanitizer + UBSan")
elseif(NOT VERTEX_SANITIZE STREQUAL "none")
    message(FATAL_ERROR "VERTEX_SANITIZE must be none, thread, or address")
endif()

# Find dependencies using pkg-config (more reliable on macOS with Homebrew)
find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)

pkg_check_modules(PROTOBUF REQUIRED IMPORTED_TARGET protobuf)
pkg_check_modules(GRPC REQUIRED IMPORTED_TARGET grpc++)

# Find protoc and grpc_cpp_plugin
find_program(PROTOC_EXECUTABLE protoc REQUIRED)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

# Proto file generation
set(PROTO_DIR ${CMAKE_SOURCE_DIR}/proto)
set(GENERATED_DIR ${CMAKE_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

# Proto files
set(PROTO_FILES
    ${PROTO_DIR}/kv_service.proto
    ${PROTO_DIR}/raft_service.proto
)

# Generate protobuf and grpc sources
foreach(PROTO_FILE ${PROTO_FILES})
    get_filename_component(PROTO_NAME ${PROTO_FILE} NAME_WE)
    
    set(PROTO_SRC ${GENERATED_DIR}/${PROTO_NAME}.pb.cc)
    set(PROTO_HDR ${GENERATED_DIR}/${PROTO_NAME}.pb.h)
    set(GRPC_SRC ${GENERATED_DIR}/${PROTO_NAME}.grpc.pb.cc)
    set(GRPC_HDR ${GENERATED_DIR}/${PROTO_NAME}.grpc.pb.h)
    
    add_custom_command(
        OUTPUT ${PROTO_SRC} ${PROTO_HDR} ${GRPC_SRC} ${GRPC_HDR}
        COMMAND ${PROTOC_EXECUTABLE}
        ARGS --cpp_out=${GENERATED_DIR}
             --grpc_out=${GENERATED_DIR}
             --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
             -I${PROTO_DIR}
             ${PROTO_FILE}
        DEPENDS ${PROTO_FILE}
        COMMENT "Generating protobuf/grpc sources for ${PROTO_NAME}"
    )
    
    list(APPEND PROTO_SRCS ${PROTO_SRC} ${GRPC_SRC})
    list(APPEND PROTO_HDRS ${PROTO_HDR} ${GRPC_HDR})
endforeach()

# Proto library
add_library(vertex_proto STATIC ${PROTO_SRCS})
target_include_directories(vertex_proto PUBLIC ${GENERATED_DIR})
target_link_libraries(vertex_proto PUBLIC
    PkgConfig::PROTOBUF
    PkgConfig::GRPC
)

# Core library (storage + raft + rpc)
set(CORE_SOURCES
    src/config/Config.cpp
    src/util/Logger.cpp
    src/util/Crc32.cpp
    src/util/Durability.cpp
    src/util/ThreadPool.cpp
    src/storage/BloomFilter.cpp
    src/storage/MemTable.cpp
    src/storage/WAL.cpp
    src/storage/SSTableWriter.cpp
    src/storage/SSTableReader.cpp
    src/storage/Compaction.cpp
    src/storage/StorageEngine.cpp
    src/raft/RaftLog.cpp
    src/raft/Command.cpp
    src/raft/Election.cpp
    src/raft/Replication.cpp
    src/raft/RaftNode.cpp
    src/rpc/KVServiceImpl.cpp
    src/rpc/RaftServiceImpl.cpp
    src/rpc/Server.cpp
    src/rpc/RaftClient.cpp
)

add_library(vertex_core STATIC ${CORE_SOURCES})
target_include_directories(vertex_core PUBLIC
    ${CMAKE_SOURCE_DIR}/src
    ${GENERATED_DIR}
)
target_link_libraries(vertex_core PUBLIC
    vertex_proto
    Threads::Threads
)

# Main executable
add_executable(vertex-kv src/main.cpp)
target_link_libraries(vertex-kv PRIVATE vertex_core)

# Tests
if(BUILD_TESTS)
    enable_testing()
    
    include(FetchContent)
    FetchContent_Declare(
      googletest
      URL https://github.com/google/googletest/archive/03597a01ee50ed33e9dfd640b249b4be3799d395.zip
    )
    # For Windows: Prevent overriding the parent project's compiler/linker settings
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    add_executable(test_bloom_filter tests/unit/test_bloom_filter.cpp)
    target_link_libraries(test_bloom_filter PRIVATE vertex_core gtest_main)
    add_test(NAME BloomFilterTest COMMAND test_bloom_filter)
    
    add_executable(test_memtable tests/unit/test_memtable.cpp)
    target_link_libraries(test_memtable PRIVATE vertex_core gtest_main)
    add_test(NAME MemTableTest COMMAND test_memtable)
    
    add_executable(test_wal tests/unit/test_wal.cpp)
    target_link_libraries(test_wal PRIVATE vertex_core gtest_main)
    add_test(NAME WALTest COMMAND test_wal)
    
    add_executable(test_sstable tests/unit/test_sstable.cpp)
    target_link_libraries(test_sstable PRIVATE vertex_core gtest_main)
    add_test(NAME SSTableTest COMMAND test_sstable)
    
    add_executable(test_compaction tests/unit/test_compaction.cpp)
    target_link_libraries(test_compaction PRIVATE vertex_core gtest_main)
    add_test(NAME CompactionTest COMMAND test_compaction)
    
    add_executable(test_raft_log tests/unit/test_raft_log.cpp)
    target_link_libraries(test_raft_log PRIVATE vertex_core gtest_main)
    add_test(NAME RaftLogTest COMMAND test_raft_log)
    
    add_executable(test_raft_state tests/unit/test_raft_state.cpp)
    target_link_libraries(test_raft_state PRIVATE vertex_core gtest_main)
    add_test(NAME RaftHardStateTest COMMAND test_raft_state)
    
    add_executable(test_raft_cluster tests/unit/test_raft_cluster.cpp)
    target_link_libraries(test_raft_cluster PRIVATE vertex_core gtest_main)
    add_test(NAME RaftClusterTest COMMAND test_raft_cluster)
    
    add_executable(test_command tests/unit/test_command.cpp)
    target_link_libraries(test_command PRIVATE vertex_core gtest_main)
    add_test(NAME CommandTest COMMAND test_command)
    
    add_executable(test_storage_engine tests/integration/test_storage_engine.cpp)
    target_link_libraries(test_storage_engine PRIVATE vertex_core gtest_main)
    add_test(NAME StorageEngineTest COMMAND test_storage_engine)
endif()

# Benchmarks
if(BUILD_BENCHMARKS)
    if(EXISTS "${CMAKE_SOURCE_DIR}/tests/benchmark/bench_throughput.cpp")
        add_executable(bench_throughput tests/benchmark/bench_throughput.cpp)
        target_link_libraries(bench_throughput PRIVATE vertex_core)
    else()
        message(STATUS "Benchmark source not found, skipping")
    endif()
endif()

# Installation
install(TARGETS vertex-kv DESTINATION bin)
