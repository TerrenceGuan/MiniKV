cmake_minimum_required(VERSION 3.16)
project(minikv LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(MINIKV_BUILD_TESTS "Build unit tests" ON)
option(MINIKV_BUILD_TOOLS "Build CLI tools" ON)

add_library(minikv
  src/status.cpp
  src/slice.cpp
  src/env_posix.cpp
  src/engine/coding.cpp
  src/engine/crc32c.cpp
  src/engine/arena.cpp
  src/engine/dbformat.cpp
  src/engine/memtable.cpp
  src/engine/wal.cpp
  src/engine/filename.cpp
  src/engine/table.cpp
  src/engine/version_edit.cpp
  src/engine/compaction.cpp
  src/engine/db_impl.cpp
  src/engine/write_batch.cpp
  src/rpc/codec.cpp
  src/rpc/client.cpp
  src/rpc/server.cpp
  src/raft/node.cpp
  src/raft/tcp_transport.cpp
  src/raft/storage.cpp
  src/raft/state_machine.cpp
  src/cluster/shard_cluster.cpp
  src/cluster/cluster_client.cpp
  src/cluster/kv_rpc.cpp
)

find_package(Threads REQUIRED)
target_link_libraries(minikv PUBLIC Threads::Threads)

target_include_directories(minikv
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_options(minikv PRIVATE
  -Wall -Wextra -Wpedantic
  $<$<CONFIG:Release>:-O2>
  $<$<CONFIG:Debug>:-g -O0>
)

if(MINIKV_BUILD_TOOLS)
  add_executable(minikv_cli tools/minikv_cli.cpp)
  target_link_libraries(minikv_cli PRIVATE minikv)

  add_executable(minikv_bench bench/minikv_bench.cpp)
  target_link_libraries(minikv_bench PRIVATE minikv)
  target_include_directories(minikv_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_arena_compare_bench bench/arena_compare_bench.cpp)
  target_link_libraries(minikv_arena_compare_bench PRIVATE minikv)
  target_include_directories(minikv_arena_compare_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_mixed_rw_bench bench/mixed_rw_bench.cpp)
  target_link_libraries(minikv_mixed_rw_bench PRIVATE minikv)
  target_include_directories(minikv_mixed_rw_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_wal_dump tools/minikv_wal_dump.cpp)
  target_link_libraries(minikv_wal_dump PRIVATE minikv)
  target_include_directories(minikv_wal_dump PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_cluster_cli tools/minikv_cluster_cli.cpp)
  target_link_libraries(minikv_cluster_cli PRIVATE minikv)
  target_include_directories(minikv_cluster_cli PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_server tools/minikv_server.cpp)
  target_link_libraries(minikv_server PRIVATE minikv)
  target_include_directories(minikv_server PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_remote_cli tools/minikv_remote_cli.cpp)
  target_link_libraries(minikv_remote_cli PRIVATE minikv)
  target_include_directories(minikv_remote_cli PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_node tools/minikv_node.cpp)
  target_link_libraries(minikv_node PRIVATE minikv)
  target_include_directories(minikv_node PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_cluster_bench bench/minikv_cluster_bench.cpp)
  target_link_libraries(minikv_cluster_bench PRIVATE minikv)
  target_include_directories(minikv_cluster_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_rpc_kv_get_bench bench/rpc_kv_get_bench.cpp)
  target_link_libraries(minikv_rpc_kv_get_bench PRIVATE minikv)
  target_include_directories(minikv_rpc_kv_get_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_rpc_connection_bench bench/rpc_connection_bench.cpp)
  target_link_libraries(minikv_rpc_connection_bench PRIVATE minikv)
  target_include_directories(minikv_rpc_connection_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  add_executable(minikv_rpc_reactor_mixed_bench bench/rpc_reactor_mixed_bench.cpp)
  target_link_libraries(minikv_rpc_reactor_mixed_bench PRIVATE minikv)
  target_include_directories(minikv_rpc_reactor_mixed_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)

  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(minikv_wal_recovery_scale_bench bench/wal_recovery_scale_bench.cpp)
    target_link_libraries(minikv_wal_recovery_scale_bench PRIVATE minikv)
    target_link_options(minikv_wal_recovery_scale_bench PRIVATE -Wl,--wrap=fsync)
    add_executable(minikv_group_commit_bench bench/group_commit_bench.cpp)
    target_link_libraries(minikv_group_commit_bench PRIVATE minikv)
    target_include_directories(minikv_group_commit_bench PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}/src)
    target_link_options(minikv_group_commit_bench PRIVATE -Wl,--wrap=fsync)
  endif()
endif()

if(MINIKV_BUILD_TESTS)
  enable_testing()
  function(minikv_add_test name)
    add_executable(${name} ${ARGN})
    target_link_libraries(${name} PRIVATE minikv)
    target_include_directories(${name} PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}
      ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME ${name} COMMAND ${name})
    set_tests_properties(${name} PROPERTIES
      WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})
  endfunction()

  minikv_add_test(test_skiplist tests/engine/test_skiplist.cpp)
  minikv_add_test(test_memtable tests/engine/test_memtable.cpp)
  minikv_add_test(test_wal tests/engine/test_wal.cpp)
  minikv_add_test(test_wal_boundaries tests/engine/test_wal_boundaries.cpp)
  minikv_add_test(test_wal_io_failures tests/engine/test_wal_io_failures.cpp)
  minikv_add_test(test_wal_rotation_boundaries tests/engine/test_wal_rotation_boundaries.cpp)
  minikv_add_test(test_wal_tail_continue tests/engine/test_wal_tail_continue.cpp)
  minikv_add_test(test_manifest_commit_outcomes tests/engine/test_manifest_commit_outcomes.cpp)
  minikv_add_test(test_write_batch_validation tests/engine/test_write_batch_validation.cpp)
  minikv_add_test(test_wal_sequence_recovery tests/engine/test_wal_sequence_recovery.cpp)
  minikv_add_test(test_wal_missing_current tests/engine/test_wal_missing_current.cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    minikv_add_test(test_wal_db_io_failures tests/engine/test_wal_db_io_failures.cpp)
    target_link_options(test_wal_db_io_failures PRIVATE
      -Wl,--wrap=write -Wl,--wrap=fsync)
    minikv_add_test(test_group_commit tests/engine/test_group_commit.cpp)
    target_link_options(test_group_commit PRIVATE
      -Wl,--wrap=fsync -Wl,--wrap=write)
    minikv_add_test(test_manifest_indeterminate_flush
      tests/engine/test_manifest_indeterminate_flush.cpp)
    target_link_options(test_manifest_indeterminate_flush PRIVATE
      -Wl,--wrap=fsync -Wl,--wrap=rename)
    minikv_add_test(test_sst_dirsync_before_manifest
      tests/engine/test_sst_dirsync_before_manifest.cpp)
    target_link_options(test_sst_dirsync_before_manifest PRIVATE
      -Wl,--wrap=fsync)
  endif()
  minikv_add_test(test_db tests/engine/test_db.cpp)
  minikv_add_test(test_sstable tests/engine/test_sstable.cpp)
  minikv_add_test(test_flush tests/engine/test_flush.cpp)
  minikv_add_test(test_compaction tests/engine/test_compaction.cpp)
  minikv_add_test(test_engine_e2e tests/engine/test_engine_e2e.cpp)
  minikv_add_test(test_wal_dump tests/engine/test_wal_dump.cpp)
  minikv_add_test(test_concurrent tests/engine/test_concurrent.cpp)
  minikv_add_test(test_get_close_lifecycle
    tests/engine/test_get_close_lifecycle.cpp)
  set_tests_properties(test_get_close_lifecycle PROPERTIES TIMEOUT 30)
  minikv_add_test(test_crash_recovery tests/engine/test_crash_recovery.cpp)
  minikv_add_test(test_rpc tests/rpc/test_rpc.cpp)
  minikv_add_test(test_rpc_frame_boundaries tests/rpc/test_rpc_frame_boundaries.cpp)
  minikv_add_test(test_rpc_deadline tests/rpc/test_rpc_deadline.cpp)
  minikv_add_test(test_rpc_business_deadline tests/rpc/test_rpc_business_deadline.cpp)
  minikv_add_test(test_rpc_hello tests/rpc/test_rpc_hello.cpp)
  minikv_add_test(test_rpc_fragment tests/rpc/test_rpc_fragment.cpp)
  set_tests_properties(test_rpc_fragment PROPERTIES TIMEOUT 30)
  minikv_add_test(test_rpc_64m_boundary tests/rpc/test_rpc_64m_boundary.cpp)
  set_tests_properties(test_rpc_64m_boundary PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE)
  minikv_add_test(test_rpc_server_lifecycle tests/rpc/test_rpc_server_lifecycle.cpp)
  minikv_add_test(test_rpc_handler_stop tests/rpc/test_rpc_handler_stop.cpp)
  set_tests_properties(test_rpc_handler_stop PROPERTIES TIMEOUT 20)
  minikv_add_test(test_rpc_stop_raft tests/rpc/test_rpc_stop_raft.cpp)
  set_tests_properties(test_rpc_stop_raft PROPERTIES TIMEOUT 20)
  minikv_add_test(test_rpc_reactor tests/rpc/test_rpc_reactor.cpp)
  set_tests_properties(test_rpc_reactor PROPERTIES TIMEOUT 20)
  minikv_add_test(test_raft_election tests/raft/test_raft_election.cpp)
  minikv_add_test(test_raft_replicate tests/raft/test_raft_replicate.cpp)
  minikv_add_test(test_raft_persist tests/raft/test_raft_persist.cpp)
  minikv_add_test(test_raft_tcp tests/raft/test_raft_tcp.cpp)
  minikv_add_test(test_raft_snapshot tests/raft/test_raft_snapshot.cpp)
  minikv_add_test(test_raft_membership tests/raft/test_raft_membership.cpp)
  minikv_add_test(test_shard tests/cluster/test_shard.cpp)
  minikv_add_test(test_cluster_client tests/cluster/test_cluster_client.cpp)
  minikv_add_test(test_failover tests/cluster/test_failover.cpp)
  minikv_add_test(test_cluster_e2e tests/cluster/test_cluster_e2e.cpp)
  minikv_add_test(test_cluster_rpc tests/cluster/test_cluster_rpc.cpp)
endif()
