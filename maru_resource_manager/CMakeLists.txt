cmake_minimum_required(VERSION 3.16)
project(maru_resource_manager LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(GNUInstallDirs)

find_package(OpenSSL REQUIRED)

set(MARU_WITH_CXLMEM AUTO CACHE STRING "Build the cxlmemd chunk backend: AUTO, ON or OFF")
set_property(CACHE MARU_WITH_CXLMEM PROPERTY STRINGS AUTO ON OFF)
if(MARU_WITH_CXLMEM STREQUAL "ON")
    find_package(cxlmem 0.1 CONFIG REQUIRED)
elseif(MARU_WITH_CXLMEM STREQUAL "AUTO")
    find_package(cxlmem 0.1 CONFIG QUIET)
elseif(NOT MARU_WITH_CXLMEM STREQUAL "OFF")
    message(FATAL_ERROR "MARU_WITH_CXLMEM must be AUTO, ON or OFF, not ${MARU_WITH_CXLMEM}")
endif()
if(cxlmem_FOUND)
    message(STATUS "cxlmemd chunk backend: on (cxlmem ${cxlmem_VERSION})")
else()
    message(STATUS "cxlmemd chunk backend: off")
endif()

function(maru_use_cxlmem target)
    if(cxlmem_FOUND)
        target_sources(${target} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src/cxlmem_chunk_source.cpp)
        target_compile_definitions(${target} PRIVATE MARU_HAVE_CXLMEM)
        target_link_libraries(${target} PRIVATE cxlmem::cxlmem)
    endif()
endfunction()

add_executable(maru_resource_manager
    src/admin_server.cpp
    src/device_exclusion.cpp
    src/device_header.cpp
    src/device_wipe.cpp
    src/util.cpp
    src/main.cpp
    src/server_config.cpp
    src/log.cpp
    src/pool_chunks.cpp
    src/pool_holds.cpp
    src/pool_manager.cpp
    src/pool_recovery.cpp
    src/pool_validation.cpp
    src/metadata.cpp
    src/node_owners.cpp
    src/pool_nodes.cpp
    src/wal.cpp
    src/reaper.cpp
    src/region_holds.cpp
    src/request_handler.cpp
    src/tcp_server.cpp
    src/unix_listener.cpp
)
maru_use_cxlmem(maru_resource_manager)

target_include_directories(maru_resource_manager PRIVATE include src)

target_compile_options(maru_resource_manager PRIVATE -Wall -Wextra -Wpedantic)

target_link_libraries(maru_resource_manager PRIVATE pthread OpenSSL::Crypto)

set_target_properties(maru_resource_manager PROPERTIES OUTPUT_NAME "maru-resource-manager")

install(TARGETS maru_resource_manager
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(PROGRAMS tools/maru_rm_ctl.py
    DESTINATION ${CMAKE_INSTALL_BINDIR}
    RENAME maru-rm-ctl
)

# Test client tool (not installed by default)
option(MARU_BUILD_TOOLS "Build test/debug tools" ON)

if(MARU_BUILD_TOOLS)
    add_executable(maru_test_client
        tools/maru_test_client.cpp
    )
    target_include_directories(maru_test_client PRIVATE include)
    target_link_libraries(maru_test_client PRIVATE pthread)
endif()

# Unit tests (Google Test)
option(MARU_BUILD_TESTS "Build unit tests" ON)

if(MARU_BUILD_TESTS)
    find_package(GTest REQUIRED)
    enable_testing()

    # Sources needed by tests (everything except main.cpp)
    set(RM_LIB_SOURCES
        src/admin_server.cpp
        src/device_exclusion.cpp
        src/device_header.cpp
        src/device_wipe.cpp
        src/util.cpp
        src/server_config.cpp
        src/log.cpp
        src/pool_chunks.cpp
        src/pool_holds.cpp
        src/pool_manager.cpp
        src/pool_recovery.cpp
        src/pool_validation.cpp
        src/metadata.cpp
        src/node_owners.cpp
        src/pool_nodes.cpp
        src/wal.cpp
        src/reaper.cpp
        src/region_holds.cpp
        src/request_handler.cpp
        src/tcp_server.cpp
        src/unix_listener.cpp
    )

    add_executable(maru_rm_tests
        tests/test_device_header.cpp
        tests/test_pool_manager_uuid.cpp
        tests/test_dax_region_index.cpp
        tests/test_wal_replay.cpp
        tests/test_device_retry.cpp
        ${RM_LIB_SOURCES}
    )

    target_include_directories(maru_rm_tests PRIVATE include src)
    target_compile_options(maru_rm_tests PRIVATE -Wall -Wextra -Wpedantic)
    target_link_libraries(maru_rm_tests PRIVATE
        GTest::gtest_main
        pthread
        OpenSSL::Crypto
    )

    include(GoogleTest)
    gtest_discover_tests(maru_rm_tests)

    # The private /dev and /sys (tests/fake_dax_fs.cpp) and the checkpoint
    # failpoints (tests/checkpoint_fault.cpp) replace these calls.
    set(TEST_SYSCALL_WRAPS
        -Wl,--wrap=stat -Wl,--wrap=open -Wl,--wrap=opendir -Wl,--wrap=readlink
        -Wl,--wrap=write -Wl,--wrap=fsync -Wl,--wrap=fdatasync -Wl,--wrap=ftruncate)

    add_executable(maru_rm_recovery_tests
        tests/test_header_recovery.cpp tests/test_device_exclusion.cpp
        tests/test_region_holds.cpp tests/test_node_ownership.cpp tests/test_node_holds.cpp
        tests/test_map_holds.cpp tests/test_chunk_regions.cpp
        tests/fake_dax_fs.cpp
        tests/checkpoint_fault.cpp ${RM_LIB_SOURCES})
    target_include_directories(maru_rm_recovery_tests PRIVATE include src)
    target_compile_options(maru_rm_recovery_tests PRIVATE -Wall -Wextra -Wpedantic)
    target_link_options(maru_rm_recovery_tests PRIVATE ${TEST_SYSCALL_WRAPS})
    target_link_libraries(maru_rm_recovery_tests PRIVATE GTest::gtest_main pthread OpenSSL::Crypto)
    gtest_discover_tests(maru_rm_recovery_tests)

    # Real main, signals, TCP and persistence, with device paths redirected to
    # temporary files. This fixture executable is not an install target.
    find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)
    add_executable(maru_rm_process_test_daemon
        src/main.cpp tests/process_test_device.cpp tests/fake_dax_fs.cpp
        tests/checkpoint_fault.cpp ${RM_LIB_SOURCES})
    maru_use_cxlmem(maru_rm_process_test_daemon)
    target_include_directories(maru_rm_process_test_daemon PRIVATE include src)
    target_compile_options(maru_rm_process_test_daemon PRIVATE -Wall -Wextra -Wpedantic)
    target_link_options(maru_rm_process_test_daemon PRIVATE
        -Wl,--wrap=main -Wl,--wrap=bind ${TEST_SYSCALL_WRAPS})
    target_link_libraries(maru_rm_process_test_daemon PRIVATE pthread OpenSSL::Crypto)
    # One entry per test_* method, read at configure time; a method whose name
    # cannot be read stops the configure instead of being skipped.
    set(PROCESS_TEST ${CMAKE_CURRENT_SOURCE_DIR}/tests/process_recovery_test.py)
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${PROCESS_TEST})
    file(STRINGS ${PROCESS_TEST} process_scenarios ENCODING UTF-8 REGEX "^    def test_")
    list(TRANSFORM process_scenarios REPLACE "^    def test_([A-Za-z0-9_]+)\\(.*$" "\\1")
    set(unread_scenarios ${process_scenarios})
    list(FILTER unread_scenarios INCLUDE REGEX "^    def ")
    if(unread_scenarios)
        message(FATAL_ERROR "Cannot read test names in ${PROCESS_TEST}: ${unread_scenarios}")
    endif()
    set(process_test_env)
    if(cxlmem_FOUND)
        set(process_test_env ${CMAKE_COMMAND} -E env
            MARU_TEST_CXLMEMD=$<TARGET_FILE:cxlmem::cxlmemd>)
    endif()
    foreach(scenario IN LISTS process_scenarios)
        add_test(NAME ProcessRecovery.${scenario}
            COMMAND ${process_test_env} ${Python3_EXECUTABLE} ${PROCESS_TEST}
                $<TARGET_FILE:maru_rm_process_test_daemon> ProcessRecoveryTest.test_${scenario} -v)
        # Each scenario starts and stops the daemon several times.
        set_tests_properties(ProcessRecovery.${scenario} PROPERTIES TIMEOUT 180
            SKIP_RETURN_CODE 77)
    endforeach()

    # Tests of the repair, inspection and maru-rm-ctl tools (Python only).
    file(GLOB tool_tests RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/tests CONFIGURE_DEPENDS
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_*.py)
    foreach(tool_test IN LISTS tool_tests)
        get_filename_component(module ${tool_test} NAME_WE)
        add_test(NAME RmTools.${module}
            COMMAND ${Python3_EXECUTABLE} -m unittest -v ${module}
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        set_tests_properties(RmTools.${module} PROPERTIES TIMEOUT 60)
    endforeach()
endif()
