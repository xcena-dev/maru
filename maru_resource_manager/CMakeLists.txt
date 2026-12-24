cmake_minimum_required(VERSION 3.16)
project(maru_resource_manager LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(GNUInstallDirs)

set(allocator_plugin_directory "${CMAKE_INSTALL_FULL_LIBDIR}/maru/allocator-plugins")
set_source_files_properties(src/main.cpp PROPERTIES COMPILE_DEFINITIONS
    "MARU_ALLOCATOR_PLUGIN_DIRECTORY=\"${allocator_plugin_directory}\"")
file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/allocator-plugin-directory" "${allocator_plugin_directory}")

find_package(OpenSSL REQUIRED)

add_executable(maru_resource_manager
    src/admin_server.cpp
    src/device_exclusion.cpp
    src/device_header.cpp
    src/device_wipe.cpp
    src/util.cpp
    src/main.cpp
    src/server_config.cpp
    src/log.cpp
    src/plugin_chunk_source.cpp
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

target_include_directories(maru_resource_manager PRIVATE include src)

target_compile_options(maru_resource_manager PRIVATE -Wall -Wextra -Wpedantic)

target_link_libraries(maru_resource_manager PRIVATE pthread OpenSSL::Crypto ${CMAKE_DL_LIBS})

set_target_properties(maru_resource_manager PROPERTIES OUTPUT_NAME "maru-resource-manager")

install(TARGETS maru_resource_manager
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(PROGRAMS tools/maru_rm_ctl.py
    DESTINATION ${CMAKE_INSTALL_BINDIR}
    RENAME maru-rm-ctl
)
install(FILES include/maru/allocator_plugin.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/maru)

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
        src/plugin_chunk_source.cpp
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
        ${CMAKE_DL_LIBS}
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
        tests/test_map_holds.cpp
        tests/test_chunk_regions.cpp
        tests/test_server_stop.cpp
        tests/fake_dax_fs.cpp
        tests/checkpoint_fault.cpp ${RM_LIB_SOURCES})
    target_include_directories(maru_rm_recovery_tests PRIVATE include src)
    target_compile_options(maru_rm_recovery_tests PRIVATE -Wall -Wextra -Wpedantic)
    target_link_options(maru_rm_recovery_tests PRIVATE ${TEST_SYSCALL_WRAPS}
        -Wl,--wrap=pthread_mutex_lock -Wl,--wrap=pthread_mutex_unlock
        -Wl,--wrap=_ZNSt18condition_variable4waitERSt11unique_lockISt5mutexE
        -Wl,--wrap=_ZNSt18condition_variable10notify_allEv
        -Wl,--wrap=_ZNSt6thread15_M_start_threadESt10unique_ptrINS_6_StateESt14default_deleteIS1_EEPFvvE)
    target_link_libraries(maru_rm_recovery_tests PRIVATE GTest::gtest_main pthread
        OpenSSL::Crypto ${CMAKE_DL_LIBS})
    gtest_discover_tests(maru_rm_recovery_tests)

    # Real main, signals, TCP and persistence, with device paths redirected to
    # temporary files. This fixture executable is not an install target.
    find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)
    set(TEST_ALLOCATOR_PLUGINS memfd_allocator_plugin memfd_allocator_plugin_bad_abi
        memfd_allocator_plugin_absent memfd_allocator_plugin_probe_error)
    foreach(plugin IN LISTS TEST_ALLOCATOR_PLUGINS)
        add_library(${plugin} MODULE tests/memfd_allocator_plugin.cpp)
        set_target_properties(${plugin} PROPERTIES PREFIX "")
        target_include_directories(${plugin} PRIVATE include src)
        target_compile_options(${plugin} PRIVATE -Wall -Wextra -Wpedantic)
    endforeach()
    target_compile_definitions(memfd_allocator_plugin_bad_abi PRIVATE MARU_TEST_BAD_PLUGIN_ABI)
    target_compile_definitions(memfd_allocator_plugin_absent PRIVATE MARU_TEST_PLUGIN_PROBE_RESULT=0)
    target_compile_definitions(memfd_allocator_plugin_probe_error PRIVATE MARU_TEST_PLUGIN_PROBE_RESULT=-EIO)
    target_link_options(memfd_allocator_plugin_absent PRIVATE -Wl,-z,nodelete)
    add_executable(maru_rm_process_test_daemon
        src/main.cpp tests/process_test_device.cpp tests/fake_dax_fs.cpp
        tests/checkpoint_fault.cpp ${RM_LIB_SOURCES})
    add_dependencies(maru_rm_process_test_daemon ${TEST_ALLOCATOR_PLUGINS})
    target_include_directories(maru_rm_process_test_daemon PRIVATE include src)
    target_compile_options(maru_rm_process_test_daemon PRIVATE -Wall -Wextra -Wpedantic)
    target_link_options(maru_rm_process_test_daemon PRIVATE
        -Wl,--wrap=main -Wl,--wrap=bind -Wl,--wrap=connect -Wl,--wrap=setsockopt
        ${TEST_SYSCALL_WRAPS})
    target_link_libraries(maru_rm_process_test_daemon PRIVATE pthread OpenSSL::Crypto
        ${CMAKE_DL_LIBS})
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
    foreach(scenario IN LISTS process_scenarios)
        add_test(NAME ProcessRecovery.${scenario}
            COMMAND ${Python3_EXECUTABLE} ${PROCESS_TEST}
                $<TARGET_FILE:maru_rm_process_test_daemon> ProcessRecoveryTest.test_${scenario} -v)
        # Each scenario starts and stops the daemon several times.
        set_tests_properties(ProcessRecovery.${scenario} PROPERTIES TIMEOUT 180)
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
