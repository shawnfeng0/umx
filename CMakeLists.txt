cmake_minimum_required(VERSION 3.14)
project(umx VERSION 0.1.0 LANGUAGES C)

include(cmake/policy.cmake)
use_cmake_policy()

set(UMX_IS_TOP_LEVEL OFF)
if (CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(UMX_IS_TOP_LEVEL ON)
endif ()

option(UMX_BUILD_TESTS "Build unit tests" OFF)
option(UMX_BUILD_EXAMPLES "Build examples" OFF)
option(UMX_BUILD_POLL "Build standalone umx_poll WaitAny plugin" ON)
option(UMX_INSTALL "Generate install target and CMake/pkg-config files" ${UMX_IS_TOP_LEVEL})
option(UMX_WERROR "Treat compiler warnings as errors" ${UMX_IS_TOP_LEVEL})

set(UMX_WAIT_STRIPES "" CACHE STRING
    "Override wait-list mutex stripe count (empty = auto: 1 on 32-bit, 4 on 64-bit)")
set(UMX_SUB_STRIPES "" CACHE STRING
    "Override subscriber/reclaim mutex stripe count (empty = auto: 1 on 32-bit, 4 on 64-bit)")
set(UMX_POLL_EVENT_STORAGE_BYTES "" CACHE STRING
    "Override umx_waitset_t internal event storage size in bytes (empty = auto: 64 on 32-bit, 128 on 64-bit)")

if (NOT "${UMX_WAIT_STRIPES}" STREQUAL "" AND NOT "${UMX_WAIT_STRIPES}" MATCHES "^[1-9][0-9]*$")
    message(FATAL_ERROR "UMX_WAIT_STRIPES must be a positive integer (got '${UMX_WAIT_STRIPES}')")
endif ()
if (NOT "${UMX_SUB_STRIPES}" STREQUAL "" AND NOT "${UMX_SUB_STRIPES}" MATCHES "^[1-9][0-9]*$")
    message(FATAL_ERROR "UMX_SUB_STRIPES must be a positive integer (got '${UMX_SUB_STRIPES}')")
endif ()
if (NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" STREQUAL "" AND
    NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" MATCHES "^[1-9][0-9]*$")
    message(FATAL_ERROR
        "UMX_POLL_EVENT_STORAGE_BYTES must be a positive integer (got '${UMX_POLL_EVENT_STORAGE_BYTES}')")
endif ()

if (UMX_BUILD_TESTS OR UMX_BUILD_EXAMPLES)
    if (NOT UMX_BUILD_POLL)
        message(FATAL_ERROR "UMX_BUILD_POLL=ON is required when UMX_BUILD_TESTS=ON or UMX_BUILD_EXAMPLES=ON")
    endif ()
    enable_language(CXX)
    if (NOT DEFINED CMAKE_CXX_STANDARD)
        set(CMAKE_CXX_STANDARD 17)
    endif ()
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
endif ()

set(_umx_warn_flags -Wall -Wextra -Wshadow)
if (UMX_WERROR)
    list(APPEND _umx_warn_flags -Werror)
endif ()

include(cmake/git_version.cmake)
set_git_version(UMX_GIT_TAG)
message(STATUS
    "UMX version: ${PROJECT_VERSION} (${UMX_GIT_TAG}), mode=self-contained, "
    "poll=${UMX_BUILD_POLL}, install=${UMX_INSTALL}, werror=${UMX_WERROR}, "
    "wait_stripes=${UMX_WAIT_STRIPES}, sub_stripes=${UMX_SUB_STRIPES}, "
    "poll_ev_bytes=${UMX_POLL_EVENT_STORAGE_BYTES}")

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)

# =============================================================================
# Self-Contained C11 Core + C++17 Zero-Vtable Header Wrapper
# =============================================================================
add_library(umx STATIC
    src/umx_stripes.c
    src/umx_state.c
    src/umx_queue.c
    src/umx_api.c
)
add_library(umx::umx ALIAS umx)
set_target_properties(umx PROPERTIES
    C_STANDARD 11
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_features(umx PUBLIC c_std_11)
if (CMAKE_CXX_COMPILER_LOADED)
    target_compile_features(umx INTERFACE $<BUILD_INTERFACE:cxx_std_17>)
endif ()
target_include_directories(umx
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_options(umx PRIVATE
    $<$<COMPILE_LANGUAGE:C>:-std=c11>
    ${_umx_warn_flags}
)
if (NOT "${UMX_WAIT_STRIPES}" STREQUAL "")
    target_compile_definitions(umx PRIVATE UMX_WAIT_STRIPES=${UMX_WAIT_STRIPES}u)
endif ()
if (NOT "${UMX_SUB_STRIPES}" STREQUAL "")
    target_compile_definitions(umx PRIVATE UMX_SUB_STRIPES=${UMX_SUB_STRIPES}u)
endif ()
target_link_libraries(umx PUBLIC Threads::Threads)

if (UMX_BUILD_TESTS)
    include(cmake/googletest.cmake)
    enable_testing()
endif ()

# =============================================================================
# External WaitAny Multiplexing Plugin
# =============================================================================
if (UMX_BUILD_POLL)
    add_subdirectory(components/umx_poll)
endif ()

# =============================================================================
# Tests
# =============================================================================
if (UMX_BUILD_TESTS)
    add_executable(umx_test
        tests/state_engine_test.cc
        tests/c_cross_tu_topic.c
        tests/header_hygiene_test.cc
        tests/backpressure_hardening_test.cc
        tests/object_topic_test.cc
        tests/dynamic_participant_churn_test.cc
        tests/lost_wakeup_and_deadlock_test.cc
        tests/stateful_fuzz_test.cc
        tests/scenarios_test.cc
    )
    set_target_properties(umx_test PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_definitions(umx_test PRIVATE UMX_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
    target_compile_options(umx_test PRIVATE ${_umx_warn_flags})
    target_link_libraries(umx_test PRIVATE umx umx_poll GTest::gtest_main)
    add_test(NAME umx_test COMMAND umx_test)

    # Pure C11 ABI verification target (zero C++ linkage)
    add_executable(umx_c_test tests/c_abi_test.c)
    set_target_properties(umx_c_test PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(umx_c_test PRIVATE -std=c11 ${_umx_warn_flags})
    target_link_libraries(umx_c_test PRIVATE umx)
    add_test(NAME umx_c_test COMMAND umx_c_test)

    add_executable(umx_wraparound_test tests/wraparound_test.cc)
    target_compile_options(umx_wraparound_test PRIVATE ${_umx_warn_flags})
    target_link_libraries(umx_wraparound_test PRIVATE umx GTest::gtest_main)
    add_test(NAME umx_wraparound_test COMMAND umx_wraparound_test)

    add_executable(umx_zero_heap_test tests/zero_heap_test.cc)
    target_compile_options(umx_zero_heap_test PRIVATE ${_umx_warn_flags})
    target_link_libraries(umx_zero_heap_test PRIVATE umx umx_poll)
    if (UNIX AND NOT APPLE AND
        NOT CMAKE_C_FLAGS MATCHES "sanitize" AND
        NOT CMAKE_CXX_FLAGS MATCHES "sanitize" AND
        NOT CMAKE_EXE_LINKER_FLAGS MATCHES "sanitize")
        target_compile_definitions(umx_zero_heap_test PRIVATE UMX_ZERO_HEAP_USE_WRAP=1)
        target_link_options(umx_zero_heap_test PRIVATE
            -Wl,--wrap=malloc
            -Wl,--wrap=calloc
            -Wl,--wrap=realloc
            -Wl,--wrap=free
        )
    endif ()
    add_test(NAME umx_zero_heap_test COMMAND umx_zero_heap_test)

    if (UNIX)
        add_test(
            NAME umx_compile_fail_test
            COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/compile_fail/run_compile_fail_tests.sh"
                    "${CMAKE_C_COMPILER}" "${CMAKE_CXX_COMPILER}" "${CMAKE_CURRENT_SOURCE_DIR}"
        )
    endif ()
endif ()

# =============================================================================
# Examples & Benchmarks
# =============================================================================
if (UMX_BUILD_EXAMPLES)
    foreach (_ex
        01_sensor_overwrite
        02_boot_log_storage
        03_lossless_command_queue
        04_thread_pool
        05_parse_dispatch_pool
        06_external_callback_thread
        07_zero_copy_bytes_stream
        09_nonpod_objects
        11_fanout_start_policy
    )
        add_executable(example_${_ex} examples/${_ex}.cc)
        target_compile_options(example_${_ex} PRIVATE
            -fno-exceptions -fno-rtti ${_umx_warn_flags}
        )
        target_link_libraries(example_${_ex} PRIVATE umx umx_poll)
        if (UMX_BUILD_TESTS)
            add_test(NAME example_${_ex} COMMAND example_${_ex})
        endif ()
    endforeach ()

    add_executable(example_08_pure_c11_and_wait_any examples/08_pure_c11_and_wait_any.c)
    set_target_properties(example_08_pure_c11_and_wait_any PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(example_08_pure_c11_and_wait_any PRIVATE
        -std=c11 ${_umx_warn_flags}
    )
    target_link_libraries(example_08_pure_c11_and_wait_any PRIVATE umx umx_poll)
    if (UMX_BUILD_TESTS)
        add_test(NAME example_08_pure_c11_and_wait_any COMMAND example_08_pure_c11_and_wait_any)
    endif ()

    add_executable(example_10_cross_tu_c_cpp
        examples/10_cross_tu_c_cpp/c_producer.c
        examples/10_cross_tu_c_cpp/cpp_consumer.cc
    )
    set_target_properties(example_10_cross_tu_c_cpp PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(example_10_cross_tu_c_cpp PRIVATE
        $<$<COMPILE_LANGUAGE:C>:-std=c11>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions -fno-rtti>
        ${_umx_warn_flags}
    )
    target_link_libraries(example_10_cross_tu_c_cpp PRIVATE umx)
    if (UMX_BUILD_TESTS)
        add_test(NAME example_10_cross_tu_c_cpp COMMAND example_10_cross_tu_c_cpp)
    endif ()

    add_executable(example_12_c11_zero_copy_bytes examples/12_c11_zero_copy_bytes.c)
    set_target_properties(example_12_c11_zero_copy_bytes PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(example_12_c11_zero_copy_bytes PRIVATE
        -std=c11 ${_umx_warn_flags}
    )
    target_link_libraries(example_12_c11_zero_copy_bytes PRIVATE umx)
    if (UMX_BUILD_TESTS)
        add_test(NAME example_12_c11_zero_copy_bytes COMMAND example_12_c11_zero_copy_bytes)
    endif ()

    add_executable(umx_bench benchmarks/umx_bench.cc)
    target_compile_options(umx_bench PRIVATE ${_umx_warn_flags})
    target_link_libraries(umx_bench PRIVATE umx)
endif ()

# =============================================================================
# Install Rules
# =============================================================================
if (UMX_INSTALL)
    set(_umx_install_targets umx)
    if (UMX_BUILD_POLL)
        list(APPEND _umx_install_targets umx_poll)
    endif ()

    install(TARGETS ${_umx_install_targets}
        EXPORT umxTargets
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )
    install(EXPORT umxTargets
        FILE umxTargets.cmake
        NAMESPACE umx::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/umx
    )
    configure_package_config_file(
        cmake/umxConfig.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/umxConfig.cmake
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/umx
    )
    write_basic_package_version_file(
        ${CMAKE_CURRENT_BINARY_DIR}/umxConfigVersion.cmake
        VERSION ${PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
    )
    install(FILES
        ${CMAKE_CURRENT_BINARY_DIR}/umxConfig.cmake
        ${CMAKE_CURRENT_BINARY_DIR}/umxConfigVersion.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/umx
    )
    install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    if (UMX_BUILD_POLL)
        install(DIRECTORY components/umx_poll/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    endif ()

    if (IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
        set(UMX_PC_PREFIX "${CMAKE_INSTALL_PREFIX}")
        set(UMX_PC_LIBDIR "${CMAKE_INSTALL_LIBDIR}")
    else ()
        file(RELATIVE_PATH _umx_pc_rel "/${CMAKE_INSTALL_LIBDIR}/pkgconfig" "/")
        string(REGEX REPLACE "/$" "" _umx_pc_rel "${_umx_pc_rel}")
        set(UMX_PC_PREFIX "\${pcfiledir}/${_umx_pc_rel}")
        set(UMX_PC_LIBDIR "\${prefix}/${CMAKE_INSTALL_LIBDIR}")
    endif ()
    if (IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
        set(UMX_PC_INCLUDEDIR "${CMAKE_INSTALL_INCLUDEDIR}")
    else ()
        set(UMX_PC_INCLUDEDIR "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
    endif ()

    set(UMX_PC_LIBS_PRIVATE "-pthread")
    configure_file(
        cmake/umx.pc.in
        ${CMAKE_CURRENT_BINARY_DIR}/umx.pc
        @ONLY
    )
    install(FILES
        ${CMAKE_CURRENT_BINARY_DIR}/umx.pc
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig
    )
    if (UMX_BUILD_POLL)
        set(UMX_POLL_PC_CFLAGS "")
        if (NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" STREQUAL "")
            set(UMX_POLL_PC_CFLAGS " -DUMX_POLL_EVENT_STORAGE_BYTES=${UMX_POLL_EVENT_STORAGE_BYTES}u")
        endif ()
        configure_file(
            cmake/umx_poll.pc.in
            ${CMAKE_CURRENT_BINARY_DIR}/umx_poll.pc
            @ONLY
        )
        install(FILES
            ${CMAKE_CURRENT_BINARY_DIR}/umx_poll.pc
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig
        )
    endif ()
endif ()
