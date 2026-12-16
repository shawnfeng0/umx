cmake_minimum_required(VERSION 3.14)
project(umx VERSION 0.1.0 LANGUAGES C CXX)

include(cmake/policy.cmake)
use_cmake_policy()

if (NOT DEFINED CMAKE_CXX_STANDARD)
    set(CMAKE_CXX_STANDARD 17)
endif ()
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(UMX_BUILD_TESTS "Build unit tests" OFF)
option(UMX_BUILD_EXAMPLES "Build examples" OFF)

include(cmake/git_version.cmake)
set_git_version(UMX_GIT_TAG)
message(STATUS "UMX version: ${PROJECT_VERSION} (${UMX_GIT_TAG}), mode=self-contained")

add_compile_options(-Wall -Wextra -Wshadow)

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
target_compile_features(umx PUBLIC c_std_11 cxx_std_17)
target_include_directories(umx
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_options(umx PRIVATE
    $<$<COMPILE_LANGUAGE:C>:-std=c11 -Wall -Wextra -Wshadow -Werror>
)
target_link_libraries(umx PUBLIC Threads::Threads)

if (UMX_BUILD_TESTS)
    include(cmake/googletest.cmake)
    enable_testing()
endif ()

# =============================================================================
# External WaitAny Multiplexing Plugin
# =============================================================================
add_subdirectory(components/umx_poll)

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
        tests/scenarios_test.cc
    )
    set_target_properties(umx_test PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_definitions(umx_test PRIVATE UMX_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
    target_compile_options(umx_test PRIVATE -Wall -Wextra -Wshadow -Werror)
    target_link_libraries(umx_test PRIVATE umx umx_poll GTest::gtest_main)
    add_test(NAME umx_test COMMAND umx_test)

    # Pure C11 ABI verification target (zero C++ linkage)
    add_executable(umx_c_test tests/c_abi_test.c)
    set_target_properties(umx_c_test PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(umx_c_test PRIVATE -std=c11 -Wall -Wextra -Wshadow -Werror)
    target_link_libraries(umx_c_test PRIVATE umx)
    add_test(NAME umx_c_test COMMAND umx_c_test)

    add_executable(umx_wraparound_test tests/wraparound_test.cc)
    target_compile_options(umx_wraparound_test PRIVATE -Wall -Wextra -Wshadow -Werror)
    target_link_libraries(umx_wraparound_test PRIVATE umx GTest::gtest_main)
    add_test(NAME umx_wraparound_test COMMAND umx_wraparound_test)

    add_executable(umx_zero_heap_test tests/zero_heap_test.cc)
    target_compile_options(umx_zero_heap_test PRIVATE -Wall -Wextra -Wshadow -Werror)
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
    )
        add_executable(example_${_ex} examples/${_ex}.cc)
        target_compile_options(example_${_ex} PRIVATE
            -fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror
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
        -std=c11 -Wall -Wextra -Wshadow -Werror
    )
    target_link_libraries(example_08_pure_c11_and_wait_any PRIVATE umx umx_poll)
    if (UMX_BUILD_TESTS)
        add_test(NAME example_08_pure_c11_and_wait_any COMMAND example_08_pure_c11_and_wait_any)
    endif ()

    add_executable(umx_bench benchmarks/umx_bench.cc)
    target_compile_options(umx_bench PRIVATE -Wall -Wextra -Wshadow -Werror)
    target_link_libraries(umx_bench PRIVATE umx)
endif ()

# =============================================================================
# Install Rules
# =============================================================================
install(TARGETS umx umx_poll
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
install(DIRECTORY components/umx_poll/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
