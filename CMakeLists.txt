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
message(STATUS "UMX version: ${PROJECT_VERSION} (${UMX_GIT_TAG}), mode=in-process")

add_compile_options(-Wall -Wextra -Wshadow)

# =============================================================================
# External lock-free engine dependency: zeroring (header-only C++17)
# =============================================================================
include(cmake/zeroring.cmake)

# =============================================================================
# L1: umx_pal (minimal portable platform abstraction: POSIX / RTOS)
# =============================================================================
add_subdirectory(components/umx_pal)
add_library(umx::umx_pal ALIAS umx_pal)

# =============================================================================
# L2-L3: umx core library
# =============================================================================
set(UMX_SOURCES
    src/core/types.cc
    src/core/dispatcher.cc
    src/core/wake.cc
    src/core/engine_snap_u32.cc
    src/core/engine_snap.cc
    src/core/engine_slot_fixed.cc
    src/core/engine_slot_bytes.cc
    src/core/engine_mpmc_ring.cc
    src/core/node.cc
    src/api/umx_c.cc
)

add_library(umx STATIC ${UMX_SOURCES})
add_library(umx::umx ALIAS umx)
target_include_directories(umx
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_features(umx PUBLIC cxx_std_17)
target_compile_options(umx
    PRIVATE
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions -fno-rtti>
        -Wall -Wextra
)
target_link_libraries(umx
    PUBLIC
        umx_pal
    PRIVATE
        $<BUILD_INTERFACE:zeroring::zeroring>
)

# =============================================================================
# Lightweight Zero-Heap WorkQueue for RTOS Tiered Scheduling (umx_wq)
# =============================================================================
add_subdirectory(components/umx_wq)
add_library(umx::umx_wq ALIAS umx_wq)

add_subdirectory(components/umx_loop)
add_library(umx::umx_loop ALIAS umx_loop)

# =============================================================================
# Tests
# =============================================================================
if (UMX_BUILD_TESTS)
    include(cmake/googletest.cmake)
    enable_testing()

    set(UMX_TEST_SOURCES
        components/umx_pal/tests/pal_test.cc
        components/umx_pal/tests/pal_wake_test.cc
        tests/types_test.cc
        tests/wake_test.cc
        tests/notify_dispatcher_test.cc
        tests/notify_isr_test.cc
        tests/node_test.cc
        tests/unified_topic_test.cc
        tests/event_loop_test.cc
        tests/backpressure_hardening_test.cc
        tests/object_topic_test.cc
        tests/scenarios_test.cc
        tests/dynamic_participant_churn_test.cc
        tests/header_hygiene_test.cc
        components/umx_wq/tests/umx_wq_test.cc
    )

    add_executable(umx_test ${UMX_TEST_SOURCES})
    target_include_directories(umx_test PRIVATE src)
    target_link_libraries(umx_test PRIVATE umx umx_wq umx_loop umx_pal GTest::gtest_main)
    add_test(NAME umx_test COMMAND umx_test)

    # Pure C11 ABI verification target (strictly compiled with the C11 compiler).
    add_executable(umx_c_test tests/c_abi_test.c)
    set_target_properties(umx_c_test PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
        LINKER_LANGUAGE CXX
    )
    target_compile_options(umx_c_test PRIVATE -Wall -Wextra -Werror)
    target_link_libraries(umx_c_test PRIVATE umx)
    add_test(NAME umx_c_test COMMAND umx_c_test)
endif ()

# =============================================================================
# Examples & Benchmarks
# =============================================================================
if (UMX_BUILD_EXAMPLES)
    add_executable(example_basic_pubsub examples/basic_pubsub.cc)
    target_compile_options(example_basic_pubsub PRIVATE -fno-exceptions -fno-rtti)
    target_link_libraries(example_basic_pubsub PRIVATE umx umx_loop)

    add_executable(example_zero_copy_bytes examples/zero_copy_bytes.cc)
    target_compile_options(example_zero_copy_bytes PRIVATE -fno-exceptions -fno-rtti)
    target_link_libraries(example_zero_copy_bytes PRIVATE umx)

    add_executable(example_c_api_demo examples/c_api_demo.c)
    set_target_properties(example_c_api_demo PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
        LINKER_LANGUAGE CXX
    )
    target_compile_options(example_c_api_demo PRIVATE -Wall -Wextra -Werror)
    target_link_libraries(example_c_api_demo PRIVATE umx)

    add_executable(umx_bench benchmarks/umx_bench.cc)
    target_link_libraries(umx_bench PRIVATE umx)

    # New v0.1 unified topics, non-trivial objects, multiplexing & callbacks demos
    add_executable(example_unified_topics_demo examples/unified_topics_demo.cc)
    target_compile_options(example_unified_topics_demo PRIVATE -fno-exceptions -fno-rtti)
    target_link_libraries(example_unified_topics_demo PRIVATE umx)

    add_executable(example_multiplex_and_callbacks_demo examples/multiplex_and_callbacks_demo.cc)
    target_compile_options(example_multiplex_and_callbacks_demo PRIVATE -fno-exceptions -fno-rtti)
    target_link_libraries(example_multiplex_and_callbacks_demo PRIVATE umx umx_wq umx_loop)

    # Mandatory end-to-end business scenario examples (REQ-SCENARIO-01..04; 05 deferred)
    foreach (_scen
        scenario_01_log_collector
        scenario_02_mixed_pubsub
        scenario_03_mic_audio_fanout
        scenario_04_video_stream
    )
        add_executable(example_${_scen} examples/scenarios/${_scen}.cc)
        target_compile_options(example_${_scen} PRIVATE -fno-exceptions -fno-rtti)
        target_link_libraries(example_${_scen} PRIVATE umx)
    endforeach ()
endif ()

# =============================================================================
# Install rules
# =============================================================================
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

install(TARGETS umx umx_pal umx_wq umx_loop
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
install(DIRECTORY components/umx_pal/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(DIRECTORY components/umx_wq/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(DIRECTORY components/umx_loop/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
