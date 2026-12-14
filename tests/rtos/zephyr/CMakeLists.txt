cmake_minimum_required(VERSION 3.20.0)
find_package(Zephyr REQUIRED HINTS $ENV{ZEPHYR_BASE})
project(umx_zephyr_smoke LANGUAGES C CXX)

set(UMX_ROOT "${CMAKE_CURRENT_LIST_DIR}/../../..")
include("${UMX_ROOT}/cmake/zeroring.cmake")

target_compile_options(app PRIVATE
    $<$<COMPILE_LANGUAGE:CXX>:-std=c++17 -fno-exceptions -fno-rtti>
    -Wall -Wextra
)

target_link_libraries(app PRIVATE zeroring::zeroring)

target_include_directories(app PRIVATE
    "${UMX_ROOT}/include"
    "${UMX_ROOT}/src"
    "${UMX_ROOT}/components/umx_pal/include"
    "${UMX_ROOT}/components/umx_wq/include"
    "${UMX_ROOT}/components/umx_loop/include"
)

target_sources(app PRIVATE
    "${UMX_ROOT}/components/umx_pal/src/pal_posix.cc"
    "${UMX_ROOT}/components/umx_wq/src/work_queue.cc"
    "${UMX_ROOT}/src/core/types.cc"
    "${UMX_ROOT}/src/core/dispatcher.cc"
    "${UMX_ROOT}/src/core/wake.cc"
    "${UMX_ROOT}/src/core/engine_snap_u32.cc"
    "${UMX_ROOT}/src/core/engine_snap.cc"
    "${UMX_ROOT}/src/core/engine_slot_fixed.cc"
    "${UMX_ROOT}/src/core/engine_slot_bytes.cc"
    "${UMX_ROOT}/src/core/engine_mpmc_ring.cc"
    "${UMX_ROOT}/src/core/node.cc"
    "${UMX_ROOT}/components/umx_loop/src/event_loop.cc"
    "${UMX_ROOT}/src/api/umx_c.cc"
    "${UMX_ROOT}/tests/rtos/umx_rtos_smoke.cc"
)
