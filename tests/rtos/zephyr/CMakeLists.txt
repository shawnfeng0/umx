cmake_minimum_required(VERSION 3.20.0)
find_package(Zephyr REQUIRED HINTS $ENV{ZEPHYR_BASE})
project(umx_zephyr_smoke LANGUAGES C CXX)

set(UMX_ROOT "${CMAKE_CURRENT_LIST_DIR}/../../..")

target_compile_options(app PRIVATE
    $<$<COMPILE_LANGUAGE:C>:-std=c11 -Wall -Wextra -Wshadow -Werror>
    $<$<COMPILE_LANGUAGE:CXX>:-std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -Wall -Wextra -Wshadow -Werror>
)

target_include_directories(app PRIVATE
    "${UMX_ROOT}/include"
    "${UMX_ROOT}/src"
    "${UMX_ROOT}/components/umx_poll/include"
)

target_sources(app PRIVATE
    "${UMX_ROOT}/src/umx_stripes.c"
    "${UMX_ROOT}/src/umx_state.c"
    "${UMX_ROOT}/src/umx_queue.c"
    "${UMX_ROOT}/src/umx_api.c"
    "${UMX_ROOT}/components/umx_poll/src/poll.c"
    "${UMX_ROOT}/tests/rtos/umx_rtos_smoke.cc"
)
