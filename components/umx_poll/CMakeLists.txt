if (NOT UMX_POLL_TARGET_NAME)
  set(UMX_POLL_TARGET_NAME umx_poll)
endif ()
if (NOT UMX_POLL_CORE_TARGET)
  set(UMX_POLL_CORE_TARGET umx)
endif ()

find_package(Threads REQUIRED)

add_library(${UMX_POLL_TARGET_NAME} STATIC src/poll.c)
set_target_properties(${UMX_POLL_TARGET_NAME} PROPERTIES
  C_STANDARD 11
  C_STANDARD_REQUIRED ON
  C_EXTENSIONS OFF
)
target_include_directories(${UMX_POLL_TARGET_NAME}
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(${UMX_POLL_TARGET_NAME}
  PUBLIC ${UMX_POLL_CORE_TARGET}
  PRIVATE Threads::Threads
)
target_compile_options(${UMX_POLL_TARGET_NAME} PRIVATE
  $<$<COMPILE_LANGUAGE:C>:-std=c11 -Wall -Wextra -Wshadow -Werror>
)

if (UMX_POLL_TARGET_NAME STREQUAL "umx_poll")
  add_library(umx::umx_poll ALIAS umx_poll)
endif ()

if (UMX_BUILD_TESTS)
  add_executable(umx_poll_test tests/poll_test.cc)
  target_link_libraries(umx_poll_test PRIVATE ${UMX_POLL_TARGET_NAME} GTest::gtest_main)
  target_compile_options(umx_poll_test PRIVATE -Wall -Wextra -Wshadow -Werror)
  add_test(NAME umx_poll_test COMMAND umx_poll_test)
endif ()
