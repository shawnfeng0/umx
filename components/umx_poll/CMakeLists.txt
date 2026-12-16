if (NOT UMX_POLL_TARGET_NAME)
  set(UMX_POLL_TARGET_NAME umx_poll)
endif ()
if (NOT UMX_POLL_CORE_TARGET)
  set(UMX_POLL_CORE_TARGET umx)
endif ()

if (DEFINED _umx_warn_flags)
  set(_umx_poll_warn_flags ${_umx_warn_flags})
else ()
  set(_umx_poll_warn_flags -Wall -Wextra -Wshadow)
  if (UMX_WERROR)
    list(APPEND _umx_poll_warn_flags -Werror)
  endif ()
endif ()

if (NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" STREQUAL "" AND
    NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" MATCHES "^[1-9][0-9]*$")
  message(FATAL_ERROR
      "UMX_POLL_EVENT_STORAGE_BYTES must be a positive integer (got '${UMX_POLL_EVENT_STORAGE_BYTES}')")
endif ()

find_package(Threads REQUIRED)

add_library(${UMX_POLL_TARGET_NAME} STATIC src/poll.c)
set_target_properties(${UMX_POLL_TARGET_NAME} PROPERTIES
  C_STANDARD 11
  C_STANDARD_REQUIRED ON
  C_EXTENSIONS OFF
)
target_compile_features(${UMX_POLL_TARGET_NAME} PUBLIC c_std_11)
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
  $<$<COMPILE_LANGUAGE:C>:-std=c11>
  ${_umx_poll_warn_flags}
)
if (NOT "${UMX_POLL_EVENT_STORAGE_BYTES}" STREQUAL "")
  target_compile_definitions(${UMX_POLL_TARGET_NAME}
    PUBLIC UMX_POLL_EVENT_STORAGE_BYTES=${UMX_POLL_EVENT_STORAGE_BYTES}u
  )
endif ()

if (UMX_POLL_TARGET_NAME STREQUAL "umx_poll")
  add_library(umx::umx_poll ALIAS umx_poll)
endif ()

if (UMX_BUILD_TESTS)
  add_executable(umx_poll_test tests/poll_test.cc)
  target_link_libraries(umx_poll_test PRIVATE ${UMX_POLL_TARGET_NAME} GTest::gtest_main)
  target_compile_options(umx_poll_test PRIVATE ${_umx_poll_warn_flags})
  add_test(NAME umx_poll_test COMMAND umx_poll_test)
endif ()
