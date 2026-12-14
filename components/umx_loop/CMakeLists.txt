add_library(umx_loop STATIC
    src/event_loop.cc
)
target_include_directories(umx_loop
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)
target_compile_features(umx_loop PUBLIC cxx_std_17)
target_compile_options(umx_loop
    PRIVATE
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions -fno-rtti>
        -Wall -Wextra -Wshadow
)
target_link_libraries(umx_loop PUBLIC umx umx_pal)
