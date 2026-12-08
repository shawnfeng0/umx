# Locate the zeroring lock-free queue library, using this priority order:
#
#   1. Explicit local checkout (-DUMX_ZERORING_LOCAL_PATH=<path>) or sibling ../zeroring
#   2. System-installed zeroring (find_package(zeroring))
#   3. Automatic download of zeroring v0.1.2 via FetchContent

set(UMX_ZERORING_LOCAL_PATH "" CACHE PATH "Optional local path to a zeroring source tree")

if (TARGET zeroring::zeroring)
    return()
endif ()

# umx links threads via umx_pal when needed; keep zeroring purely header-only so
# Zephyr / bare-metal cross-compiles do not trigger find_package(Threads REQUIRED).
set(ZERORING_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(ZERORING_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(ZERORING_BUILD_BENCHMARKS OFF CACHE BOOL "" FORCE)
set(ZERORING_INSTALL OFF CACHE BOOL "" FORCE)
set(ZERORING_LINK_THREADS OFF CACHE BOOL "" FORCE)

# --- Priority 1: local checkout (explicit or sibling directory) ---
set(_umx_zeroring_dir "${UMX_ZERORING_LOCAL_PATH}")
if (NOT _umx_zeroring_dir)
    get_filename_component(_umx_sibling_zeroring "${CMAKE_CURRENT_LIST_DIR}/../../zeroring" ABSOLUTE)
    if (EXISTS "${_umx_sibling_zeroring}/include/zeroring/zeroring.h" AND EXISTS "${_umx_sibling_zeroring}/CMakeLists.txt")
        set(_umx_zeroring_dir "${_umx_sibling_zeroring}")
    endif ()
endif ()

macro(_umx_mark_zeroring_system)
    if (TARGET zeroring)
        get_target_property(_zr_inc zeroring INTERFACE_INCLUDE_DIRECTORIES)
        if (_zr_inc)
            set_target_properties(zeroring PROPERTIES INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "${_zr_inc}")
        endif ()
    endif ()
endmacro()

if (_umx_zeroring_dir AND EXISTS "${_umx_zeroring_dir}/CMakeLists.txt")
    add_subdirectory("${_umx_zeroring_dir}" "${CMAKE_CURRENT_BINARY_DIR}/_deps/zeroring-build" EXCLUDE_FROM_ALL)
    _umx_mark_zeroring_system()
    message(STATUS "umx: using local zeroring from ${_umx_zeroring_dir}")
    return()
endif ()

# --- Priority 2: system-installed zeroring ---
find_package(zeroring QUIET)
if (zeroring_FOUND)
    message(STATUS "umx: using installed zeroring ${zeroring_VERSION}")
    return()
endif ()

# --- Priority 3: FetchContent zeroring v0.1.2 ---
include(FetchContent)
FetchContent_Declare(
    zeroring
    GIT_REPOSITORY https://github.com/ShawnFeng0/zeroring.git
    GIT_TAG v0.1.2
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(zeroring)
_umx_mark_zeroring_system()
message(STATUS "umx: using fetched zeroring v0.1.2")
