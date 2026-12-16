option(ENABLE_PYBIND11 "Enable pybind11" 1)
if (NOT ENABLE_PYBIND11)
    message(STATUS "Not using pybind11")
    return()
endif()

string(REPLACE "-Wl,-z,defs" "" CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS}")

# Use custom Python path if provided
if (DEFINED CHDB_CUSTOM_PYTHON_EXECUTABLE)
    set(Python_EXECUTABLE "${CHDB_CUSTOM_PYTHON_EXECUTABLE}")
    set(Python3_EXECUTABLE "${CHDB_CUSTOM_PYTHON_EXECUTABLE}")
    message(STATUS "Using custom Python executable: ${CHDB_CUSTOM_PYTHON_EXECUTABLE}")
endif()

if(CHDB_CROSSCOMPILING)
    # For cross-compiling, manually set Python variables
    if (DEFINED PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION)
        # Parse version like "3.8" into major and minor
        string(REPLACE "." ";" VERSION_LIST ${PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION})
        list(GET VERSION_LIST 0 Python_VERSION_MAJOR)
        list(GET VERSION_LIST 1 Python_VERSION_MINOR)
        set(Python_VERSION "${PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION}")

        # Set include directory based on provided prefix and version
        set(Python_INCLUDE_DIRS "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/${Python_VERSION_MAJOR}.${Python_VERSION_MINOR}")
    else()
        # Default to Python 3.9 if not specified
        set(Python_VERSION_MAJOR 3)
        set(Python_VERSION_MINOR 9)
        set(Python_VERSION "3.9")
        set(Python_INCLUDE_DIRS "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/3.9")
    endif()

    message(STATUS "Cross-compiling: Using Python ${Python_VERSION} include directory: ${Python_INCLUDE_DIRS}")
else()
    # chdb: ClickHouse blocks `find_library`, `find_path` and `find_file` at configure time
    # (cmake/block_build_time_checks.cmake), and the Development component of FindPython needs them.
    # Only the version and the headers of the interpreter are used here (nothing links libpython),
    # so ask the interpreter for them, as FindPython itself does; `find_program` stays allowed.
    if (DEFINED PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION)
        set(CHDB_PYTHON_NAMES "python${PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION}" python3 python)
    else()
        set(CHDB_PYTHON_NAMES python3 python)
    endif()
    if (NOT Python_EXECUTABLE)
        find_program(Python_EXECUTABLE NAMES ${CHDB_PYTHON_NAMES} REQUIRED)
    endif()
    execute_process(
        COMMAND "${Python_EXECUTABLE}" -c "import sys, sysconfig; print(sys.version_info[0]); print(sys.version_info[1]); print(sys.version_info[2]); print(sysconfig.get_paths()['include'])"
        OUTPUT_VARIABLE CHDB_PYTHON_INFO
        OUTPUT_STRIP_TRAILING_WHITESPACE
        RESULT_VARIABLE CHDB_PYTHON_RESULT)
    if (NOT CHDB_PYTHON_RESULT EQUAL 0)
        message(FATAL_ERROR "Cannot get the version and the include directory of Python from ${Python_EXECUTABLE}")
    endif()
    string(REPLACE "\n" ";" CHDB_PYTHON_INFO "${CHDB_PYTHON_INFO}")
    list(GET CHDB_PYTHON_INFO 0 Python_VERSION_MAJOR)
    list(GET CHDB_PYTHON_INFO 1 Python_VERSION_MINOR)
    list(GET CHDB_PYTHON_INFO 2 Python_VERSION_PATCH)
    list(GET CHDB_PYTHON_INFO 3 Python_INCLUDE_DIRS)
    set(Python_VERSION "${Python_VERSION_MAJOR}.${Python_VERSION_MINOR}.${Python_VERSION_PATCH}")
    # As `find_package(Python <version> EXACT)` did.
    if (DEFINED PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION
        AND NOT "${Python_VERSION_MAJOR}.${Python_VERSION_MINOR}" STREQUAL "${PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION}")
        message(FATAL_ERROR "Python ${PYBIND11_NONLIMITEDAPI_PYTHON_HEADERS_VERSION} is required, but ${Python_EXECUTABLE} is Python ${Python_VERSION}")
    endif()
    if (NOT EXISTS "${Python_INCLUDE_DIRS}/Python.h")
        message(FATAL_ERROR "Python.h of ${Python_EXECUTABLE} is not in ${Python_INCLUDE_DIRS}")
    endif()
    set(Python_FOUND TRUE)
    message(STATUS "Using Python ${Python_VERSION} from ${Python_EXECUTABLE}, headers in ${Python_INCLUDE_DIRS}")
endif()

set(LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/pybind11/")
set(PYBIND11_INCLUDE_DIR "${LIBRARY_DIR}/include" CACHE STRING "Path to pybind11 include directory")
message(STATUS "Using stable-ABI pybind11 from ${LIBRARY_DIR}")

set(PYBIND11_LIB_SUFFIX "chdb")

# chdb_spec: Windows (MinGW, cross-compiled). One configure builds the stub DLL and the shim DLL
# of every supported Python, because each shim only needs that version's headers and import
# library, which the build script unpacks under CHDB_PYTHON_INCLUDE_DIR_PREFIX/<X.Y>.
# - PE has no lazily resolved symbols (lld's MinGW driver has no --unresolved-symbols), so every
#   DLL links the import library of the Python it targets: python3.lib (stable ABI) for the stubs,
#   python3XY.lib for the shim of X.Y.
# - The names carry no "lib" prefix: the stubs load the shim with
#   LoadLibraryW(<dir of _chdb.pyd> + "pybind11nonlimitedapi_chdb_X.Y.dll").
# - MS_WIN64 must be defined: pyconfig.h of 3.9-3.11 defines it only for MSVC, and without it
#   Py_ssize_t is 32 bits.
# - windows_new_delete.cpp gives the DLLs the operator new/delete of _chdb.pyd, see the file.
if (OS_WINDOWS)
    set(CHDB_PYBIND11_SHIM_VERSIONS "3.9;3.10;3.11;3.12;3.13;3.14;3.15" CACHE STRING
        "Python versions to build pybind11 non-limited-API shim DLLs for")
    if (NOT DEFINED CHDB_PYTHON_LIB_DIR_PREFIX)
        set(CHDB_PYTHON_LIB_DIR_PREFIX "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}")
    endif()
    set(CHDB_PYBIND11_WINDOWS_NEW_DELETE "${CMAKE_CURRENT_SOURCE_DIR}/windows_new_delete.cpp")

    add_library(pybind11_stubs SHARED
        "${LIBRARY_DIR}/source/non_limited_api/non_limited_api_stubs.cpp"
        "${CHDB_PYBIND11_WINDOWS_NEW_DELETE}")
    target_include_directories(pybind11_stubs PRIVATE
        ${PYBIND11_INCLUDE_DIR}
        "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/3.9"
        "${ClickHouse_SOURCE_DIR}/base")
    # PYBIND11_NAMESPACE: pybind11 gives its namespace hidden visibility under any GNU compiler,
    # which clang rejects on Windows next to the dllexport of the shim interface. Visibility means
    # nothing for PE images (only dllexport decides what leaves a DLL), so drop the attribute. It is
    # PUBLIC so that _chdb.pyd and the shims, which link the stubs, see the same namespace.
    target_compile_definitions(pybind11_stubs PUBLIC
        PYBIND11_INTERNALS_KIND="_chdb"
        PYBIND11_NONLIMITEDAPI_LIB_SUFFIX_FOR_MODULE="${PYBIND11_LIB_SUFFIX}"
        Py_LIMITED_API=0x03090000
        PYBIND11_NAMESPACE=pybind11)
    target_compile_definitions(pybind11_stubs PRIVATE "MS_WIN64=")
    target_link_libraries(pybind11_stubs PRIVATE "${CHDB_PYTHON_LIB_DIR_PREFIX}/3.9/python3.lib")
    set_target_properties(pybind11_stubs PROPERTIES
        PREFIX ""
        OUTPUT_NAME "pybind11nonlimitedapi_stubs")
    add_library(ch_contrib::pybind11_stubs ALIAS pybind11_stubs)

    foreach (_version ${CHDB_PYBIND11_SHIM_VERSIONS})
        string(REPLACE "." "" _version_nodot "${_version}")
        set(_shim "pybind11nonlimitedapi_${PYBIND11_LIB_SUFFIX}_${_version}")
        if (NOT EXISTS "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/${_version}/Python.h")
            message(FATAL_ERROR "No Python ${_version} headers in ${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/${_version}")
        endif()
        add_library(${_shim} SHARED
            "${LIBRARY_DIR}/source/non_limited_api/non_limited_api.cpp"
            "${CHDB_PYBIND11_WINDOWS_NEW_DELETE}")
        # The shim is compiled against the full (non-limited) API of its own version, so it must
        # not inherit the stable-ABI define the stubs export to the main module.
        target_include_directories(${_shim} PRIVATE
            ${PYBIND11_INCLUDE_DIR}
            "${CHDB_PYTHON_INCLUDE_DIR_PREFIX}/${_version}"
            "${ClickHouse_SOURCE_DIR}/base")
        target_compile_definitions(${_shim} PRIVATE
            PYBIND11_INTERNALS_KIND="_chdb"
            PYBIND11_NONLIMITEDAPI_LIB_SUFFIX_FOR_MODULE="${PYBIND11_LIB_SUFFIX}"
            "MS_WIN64=")
        target_link_libraries(${_shim} PRIVATE
            "${CHDB_PYTHON_LIB_DIR_PREFIX}/${_version}/python${_version_nodot}.lib"
            pybind11_stubs)
        set_target_properties(${_shim} PROPERTIES
            PREFIX ""
            OUTPUT_NAME "${_shim}")
    endforeach()
    message(STATUS "pybind11 shim DLLs for Python: ${CHDB_PYBIND11_SHIM_VERSIONS}")
    return()
endif()

# chdb_spec: On macOS the pybind11 stub/shim dylibs below statically link
# ClickHouse's bundled libcxx (contrib/libcxx) and export its std::__1::*
# methods (e.g. std::__1::basic_string) as *weak external* symbols.
#
# When numba is imported before chdb it pulls in conda's own libc++.dylib,
# which exports the same std::__1::* methods as *strong* symbols. dyld resolves
# a strong definition over a weak one, so conda's libc++ takes over ~86 of the
# stub's weak basic_string methods -- including the ones pybind11
# non-limited-api EnsureSharedLibraryIsLoaded() uses to build the shim library
# name. The two libc++ ABIs differ, so chdb's std::string is misinterpreted:
# the library-name string is corrupted, dlopen gets a garbled path, and the
# interpreter aborts at import time.
#
# Note: this is a strong-over-weak override, NOT weak<->weak coalescing -- the
# weak-vs-weak symbol intersection is empty. (pip numba wheels delocate their
# bundled libc++ so they do not collide and cannot reproduce this; conda numba
# does, which is what the macOS CI regression step exercises.)
#
# The main _chdb.abi3.so already hides these symbols; only these two standalone
# targets leaked weak std::__1. Strip std::__1 from their export tables so each
# binds to its own statically linked libcxx internally.
if (APPLE)
    set(CHDB_PYBIND11_DARWIN_UNEXPORTED "${CMAKE_CURRENT_BINARY_DIR}/darwin_unexported_libcxx_symbols.txt")
    file(WRITE "${CHDB_PYBIND11_DARWIN_UNEXPORTED}"
"__ZNSt3__1*
__ZNKSt3__1*
__ZTVNSt3__1*
__ZTINSt3__1*
__ZTSNSt3__1*
")
endif()

# Build the main pybind11nonlimitedapi_stubs library
set(STUBS_SOURCES
    "${LIBRARY_DIR}/source/non_limited_api/non_limited_api_stubs.cpp"
)

# chdb_spec: on glibc both shared libraries are loaded with RTLD_DEEPBIND, which binds their malloc
# and free to glibc's even when the process allocator is another one; process_allocator.c gives them
# hidden definitions that call the process allocator.
if (OS_LINUX AND NOT USE_MUSL)
    set(CHDB_PYBIND11_PROCESS_ALLOCATOR "${CMAKE_CURRENT_SOURCE_DIR}/process_allocator.c")
    set_source_files_properties("${CHDB_PYBIND11_PROCESS_ALLOCATOR}" PROPERTIES COMPILE_FLAGS "-fno-builtin")
endif()

if (NOT USE_MUSL)
    add_library(pybind11_stubs SHARED ${STUBS_SOURCES} ${CHDB_PYBIND11_PROCESS_ALLOCATOR})
else()
    add_library(pybind11_stubs STATIC ${STUBS_SOURCES})
endif()
target_include_directories(pybind11_stubs PRIVATE ${PYBIND11_INCLUDE_DIR})
target_include_directories(pybind11_stubs PRIVATE ${Python_INCLUDE_DIRS})
target_compile_definitions(pybind11_stubs PUBLIC
    PYBIND11_INTERNALS_KIND="_chdb"
    PYBIND11_NONLIMITEDAPI_LIB_SUFFIX_FOR_MODULE="${PYBIND11_LIB_SUFFIX}"
    Py_LIMITED_API=0x03090000
)

if (OS_LINUX AND Python_VERSION_MAJOR EQUAL 3 AND Python_VERSION_MINOR EQUAL 8)
    target_compile_options(pybind11_stubs PRIVATE -w -idirafter /usr/include -include crypt.h)
endif()

# Python headers are pulled from the host system; suppress the cross-compilation
# poisoned-directories warning since the multiarch pyconfig.h is resolved via sysroot symlink.
if (OS_LINUX)
    target_compile_options(pybind11_stubs PRIVATE -Wno-poison-system-directories)
endif()

set_target_properties(pybind11_stubs PROPERTIES
    OUTPUT_NAME "pybind11nonlimitedapi_stubs"
)

if (APPLE)
    target_link_options(pybind11_stubs PRIVATE -undefined dynamic_lookup)
    if (CHDB_PYBIND11_DARWIN_UNEXPORTED)
        target_link_options(pybind11_stubs PRIVATE "-Wl,-unexported_symbols_list,${CHDB_PYBIND11_DARWIN_UNEXPORTED}")
    endif()
else()
    target_link_options(pybind11_stubs PRIVATE -Wl,--unresolved-symbols=ignore-all)
    if (USE_MUSL)
        target_link_options(pybind11_stubs PRIVATE -nostartfiles)
    endif()
endif()

add_library(ch_contrib::pybind11_stubs ALIAS pybind11_stubs)

set(PYBIND11_NONLIMITEDAPI_LIBNAME
    "pybind11nonlimitedapi_${PYBIND11_LIB_SUFFIX}_${Python_VERSION_MAJOR}.${Python_VERSION_MINOR}")

add_library(${PYBIND11_NONLIMITEDAPI_LIBNAME} SHARED ${LIBRARY_DIR}/source/non_limited_api/non_limited_api.cpp ${CHDB_PYBIND11_PROCESS_ALLOCATOR})

if (OS_LINUX AND Python_VERSION_MAJOR EQUAL 3 AND Python_VERSION_MINOR EQUAL 8)
    target_compile_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -w -idirafter /usr/include -include crypt.h)
endif()

set_target_properties(${PYBIND11_NONLIMITEDAPI_LIBNAME} PROPERTIES
    OUTPUT_NAME "${PYBIND11_NONLIMITEDAPI_LIBNAME}"
)

message(STATUS "Python_VERSION: ${Python_VERSION}")
message(STATUS "Python_VERSION_MAJOR: ${Python_VERSION_MAJOR}")
message(STATUS "Python_VERSION_MINOR: ${Python_VERSION_MINOR}")
message(STATUS "Resulting LIBNAME: ${PYBIND11_NONLIMITEDAPI_LIBNAME}")

if(Python_FOUND OR CHDB_CROSSCOMPILING)
    target_include_directories(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE ${PYBIND11_INCLUDE_DIR})
    target_include_directories(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE ${Python_INCLUDE_DIRS})
    if (OS_LINUX)
        target_compile_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -Wno-poison-system-directories)
    endif()
    target_link_libraries(${PYBIND11_NONLIMITEDAPI_LIBNAME} PUBLIC ch_contrib::pybind11_stubs)

    if (USE_MUSL AND CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64")
        target_link_libraries(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -Wl,--whole-archive -lgcc -Wl,--no-whole-archive)
        message(STATUS "Linking whole libgcc archive for ARM64+musl to provide all compiler runtime symbols")
    endif()

    if (APPLE)
        target_link_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -undefined dynamic_lookup)
        if (CHDB_PYBIND11_DARWIN_UNEXPORTED)
            target_link_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE "-Wl,-unexported_symbols_list,${CHDB_PYBIND11_DARWIN_UNEXPORTED}")
        endif()
    else()
        target_link_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -Wl,--unresolved-symbols=ignore-all)
        if (USE_MUSL)
            target_link_options(${PYBIND11_NONLIMITEDAPI_LIBNAME} PRIVATE -nostartfiles)
        endif()
    endif()
else()
    message(FATAL_ERROR "Python ${PY_VER} not found, aborting build")
endif()
