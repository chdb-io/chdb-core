add_compile_options("$<$<OR:$<COMPILE_LANGUAGE:C>,$<COMPILE_LANGUAGE:CXX>>:${COVERAGE_FLAGS}>")

include(${ClickHouse_SOURCE_DIR}/cmake/split_debug_symbols.cmake)

configure_file (config_tools.h.in ${CONFIG_INCLUDE_PATH}/config_tools.h)

macro(clickhouse_target_link_split_lib target name)
    target_link_libraries(${target} PRIVATE clickhouse-${name}-lib)
endmacro()

macro(clickhouse_program_add_library name)
    string(TOUPPER ${name} name_uc)
    string(REPLACE "-" "_" name_uc ${name_uc})

    # Some dark magic
    set(CLICKHOUSE_${name_uc}_SOURCES ${CLICKHOUSE_${name_uc}_SOURCES} PARENT_SCOPE)
    set(CLICKHOUSE_${name_uc}_LINK ${CLICKHOUSE_${name_uc}_LINK} PARENT_SCOPE)
    set(CLICKHOUSE_${name_uc}_INCLUDE ${CLICKHOUSE_${name_uc}_INCLUDE} PARENT_SCOPE)

    add_library(clickhouse-${name}-lib ${CLICKHOUSE_${name_uc}_SOURCES})

    set(_link ${CLICKHOUSE_${name_uc}_LINK}) # can't use ${} in if()
    if(_link)
        target_link_libraries(clickhouse-${name}-lib ${CLICKHOUSE_${name_uc}_LINK})
    endif()

    target_include_directories (clickhouse-${name}-lib PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    set(_include ${CLICKHOUSE_${name_uc}_INCLUDE}) # can't use ${} in if()
    if (_include)
        target_include_directories(clickhouse-${name}-lib ${CLICKHOUSE_${name_uc}_INCLUDE})
    endif()
endmacro()

macro(clickhouse_program_add name)
    clickhouse_program_add_library(${name})
endmacro()

# chdb_spec
add_subdirectory (local)
add_subdirectory (server)
# chdb_spec

if (OS_WASM)
    add_subdirectory (wasm)
endif ()

clickhouse_add_executable (clickhouse main.cpp)

# A library that prevents usage of several functions from libc.
# With musl, every executable already has it: see cmake/linux/default_libs.cmake.
if (ARCH_AMD64 AND OS_LINUX AND NOT OS_ANDROID AND NOT USE_MUSL)
    set (HARMFUL_LIB harmful)
endif ()

target_link_libraries (clickhouse PRIVATE clickhouse_common_io ${HARMFUL_LIB})
target_include_directories (clickhouse PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

# Link system iconv library on macOS for libxml2 compatibility
if (APPLE)
    target_link_libraries (clickhouse PRIVATE iconv bz2)
endif()

macro(clickhouse_program_alias alias)
    if (NOT OS_WINDOWS)
        message(STATUS "Adding alias ${alias}")
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse ${alias})
    endif ()
endmacro()

function(clickhouse_program_link name lib_name)
    clickhouse_target_link_split_lib(clickhouse ${lib_name})
    # On Windows the symlink aliases are skipped: a symlink to bare `clickhouse` does not resolve
    # (the binary is `clickhouse.exe`), and an extensionless file is not executable there anyway.
    # The Windows entry points are `clickhouse.exe <mode>`, or a copy of the binary named
    # `clickhouse-<mode>.exe` - `main.cpp` reads the mode from `argv[0]` with the directory and
    # the `.exe` suffix stripped.
    if (NOT OS_WINDOWS)
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse ${name})
    endif ()

    foreach(alias ${ARGN})
        clickhouse_program_alias(${alias})
    endforeach()
endfunction()

# chdb_spec
clickhouse_program_link(clickhouse-local local chl ch)
clickhouse_program_link(clickhouse-server server)
# chdb_spec

# chdb_spec: the DLLs chDB ships for Windows: libchdb.dll (ENABLE_PYTHON=0) and the Python module
# _chdb.pyd (ENABLE_PYTHON=1). On Linux and macOS chdb/build.sh links libchdb.so and _chdb.abi3.so
# from the `clickhouse` executable's own link command; a PE image cannot be produced that way (an
# EXE and a DLL differ in their startup code and in how imports are bound), so here they are CMake
# targets with the same contents as `clickhouse.exe` minus `main.cpp`. clickhouse_new_delete comes
# first so that its operator new/delete win over the libc++ defaults. The .def file is the export
# list; it mirrors chdb/libchdb_export.map or chdb/pychdb_export.map.
if (OS_WINDOWS)
    if (USE_PYTHON)
        set (CHDB_DLL chdb_pymodule)
        add_library (${CHDB_DLL} MODULE ${ClickHouse_SOURCE_DIR}/chdb/pychdb_export.def)
        set_target_properties (${CHDB_DLL} PROPERTIES PREFIX "" OUTPUT_NAME "_chdb" SUFFIX ".pyd")
    else ()
        # SHARED also makes libchdb.dll.a, the import library for MinGW.
        set (CHDB_DLL libchdb)
        add_library (${CHDB_DLL} SHARED ${ClickHouse_SOURCE_DIR}/chdb/libchdb_export.def)
        set_target_properties (${CHDB_DLL} PROPERTIES PREFIX "lib" OUTPUT_NAME "chdb" SUFFIX ".dll"
            IMPORT_PREFIX "lib" IMPORT_SUFFIX ".dll.a")
    endif ()
    target_sources (${CHDB_DLL} PRIVATE
        $<TARGET_OBJECTS:clickhouse_malloc>
        ${ClickHouse_SOURCE_DIR}/programs/local/WindowsDllEntry.c
        ${ClickHouse_SOURCE_DIR}/programs/local/WindowsThreadStack.c)
    target_link_libraries (${CHDB_DLL} PRIVATE
        clickhouse_new_delete
        clickhouse-local-lib
        clickhouse-server-lib
        clickhouse_common_io)
    target_link_options (${CHDB_DLL} PRIVATE
        # Skips the C++ teardown when the process exits, see programs/local/WindowsDllEntry.c.
        "-Wl,--entry=chdbDllMainCRTStartup"
        # Gives the DLL's threads the stack `clickhouse.exe` gives them, see
        # programs/local/WindowsThreadStack.c.
        "-Wl,--wrap=_beginthreadex" "-Wl,--wrap=CreateThread")
    set_target_properties (${CHDB_DLL} PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}"
        LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}"
        ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")
endif ()
