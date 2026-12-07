<<<<<<< ours
set(CLICKSTACK_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/clickstack/out")

# Set clickstack directory for gzipped files in build directory
set(CLICKSTACK_DIR "${CMAKE_CURRENT_BINARY_DIR}/clickstack_compressed")
file(MAKE_DIRECTORY "${CLICKSTACK_DIR}")

# Generated file location
set(CLICKSTACK_RESOURCES_GENERATED "${CMAKE_CURRENT_BINARY_DIR}/ClickStackResources.generated.h")

if (CHDB_LITE)
    # Generate an empty stub: chdb is embedded, no HTTP server, no observability dashboard.
    # This drops ~3 MB of pre-gzipped JS/HTML from the binary.
    message(STATUS "CHDB_LITE: stubbing ClickStack embedded resources (empty array)")
    file(WRITE "${CLICKSTACK_RESOURCES_GENERATED}"
        "// chdb stub - empty\n#pragma once\n#include <array>\n#include <string_view>\nnamespace DB::ClickStack\n{\nstruct EmbeddedResource\n{\n    std::string_view path;\n    const unsigned char* data;\n    size_t size;\n    std::string_view mime_type;\n};\nconstexpr std::array<EmbeddedResource, 0> embedded_resources = {};\n}\n")
    add_custom_target(clickstack_resources_gen)
else()
    # Collect all source files for dependencies
    file(GLOB_RECURSE CLICKSTACK_FILES
        CONFIGURE_DEPENDS
        "${CLICKSTACK_SOURCE_DIR}/*"
    )

    # Custom command to gzip files and generate header
    add_custom_command(
        OUTPUT "${CLICKSTACK_RESOURCES_GENERATED}"
        COMMAND ${CMAKE_COMMAND}
            -DCLICKSTACK_SOURCE_DIR="${CLICKSTACK_SOURCE_DIR}"
            -DCLICKSTACK_DIR="${CLICKSTACK_DIR}"
            -DGENERATED_FILE="${CLICKSTACK_RESOURCES_GENERATED}"
            -P "${CMAKE_CURRENT_LIST_DIR}/embed_clickstack_resources.cmake"
        DEPENDS
            "${CMAKE_CURRENT_LIST_DIR}/embed_clickstack_resources.cmake"
            ${CLICKSTACK_FILES}
        WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
        COMMENT "Generating ClickStack embedded resources"
    )
endif()

if (NOT CHDB_LITE)
    # Create a custom target to ensure the file is generated
    add_custom_target(clickstack_resources_gen
        DEPENDS "${CLICKSTACK_RESOURCES_GENERATED}"
    )
endif()

# Create interface library
add_library(_clickstack_resources INTERFACE)
target_include_directories(_clickstack_resources SYSTEM INTERFACE "${CMAKE_CURRENT_BINARY_DIR}")
add_dependencies(_clickstack_resources clickstack_resources_gen)
||||||| base
set(CLICKSTACK_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/clickstack/out")

# Set clickstack directory for gzipped files in build directory
set(CLICKSTACK_DIR "${CMAKE_CURRENT_BINARY_DIR}/clickstack_compressed")
file(MAKE_DIRECTORY "${CLICKSTACK_DIR}")

# Generated file location
set(CLICKSTACK_RESOURCES_GENERATED "${CMAKE_CURRENT_BINARY_DIR}/ClickStackResources.generated.h")

# Collect all source files for dependencies
file(GLOB_RECURSE CLICKSTACK_FILES
    CONFIGURE_DEPENDS
    "${CLICKSTACK_SOURCE_DIR}/*"
)

# Custom command to gzip files and generate header
add_custom_command(
    OUTPUT "${CLICKSTACK_RESOURCES_GENERATED}"
    COMMAND ${CMAKE_COMMAND}
        -DCLICKSTACK_SOURCE_DIR="${CLICKSTACK_SOURCE_DIR}"
        -DCLICKSTACK_DIR="${CLICKSTACK_DIR}"
        -DGENERATED_FILE="${CLICKSTACK_RESOURCES_GENERATED}"
        -P "${CMAKE_CURRENT_LIST_DIR}/embed_clickstack_resources.cmake"
    DEPENDS
        "${CMAKE_CURRENT_LIST_DIR}/embed_clickstack_resources.cmake"
        ${CLICKSTACK_FILES}
    WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
    COMMENT "Generating ClickStack embedded resources"
)

# Create a custom target to ensure the file is generated
add_custom_target(clickstack_resources_gen
    DEPENDS "${CLICKSTACK_RESOURCES_GENERATED}"
)

# Create interface library
add_library(_clickstack_resources INTERFACE)
target_include_directories(_clickstack_resources SYSTEM INTERFACE "${CMAKE_CURRENT_BINARY_DIR}")
add_dependencies(_clickstack_resources clickstack_resources_gen)
=======
# ClickStack is served at the /clickstack HTTP endpoint by `ClickStackUIRequestHandler`.
# Its files are embedded into the binary compressed, see `cmake/embed_compressed_resources.cmake`.
#
# To change the version of clickstack, simply
#   1. `cd contrib/clickstack`
#   2. `git checkout <version> # ex: 2.17.0`

include("${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources.cmake")

add_embedded_compressed_resources(_clickstack_resources
    NAMESPACE "DB::ClickStack"
    HEADER "ClickStackResources.generated.h"
    SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/clickstack/out")
>>>>>>> theirs

add_library(ch_contrib::clickstack_resources ALIAS _clickstack_resources)
