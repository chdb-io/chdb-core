# ClickStack is served at the /clickstack HTTP endpoint by `ClickStackUIRequestHandler`.
# Its files are embedded into the binary compressed, see `cmake/embed_compressed_resources.cmake`.
#
# To change the version of clickstack, simply
#   1. `cd contrib/clickstack`
#   2. `git checkout <version> # ex: 2.17.0`

if (CHDB_LITE)
    # chdb: generate an empty stub: chdb is embedded, no HTTP server, no observability dashboard.
    # This drops ~3 MB of compressed JS/HTML from the binary.
    message(STATUS "CHDB_LITE: stubbing ClickStack embedded resources (empty array)")
    set(CLICKSTACK_RESOURCES_DIR "${CMAKE_CURRENT_BINARY_DIR}/_clickstack_resources")
    file(WRITE "${CLICKSTACK_RESOURCES_DIR}/ClickStackResources.generated.h"
        "// chdb stub - empty\n#pragma once\n#include <Common/EmbeddedResource.h>\n#include <array>\nnamespace DB::ClickStack\n{\nconstexpr std::array<::DB::EmbeddedResource, 0> embedded_resources = {};\n}\n")
    add_library(_clickstack_resources INTERFACE)
    target_include_directories(_clickstack_resources SYSTEM INTERFACE "${CLICKSTACK_RESOURCES_DIR}")
else()
    include("${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources.cmake")

    add_embedded_compressed_resources(_clickstack_resources
        NAMESPACE "DB::ClickStack"
        HEADER "ClickStackResources.generated.h"
        SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/clickstack/out")
endif()

add_library(ch_contrib::clickstack_resources ALIAS _clickstack_resources)
