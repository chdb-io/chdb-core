/// chdb_spec: the AWS SDK's Windows sources include <Ws2ipdef.h>, the spelling MSVC's case-insensitive file
/// systems accept. The mingw-w64 header is ws2ipdef.h, and a cross-build from Linux looks it up case-sensitively.
#pragma once
#include <ws2ipdef.h>
