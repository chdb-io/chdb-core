/// chdb_spec: the AWS SDK's Windows sources include <WinSock2.h>, the spelling MSVC's case-insensitive file
/// systems accept. The mingw-w64 header is winsock2.h, and a cross-build from Linux looks it up case-sensitively.
#pragma once
#include <winsock2.h>
