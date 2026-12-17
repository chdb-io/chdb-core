/// chdb_spec: what the Azure SDK's xml_wrapper.cpp needs from mingw-w64's webservices.h, which,
/// unlike the Windows SDK's, neither includes windows.h nor defines WS_XML_STRING_NULL.
#pragma once
#include <windows.h>
#include <webservices.h>

#ifndef WS_XML_STRING_NULL
#define WS_XML_STRING_NULL {0, NULL, NULL, 0}
#endif
