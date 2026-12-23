#pragma once
#include <filesystem>
#include <string>


namespace DB
{

/// Returns true, if the following functions supported by the system
bool supportsAtomicRename(std::string * out_message = nullptr);

/// Atomically rename old_path to new_path. If new_path exists, do not overwrite it and throw exception
void renameNoReplace(const std::string & old_path, const std::string & new_path);

/// Atomically exchange oldpath and newpath. Throw exception if some of them does not exist
void renameExchange(const std::string & old_path, const std::string & new_path);

/// Returns false instead of throwing exception if renameat2 is not supported
bool renameExchangeIfSupported(const std::string & old_path, const std::string & new_path);

#if defined(OS_WINDOWS)
/// chdb_spec: The path for a rename: without a slash at its end, as the paths of data parts have one. Windows
/// normally accepts it, but in the seconds after an update of Microsoft Defender's platform has reloaded its filter
/// driver, every rename of a directory given with it can fail with ERROR_INVALID_PARAMETER (Windows Server 2025).
std::filesystem::path pathForRename(const std::filesystem::path & path);
#endif

}
