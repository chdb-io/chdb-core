option (ENABLE_LIBARCHIVE "Enable libarchive (reading .zip/.tar/... in the file, s3, ... table functions)" ON)

if (NOT ENABLE_LIBARCHIVE)
    message (STATUS "Not using libarchive")
    return()
endif ()

set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/libarchive")

set(SRCS
    "${LIBRARY_DIR}/libarchive/archive_acl.c"
    "${LIBRARY_DIR}/libarchive/archive_check_magic.c"
    "${LIBRARY_DIR}/libarchive/archive_cmdline.c"
    "${LIBRARY_DIR}/libarchive/archive_cryptor.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_darwin.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_freebsd.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_linux.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_sunos.c"
    "${LIBRARY_DIR}/libarchive/archive_entry.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_copy_bhfi.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_sparse.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_xattr.c"
    "${LIBRARY_DIR}/libarchive/archive_hmac.c"
    "${LIBRARY_DIR}/libarchive/archive_ppmd7.c"
    "${LIBRARY_DIR}/libarchive/archive_ppmd8.c"
    "${LIBRARY_DIR}/libarchive/archive_random.c"
    "${LIBRARY_DIR}/libarchive/archive_rb.c"
    "${LIBRARY_DIR}/libarchive/archive_read_add_passphrase.c"
    "${LIBRARY_DIR}/libarchive/archive_read.c"
    "${LIBRARY_DIR}/libarchive/archive_read_disk_entry_from_file.c"
    "${LIBRARY_DIR}/libarchive/archive_read_disk_posix.c"
    "${LIBRARY_DIR}/libarchive/archive_read_open_filename.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_bzip2.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_gzip.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_lz4.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_program.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_xz.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_zstd.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_7zip.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_tar.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_zip.c"
    "${LIBRARY_DIR}/libarchive/archive_string.c"
    "${LIBRARY_DIR}/libarchive/archive_string_sprintf.c"
    "${LIBRARY_DIR}/libarchive/archive_time.c"
    "${LIBRARY_DIR}/libarchive/archive_util.c"
    "${LIBRARY_DIR}/libarchive/archive_virtual.c"
    "${LIBRARY_DIR}/libarchive/archive_windows.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_bzip2.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_gzip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_xz.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_zstd.c"
    "${LIBRARY_DIR}/libarchive/archive_write.c"
    "${LIBRARY_DIR}/libarchive/archive_write_disk_posix.c"
    "${LIBRARY_DIR}/libarchive/archive_write_disk_windows.c"
    "${LIBRARY_DIR}/libarchive/archive_write_open_fd.c"
    "${LIBRARY_DIR}/libarchive/archive_write_open_filename.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_7zip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_binary.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_newc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_odc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_filter_by_ext.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_gnutar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_iso9660.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_mtree.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_pax.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_raw.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_shar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_ustar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_warc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_xar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_zip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_passphrase.c"
    "${LIBRARY_DIR}/libarchive/filter_fork_posix.c"
    "${LIBRARY_DIR}/libarchive/filter_fork_windows.c"
    "${LIBRARY_DIR}/libarchive/xxhash.c"
)

if (OS_WINDOWS)
    # chdb_spec: the Windows counterpart of archive_read_disk_posix.c, which compiles to nothing
    # there, so that the archive_read_disk_* functions archive.h declares exist on Windows too.
    list (APPEND SRCS "${LIBRARY_DIR}/libarchive/archive_read_disk_windows.c")
    # chdb_spec: no external programs on Windows; see windows/filter_fork_disabled.c.
    list (REMOVE_ITEM SRCS "${LIBRARY_DIR}/libarchive/filter_fork_windows.c")
    list (APPEND SRCS "${CMAKE_CURRENT_SOURCE_DIR}/windows/filter_fork_disabled.c")
    # chdb_spec: archive_read_set_format_option, which LibArchiveReader.cpp calls on Windows to read tar header
    # names as UTF-8.
    list (APPEND SRCS "${LIBRARY_DIR}/libarchive/archive_options.c" "${LIBRARY_DIR}/libarchive/archive_read_set_options.c")
endif ()

# Only the illumos `config.h` enables the digests (`ARCHIVE_CRYPTO_*_OPENSSL`) that the `mtree` writer uses.
if (OS_SUNOS)
    list(APPEND SRCS "${LIBRARY_DIR}/libarchive/archive_digest.c")
endif ()

add_library(_libarchive ${SRCS})
if (OS_SUNOS)
    target_include_directories(_libarchive PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/illumos)
else()
    target_include_directories(_libarchive PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
endif()
target_include_directories(_libarchive PUBLIC "${LIBRARY_DIR}/libarchive")

target_compile_definitions(_libarchive PUBLIC
    HAVE_CONFIG_H
)

target_compile_options(_libarchive PRIVATE "-Wno-reserved-macro-identifier")

# LZMA is implemented in ClickHouse itself (see `src/IO/LZMA`), with the API of liblzma for the libraries like this one.
target_compile_definitions(_libarchive PRIVATE HAVE_LZMA_H=1 HAVE_LIBLZMA=1)
target_link_libraries(_libarchive PRIVATE clickhouse_lzma_compat)

if (TARGET ch_contrib::zlib)
    target_compile_definitions(_libarchive PRIVATE HAVE_ZLIB_H=1)
    target_link_libraries(_libarchive PRIVATE ch_contrib::zlib)
endif()

if (TARGET ch_contrib::zstd)
    target_compile_definitions(
        _libarchive PRIVATE
        HAVE_ZSTD_H=1
        HAVE_LIBZSTD=1
        HAVE_ZSTD_compressStream=1
        HAVE_ZSTD_minCLevel=1
    )
    target_link_libraries(_libarchive PRIVATE ch_contrib::zstd)
endif()

# bzip2 is implemented in ClickHouse itself (see `src/IO/Bzip2`), with the API of libbzip2 for the libraries like this one.
target_compile_definitions(_libarchive PRIVATE HAVE_BZLIB_H=1)
target_link_libraries(_libarchive PRIVATE clickhouse_bzip2_compat)

if (OS_LINUX)
    target_compile_definitions(
        _libarchive PRIVATE
            MAJOR_IN_SYSMACROS=1
            HAVE_LINUX_FS_H=1
            HAVE_STRUCT_STAT_ST_MTIM_TV_NSEC=1
            HAVE_LINUX_TYPES_H=1
            HAVE_SYS_STATFS_H=1
            HAVE_FUTIMESAT=1
            HAVE_ICONV=1
    )
endif()

if (OS_WINDOWS)
    # chdb_spec: config.h describes a Linux host. config_windows.h is what libarchive's own CMake
    # configure produces for mingw-w64 (see the comment at its top); archive_platform.h includes
    # PLATFORM_CONFIG_H in place of config.h when it is defined.
    target_compile_definitions(_libarchive PRIVATE "PLATFORM_CONFIG_H=\"config_windows.h\"")
    # Without it, archive.h declares every entry point dllexport while the library is built, and
    # the module would export all of them. PUBLIC, as the header asks of users of a static build.
    target_compile_definitions(_libarchive PUBLIC LIBARCHIVE_STATIC)
    # archive_random.c, and archive_util.c for temporary file names, call BCryptGenRandom.
    target_link_libraries(_libarchive PRIVATE bcrypt)
endif()

add_library(ch_contrib::libarchive ALIAS _libarchive)
