#!/bin/bash
#
# Release gates for the static library.
#
# libchdb.so gates its exported surface at link time. libchdb.a is handed to a linker we do
# not control, so the gate has to be baked into the archive itself. The bundled runtime is
# compiled hidden (cmake/bundled_runtime_visibility.cmake), but a hidden definition in an
# archive member still satisfies the consumer's own references in a static link
# (chdb-io/chdb-rust#53). So on Linux the archive is also prelinked into one object that
# keeps only the C API global (prelink_static_lib.sh), and on macOS every other symbol is
# renamed (rename_static_lib_symbols_macos.py). The split Linux archive does both, per shard:
# what a shard alone uses is local, what the shards share is hidden and renamed
# (split_static_lib.py). These checks verify that it was done.
#
#   Gate 1  nothing in the probe can bind the bundled runtime to the system runtime
#   Gate 2  macOS: the bundled runtime objects export nothing at all, and the archive
#                  defines nothing under its own name outside the C API contract
#           Linux: the archive defines nothing global outside the C API contract, and no
#                  weak reference outside the C library keeps its name. Split archive: the
#                  shards share only hidden .chdb names, reference nothing of each other by
#                  an old name, and a plain -lchdb pulls in every shard
#   Gate 3a the two checked-in export allow-lists describe the same C API contract
#   Gate 3b every symbol in that contract is still reachable from libchdb.a
#   Gate 4  the linked probe connects and runs a query
#   Gate 5  the archive does not override libc's posix_spawn
#   Gate 6  a consumer's own runtime references still bind to the host runtime, and C, C++
#           and Rust consumers can unwind, throw and panic after chDB has run
#   Gate 7  Linux: a consumer that links its own static zlib, OpenSSL and zstd links without
#           duplicate definitions, and the host's and chDB's copies each work as themselves
#
# Gates 1, 3, 4 and 6 are the same on both platforms; only the tools and the condition that
# exposes the hazard differ. Gate 5 has nothing to find on macOS - base/glibc-compatibility
# is a Linux-only target - but its behavioural half is a real check there too, and it is the
# half that keeps working if the archive is ever assembled a different way.
#
#   Mach-O  weak definitions that stay external land in the export trie and dyld may bind
#           them to the system libc++/libc++abi. Exposed by a deployment target of 12.0 or
#           newer, which is when ld starts emitting chained fixups: measured against a
#           pre-fix arm64 archive, min=10.15 produced no coalescing records at all while
#           12.0 and up produced 33102.
#   ELF     default-visibility definitions reach .dynsym and become interposable. A plain
#           executable link does not expose them, `-rdynamic` does, so the probe is linked
#           that way deliberately as the ELF equivalent of a modern deployment target.
#
# Gate 1 deliberately does not parse `dyld_info -fixups`. Its `<weak-def-coalesce>` marker
# text is dyld-version specific - on a macOS 14 runner the same hardened archive that yields
# 32779 records locally yields none, which would have reported a vacuous pass. It compares
# symbol sets instead, using only nm/readelf.
#
# Note both platforms need a visibility-aware tool: a hidden symbol is still a global
# definition in the symbol table on Mach-O and ELF alike, so plain `nm -g` cannot see the
# difference and would report a hardened archive as unprotected.
#
# Every extraction step below is checked for tool failure separately from its result being
# empty. An empty result is what a clean archive looks like, so conflating the two lets a
# broken `dyld_info` or `readelf` invocation pass the gates vacuously.
#
# Usage: check_static_lib_hermetic.sh [path/to/libchdb.a] [path/to/chdb.h]

set -euo pipefail

MY_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
PROJ_DIR="$( cd "${MY_DIR}/../.." >/dev/null 2>&1 && pwd )"

LIBCHDB_A=${1:-${PROJ_DIR}/libchdb.a}
CHDB_H=${2:-${PROJ_DIR}/programs/local/chdb.h}
MIN_USEFUL_MAJOR=12

PLATFORM=$(uname)
case "${PLATFORM}" in
    Darwin|Linux) ;;
    *) echo "Error: unsupported platform ${PLATFORM}"; exit 1 ;;
esac

for f in "${LIBCHDB_A}" "${CHDB_H}"; do
    [ -f "${f}" ] || { echo "Error: not found: ${f}"; exit 1; }
done

# Absolute from here on: gate 2 and the probe link both run from a temp directory, where a
# relative path would resolve against the wrong place.
LIBCHDB_A="$(cd "$(dirname "${LIBCHDB_A}")" && pwd)/$(basename "${LIBCHDB_A}")"
CHDB_H="$(cd "$(dirname "${CHDB_H}")" && pwd)/$(basename "${CHDB_H}")"

# Gate 4 kills a hung probe from a background watchdog. A non-numeric value would make that
# `sleep` fail immediately, the watchdog would exit without killing anything, and `wait`
# would block forever - so reject it here rather than hanging the build.
PROBE_TIMEOUT=${PROBE_TIMEOUT:-120}
if ! printf '%s' "${PROBE_TIMEOUT}" | grep -Eq '^[0-9]+$'; then
    echo "Error: PROBE_TIMEOUT must be a whole number of seconds, got '${PROBE_TIMEOUT}'"
    exit 1
fi

# Mach-O prefixes every C symbol with an underscore; ELF does not. Everything downstream
# compares bare names, so record the prefix once and apply it only when building link flags.
if [ "${PLATFORM}" = Darwin ]; then
    SYM_PREFIX=_
    # The bundled runtimes shadow these three. All are in the dyld shared cache on every
    # supported macOS, so all three must be readable.
    SYS_LIBS_REQUIRED="/usr/lib/libc++.1.dylib /usr/lib/libc++abi.dylib /usr/lib/system/libunwind.dylib"
    SYS_LIBS_OPTIONAL=""
    # Default to the host's own OS version: it is the newest target whose binaries this
    # machine can still run, and gate 4 has to run the probe. Override with
    # MACOSX_DEPLOYMENT_TARGET, but not below the floor checked next.
    DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET:-$(sw_vers -productVersion | cut -d. -f1).0}
    # Compared as a bare major version rather than with `sort -V` or `sort -t. -k`: both
    # depend on which sort dialect is installed, and the floor only needs the major number
    # (macOS 11 and 10.x are below it, 12 and up are above).
    target_major=${DEPLOYMENT_TARGET%%.*}
    if ! printf '%s' "${target_major}" | grep -Eq '^[0-9]+$'; then
        echo "Error: could not read a major version out of deployment target '${DEPLOYMENT_TARGET}'"
        exit 1
    fi
    if [ "${target_major}" -lt "${MIN_USEFUL_MAJOR}" ]; then
        echo "Error: deployment target ${DEPLOYMENT_TARGET} is older than ${MIN_USEFUL_MAJOR}.0; the"
        echo "       linker would emit no chained fixups and gate 1 would pass vacuously."
        exit 1
    fi
    EXPOSURE="deployment target ${DEPLOYMENT_TARGET}"
else
    SYM_PREFIX=
    # libstdc++ and libgcc_s are what a Linux host always has and are what the bundled
    # runtime actually collides with. libc++ is only present on some distributions, so it is
    # folded in when available rather than required.
    SYS_LIBS_REQUIRED="libstdc++.so.6 libgcc_s.so.1"
    SYS_LIBS_OPTIONAL="libc++.so.1 libc++abi.so.1"
    EXPOSURE="-rdynamic"
fi

WORK_DIR=$(mktemp -d)
trap 'rm -rf "${WORK_DIR}"' EXIT

echo "Static library gates (${PLATFORM})"
echo "  archive:  ${LIBCHDB_A}"
echo "  header:   ${CHDB_H}"
echo "  exposure: ${EXPOSURE}"
echo

failures=0
# Set by gate 2 on Linux: "prelinked" or "split".
LAYOUT=single
fail () { echo "FAIL: $*"; failures=$((failures + 1)); }

# grep exit 1 means "no matches", a legitimate outcome here. Exit 2 and up is a real error
# and must not be swallowed.
grep_optional () { grep "$@" || [ $? -eq 1 ]; }

# Defined symbols that remain visible outside their own object; hidden ones are excluded
# because they are exactly what cannot be bound elsewhere. Reads a readelf symbol table.
elf_visible_defined () {
    awk '$1 ~ /^[0-9]+:$/ && $7 != "UND" && $6 == "DEFAULT" && ($5 == "GLOBAL" || $5 == "WEAK") {
             n = $8; sub(/@.*/, "", n); if (n != "") print n
         }'
}

# Exported symbols of one system shared library. Returns non-zero if the library cannot be
# read at all, which the caller distinguishes from "read fine, exports nothing".
dump_so_exports () {
    local lib=$1 raw="${WORK_DIR}/one_so.txt"
    if [ "${PLATFORM}" = Darwin ]; then
        dyld_info -exports "${lib}" > "${raw}" 2>/dev/null || return 1
        [ -s "${raw}" ] || return 1
        awk '{ for (i = 1; i <= NF; i++) if ($i ~ /^__?[A-Za-z_$]/ && $i !~ /^\[/) { print $i; break } }' "${raw}" \
            | sed 's/^_//'
    else
        local path
        path=$(ldconfig -p 2>/dev/null | awk -v l="${lib}" '$1 == l { print $NF; exit }') || true
        [ -n "${path}" ] && [ -f "${path}" ] || return 1
        readelf --dyn-syms -W "${path}" > "${raw}" 2>/dev/null || return 1
        [ -s "${raw}" ] || return 1
        elf_visible_defined < "${raw}"
    fi
}

echo "== System runtime exports (comparison base) =="
: > "${WORK_DIR}/system_exports_raw.txt"
for lib in ${SYS_LIBS_REQUIRED} ${SYS_LIBS_OPTIONAL}; do
    if dump_so_exports "${lib}" > "${WORK_DIR}/lib_syms.txt" && [ -s "${WORK_DIR}/lib_syms.txt" ]; then
        printf '  %-40s %s symbols\n' "${lib}" "$(sort -u "${WORK_DIR}/lib_syms.txt" | wc -l | tr -d ' ')"
        cat "${WORK_DIR}/lib_syms.txt" >> "${WORK_DIR}/system_exports_raw.txt"
    else
        case " ${SYS_LIBS_REQUIRED} " in
            *" ${lib} "*)
                echo "Error: could not read exports from ${lib}. The comparison base would be"
                echo "       incomplete, which would make gates 1 and 2 pass vacuously."
                exit 1 ;;
            *) printf '  %-40s not present (optional)\n' "${lib}" ;;
        esac
    fi
done
# The symbols a linker defines in every image it writes are no runtime's: a libc++.so.1 that
# exports them (Ubuntu's does) would otherwise make gate 1 report every -rdynamic probe.
printf '%s\n' __bss_start _edata _end _etext _fini _init \
    | sort -u > "${WORK_DIR}/linker_defined.txt"
sort -u "${WORK_DIR}/system_exports_raw.txt" | comm -23 - "${WORK_DIR}/linker_defined.txt" \
    > "${WORK_DIR}/system_exports.txt"
echo "  total: $(wc -l < "${WORK_DIR}/system_exports.txt" | tr -d ' ') distinct symbols"
echo

# --- Gate 3a: the checked-in C API contract ---------------------------------------------
# Runs first: gate 3b consumes its output, and nothing downstream should hard-code a count.
echo "== Gate 3a: export allow-lists agree =="
# Fatal rather than counted: gate 3b builds its link line out of this contract, so there is
# nothing meaningful left to check if the two lists disagree.
if ! python3 "${MY_DIR}/check_export_contract.py" > "${WORK_DIR}/contract.txt"; then
    echo "FAIL: chdb/libchdb_export.map and chdb/libchdb_export_macos.txt disagree"
    exit 1
fi
echo "PASS"
echo

sort -u "${WORK_DIR}/contract.txt" > "${WORK_DIR}/contract_sorted.txt"

# --- Gate 2: no-link archive check ------------------------------------------------------
if [ "${PLATFORM}" = Darwin ]; then
    # Only the bundled runtime objects are in scope. ClickHouse's own weak/template symbols
    # are a different problem and would swamp the signal.
    echo "== Gate 2: bundled runtime objects export nothing =="
    if ! ar t "${LIBCHDB_A}" > "${WORK_DIR}/all_members.txt"; then
        fail "could not list the archive members"
    else
        grep_optional -E '^lib(cxx|cxxabi|unwind)__' "${WORK_DIR}/all_members.txt" \
            > "${WORK_DIR}/runtime_members.txt"
        runtime_member_count=$(wc -l < "${WORK_DIR}/runtime_members.txt" | tr -d ' ')
        if [ "${runtime_member_count}" -eq 0 ]; then
            fail "no libcxx__/libcxxabi__/libunwind__ members among the $(wc -l < "${WORK_DIR}/all_members.txt" | tr -d ' ') archive members - has the naming in create_static_libchdb.py changed?"
        else
            mkdir -p "${WORK_DIR}/objs"
            (cd "${WORK_DIR}/objs" && xargs ar x "${LIBCHDB_A}" < "${WORK_DIR}/runtime_members.txt")
            extracted=$(find "${WORK_DIR}/objs" -name '*.o' | wc -l | tr -d ' ')
            if [ "${extracted}" -ne "${runtime_member_count}" ]; then
                fail "extracted ${extracted} of ${runtime_member_count} runtime members"
            fi

            # What is still visible from outside the object, which this gate asserts is
            # empty. Only the -m listing spells out "private external"; -g alone shows hidden
            # symbols too and would report a hardened archive as unprotected.
            find "${WORK_DIR}/objs" -name '*.o' -print0 \
                | xargs -0 nm -m -g --defined-only > "${WORK_DIR}/nm.txt"
            awk '!/private external/ && $NF ~ /^_/ { print substr($NF, 2) }' "${WORK_DIR}/nm.txt" \
                | sort -u > "${WORK_DIR}/runtime_exports.txt"

            # Asserted at zero, not merely "disjoint from this host's system runtime". These
            # three targets are built to have no externally visible definitions at all, and a
            # symbol that is simply absent from the running OS version would otherwise slip
            # through. Measured 0 across 58 archive members.
            visible=$(wc -l < "${WORK_DIR}/runtime_exports.txt" | tr -d ' ')
            comm -12 "${WORK_DIR}/runtime_exports.txt" "${WORK_DIR}/system_exports.txt" \
                > "${WORK_DIR}/overlap.txt"
            overlap=$(wc -l < "${WORK_DIR}/overlap.txt" | tr -d ' ')
            echo "  runtime objects: ${runtime_member_count}, externally visible definitions: ${visible}"
            if [ "${visible}" -eq 0 ]; then
                echo "PASS"
            else
                echo "  first 20 (${overlap} of ${visible} are also defined by the system runtime):"
                if [ "${overlap}" -gt 0 ]; then
                    head -20 "${WORK_DIR}/overlap.txt"
                else
                    head -20 "${WORK_DIR}/runtime_exports.txt"
                fi | sed 's/^/    /'
                fail "${visible} bundled runtime symbols are still externally visible"
            fi
        fi
    fi

    # Hidden is not enough here either: a private-external definition in an archive member
    # still satisfies the consumer's own references in a static link (chdb-io/chdb-rust#53).
    # Only a name the consumer never asks for is safe, so rename_static_lib_symbols_macos.py
    # gives every definition outside the C API a .chdb suffix: the bundled runtime's, and
    # those of zstd, OpenSSL and everything else the archive bundles. Checked against the
    # contract rather than this machine's dylibs, across the whole archive and at every
    # visibility - `nm -g` lists private externs too: whatever else keeps its name, a
    # consumer can bind to.
    echo "== Gate 2: the archive defines nothing under its own name outside the C API contract =="
    if ! nm -m -g --defined-only "${LIBCHDB_A}" > "${WORK_DIR}/archive_nm.txt" 2>/dev/null; then
        fail "nm could not read the archive; the name check was not evaluated"
    elif [ ! -s "${WORK_DIR}/archive_nm.txt" ]; then
        fail "nm read no definitions out of the archive - the name check would pass vacuously"
    else
        awk '/ external / { n = $NF; sub(/^_/, "", n); print n }' "${WORK_DIR}/archive_nm.txt" \
            | sort -u > "${WORK_DIR}/archive_defined.txt"
        grep_optional -v '\.chdb$' "${WORK_DIR}/archive_defined.txt" > "${WORK_DIR}/archive_named.txt"
        comm -23 "${WORK_DIR}/archive_named.txt" "${WORK_DIR}/contract_sorted.txt" > "${WORK_DIR}/extra_names.txt"
        comm -13 "${WORK_DIR}/archive_named.txt" "${WORK_DIR}/contract_sorted.txt" > "${WORK_DIR}/missing_names.txt"
        comm -12 "${WORK_DIR}/extra_names.txt" "${WORK_DIR}/system_exports.txt" > "${WORK_DIR}/overlap.txt"
        extra=$(wc -l < "${WORK_DIR}/extra_names.txt" | tr -d ' ')
        missing=$(wc -l < "${WORK_DIR}/missing_names.txt" | tr -d ' ')
        overlap=$(wc -l < "${WORK_DIR}/overlap.txt" | tr -d ' ')
        echo "  definitions: $(wc -l < "${WORK_DIR}/archive_defined.txt" | tr -d ' '), under their own name outside the contract: ${extra} (${overlap} also exported by the system runtime), contract symbols missing: ${missing}"
        if [ "${extra}" -ne 0 ]; then
            echo "  first 20:"
            if [ "${overlap}" -gt 0 ]; then
                head -20 "${WORK_DIR}/overlap.txt"
            else
                head -20 "${WORK_DIR}/extra_names.txt"
            fi | sed 's/^/    /'
            fail "${extra} definitions outside the C API contract kept their name - was the archive renamed by rename_static_lib_symbols_macos.py?"
        fi
        if [ "${missing}" -ne 0 ]; then
            head -20 "${WORK_DIR}/missing_names.txt" | sed 's/^/    /'
            fail "${missing} contract symbols are not defined under their own name in the archive"
        fi
        if [ "${extra}" -eq 0 ] && [ "${missing}" -eq 0 ]; then
            echo "PASS"
        fi
    fi
else
    # Hidden visibility is not enough on ELF: a hidden definition in an archive member still
    # satisfies a reference from any other object in the consumer's static link, which is
    # how Rust's std ended up calling the bundled libunwind (chdb-io/chdb-rust#53).
    # prelink_static_lib.sh resolves chDB's own references inside one object and localizes
    # everything else, so the contract must be the archive's entire global surface. Checked
    # at every visibility and including COMMON symbols, and against the contract rather than
    # this host's system runtime: whatever else stays global, a consumer can bind to.
    # One prelinked member (prelink_static_lib.sh) or several shards (split_static_lib.py).
    if ! ar t "${LIBCHDB_A}" > "${WORK_DIR}/all_members.txt"; then
        fail "could not list the archive members"
    fi
    member_count=$(wc -l < "${WORK_DIR}/all_members.txt" | tr -d ' ')
    # split_static_lib.py names its members libchdb_part_<n>.o, and writes a single one when
    # CHDB_SPLIT_SHARD_MB covers the whole input. Any other multi-member archive is judged as
    # split too, so that an unprotected one fails the split checks.
    if [ "${member_count}" -gt 1 ] || grep -qx 'libchdb_part_[0-9]*\.o' "${WORK_DIR}/all_members.txt"; then
        LAYOUT=split
    else
        LAYOUT=prelinked
    fi
    echo "  layout: ${LAYOUT} (${member_count} members)"
    echo "== Gate 2: the archive defines nothing global outside the C API contract =="
    if ! readelf -sW "${LIBCHDB_A}" > "${WORK_DIR}/archive_readelf.txt" 2> "${WORK_DIR}/archive_readelf.err"; then
        sed 's/^/    /' "${WORK_DIR}/archive_readelf.err" | tail -5
        fail "readelf could not read the archive's symbol tables"
    elif ! grep -q '^Symbol table' "${WORK_DIR}/archive_readelf.txt"; then
        fail "readelf printed no symbol table for the archive - gate 2 would pass vacuously"
    else
        awk '$1 ~ /^[0-9]+:$/ && $7 != "UND" && ($5 == "GLOBAL" || $5 == "WEAK" || $5 == "UNIQUE") {
                 n = $8; sub(/@.*/, "", n); if (n != "") print n
             }' "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/archive_globals.txt"
        # The contract's own symbols must stay linkable from a consumer's shared object too.
        awk '$1 ~ /^[0-9]+:$/ && $7 != "UND" && ($5 == "GLOBAL" || $5 == "WEAK") && $6 == "DEFAULT" {
                 n = $8; sub(/@.*/, "", n); if (n != "") print n
             }' "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/archive_default_globals.txt"
        # The split archive's shards share hidden globals with the .chdb suffix, which no
        # consumer asks for and which stay out of every .dynsym. Hidden alone would not do -
        # the suffix is what keeps the consumer's references off them - so both are required.
        private=0
        private_visible=0
        if [ "${LAYOUT}" = split ]; then
            grep_optional '\.chdb$' "${WORK_DIR}/archive_globals.txt" > "${WORK_DIR}/archive_private.txt"
            grep_optional -v '\.chdb$' "${WORK_DIR}/archive_globals.txt" > "${WORK_DIR}/archive_named_globals.txt"
            mv "${WORK_DIR}/archive_named_globals.txt" "${WORK_DIR}/archive_globals.txt"
            private=$(wc -l < "${WORK_DIR}/archive_private.txt" | tr -d ' ')
            awk '$1 ~ /^[0-9]+:$/ && $7 != "UND" && ($5 == "GLOBAL" || $5 == "WEAK") && $6 != "HIDDEN" && $8 ~ /\.chdb$/ { print $8 }' \
                "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/private_visible.txt"
            private_visible=$(wc -l < "${WORK_DIR}/private_visible.txt" | tr -d ' ')
        fi
        comm -23 "${WORK_DIR}/archive_globals.txt" "${WORK_DIR}/contract_sorted.txt" > "${WORK_DIR}/extra_globals.txt"
        comm -13 "${WORK_DIR}/archive_default_globals.txt" "${WORK_DIR}/contract_sorted.txt" > "${WORK_DIR}/missing_globals.txt"
        comm -12 "${WORK_DIR}/extra_globals.txt" "${WORK_DIR}/system_exports.txt" > "${WORK_DIR}/overlap.txt"
        extra=$(wc -l < "${WORK_DIR}/extra_globals.txt" | tr -d ' ')
        missing=$(wc -l < "${WORK_DIR}/missing_globals.txt" | tr -d ' ')
        overlap=$(wc -l < "${WORK_DIR}/overlap.txt" | tr -d ' ')

        # A COMMON symbol at any binding is still allocated by the consumer's linker, and a
        # local one breaks the link outright (`ld.lld -r` leaves OpenSSL's hidden
        # OPENSSL_ia32cap_P common; prelink_static_lib.sh uses `ld.bfd -r -d` to allocate it).
        commons=$(awk '$1 ~ /^[0-9]+:$/ && $7 == "COM"' "${WORK_DIR}/archive_readelf.txt" | wc -l | tr -d ' ')

        # The reverse direction: the bundled runtime must be complete, so nothing in the archive
        # may need the system's C++ runtime or unwinder. If a runtime member went missing,
        # chDB's own references would silently bind to libstdc++/libgcc_s instead.
        awk '$1 ~ /^[0-9]+:$/ && $7 == "UND" && $5 != "LOCAL" { n = $8; sub(/@.*/, "", n); if (n != "") print n }' \
            "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/archive_undefined.txt"
        comm -12 "${WORK_DIR}/archive_undefined.txt" "${WORK_DIR}/system_exports.txt" > "${WORK_DIR}/needs_system_runtime.txt"
        needs_runtime=$(wc -l < "${WORK_DIR}/needs_system_runtime.txt" | tr -d ' ')

        # A weak reference nothing in the archive defines is an optional hook, which a consumer
        # could define for chDB (ZSTD_trace_*). prelink_static_lib.sh renames those, so a weak
        # reference that kept its name must be one into the C library.
        awk '$1 ~ /^[0-9]+:$/ && $7 == "UND" && $5 == "WEAK" { n = $8; sub(/@.*/, "", n); if (n != "" && n !~ /\.chdb$/) print n }' \
            "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/weak_named.txt"
        if bash "${MY_DIR}/c_library_exports.sh" > "${WORK_DIR}/c_library_exports.txt"; then
            comm -23 "${WORK_DIR}/weak_named.txt" "${WORK_DIR}/c_library_exports.txt" > "${WORK_DIR}/hooks.txt"
            hooks=$(wc -l < "${WORK_DIR}/hooks.txt" | tr -d ' ')
        else
            fail "could not list the C library's exports; the weak reference check was not evaluated"
            hooks=unchecked
        fi

        # A COMDAT group whose signature was localized is still matched by name in the
        # consumer's link, so it could be discarded in favour of the host's same-named group.
        # prelink_static_lib.sh dissolves them all. The split archive keeps them, so that the
        # consumer's linker deduplicates what several shards share, under private signatures
        # only.
        if ! readelf -gW "${LIBCHDB_A}" > "${WORK_DIR}/archive_groups.txt" 2>&1; then
            fail "readelf could not list the archive's section groups"
        fi
        all_groups=$(grep_optional -c 'group section \[' "${WORK_DIR}/archive_groups.txt")
        if [ "${LAYOUT}" = split ]; then
            sed -n "s/^COMDAT group section \[ *[0-9]*\] \`[^']*' \[\([^]]*\)\].*/\1/p" "${WORK_DIR}/archive_groups.txt" \
                | grep_optional -v '\.chdb$' > "${WORK_DIR}/public_groups.txt"
            groups=$(wc -l < "${WORK_DIR}/public_groups.txt" | tr -d ' ')
        else
            groups=${all_groups}
        fi

        # The split archive's own references between shards: a reference that kept the name
        # of a symbol the archive defines under its private name would bind to the host's
        # definition of that name, or to none. A reference with a version is not one of
        # them: base/base/phdr_cache.cpp defines its own dl_iterate_phdr and reaches libc's
        # through dl_iterate_phdr@GLIBC_*, which has to keep that name.
        stale=0
        anchors_missing=0
        if [ "${LAYOUT}" = split ]; then
            sed 's/\.chdb$//' "${WORK_DIR}/archive_private.txt" | sort -u > "${WORK_DIR}/private_old_names.txt"
            awk '$1 ~ /^[0-9]+:$/ && $7 == "UND" && $5 != "LOCAL" && $8 != "" && $8 !~ /@/ { print $8 }' \
                "${WORK_DIR}/archive_readelf.txt" | sort -u > "${WORK_DIR}/archive_unversioned_undefined.txt"
            comm -12 "${WORK_DIR}/archive_unversioned_undefined.txt" "${WORK_DIR}/private_old_names.txt" > "${WORK_DIR}/stale.txt"
            stale=$(wc -l < "${WORK_DIR}/stale.txt" | tr -d ' ')
            # The ring of anchors that makes -lchdb pull in every shard (checked at link time
            # below as well).
            for ((i = 0; i < member_count; i++)); do
                grep -qx "chdb_split_shard_${i}\.chdb" "${WORK_DIR}/archive_private.txt" || anchors_missing=$((anchors_missing + 1))
            done
        fi

        echo "  global definitions: $(wc -l < "${WORK_DIR}/archive_globals.txt" | tr -d ' '), outside the contract: ${extra} (${overlap} also defined by the system runtime), contract symbols missing: ${missing}"
        if [ "${LAYOUT}" = split ]; then
            echo "  hidden .chdb globals shared between shards: ${private} (${private_visible} not hidden), stale references to their old names: ${stale}, missing shard anchors: ${anchors_missing}"
        fi
        echo "  section groups: ${all_groups} (${groups} under a public signature), COMMON symbols: ${commons}, undefined references: $(wc -l < "${WORK_DIR}/archive_undefined.txt" | tr -d ' ') (${needs_runtime} into the system C++ runtime)"
        echo "  weak references under their own name: $(wc -l < "${WORK_DIR}/weak_named.txt" | tr -d ' ') (${hooks} outside the C library)"
        if [ "${extra}" -ne 0 ]; then
            echo "  first 20:"
            if [ "${overlap}" -gt 0 ]; then
                head -20 "${WORK_DIR}/overlap.txt"
            else
                head -20 "${WORK_DIR}/extra_globals.txt"
            fi | sed 's/^/    /'
            fail "${extra} symbols outside the C API contract are still global - was the archive prelinked by prelink_static_lib.sh?"
        fi
        if [ "${missing}" -ne 0 ]; then
            head -20 "${WORK_DIR}/missing_globals.txt" | sed 's/^/    /'
            fail "${missing} contract symbols are not default-visibility global definitions in the archive"
        fi
        if [ "${groups}" -ne 0 ]; then
            if [ "${LAYOUT}" = split ]; then
                head -20 "${WORK_DIR}/public_groups.txt"
            else
                awk '/group section \[/ && n++ < 20' "${WORK_DIR}/archive_groups.txt"
            fi | sed 's/^/    /'
            fail "${groups} section groups survived under a public signature"
        fi
        if [ "${private_visible}" -ne 0 ]; then
            head -20 "${WORK_DIR}/private_visible.txt" | sed 's/^/    /'
            fail "${private_visible} .chdb globals shared between shards are not hidden"
        fi
        if [ "${stale}" -ne 0 ]; then
            head -20 "${WORK_DIR}/stale.txt" | sed 's/^/    /'
            fail "${stale} references between shards kept the old name of a symbol the archive renamed"
        fi
        if [ "${anchors_missing}" -ne 0 ]; then
            fail "${anchors_missing} of ${member_count} shards define no chdb_split_shard_<n>.chdb anchor"
        fi
        if [ "${commons}" -ne 0 ]; then
            fail "${commons} COMMON symbols survived prelinking"
        fi
        if [ "${needs_runtime}" -ne 0 ]; then
            head -20 "${WORK_DIR}/needs_system_runtime.txt" | sed 's/^/    /'
            fail "the archive needs ${needs_runtime} symbols from the system C++ runtime"
        fi
        if [ "${hooks}" != 0 ] && [ "${hooks}" != unchecked ]; then
            head -20 "${WORK_DIR}/hooks.txt" | sed 's/^/    /'
            fail "${hooks} weak references outside the C library kept their name - was the archive prelinked by prelink_static_lib.sh?"
        fi
        if [ "${extra}" -eq 0 ] && [ "${missing}" -eq 0 ] && [ "${groups}" -eq 0 ] \
                && [ "${commons}" -eq 0 ] && [ "${needs_runtime}" -eq 0 ] && [ "${hooks}" = 0 ] \
                && [ "${private_visible}" -eq 0 ] && [ "${stale}" -eq 0 ] && [ "${anchors_missing}" -eq 0 ]; then
            echo "PASS"
        fi
    fi
fi
echo

# --- Build the probe --------------------------------------------------------------------
echo "== Building probes (${EXPOSURE}) =="
cp "${CHDB_H}" "${WORK_DIR}/chdb.h"
cp "${MY_DIR}/static-probe/chdb_static_probe.c" "${WORK_DIR}/"
cp "${MY_DIR}/static-probe/posix_spawn_probe.c" "${WORK_DIR}/"
# Symlinked, not copied: the archive is around a gigabyte.
ln -s "${LIBCHDB_A}" "${WORK_DIR}/libchdb.a"

# -u forces the linker to resolve every symbol in the contract, so a public C API function
# that got hidden or dropped fails the link instead of failing a user months later.
force_flags=()
while read -r symbol; do
    [ -n "${symbol}" ] && force_flags+=("-Wl,-u,${SYM_PREFIX}${symbol}")
done < "${WORK_DIR}/contract.txt"

if [ "${PLATFORM}" = Darwin ]; then
    platform_flags=(-mmacosx-version-min="${DEPLOYMENT_TARGET}" -liconv
                    -framework CoreFoundation -framework Security)
    export MACOSX_DEPLOYMENT_TARGET="${DEPLOYMENT_TARGET}"
else
    # -rdynamic is the point, not an accident: it is what puts default-visibility archive
    # symbols into .dynsym, which is what gate 1 then asserts is free of runtime symbols.
    # No --allow-multiple-definition: a consumer does not pass it, and it would hide a clash
    # between the probe and the archive. The prelinked archive cannot carry a duplicate
    # definition anyway - `ld -r` rejects one.
    platform_flags=(-rdynamic -lpthread -ldl -lm -lrt)
fi

PROBE="${WORK_DIR}/chdb_static_probe"
if (cd "${WORK_DIR}" && clang chdb_static_probe.c -o chdb_static_probe \
            -I. -L. "${force_flags[@]}" -lchdb "${platform_flags[@]}" \
        > "${WORK_DIR}/link.log" 2>&1); then
    echo "PASS (Gate 3b: all $(wc -l < "${WORK_DIR}/contract.txt" | tr -d ' ') contract symbols resolved)"
else
    sed 's/^/    /' "${WORK_DIR}/link.log" | tail -40
    fail "probe link failed - a contract symbol is hidden or was dropped by the archive minimisation"
    echo
    echo "${failures} gate(s) failed"
    exit 1
fi
echo

# --- Gate 1: what the linked probe still exposes ---------------------------------------
# Symbols that remain visible from outside the linked image, so another image could supply
# them instead. Returns non-zero if the tool itself failed, so that is never mistaken for
# "nothing is exposed".
probe_visible_symbols () {
    local probe=$1 raw="${WORK_DIR}/probe_raw.txt"
    if [ "${PLATFORM}" = Darwin ]; then
        nm -m -g --defined-only "${probe}" > "${raw}" 2>/dev/null || return 1
        [ -s "${raw}" ] || return 1
        awk '!/private external/ && $NF ~ /^_/ { print substr($NF, 2) }' "${raw}"
    else
        readelf --dyn-syms -W "${probe}" > "${raw}" 2>/dev/null || return 1
        [ -s "${raw}" ] || return 1
        elf_visible_defined < "${raw}"
    fi
}

echo "== Gate 1: no bundled runtime symbol is visible from the linked probe =="
# Scoped to what the system runtime itself exports: a linked consumer must not re-export any
# of it. The bundled runtime no longer has those names - the Linux archive keeps only the
# C API global, and on macOS everything else, ClickHouse's default-visible replaceable
# operator new/delete included, is renamed.
SCOPE="${WORK_DIR}/system_exports.txt"
SCOPE_NAME="system runtime exports"
if [ ! -s "${SCOPE}" ]; then
    fail "no ${SCOPE_NAME} to scope gate 1 to"
elif ! probe_visible_symbols "${PROBE}" > "${WORK_DIR}/probe_visible_unsorted.txt"; then
    fail "could not read the probe's symbol table; gate 1 was not evaluated"
else
    sort -u "${WORK_DIR}/probe_visible_unsorted.txt" > "${WORK_DIR}/probe_visible.txt"
    probe_visible=$(wc -l < "${WORK_DIR}/probe_visible.txt" | tr -d ' ')
    scope_size=$(wc -l < "${SCOPE}" | tr -d ' ')
    comm -12 "${SCOPE}" "${WORK_DIR}/probe_visible.txt" > "${WORK_DIR}/leaked.txt"
    leaked=$(wc -l < "${WORK_DIR}/leaked.txt" | tr -d ' ')

    echo "  ${SCOPE_NAME}: ${scope_size}, visible from the probe: ${probe_visible}, leaked: ${leaked}"
    if [ "${probe_visible}" -eq 0 ]; then
        # A linked binary always exposes something. Zero means the extraction produced
        # nothing, so the intersection below would be empty whatever the archive contains.
        fail "the probe exposes no symbols at all - extraction is broken, gate 1 would pass vacuously"
    elif [ "${leaked}" -eq 0 ]; then
        echo "PASS"
    else
        head -20 "${WORK_DIR}/leaked.txt" | sed 's/^/    /'
        fail "${leaked} bundled runtime symbols are visible from the linked probe"
    fi
fi
echo

# --- Gate 4: runtime smoke test ---------------------------------------------------------
# The whole point of the exercise: the historical bug built cleanly and hung at run time.
#
# A watchdog, not a nicety: one failure these gates exist for is a hang, and macOS has no
# coreutils `timeout`.
run_probe () {
    local probe=$1 probe_pid watchdog_pid rc=0
    (cd "${WORK_DIR}" && "./${probe}") &
    probe_pid=$!
    ( sleep "${PROBE_TIMEOUT}"; kill -9 "${probe_pid}" 2>/dev/null ) &
    watchdog_pid=$!
    disown "${watchdog_pid}" 2>/dev/null || true
    wait "${probe_pid}" || rc=$?
    kill "${watchdog_pid}" 2>/dev/null || true
    return "${rc}"
}

echo "== Gate 4: probe connects and runs a query =="
if run_probe chdb_static_probe; then
    echo "PASS"
else
    fail "probe did not complete successfully (killed after ${PROBE_TIMEOUT}s if it hung)"
fi
echo

# --- Gate 5: posix_spawn stays libc's ---------------------------------------------------
# base/glibc-compatibility ships a partial posix_spawn that ignores file actions and reports
# success anyway. Inside the ClickHouse binary that is invisible; in an archive handed to a
# linker chdb does not control it displaces libc's definition for the whole program, and a
# consumer's dup2/chdir/close requests disappear without an error - chdb-io/chdb-core#216.
#
# Two halves, because either one alone can be satisfied for the wrong reason. The symbol
# half says the archive defines nothing in the family; the behavioural half links a second
# probe against the archive and checks that the posix_spawn it actually reaches honours a
# dup2 file action, which is the property a consumer depends on however the archive is built.
echo "== Gate 5: the archive does not override libc's posix_spawn =="
if ! nm -g --defined-only "${LIBCHDB_A}" > "${WORK_DIR}/archive_defined_raw.txt" 2>/dev/null; then
    fail "nm could not read the archive; the symbol half of gate 5 was not evaluated"
elif [ ! -s "${WORK_DIR}/archive_defined_raw.txt" ]; then
    fail "nm read no defined symbol out of the archive - the symbol half would pass vacuously"
else
    # A definition line is `<addr> <type> <name>`, or `<type> <name>` where nm has no
    # address to print; keying on the one-letter type field takes both and leaves out the
    # archive member banners and blank lines. The Mach-O underscore is stripped so the
    # match below is one pattern rather than two.
    awk 'NF >= 2 && $(NF - 1) ~ /^[A-Za-z]$/ { n = $NF; sub(/^_/, "", n); print n }' \
        "${WORK_DIR}/archive_defined_raw.txt" \
        | sort -u > "${WORK_DIR}/archive_defined.txt"
    grep_optional -E '^posix_spawn' "${WORK_DIR}/archive_defined.txt" \
        > "${WORK_DIR}/spawn_defined.txt"
    spawn_defined=$(wc -l < "${WORK_DIR}/spawn_defined.txt" | tr -d ' ')
    echo "  archive definitions: $(wc -l < "${WORK_DIR}/archive_defined.txt" | tr -d ' '), in the posix_spawn family: ${spawn_defined}"
    if [ "${spawn_defined}" -eq 0 ]; then
        echo "PASS (symbols)"
    else
        sed 's/^/    /' "${WORK_DIR}/spawn_defined.txt"
        fail "${spawn_defined} posix_spawn symbols are defined by the archive"
    fi
fi

if (cd "${WORK_DIR}" && clang posix_spawn_probe.c -o posix_spawn_probe \
            -L. -lchdb "${platform_flags[@]}" \
        > "${WORK_DIR}/spawn_link.log" 2>&1); then
    if run_probe posix_spawn_probe; then
        echo "PASS (behaviour)"
    else
        fail "the posix_spawn reached through the archive dropped its file actions"
    fi
else
    sed 's/^/    /' "${WORK_DIR}/spawn_link.log" | tail -40
    fail "could not link the posix_spawn probe against the archive"
fi
echo

# --- Gate 6: a consumer's own runtime stays the host's ----------------------------------
# chdb-io/chdb-rust#53. Every probe above uses nothing but the C API, so none of them could
# notice that a consumer's OWN references to the unwinder and the C++ ABI were being bound
# to the copies bundled in libchdb.a. These probes use the host runtime themselves, are
# built with the host toolchain, and are linked the way a consumer links: no -rdynamic, no
# --allow-multiple-definition.
#
# Two halves again. The symbol half takes every reference the probe's own object makes into
# the system runtime and requires the linked binary to import it from the system library
# rather than bind it inside the executable. That catches a split binding even where the mix
# happens not to crash - on macOS x86_64 the two copies of LLVM libunwind happened to agree,
# while on arm64 the bundled one returned still-signed return addresses. The behavioural half
# runs the probes: an unwinder walk, C++ throw/catch, and the Rust backtrace and panic of the
# issue.
#
check_host_bindings () {
    local object=$1 probe=$2 name
    name=$(basename "${probe}")
    if ! nm -u "${object}" > "${WORK_DIR}/${name}_undefined_raw.txt" 2>/dev/null; then
        fail "${name}: nm could not read ${object}; the symbol half was not evaluated"
        return
    fi
    awk -v prefix="${SYM_PREFIX}" 'NF {
             n = $NF; sub(/@.*/, "", n)
             if (prefix != "" && substr(n, 1, 1) == prefix) n = substr(n, 2)
             print n
         }' "${WORK_DIR}/${name}_undefined_raw.txt" \
        | sort -u | comm -12 - "${WORK_DIR}/system_exports.txt" > "${WORK_DIR}/${name}_refs.txt"
    if [ ! -s "${WORK_DIR}/${name}_refs.txt" ]; then
        fail "${name}: its object references nothing in the system runtime - the symbol half would pass vacuously"
        return
    fi
    # What the linked binary imports. ELF: a versioned .dynsym entry (a reference bound
    # inside the executable has none; a COPY-relocated one still carries its version).
    # Mach-O: an undefined symbol, which nm -m shows with the dylib it comes from.
    if [ "${PLATFORM}" = Darwin ]; then
        if ! nm -m "${probe}" > "${WORK_DIR}/${name}_symbols.txt" 2>/dev/null; then
            fail "${name}: nm could not read the linked probe; the symbol half was not evaluated"
            return
        fi
        awk '/\(undefined\)/ {
                 for (i = 1; i < NF; i++) if ($i == "external") { n = $(i + 1); sub(/^_/, "", n); print n; break }
             }' "${WORK_DIR}/${name}_symbols.txt" | sort -u > "${WORK_DIR}/${name}_imported.txt"
    else
        if ! readelf --dyn-syms -W "${probe}" > "${WORK_DIR}/${name}_dynsym.txt" 2>/dev/null; then
            fail "${name}: readelf could not read the linked probe; the symbol half was not evaluated"
            return
        fi
        awk '$1 ~ /^[0-9]+:$/ && $8 ~ /@/ { n = $8; sub(/@.*/, "", n); print n }' "${WORK_DIR}/${name}_dynsym.txt" \
            | sort -u > "${WORK_DIR}/${name}_imported.txt"
    fi
    comm -23 "${WORK_DIR}/${name}_refs.txt" "${WORK_DIR}/${name}_imported.txt" \
        > "${WORK_DIR}/${name}_bound_inside.txt"
    local refs inside
    refs=$(wc -l < "${WORK_DIR}/${name}_refs.txt" | tr -d ' ')
    inside=$(wc -l < "${WORK_DIR}/${name}_bound_inside.txt" | tr -d ' ')
    if [ "${inside}" -eq 0 ]; then
        echo "PASS (${name}: all ${refs} references into the system runtime are imported from it)"
    else
        head -20 "${WORK_DIR}/${name}_bound_inside.txt" | sed 's/^/    /'
        fail "${name}: ${inside} of its ${refs} references into the system runtime were bound inside the executable - to libchdb.a"
    fi
}

if [ "${PLATFORM}" = Linux ]; then
    echo "== Gate 6: a consumer's own runtime references stay the host's (chdb-io/chdb-rust#53) =="
    HOST_CC=${HOST_CC:-gcc}
    HOST_CXX=${HOST_CXX:-g++}
    host_cflags=()
    consumer_flags=(-L. -lchdb -lpthread -ldl -lm -lrt)
    # chdb-rust's `static` feature on Linux.
    rust_link_flags=(-l static=chdb -l dylib=stdc++)
else
    echo "== Gate 6: a consumer's own runtime references stay the host's (chdb-io/chdb-rust#53) =="
    HOST_CC=${HOST_CC:-clang}
    HOST_CXX=${HOST_CXX:-clang++}
    host_cflags=(-mmacosx-version-min="${DEPLOYMENT_TARGET}")
    consumer_flags=(-L. -lchdb "${platform_flags[@]}")
    # chdb-rust's `static` feature on macOS.
    rust_link_flags=(-l static=chdb -l dylib=c++ -l dylib=iconv -l framework=CoreFoundation -l framework=Security)
fi
cp "${MY_DIR}/static-probe/host_unwind_probe.c" "${MY_DIR}/static-probe/host_cxx_probe.cpp" \
    "${MY_DIR}/static-probe/rust_unwind_probe.rs" "${WORK_DIR}/"
# The C++ probe goes through chdb.hpp, which ships next to chdb.h in the static tarball.
cp "$(dirname "${CHDB_H}")/chdb.hpp" "${WORK_DIR}/"
# GitHub's macOS images install Rust without always putting it on a step's PATH.
RUSTC=$(command -v rustc 2>/dev/null || true)
if [ -z "${RUSTC}" ] && [ -x "${HOME}/.cargo/bin/rustc" ]; then
    RUSTC=${HOME}/.cargo/bin/rustc
fi

# Built concurrently: with Ubuntu 24.04's GNU ld every link of this archive takes minutes
# on aarch64, where binutils walks its whole stub table for every input section.
# The split archive's shards must all be pulled in by a consumer that names one C API
# function and no more, as this probe does. -y makes the linker report each shard anchor's
# definition, which only a shard that was linked can make; GNU ld 2.42's --trace names the
# archive but not its members.
trace_flags=()
if [ "${LAYOUT}" = split ]; then
    for ((i = 0; i < member_count; i++)); do
        trace_flags+=("-Wl,-y,chdb_split_shard_${i}.chdb")
    done
fi
(cd "${WORK_DIR}" && { "${HOST_CC}" ${host_cflags[@]+"${host_cflags[@]}"} -I. -c host_unwind_probe.c -o host_unwind_probe.o \
        && "${HOST_CC}" host_unwind_probe.o -o host_unwind_probe ${trace_flags[@]+"${trace_flags[@]}"} "${consumer_flags[@]}"; } \
    > "${WORK_DIR}/host_unwind_link.log" 2>&1) &
unwind_build=$!
(cd "${WORK_DIR}" && { "${HOST_CXX}" ${host_cflags[@]+"${host_cflags[@]}"} -std=c++20 -I. -c host_cxx_probe.cpp -o host_cxx_probe.o \
        && "${HOST_CXX}" host_cxx_probe.o -o host_cxx_probe "${consumer_flags[@]}"; } \
    > "${WORK_DIR}/host_cxx_link.log" 2>&1) &
cxx_build=$!
rust_build=
if [ -n "${RUSTC}" ]; then
    (cd "${WORK_DIR}" && "${RUSTC}" --edition=2021 -C debuginfo=1 -C panic=unwind rust_unwind_probe.rs -o rust_unwind_probe \
            -L native=. "${rust_link_flags[@]}" \
        > "${WORK_DIR}/rust_link.log" 2>&1) &
    rust_build=$!
fi

if wait "${unwind_build}"; then
    check_host_bindings "${WORK_DIR}/host_unwind_probe.o" "${WORK_DIR}/host_unwind_probe"
    if [ "${LAYOUT}" = split ]; then
        # "<archive>(<member>): definition of <symbol>", from GNU ld and lld alike.
        not_pulled=0
        for ((i = 0; i < member_count; i++)); do
            grep -q "): definition of chdb_split_shard_${i}\.chdb\$" "${WORK_DIR}/host_unwind_link.log" \
                || { echo "    not linked: shard ${i}"; not_pulled=$((not_pulled + 1)); }
        done
        if [ "${not_pulled}" -eq 0 ]; then
            echo "PASS (host_unwind_probe: -lchdb pulled in all ${member_count} shards)"
        else
            fail "host_unwind_probe: -lchdb left ${not_pulled} of ${member_count} shards out of the link"
        fi
    fi
    if [ "${PLATFORM}" = Linux ]; then
        # The archive used to give every GNU ld consumer an executable stack: dozens of its
        # assembly members carry no .note.GNU-stack. prelink_static_lib.sh passes -z noexecstack.
        stack_flags=$(readelf -lW "${WORK_DIR}/host_unwind_probe" | awk '$1 == "GNU_STACK" { print $7 }')
        case "${stack_flags}" in
            "") fail "host_unwind_probe: no GNU_STACK program header found" ;;
            *E*) fail "host_unwind_probe: linking libchdb.a made the consumer's stack executable (${stack_flags})" ;;
            *) echo "PASS (host_unwind_probe: stack is not executable)" ;;
        esac
    fi
    if run_probe host_unwind_probe; then
        echo "PASS (host_unwind_probe: behaviour)"
    else
        fail "host_unwind_probe: the host unwinder could not walk the consumer's stack"
    fi
else
    sed 's/^/    /' "${WORK_DIR}/host_unwind_link.log" | tail -40
    fail "could not build host_unwind_probe with ${HOST_CC}"
fi

if wait "${cxx_build}"; then
    check_host_bindings "${WORK_DIR}/host_cxx_probe.o" "${WORK_DIR}/host_cxx_probe"
    if run_probe host_cxx_probe; then
        echo "PASS (host_cxx_probe: behaviour)"
    else
        fail "host_cxx_probe: the consumer's own C++ exceptions broke"
    fi
else
    sed 's/^/    /' "${WORK_DIR}/host_cxx_link.log" | tail -40
    fail "could not build host_cxx_probe with ${HOST_CXX}"
fi

# Its references come from std's rlibs rather than one object, so it only has the
# behavioural half - which is the issue's reproducer itself. Both Linux CI jobs put rustc on
# PATH, so there a missing rustc is a failure rather than a skip.
if [ -n "${rust_build}" ]; then
    if wait "${rust_build}"; then
        if run_probe rust_unwind_probe; then
            echo "PASS (rust_unwind_probe: behaviour)"
        else
            fail "rust_unwind_probe: a Rust backtrace or panic broke"
        fi
    else
        sed 's/^/    /' "${WORK_DIR}/rust_link.log" | tail -40
        fail "could not build rust_unwind_probe with ${RUSTC}"
    fi
elif [ "${PLATFORM}" = Linux ] && [ -n "${CI:-}" ]; then
    fail "rust_unwind_probe: rustc is not on PATH"
else
    echo "SKIP (rust_unwind_probe: rustc is not on PATH)"
fi
echo

# --- Gate 7: a consumer's own copies of the bundled libraries -----------------------------
# chdb-io/chdb-core#342. A host that statically links its own zlib, OpenSSL or zstd next to
# libchdb.a must link without duplicate definitions - no --allow-multiple-definition, as
# everywhere above - and each side must keep using its own copy (host_deps_probe.c). Static
# archives rather than shared objects: they are what the same static link could bind the
# wrong way. zstd is optional - Ubuntu's libzstd-dev is not on every build host - and so are
# the others outside CI.
if [ "${PLATFORM}" = Linux ]; then
    echo "== Gate 7: a consumer's own static zlib, OpenSSL and zstd coexist with libchdb.a =="
    host_static () {
        local path
        path=$("${HOST_CC}" -print-file-name="$1")
        [ "${path}" != "$1" ] && [ -f "${path}" ] && echo "${path}"
    }
    zlib_a=$(host_static libz.a || true)
    crypto_a=$(host_static libcrypto.a || true)
    zstd_a=$(host_static libzstd.a || true)
    deps_cflags=()
    deps_libs=()
    if [ -n "${zstd_a}" ] && echo '#include <zstd.h>' | "${HOST_CC}" -E -x c - > /dev/null 2>&1; then
        deps_cflags+=(-DHOST_DEPS_ZSTD)
        deps_libs+=("${zstd_a}")
    else
        echo "  (no static libzstd with headers on this host; zstd is not checked)"
        zstd_a=
    fi
    if [ -z "${zlib_a}" ] || [ -z "${crypto_a}" ] \
            || ! printf '#include <zlib.h>\n#include <openssl/evp.h>\n' | "${HOST_CC}" -E -x c - > /dev/null 2>&1; then
        if [ -n "${CI:-}" ]; then
            fail "host_deps_probe: needs a static zlib and OpenSSL with headers (zlib1g-dev, libssl-dev)"
        else
            echo "SKIP (host_deps_probe: no static zlib and OpenSSL with headers on this host)"
        fi
    else
        cp "${MY_DIR}/static-probe/host_deps_probe.c" "${WORK_DIR}/"
        host_archives=(${deps_libs[@]+"${deps_libs[@]}"} "${crypto_a}" "${zlib_a}")
        if (cd "${WORK_DIR}" && "${HOST_CC}" -I. ${deps_cflags[@]+"${deps_cflags[@]}"} -c host_deps_probe.c -o host_deps_probe.o) \
                > "${WORK_DIR}/host_deps_compile.log" 2>&1; then
            # The probe's calls into the host's libraries, traced in the link (-y): each must be
            # bound to a definition in one of the host's archives, and none to libchdb.a. That
            # holds when the two copies are of the same version too, which the probe's own
            # version checks cannot tell apart.
            nm -u "${WORK_DIR}/host_deps_probe.o" | awk '{ print $NF }' | sort -u > "${WORK_DIR}/host_deps_refs.txt"
            for archive in "${host_archives[@]}"; do
                nm -g --defined-only "${archive}" 2>/dev/null | awk 'NF >= 3 { print $3 }'
            done | sort -u | comm -12 "${WORK_DIR}/host_deps_refs.txt" - > "${WORK_DIR}/host_deps_traced.txt"
            deps_trace=()
            while read -r symbol; do deps_trace+=("-Wl,-y,${symbol}"); done < "${WORK_DIR}/host_deps_traced.txt"
            traced=${#deps_trace[@]}
            # Both orders a consumer may list them in, linked concurrently. libchdb.a first: a
            # name the archive still defined would satisfy the probe's reference before the
            # host's library is looked at. The host's archives first: a name the archive
            # defined would clash with the host's definition already in the link.
            (cd "${WORK_DIR}" && "${HOST_CC}" host_deps_probe.o -o host_deps_probe_chdb_first "${deps_trace[@]}" \
                    -L. -lchdb "${host_archives[@]}" -lpthread -ldl -lm -lrt > host_deps_chdb_first.log 2>&1) &
            chdb_first=$!
            (cd "${WORK_DIR}" && "${HOST_CC}" host_deps_probe.o -o host_deps_probe_host_first "${deps_trace[@]}" \
                    "${host_archives[@]}" -L. -lchdb -lpthread -ldl -lm -lrt > host_deps_host_first.log 2>&1) &
            host_first=$!
            for order in chdb_first host_first; do
                if [ "${order}" = chdb_first ]; then pid=${chdb_first}; label="libchdb.a first"; else pid=${host_first}; label="host archives first"; fi
                log="${WORK_DIR}/host_deps_${order}.log"
                if ! wait "${pid}"; then
                    sed 's/^/    /' "${log}" | tail -40
                    fail "host_deps_probe (${label}): could not link with the host's static zlib/OpenSSL/zstd"
                    continue
                fi
                echo "PASS (host_deps_probe, ${label}: links with the host's $(basename "${zlib_a}") $(basename "${crypto_a}")${zstd_a:+ $(basename "${zstd_a}")} and no duplicate definitions)"
                # "[ld: ]<archive>(<member>): definition of <symbol>".
                wrong=0
                while read -r symbol; do
                    origin=$(awk -v tail="): definition of ${symbol}" '
                        length($0) > length(tail) && substr($0, length($0) - length(tail) + 1) == tail {
                            line = substr($0, 1, length($0) - length(tail)); sub(/\([^()]*$/, "", line)
                            # GNU ld prefixes its own name ("/usr/bin/ld: "); lld does not.
                            n = split(line, parts, ": "); print parts[n]; exit
                        }' "${log}")
                    case " ${host_archives[*]} " in
                        *" ${origin} "*) ;;
                        *) echo "    ${symbol}: defined by '${origin:-nothing traced}'"; wrong=$((wrong + 1)) ;;
                    esac
                done < "${WORK_DIR}/host_deps_traced.txt"
                if [ "${traced}" -eq 0 ]; then
                    fail "host_deps_probe (${label}): the probe calls nothing the host's archives define - the trace would pass vacuously"
                elif [ "${wrong}" -eq 0 ]; then
                    echo "PASS (host_deps_probe, ${label}: all ${traced} of its calls into zlib/OpenSSL/zstd bound to the host's archives)"
                else
                    fail "host_deps_probe (${label}): ${wrong} of its ${traced} calls into zlib/OpenSSL/zstd bound elsewhere than the host's archives"
                fi
                if run_probe "host_deps_probe_${order}"; then
                    echo "PASS (host_deps_probe, ${label}: behaviour)"
                else
                    fail "host_deps_probe (${label}): the host's or chDB's copy of a bundled library did not work as itself"
                fi
            done
        else
            sed 's/^/    /' "${WORK_DIR}/host_deps_compile.log" | tail -20
            fail "could not compile host_deps_probe"
        fi
    fi
    echo
fi

if [ "${failures}" -ne 0 ]; then
    echo "${failures} gate(s) failed"
    exit 1
fi
echo "All static library gates passed"
