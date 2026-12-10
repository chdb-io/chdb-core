#!/usr/bin/env bash
# Regenerates the trimmed ICU data in this directory: builds ICU from contrib/icu in a temporary
# directory with the data filter in filter.json, then writes the assembly files for Linux, macOS
# and Windows in the same format as contrib/icudata. See README.md.

set -euo pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
ICU_SOURCE="${DIR}/../icu/icu4c/source"
WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT

if [ "$(uname)" == "Darwin" ]; then
    PLATFORM=MacOSX
    JOBS=$(sysctl -n hw.ncpu)
else
    PLATFORM=Linux
    JOBS=$(nproc)
fi

# An out-of-tree build, so nothing is written to contrib/icu. Static tools need no library path.
cd "${WORK}"
ICU_DATA_FILTER_FILE="${DIR}/filter.json" "${ICU_SOURCE}/runConfigureICU" "${PLATFORM}" \
    --enable-static --disable-shared --with-data-packaging=archive \
    --disable-tests --disable-samples --disable-extras > configure.log
make -j"${JOBS}" > make.log

DAT=$(ls data/out/icudt*l.dat)
ENTRY=$(basename "${DAT}" l.dat)
mkdir -p "${DIR}/darwin" "${DIR}/windows"
bin/genccode -a gcc -e "${ENTRY}" -d "${DIR}" "${DAT}"
bin/genccode -a gcc-darwin -e "${ENTRY}" -d "${DIR}/darwin" "${DAT}"
bin/genccode -a gcc-mingw64 -e "${ENTRY}" -d "${DIR}/windows" "${DAT}"

echo "$(wc -c < "${DAT}") bytes:"
bin/icupkg -l "${DAT}"
