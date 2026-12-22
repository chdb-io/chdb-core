/**
 * chdbVersionHeaderTest.c
 *
 * The chDB version is available three ways without opening a connection or
 * running SELECT chdb():
 *   - CHDB_VERSION        : compile-time string constant in chdb.h.
 *   - CHDB_VERSION_NUMBER : the same version as an integer, for #if.
 *   - chdb_version()      : C function returning the linked library's version,
 *                           which stays correct even if the header and the
 *                           library come from different versions.
 *
 * This checks the strings are well-formed (non-empty, not "None", contain a
 * digit) and that all three agree in a matched build.
 *
 * Build:
 *   clang examples/chdbVersionHeaderTest.c -I./programs/local -L. -lchdb \
 *         -o examples/chdbVersionHeaderTest
 *   LD_LIBRARY_PATH=. ./examples/chdbVersionHeaderTest
 */

#include <ctype.h>
#include <stdio.h>
#include <string.h>

#include "chdb.h"

#ifndef CHDB_VERSION
#error "CHDB_VERSION is not defined in chdb.h"
#endif

#ifndef CHDB_VERSION_NUMBER
#error "CHDB_VERSION_NUMBER is not defined in chdb.h"
#endif

/* Does not compile unless the preprocessor can evaluate the macro. */
#if CHDB_VERSION_NUMBER < 0
#error "CHDB_VERSION_NUMBER is negative"
#endif

static int looks_like_version(const char * v)
{
    int failed = 0;
    if (v == NULL || v[0] == '\0') {
        fprintf(stderr, "  ASSERT FAIL: version is empty/NULL\n");
        return 1;
    }
    if (strcmp(v, "None") == 0) {
        fprintf(stderr, "  ASSERT FAIL: version is \"None\"\n");
        failed = 1;
    }
    int has_digit = 0;
    for (const char * p = v; *p; p++)
        if (isdigit((unsigned char) *p)) { has_digit = 1; break; }
    if (!has_digit) {
        fprintf(stderr, "  ASSERT FAIL: version has no digit: \"%s\"\n", v);
        failed = 1;
    }
    return failed;
}

int main(void)
{
    int failed = 0;

    const char * macro_ver = CHDB_VERSION;      /* compile-time (header) */
    const char * lib_ver = chdb_version();      /* runtime (linked library) */
    const char * eng_ver = chdb_engine_version(); /* embedded ClickHouse version (no connect) */

    failed += looks_like_version(macro_ver);
    failed += looks_like_version(lib_ver);
    failed += looks_like_version(eng_ver);

    if (strcmp(macro_ver, lib_ver) != 0) {
        fprintf(stderr, "  ASSERT FAIL: header (%s) and library (%s) versions differ\n",
                macro_ver, lib_ver);
        failed += 1;
    }

    int major = 0, minor = 0, patch = 0;
    if (sscanf(macro_ver, "%d.%d.%d", &major, &minor, &patch) != 3
        || CHDB_VERSION_NUMBER != major * 10000 + minor * 100 + patch) {
        fprintf(stderr, "  ASSERT FAIL: CHDB_VERSION_NUMBER (%d) does not match CHDB_VERSION (%s)\n",
                CHDB_VERSION_NUMBER, macro_ver);
        failed += 1;
    }

    printf("CHDB_VERSION (header)          -> %s\n", macro_ver);
    printf("CHDB_VERSION_NUMBER (header)   -> %d\n", CHDB_VERSION_NUMBER);
    printf("chdb_version() (library)       -> %s\n", lib_ver);
    printf("chdb_engine_version() (engine) -> %s\n", eng_ver);
    printf("\n== summary: %d failed ==\n", failed);
    return failed ? 1 : 0;
}
