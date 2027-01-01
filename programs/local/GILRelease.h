#pragma once

#include <pybind11/pybind11.h>

/// Takes the GIL back like PyEval_RestoreThread(). Defined in GILRelease.c.
extern "C" void chdbRestorePythonThread(PyThreadState * state);

namespace CHDB
{

/// chdb_spec: releases the GIL for a scope, like py::gil_scoped_release, but safely while Python exits.
///
/// A daemon thread may still be inside chDB when Python finalizes, for example in Session.close(). Up to 3.13, Python
/// ends such a thread with pthread_exit() when it takes the GIL back. glibc then unwinds the thread's stack with
/// libgcc's unwinder, which calls the personality routine of this module's C++ frames. That one comes with the LLVM
/// libunwind chDB ships and misreads libgcc's context, so the thread jumped to a garbage address. chDB's own SIGSEGV
/// handler usually hid that, because it holds the thread for a while before it ends the process.
///
/// The thread now stays blocked at that point, which is what Python itself does since 3.14. It must not go back to
/// Python instead: a daemon thread that prints an exception during finalization makes Python abort.
class GILRelease
{
public:
    GILRelease() : state(PyEval_SaveThread()) { }
    ~GILRelease() { chdbRestorePythonThread(state); }

    GILRelease(const GILRelease &) = delete;
    GILRelease & operator=(const GILRelease &) = delete;

private:
    PyThreadState * state;
};

}
