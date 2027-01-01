/* chdb_spec: see GILRelease.h. C, because in C++ pthread_cleanup_push() is a destructor, which needs the personality
 * routine that must not run here. In C the handler is called before the frames of the callers are unwound. */

typedef struct _ts PyThreadState;
extern void PyEval_RestoreThread(PyThreadState * state);
void chdbRestorePythonThread(PyThreadState * state);

#if defined(_WIN32)

/* A thread ends there without unwinding. */
void chdbRestorePythonThread(PyThreadState * state)
{
    PyEval_RestoreThread(state);
}

#else

#include <pthread.h>
#include <stddef.h>
#include <unistd.h>

#if defined(__EXCEPTIONS)
#    error "pthread_cleanup_push() needs a personality routine with -fexceptions"
#endif

static void blockThread(void * arg)
{
    (void)arg;
    for (;;)
        pause();
}

void chdbRestorePythonThread(PyThreadState * state)
{
    pthread_cleanup_push(blockThread, NULL);
    PyEval_RestoreThread(state);
    pthread_cleanup_pop(0);
}

#endif
