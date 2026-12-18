#include "PythonUDFRegistry.h"
#include <PybindWrapper.h>
#include "PythonArrowUDF.h"
#include "PythonScalarUDF.h"

#include <AggregateFunctions/PythonUDAFFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/UserDefined/CApiScalarUDFFactory.h>
#include <Common/Exception.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int FUNCTION_ALREADY_EXISTS;
}
}


namespace CHDB
{

PythonUDFRegistry & PythonUDFRegistry::instance()
{
    static PythonUDFRegistry registry;
    static std::once_flag flag;
    std::call_once(flag, [] { PythonUDFFactory::setInstance(&registry); });
    return registry;
}

void PythonUDFRegistry::registerUDF(
    const String & name,
    py::function func,
    DB::DataTypePtr return_type,
    const py::list & arg_types_hint,
    NullHandling null_handling,
    ExceptionHandling exception_handling,
    UDFType udf_type)
{
    py::gil_assert();

    {
        /// Fail fast on duplicate names before paying the Python signature
        /// inspection below; the authoritative re-check still happens under
        /// the unique lock. No Python runs while this lock is held.
        std::shared_lock read_lock(mutex);
        if (udfs.contains(name))
            throw DB::Exception(DB::ErrorCodes::FUNCTION_ALREADY_EXISTS, "Python UDF '{}' is already registered", name);
    }

    /// Ordinary functions are resolved before aggregate ones (see resolveFunction), so this
    /// scalar UDF would take every call and shadow the aggregate. The aggregate registry
    /// rejects the mirror image of this collision.
    if (isPythonUDAFName(name))
        throw DB::Exception(
            DB::ErrorCodes::FUNCTION_ALREADY_EXISTS,
            "Python UDF '{}' cannot be registered: a Python aggregate function with that name already exists",
            name);

    /// Python UDFs are resolved first, so this one would silently take the other's calls.
    if (CApiScalarUDFFactory::instance().has(name))
        throw DB::Exception(
            DB::ErrorCodes::FUNCTION_ALREADY_EXISTS,
            "Python UDF '{}' cannot be registered: a scalar function registered through the C API with that name already exists",
            name);

    /// Build the UDF (initSignature runs Python: inspect.signature) BEFORE
    /// taking the registry lock. On free-threaded builds, running Python while
    /// holding a lock that other attached threads may block on is the same
    /// stop-the-world deadlock class as issue #131: the blocked waiters never
    /// reach a safepoint, so a GC stop-the-world issued during the signature
    /// inspection could never complete.
    std::shared_ptr<PythonScalarUDF> udf;
    if (udf_type == UDFType::ARROW)
        udf = std::make_shared<PythonArrowUDF>(name, std::move(func), std::move(return_type), null_handling, exception_handling);
    else
        udf = std::make_shared<PythonScalarUDF>(name, std::move(func), std::move(return_type), null_handling, exception_handling);
    udf->initSignature(arg_types_hint);

    std::unique_lock lock(mutex);

    if (udfs.contains(name))
        throw DB::Exception(DB::ErrorCodes::FUNCTION_ALREADY_EXISTS, "Python UDF '{}' is already registered", name);

    udfs[name] = std::move(udf);
}

DB::FunctionOverloadResolverPtr PythonUDFRegistry::tryGetFunction(const String & name) const
{
    std::shared_lock lock(mutex);
    auto it = udfs.find(name);
    if (it == udfs.end())
        return nullptr;

    return std::make_unique<DB::FunctionToOverloadResolverAdaptor>(it->second);
}

std::vector<String> PythonUDFRegistry::getRegisteredNames() const
{
    std::shared_lock lock(mutex);
    std::vector<String> names;
    names.reserve(udfs.size());
    for (const auto & [n, _] : udfs)
        names.push_back(n);
    return names;
}

bool PythonUDFRegistry::removeUDF(const String & name)
{
    py::gil_assert();

    /// Dropping the last reference to a UDF decrefs its Python callable and can
    /// run __del__, so it must die outside the registry lock (see registerUDF).
    std::shared_ptr<PythonScalarUDF> removed;
    {
        std::unique_lock lock(mutex);
        auto it = udfs.find(name);
        if (it == udfs.end())
            return false;
        removed = std::move(it->second);
        udfs.erase(it);
    }
    return true;
}

void PythonUDFRegistry::clear()
{
    if (Py_IsInitialized())
        py::gil_assert();

    std::unordered_map<String, std::shared_ptr<PythonScalarUDF>> removed;
    {
        std::unique_lock lock(mutex);
        removed.swap(udfs);
    }
}

void registerPythonUDF(
    const String & name,
    py::function func,
    DB::DataTypePtr return_type,
    const py::list & arg_types_hint,
    NullHandling null_handling,
    ExceptionHandling exception_handling,
    UDFType udf_type)
{
    PythonUDFRegistry::instance().registerUDF(
        name, std::move(func), std::move(return_type), arg_types_hint, null_handling, exception_handling, udf_type);
}

bool removePythonUDF(const String & name)
{
    return PythonUDFRegistry::instance().removeUDF(name);
}

} // namespace CHDB
