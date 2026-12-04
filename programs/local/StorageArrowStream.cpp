#include "StorageArrowStream.h"
#include "ArrowStreamSource.h"
#include "ArrowStreamWrapper.h"
#include "ArrowTableReader.h"

#include <any>
#include <Formats/FormatFactory.h>
#include <base/defines.h>

namespace DB
{

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int UNKNOWN_IDENTIFIER;
}

void registerStorageArrowStream(StorageFactory & factory)
{
    factory.registerStorage(
        "ArrowStream",
        [](const StorageFactory::Arguments & args) -> StoragePtr
        {
            if (args.engine_args.size() != 1)
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "ArrowStream engine requires 1 argument: ArrowStream registration");

            auto registration = std::any_cast<CHDB::ArrowRegistrationPtr>(args.engine_args[0]);
            return std::make_shared<StorageArrowStream>(
                args.table_id, std::move(registration), args.table_id.table_name, args.columns, args.getLocalContext());
        },
        SecretArgumentsSpec{},
        {
            .supports_settings = false,
            .supports_parallel_insert = false,
        });
}

StorageArrowStream::StorageArrowStream(
    const StorageID & storage_id_,
    CHDB::ArrowRegistrationWeakPtr registration_,
    String stream_name_,
    const ColumnsDescription & columns_,
    ContextPtr context_)
    : IStorage(storage_id_)
    , WithContext(context_)
    , registration(std::move(registration_))
    , stream_name(std::move(stream_name_))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    setInMemoryMetadata(storage_metadata);
}

Pipe StorageArrowStream::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr context_,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    auto registered = registration.lock();
    if (!registered)
        throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "ArrowStream '{}' was unregistered", stream_name);
    storage_snapshot->check(column_names);

    Block sample_block = prepareSampleBlock(column_names, storage_snapshot);
    // Use the pipeline context (context_), not getContext(), because the construction-time
    // context stored via WithContext may be a short-lived Context::createCopy() created by
    // QueryAnalyzer when overriding parallel_replicas_for_cluster_engines — identical pattern
    // to the StoragePython fix (see PR description).
    auto format_settings = getFormatSettings(context_);

    /// Each read gets its own stream: registered batches are read again from the first, and a
    /// caller's stream refuses a second scan while this one is open.
    auto arrow_table_reader = std::make_shared<CHDB::ArrowTableReader>(
        registered->openScan(stream_name),
        sample_block,
        format_settings,
        num_streams,
        max_block_size
    );

    Pipes pipes;
    for (size_t stream = 0; stream < num_streams; ++stream)
    {
        pipes.emplace_back(std::make_shared<ArrowStreamSource>(
            sample_block, arrow_table_reader, stream));
    }
    return Pipe::unitePipes(std::move(pipes));
}

Block StorageArrowStream::prepareSampleBlock(const Names & column_names, const StorageSnapshotPtr & storage_snapshot)
{
    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({column_data.type, column_data.name});
    }
    return sample_block;
}

}
