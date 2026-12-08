#pragma once

#include "chdb.h"
#include <Client/AI/AIConfiguration.h>

#include <string>

/// AI query processor: natural language to SQL for `generate_sql` and `ask`.
/// chdb: TODO(sync) it generated SQL with upstream's AISQLGenerator, which ClickHouse replaced with the interactive
/// AIAgent of clickhouse-client (ClickHouse#114043). AIAgent runs a conversation and its queries through the client
/// and has no call that returns one generated query, so until generateSQL is ported to it, it reports that AI SQL
/// generation is not available, as a build without USE_CLIENT_AI does.
class AIQueryProcessor
{
public:
    AIQueryProcessor(chdb_connection * connection_, const DB::AIConfiguration & config_);
    ~AIQueryProcessor();

    /// Generate SQL using the configured AI provider.
    std::string generateSQL(const std::string & prompt);

private:
    /// Kept for the port to AIAgent: its tools run their queries on this connection, with this configuration.
    [[maybe_unused]] chdb_connection * connection;
    [[maybe_unused]] DB::AIConfiguration ai_config;
};
