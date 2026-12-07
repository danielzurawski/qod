#pragma once

// The relations of a distributed run's tasks (the distributed SELECT engine, plans 3 and 4):
//   system.main.qod_exchange_send((<stage>), '<run>', [<exchange>, ...]): every row of the stage, whose last
//     columns are one partition number per exchange, appended to that partition of the exchange. Answers one
//     row per exchange and partition: exchange, partition, rows and bytes sent (per thread; the task's SQL
//     sums them).
//   system.main.qod_input('<run>', <exchange>, <partition>, CAST(NULL AS STRUCT(<columns>))): the rows that
//     partition received, with the declared columns.
// Both bind only under a stage task's handle whose directive names the run and the exchange (and, for
// qod_input, the partition), for every principal, superusers and the system's included; caller SQL naming
// either is refused there. qod_input refuses `exchange_incomplete` unless the partition holds, from each node
// that sent to it, exactly the rows the directive counts for that node (a node's own sends count as its own), and
// none from another. The writer (qod_plan_write) binds task statements for its checks under a StageCheck, which
// admits both without a directive; neither runs there.
//
// Plan 4: the first stage task that binds either relation for a run on a node holds the run there for its
// principal (ExchangeStore::Claim): a task of another principal naming the run is refused as one whose directive
// does not name it, and so is any task naming a closed run. A directive's send may name the nodes its partitions go
// to (`to`). The rows of a partition then go to each node owning it, as one stream each time a sending thread's
// partition reaches its flush (kExchangeThreadFlushBytes) and once at the thread's end: over the node's exchange
// transport (Flight) to another node, through this node's own admission to itself, each under the sender
// credential the directive carries. A send with no `to` keeps plan 3's in-process exchange. Two calls, for the
// system principal only (every other principal, superusers included, is refused "QoD: function <name> is
// internal"), act on a node's receiving side when they run (never when they bind):
//   system.main.qod_exchange_open('<open directive>') -> (run VARCHAR, exchanges BIGINT): registers the run's
//     exchanges this node receives for (exchange_tokens.hpp) and answers how many the run has open here;
//     opening again adds new exchanges, an exchange opened again must name the same partitions and senders,
//     the later expiry is kept; refusals start "QoD: exchange open refused".
//   system.main.qod_exchange_close('<run>') -> (run VARCHAR, partitions BIGINT): drops the run with its rows and
//     keeps it closed (ExchangeStore::Close): it opens, takes and claims nothing more.

#include "authz.hpp"
#include "exchange_node.hpp"

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <memory>

namespace qod {

constexpr const char *kExchangeSendFunction = "qod_exchange_send";
constexpr const char *kInputFunction = "qod_input";
//! The final half of a split average whose argument is an integer or a DECIMAL (stage_sql.cpp, FinalAggregate).
constexpr const char *kAvgFinalizeFunction = "qod_avg_finalize";
// qod_input refuses kExchangeIncomplete (exchange_store.hpp) when the rows held from a sender differ from its count.

//! The most partitions one qod_exchange_send call feeds, over all its exchanges: it answers one row per exchange and
//! partition, in one chunk. The stage graph's reader refuses a stage that feeds more.
constexpr int64_t kMaxSendPartitions = STANDARD_VECTOR_SIZE;
constexpr const char *kExchangeOpenFunction = "qod_exchange_open";
constexpr const char *kExchangeCloseFunction = "qod_exchange_close";
//! A send to another node on a node that has no exchange transport (a build without Flight, or one not serving).
constexpr const char *kNoExchange = "QoD: no_exchange: this node does not exchange with other nodes";
//! A stream a receiver did not take: the task fails, its run with it.
constexpr const char *kExchangeSendFailed = "QoD: exchange_send_failed";
//! How many bytes of one partition a sending thread holds, at most, before it streams them.
constexpr duckdb::idx_t kExchangeFlushBytes = 4 * 1024 * 1024;
//! What a sending thread's partitions with receivers hold together before each streams: a partition streams once it
//! holds its share of this (kExchangeFlushBytes at most) and a whole vector of rows, so a thread holds about
//! max(kExchangeThreadFlushBytes, partitions x 2 x 2048 x row width).
constexpr duckdb::idx_t kExchangeThreadFlushBytes = 16 * 1024 * 1024;

//! The refusal of `function` outside its stage task.
std::string StageFunctionRefusal(const std::string &function);

//! For as long as it lives, qod_input and qod_exchange_send bind on `context` without a directive (the
//! writer's checks bind every task statement; they never run).
class StageCheck {
public:
	explicit StageCheck(duckdb::ClientContext &context);
	~StageCheck();
	StageCheck(const StageCheck &) = delete;
	StageCheck &operator=(const StageCheck &) = delete;

private:
	duckdb::ClientContext &context_;
};

//! Registers qod_exchange_send, qod_input, qod_exchange_open and qod_exchange_close over `exchange`, and the scalar
//! qod_avg_finalize(sum, count, bits): the double DuckDB 2.0.1's avg finalizes from the exact sum of its argument
//! and the count of its non-NULL values (avg.cpp), so that a split average is the one one node computes. `bits` is
//! the physical width of the average's argument: 16 (a SMALLINT or a DECIMAL of at most 4 digits) divides the sum
//! as an int64 in double, 32, 64 or 128 (an INTEGER, a BIGINT, a HUGEINT or a DECIMAL of 5 to 38 digits) divides
//! it in long double. `sum` is a HUGEINT, or a DECIMAL(38, s) whose scale divides the result as the DECIMAL(w, s)
//! average's does; NULL when `count` is 0. A pure value transform: any principal may call it.
void RegisterStageFunctions(duckdb::ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz,
                            std::shared_ptr<ExchangeNode> exchange);

} // namespace qod
