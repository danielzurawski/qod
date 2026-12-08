#pragma once

// The rows a node holds for the distributed runs it takes part in (the distributed SELECT engine): one
// ColumnDataCollection per run, exchange and partition, allocated through DuckDB's buffer manager, so a
// partition larger than the memory limit spills to the node's spill folder. Plan 3 fills it in process:
// qod_exchange_send appends what a task sends to its own node's store when its directive names no receiver.
// Plan 4 adds the runs a node receives for: qod_exchange_open registers a run's exchanges, the partitions this
// node owns, the nodes that send to it and an expiry; a stream (over Flight, or from this node itself) is
// appended only while its run is open and the credential's sender and partition are registered; Close and
// Expire drop a run with every row it holds. The store lives in the process: a node that starts holds no run.
// The store counts each partition's rows by sender, the node that sent them (a stream's credential's sender, this
// node for its own tasks' sends that name no receiver), so that a reader checks each sender's rows against that
// sender's own count (Complete): one sender's shortfall and another's excess never cancel.
//
// A run dropped by Close or Expire stays closed for kClosedRunMs, or until its registration would have expired
// when that is later: nothing is appended to it, opened for it or claimed for it meanwhile, so a sender that
// outlives its run leaves nothing behind and every attempt runs under a run id of its own. A partition a reader
// took (Partition) takes no further row, so a reader never reads a collection that changes. A run belongs to the
// principal of the first stage task that names it on this node (Claim) until it closes or expires.
//
// Every collection of one partition allocates from that partition's one shared ColumnDataAllocator (Allocator), as
// DuckDB's PartitionedColumnData does: the threads that fill a partition share its blocks, so a partition holds one
// partly filled block, not one per thread that sent to it. A shared allocator locks its own allocations and pins
// (ColumnDataAllocator::AllocateData, Pin), so each thread appends to its own collection built on it, unlocked, and
// Append moves the finished collection's segments into the partition (ColumnDataCollection::Combine, which asks
// nothing of the two collections' allocators).
//
// Memory: a collection allocates a whole vector of 2048 rows on its first row, and a producer keeps one collection
// per thread and partition until it appends them, so a producer task holds up to threads x partitions x 2048 x row
// width before any of its rows reach the store. That allocation goes through the buffer manager too: past
// memory_limit the task fails, the process does not. A producer that sends to receivers holds what
// stage_functions.cpp's flush rule bounds (kExchangeThreadFlushBytes).

#include "exchange_tokens.hpp"
#include "handle.hpp"

#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_allocator.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <utility>

namespace qod {

//! The refusal of rows an exchange cannot take or a partition does not hold as directed: a lost or late stream is
//! never a short answer.
constexpr const char *kExchangeIncomplete = "QoD: exchange_incomplete";

//! How long a run dropped by Close or Expire stays closed, at least (ms).
constexpr int64_t kClosedRunMs = 60LL * 60 * 1000;

class ExchangeStore {
public:
	explicit ExchangeStore(duckdb::DatabaseInstance &db);

	//! The allocator of partition `partition` of `exchange` of `run`: build every collection bound for that partition
	//! on it (ColumnDataCollection(allocator, types)), one per thread. The store holds it only weakly: it lives as long
	//! as some collection built on it does, the partition's own included. The blocks are the allocator's, so what a
	//! producer that fails before its Append allocated is freed when the allocator goes: at once when that producer
	//! alone held it, else with the partition (Close) once the other producers are done. A collection built on it reads
	//! the whole allocator's size in SizeInBytes and AllocationSize (and asserts in a debug build): count its own bytes
	//! by its chunks (ColumnDataChunkCursor). Throws InvalidInputException (kExchangeIncomplete) for a closed run or a
	//! partition already read.
	duckdb::shared_ptr<duckdb::ColumnDataAllocator> Allocator(const std::string &run, int64_t exchange,
	                                                          int64_t partition);

	//! Moves `rows`, which node `sender` sent, into partition `partition` of `exchange` of `run`
	//! (ColumnDataCollection::Combine; `rows` is left empty), counting them as that sender's. Every partition of one
	//! exchange holds the same column types: a collection of other types throws InvalidInputException
	//! (kExchangeIncomplete) and moves nothing, as does a closed run or a partition already read.
	void Append(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	            duckdb::ColumnDataCollection &rows);

	//! The rows partition `partition` of `exchange` of `run` holds: 0 when none arrived.
	int64_t Rows(const std::string &run, int64_t exchange, int64_t partition) const;

	//! The partition's collection, or null when none arrived, and from now on the partition takes no row: read it
	//! only once every producer answered.
	duckdb::shared_ptr<duckdb::ColumnDataCollection> Partition(const std::string &run, int64_t exchange,
	                                                          int64_t partition);

	//! Whether partition `partition` of `exchange` of `run` holds exactly what `senders` counts: from each sender
	//! listed, as many rows as its count, and none from a sender not listed. A sender that sent nothing counts as
	//! 0 rows, listed or not.
	bool Complete(const std::string &run, int64_t exchange, int64_t partition,
	              const std::vector<StageSender> &senders) const;

	//! Drops every partition of `run`, its registration and its principal, and keeps it closed (kClosedRunMs from
	//! `now`, or its registration's expiry when later); answers how many partitions it held.
	size_t Close(const std::string &run, int64_t now);

	//! Registers `run` until `expires` (ms since the epoch): each exchange of `exchanges` with the partitions
	//! this node owns and the nodes that send to it. Opening a run again adds its new exchanges and keeps the
	//! later expiry; an exchange opened again must name the same partitions and senders, and a closed run opens
	//! no more, else std::invalid_argument and nothing changes. A run whose registration expired is refused too,
	//! and that refusal does change the store: the run is dropped and kept closed, as Close does. Answers how many
	//! exchanges the run has open.
	size_t Open(const std::string &run, int64_t expires, const std::vector<ExchangeOpening> &exchanges, int64_t now);

	//! Why a stream from `sender` into `partition` of `exchange` of `run` is refused at `now`; empty when the
	//! run is open there, the sender registered, the partition owned and not yet read.
	std::string Refusal(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	                    int64_t now) const;

	//! Append from `sender`, once Refusal is empty under the same lock (a run closed or expired meanwhile takes
	//! nothing): throws std::invalid_argument with the refusal otherwise.
	void AppendOpen(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	                int64_t now, duckdb::ColumnDataCollection &rows);

	//! Drops every registered run whose expiry is at or before `now`, with its rows, keeping it closed, and forgets
	//! every closed run whose time passed; answers how many registered runs it dropped.
	size_t Expire(int64_t now);

	//! Whether `run` is registered and not expired at `now`.
	bool IsOpen(const std::string &run, int64_t now) const;

	//! Whether `run` is closed (Close or Expire, its time not yet forgotten).
	bool IsClosed(const std::string &run) const;

	//! Binds `run` to `principal` when nothing holds it; true when `principal` holds it now. A closed run binds
	//! nobody.
	bool Claim(const std::string &run, const Principal &principal);

	//! What the store holds for runs now, which qod_authz_stats() reports: a run counts while it is registered,
	//! claimed or holds rows (a closed run's id, kept only to refuse it, does not count), a partition while it
	//! holds a collection.
	struct Held {
		int64_t runs = 0;
		int64_t partitions = 0;
	};
	Held Holding() const;

	//! The buffer manager every collection of the store allocates from.
	duckdb::BufferManager &Buffers() const {
		return buffers_;
	}

private:
	using Key = std::tuple<std::string, int64_t, int64_t>;

	struct OpenRun {
		int64_t expires = 0;
		std::map<int64_t, ExchangeOpening> exchanges;
	};

	//! Allocator, under mutex_.
	duckdb::shared_ptr<duckdb::ColumnDataAllocator> AllocatorLocked(const Key &key);
	//! Why plain rows cannot go into `key` (a closed run, a partition read); empty when they can.
	std::string TakesNoRowsLocked(const Key &key) const;
	void AppendLocked(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	                  duckdb::ColumnDataCollection &rows);
	std::string RefusalLocked(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	                          int64_t now) const;
	size_t DropLocked(const std::string &run, int64_t closed_until);

	duckdb::BufferManager &buffers_;
	mutable std::mutex mutex_;
	std::map<Key, duckdb::shared_ptr<duckdb::ColumnDataCollection>> partitions_;
	std::map<std::pair<std::string, int64_t>, duckdb::vector<duckdb::LogicalType>> types_;
	//! Each partition's allocator while a collection built on it lives: its partition's collection, once an Append
	//! made one, holds it until Close.
	std::map<Key, duckdb::weak_ptr<duckdb::ColumnDataAllocator>> allocators_;
	//! The rows each partition holds from each sender.
	std::map<Key, std::map<std::string, int64_t>> senders_;
	std::map<std::string, OpenRun> runs_;
	//! The partitions a reader took.
	std::set<Key> read_;
	//! Each closed run, until when it stays closed.
	std::map<std::string, int64_t> closed_;
	//! Each run's principal.
	std::map<std::string, Principal> owners_;
};

} // namespace qod
