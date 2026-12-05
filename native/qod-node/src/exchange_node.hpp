#pragma once

// A node's side of a distributed run's exchanges (the distributed SELECT engine, plan 4): the runs it
// receives for (qod_exchange_open, qod_exchange_close, expiry), the admission of each stream it receives
// (a sender credential minted under this node's key, for a partition of an open run), and the transport
// that carries what its tasks send to other nodes (Flight, on Linux and macOS builds with the exchange; none
// elsewhere, where a task may still deliver to its own node).

#include "exchange_store.hpp"
#include "exchange_tokens.hpp"
#include "handle.hpp"

#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

namespace qod {

//! The refusal prefixes: a credential the node does not admit, a directive it does not open.
constexpr const char *kCredentialRefused = "QoD: exchange credential refused";
constexpr const char *kOpenRefused = "QoD: exchange open refused";

//! Carries rows to another node.
class ExchangeTransport {
public:
	virtual ~ExchangeTransport() = default;
	//! Sends every row of `rows` into `partition` of the node at `address` (host:port) as one stream under
	//! `credential`, and returns once that node acknowledged all of them; throws duckdb::InterruptException when
	//! `context`'s statement is cancelled, std::runtime_error naming why otherwise (never the credential).
	//! `context` gives the client properties the rows are written with; `codec` compresses the stream's record
	//! batches. Returns the bytes the stream put on the wire (Arrow IPC bodies after compression).
	virtual int64_t Send(duckdb::ClientContext &context, const std::string &address, const std::string &credential,
	                     int64_t partition, duckdb::ColumnDataCollection &rows, ExchangeCodec codec) = 0;
};

class ExchangeNode {
public:
	ExchangeNode(std::string node_id, std::string node_key, std::function<int64_t()> clock,
	             std::shared_ptr<ExchangeStore> store);
	~ExchangeNode();
	ExchangeNode(const ExchangeNode &) = delete;
	ExchangeNode &operator=(const ExchangeNode &) = delete;

	const std::string &NodeId() const {
		return node_id_;
	}
	ExchangeStore &Store() const {
		return *store_;
	}
	int64_t Now() const {
		return clock_();
	}

	//! What an open registered: the run, and how many exchanges it has open on this node now.
	struct Opened {
		std::string run;
		size_t exchanges = 0;
	};

	//! qod_exchange_open: verifies `directive` under this node's key and registers its run. Throws
	//! std::invalid_argument starting kOpenRefused, naming the member or rule that failed.
	Opened Open(const std::string &directive);

	//! qod_exchange_close: drops `run` with every row it holds and keeps it closed (ExchangeStore::Close); answers
	//! how many partitions it held.
	size_t Close(const std::string &run);

	//! A stream's admission, before any row is read: `credential` verified under this node's key, naming
	//! `partition`, its run open here with its sender and the partition registered. Throws
	//! std::invalid_argument starting kCredentialRefused otherwise.
	ExchangeCredential Admit(const std::string &credential, int64_t partition) const;

	//! Appends an admitted stream's `rows` (moved) while its run is still open; throws std::invalid_argument
	//! otherwise and appends nothing.
	void Deliver(const ExchangeCredential &credential, int64_t partition, duckdb::ColumnDataCollection &rows);

	//! Drops every run whose expiry passed and keeps it closed (ExchangeStore::Expire); answers how many.
	size_t Expire();

	//! Calls Expire every `period` on a thread of its own, until this node is destroyed.
	void StartExpiry(std::chrono::milliseconds period);

	void SetTransport(std::shared_ptr<ExchangeTransport> transport);
	//! The transport to other nodes; null when this node cannot send to another (no Flight in this build, or
	//! not serving one).
	std::shared_ptr<ExchangeTransport> Transport() const;

private:
	std::string node_id_;
	std::string node_key_;
	std::function<int64_t()> clock_;
	std::shared_ptr<ExchangeStore> store_;
	mutable std::mutex mutex_;
	std::shared_ptr<ExchangeTransport> transport_;
	std::condition_variable stop_;
	bool stopping_ = false;
	std::thread sweeper_;
};

} // namespace qod
