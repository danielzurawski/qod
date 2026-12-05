#pragma once

// The Flight exchange (the distributed SELECT engine, plan 4): built only with QOD_NODE_EXCHANGE (Linux and
// macOS), which links Arrow C++ with Flight. A node serves one DoPut endpoint on --exchange-port and sends to
// its peers' with one client per peer address.
//
// One stream carries one sender's rows of one partition:
//   headers: kExchangeCredentialHeader, the sender credential, and kExchangePartitionHeader, the partition
//     in decimal;
//   descriptor: FlightDescriptor::Command, canonical JSON {"partition": p, "v": 1};
//   messages: the rows as Arrow record batches (exchange_codec.hpp: DuckDB's lossless export, columns c0..),
//     then one message holding only app_metadata, canonical JSON {"rows": n}, the stream's row count;
//   answer: one PutResult whose app_metadata is {"rows": n} once the receiver appended all n rows.
// The receiver admits a stream from its headers, in a server middleware that runs when the call starts, before
// the handler and before any message is read: the credential, its partition and its run (ExchangeNode::Admit).
// A refusal there ends the call, so a peer without a valid credential gets no further than the stream's flow
// control window, kExchangeStreamWindowBytes of unread bytes, which a refused stream never reopens. The handler
// then reads the descriptor, which arrives with the first message, and refuses a stream whose descriptor names
// another partition than its headers, and validates each batch whole (lengths, offsets, buffers: Arrow's IPC reader
// and RecordBatch::ValidateFull) before DuckDB reads it, as DuckDB's Arrow scan trusts what it is handed. It refuses
// the stream at a malformed one: "a malformed batch: <the IPC reader's reason>" for a message the reader cannot
// decode, and "a malformed batch: its arrays do not match their declared layout" for a batch ValidateFull refuses,
// whose own reason can quote a cell. It appends the rows only when the count arrived and matches, in one step,
// while the run is still open and the partition unread: a stream cut short, refused or past its run's expiry
// appends nothing, and the consumer reading that partition gets exchange_incomplete (a consumer of a run closed or
// expired on its node is refused when it binds).
// Refusals travel as the stream's error status, "QoD: ..." text, never quoting the credential.
//
// A message is at most kMaxExchangeMessageBytes, the server's gRPC receive limit, which binds a sender the
// middleware admitted. A sender may compress its record batches (the directive's codec) and holds each record batch
// to the bound both on the wire and uncompressed: it splits a batch that would pass it into smaller ones and
// refuses a row that alone would, before writing it: the send fails (exchange_send_failed) and the receiver appends
// nothing of the stream. A dictionary message (an ENUM column's values) is bounded on the wire only. Residual:
// Arrow 26's Flight server gives a DoPut reader no IpcReadOptions or memory pool, so a crafted compressed body from
// a sender holding a valid credential can still declare a large uncompressed buffer, which the receiver allocates
// outside DuckDB's memory_limit; honest senders stay within the bound.

#include "exchange_node.hpp"

#include "duckdb.hpp"

#include <memory>
#include <string>

namespace qod {

//! The stream descriptor's version.
constexpr int64_t kExchangeStreamVersion = 1;

//! The largest Flight message an exchange server takes.
constexpr int64_t kMaxExchangeMessageBytes = 64 * 1024 * 1024;

//! The flow control window of every stream an exchange server takes, fixed: what a peer can send on a stream
//! before the middleware refused it.
constexpr int64_t kExchangeStreamWindowBytes = 4 * 1024 * 1024;

//! The call headers (gRPC metadata) a stream is admitted by.
constexpr const char *kExchangeCredentialHeader = "qod-exchange-credential";
constexpr const char *kExchangePartitionHeader = "qod-exchange-partition";

class ExchangeServer {
public:
	virtual ~ExchangeServer() = default;
	//! The port it listens on (the one asked, or the one the system chose for 0).
	virtual int Port() const = 0;
	//! Stops serving: takes no new stream, lets the streams in flight run for a grace of a few seconds, then has
	//! gRPC cancel them, so each ends with an error and appends nothing (a stalled sender cannot hold the node).
	virtual void Shutdown() = 0;
};

//! Serves `node`'s receiving side on `host`:`port` (0: any free port). Throws std::runtime_error when the
//! port cannot be bound.
std::unique_ptr<ExchangeServer> StartExchangeServer(duckdb::DatabaseInstance &db, std::shared_ptr<ExchangeNode> node,
                                                    const std::string &host, int port);

//! The transport to other nodes' exchange servers. A send ends at its credential's expiry (the run's) at the
//! latest, at least a few seconds after it starts, and as soon as its statement is cancelled or passes DuckDB's own
//! deadline, wherever its call blocks (writing into a full window or waiting for the answer): an interrupt then
//! throws duckdb::InterruptException. A cancel cannot reach the call's connect phase (the cancel watch starts once
//! DoPut returned): the deadline and gRPC's fail-fast connect bound that phase. Both sides keep their connections
//! alive with pings, so a peer that vanished fails its streams within a minute.
std::shared_ptr<ExchangeTransport> MakeFlightTransport();

} // namespace qod
