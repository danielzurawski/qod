#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include "row_policies.hpp"
#include "column_policies.hpp"

namespace qod {

constexpr size_t kMaxHandlePayloadBytes = 2 * 1024 * 1024;
constexpr size_t kMaxEncodedHandleBytes = ((kMaxHandlePayloadBytes + 2) / 3) * 4 + 65;

//! Who a statement runs for, as the manager vouches for it in a handle.
struct Principal {
	std::string id;
	std::string name;
	//! Empty for a principal of no tenant (a superuser, the manager itself).
	std::string tenant;
	bool superuser = false;
	//! The manager's own statements: health probes, maintenance, merges, metadata reads.
	bool system = false;

	bool operator==(const Principal &other) const {
		return id == other.id && name == other.name && tenant == other.tenant && superuser == other.superuser &&
		       system == other.system;
	}
	bool operator!=(const Principal &other) const {
		return !(*this == other);
	}
};

//! A verified per-statement handle. The manager mints one for every statement it sends a node, as
//! `<base64url(payload)>.<hex HMAC-SHA256(node key, payload bytes)>`, the payload a JSON object:
//! {"v":6,"node":..,"replica":..,"principal":{"id","name","tenant","superuser","system"},
//!  "pool":..,"policyVersion":..,"ctx":..,"creds":..,"path":..,"readOnly":[..],"rowPolicies":[..],"columnPolicies":[..],"nonce":..,"exp":..},
//! every member required ("ctx", "creds" and "path" since node protocol 3, "readOnly" since 5). The MAC
//! covers the payload bytes as sent, so no canonical form has to agree between the two sides.
//! A node an exchange's rows go to (plan 4): its node id, its exchange address (host:port), the partitions it
//! owns and the credential the manager minted under its key for this sender.
struct StageTarget {
	std::string node;
	std::string address;
	std::vector<int64_t> partitions;
	std::string credential;
	bool operator==(const StageTarget &other) const {
		return node == other.node && address == other.address && partitions == other.partitions &&
		       credential == other.credential;
	}
};

//! One exchange a stage task feeds: its id in the run's stage graph, its partition count and, since plan 4,
//! the nodes its partitions go to (`to`; none: the rows stay in this node's store, plan 3's in-process
//! exchange).
struct StageSend {
	int64_t exchange = 0;
	int64_t partitions = 0;
	std::vector<StageTarget> targets;
	bool operator==(const StageSend &other) const {
		return exchange == other.exchange && partitions == other.partitions && targets == other.targets;
	}
};

//! A node that sends to a partition a stage task reads, and the rows its tasks said they sent there (plan 4).
struct StageSender {
	std::string node;
	int64_t rows = 0;
	bool operator==(const StageSender &other) const {
		return node == other.node && rows == other.rows;
	}
};

//! One partition a stage task reads, and the rows each sending node said it sent there: since plan 4 the reader
//! checks each sender's rows against its own count, where plan 3 checked their sum.
struct StageReceive {
	int64_t exchange = 0;
	int64_t partition = 0;
	std::vector<StageSender> senders;
	bool operator==(const StageReceive &other) const {
		return exchange == other.exchange && partition == other.partition && senders == other.senders;
	}
};

//! The clock every statement of a stage task runs under: the facts call's (plan facts v2 `clock`), so that
//! every task reads now() and its kin at one instant and casts and hashes under one TimeZone and Calendar.
//! `start` is microseconds since the epoch; an empty zone or calendar leaves the session's own.
struct StageClock {
	int64_t start = 0;
	std::string time_zone;
	std::string calendar;
	bool operator==(const StageClock &other) const {
		return start == other.start && time_zone == other.time_zone && calendar == other.calendar;
	}
};

//! How a stage task compresses the streams it sends (the directive's `compression`): Arrow IPC body compression with
//! LZ4 frame or ZSTD, or none.
enum class ExchangeCodec { LZ4, ZSTD, NONE };

//! The codec a directive names, or throws std::invalid_argument.
ExchangeCodec ExchangeCodecOf(const std::string &name);

//! What a stage task's handle admits (the distributed SELECT engine, plan 3): qod_exchange_send into each
//! exchange of `sends`, qod_input of each partition of `receives`, both of run `run` only, every statement
//! under `clock`, every send compressed with `codec`. The handle's `stage` member: {"clock": {"calendar": "<name>",
//! "start": <micros>, "timeZone": "<name>"}, "compression": "lz4"|"zstd"|"none", "run": "<32 lowercase hex>",
//! "sends": [{"exchange": e, "partitions": p}...],
//! "reads": [{"exchange": e, "partition": p, "senders": [{"node": "<id>", "rows": n}...]}...]}: each sender a
//! node that sends to the partition, named once, with the rows its tasks sent there; a node that sent none there
//! listed with 0 or left out (plan 4; plan 3 had one `rows` for all senders). A send may carry `to` (plan 4):
//! [{"node": "<id>", "address": "<host>:<port>", "partitions": [p...], "credential": "<credential>"}...], every
//! partition owned by one target, or by one or more when the exchange has one partition (a broadcast, a gather).
struct StageDirective {
	std::string run;
	StageClock clock;
	std::vector<StageSend> sends;
	std::vector<StageReceive> receives;
	ExchangeCodec codec = ExchangeCodec::LZ4;
	bool operator==(const StageDirective &other) const {
		return run == other.run && clock == other.clock && sends == other.sends && receives == other.receives &&
		       codec == other.codec;
	}
	bool operator!=(const StageDirective &other) const {
		return !(*this == other);
	}
};

//! Most exchanges a directive names on each side, and the highest exchange id it takes.
constexpr int64_t kMaxStageDirectiveEntries = 256;
constexpr int64_t kMaxStageExchangeId = 4095;
//! Most partitions of one exchange, and a stage's most tasks.
constexpr int64_t kMaxStagePartitions = 256;
//! The longest TimeZone or Calendar name a stage clock carries.
constexpr size_t kMaxStageClockName = 64;
//! The longest exchange address (host:port) and credential a stage target carries.
constexpr size_t kMaxStageAddress = 300;
constexpr size_t kMaxStageCredential = 64 * 1024;
//! The longest node id a stage directive or the exchange names (the manager's NodeCalls.MaxNodeIdLength).
constexpr size_t kMaxExchangeNodeId = 255;

//! True for a node id a stage directive or the exchange takes: 1 to kMaxExchangeNodeId characters of
//! [A-Za-z0-9._:-]. Here rather than in exchange_tokens.hpp: a build without the distributed engine (Windows)
//! reads stage directives too, and refuses them only once read.
bool IsExchangeNodeId(const std::string &id);

struct Handle {
	std::string node;
	//! The manager replica that minted it, which decides this statement's verdicts.
	std::string replica;
	//! tenant/tenantDb/pool.
	std::string pool;
	Principal principal;
	int64_t policy_version = 0;
	//! The session's authorization context digest, which verdicts are cached by: 64 lowercase hex
	//! digits, required (node protocol 3).
	std::string ctx;
	//! The digest of the principal's own S3 credentials (64 lowercase hex digits), empty when it has
	//! none; required, as a string, since node protocol 3. The node fetches the credentials when it
	//! differs from the one its connection secrets were made from (Task 7).
	std::string creds;
	//! The session default path the manager expects on the connection, `<catalog>.<schema>`: the
	//! target of the USE prelude the router sends before the pool's statements, empty when it sends
	//! none. Required, as a string, since node protocol 3 (CONTRACT Addendum 4 item 22).
	std::string path;
	//! What the manager sends this handle for (node protocol 12): "" for an ordinary statement, "facts" for
	//! the facts call of a distributed query, answered with the statement's plan facts v2 (plan_facts.hpp)
	//! instead of running it, "stage" for one task of a distributed run, which `stage` directs. Required; any
	//! other value refuses the handle, "plan" included (plan E's planning call, gone with node protocol 13).
	std::string task;
	//! A stage task's directive, exactly when `task` is "stage" (the member is absent or null otherwise).
	StageDirective stage;
	//! The handle's `v`, a version between kOldestHandleVersion and kHandleVersion: what a cached verdict is keyed
	//! by, since a node in that window serves managers of two releases, which decide differently.
	int64_t version = 0;
	//! The pool's read-only federated catalogs (decision 24): lowercased aliases of 1 to 128 characters
	//! of [a-z0-9_], sorted ascending, none repeated, empty for none. Every principal's write, DDL,
	//! ATTACH and DETACH into one is refused, the system's included. Required since node protocol 5.
	std::vector<std::string> read_only;
	std::vector<RowPolicy> row_policies;
	std::vector<ColumnPolicy> column_policies;
	std::string policy_bundle;
	std::string nonce;
	//! Epoch milliseconds.
	int64_t exp = 0;
};

//! The handle versions this node reads: `kOldestHandleVersion` to `kHandleVersion`. It refuses every other
//! version, the probe's handle included. A node never reads a version newer than its own, so an older node still
//! refuses a newer manager's handle (it would admit statements that manager refuses). A window below
//! `kHandleVersion` lets a node serve a manager of an older release, so that nodes can be upgraded before
//! managers. A verdict is cached under the handle's version, as one node then serves managers that decide
//! differently.
//! Version 1 is node protocol 2's (no enforcement in the
//! engine), version 2 is protocols 3 and 4's (no readOnly, so a superuser could write into a
//! read-only catalog there), version 3 is protocol 5's (a DuckLake read at an earlier snapshot described
//! under the name it had then, so another table's grant could cover it: review M1). Bumping it keeps
//! such a node unhealthy and never routed to on every backend. Bump it with the manager's
//! NodeHandles.Version whenever a node that ignores a new member, or describes differently, must not
//! serve.
//! Version 4 is protocol 6's: its nodes have no native row-policy enforcement. Version 5 requires
//! rowPolicies even when empty, and keeps an older node from silently serving native-RLS traffic.
//! Version 7 requires signed row-policy snapshots; version 8 adds native column policies. Version 9 is
//! protocol 11's: a node that reads version 8 neither refuses DuckLake's `filename` (each data file's
//! URL, the operator's bucket for a managed database) nor hides the files EXPLAIN ANALYZE lists.
//! Version 10 is protocol 12's: a required `task`, so a node that would run a planning call as an
//! ordinary statement (the whole query, on the coordinator) never serves. Version 11 is protocol 13's:
//! no planning call, no `__qod_split` catalog attached at start, and no catalog whose name starts with
//! `__qod_` named by any principal but the system one, so a node that still attaches that catalog, or
//! lets a superuser attach one, never serves. Version 12 is protocol 14's: a stage graph may hold range
//! exchanges and a stage directive names its compression, and a protocol 13 node refuses range exchanges,
//! ignores a directive's compression and answers no wire column, so such a node never serves. Version 13 is
//! protocol 15's: PRAGMA show_tables and show_tables_expanded are refused to every principal but a superuser
//! and the system one, and a bare word is never a table function's string argument, and a protocol 14 node
//! admits both (it lists every table name of the catalog to a tenant user, and loops on `summary(<bare word>)`),
//! so such a node never serves.
//! `kOldestHandleVersion` is set by hand at each bump, and defaults to `kHandleVersion`: no window. Lower it to the
//! version of the previous release only when that payload is read correctly and a member the new version requires,
//! absent from the old payload, is handled by an explicit branch on `handle.version`, never by a silent default; and
//! only when a handle of that version, read by this node, admits no more than a node of that release did. Otherwise
//! that release has no nodes-first upgrade.
constexpr int64_t kHandleVersion = 13;
constexpr int64_t kOldestHandleVersion = 12;

//! How far ahead of this node's clock a handle may expire: the manager mints them for 60 s, and the
//! rest tolerates a manager clock up to 4 minutes ahead of the node's. That is the one direction it
//! covers: a node clock ahead of the manager's by the 60 s lifetime or more refuses every handle as
//! expired. A handle valid longer than this is refused as valid too long.
constexpr int64_t kMaxHandleLifetimeMs = 5 * 60 * 1000;

//! Verifies `text` for this node (`node_key`: its 32-byte key; `node_id`: its id) at `now_ms` and
//! returns what it carries. Throws std::invalid_argument naming the first failed check: the format,
//! the MAC, the payload's shape, another node, expired, or valid too long.
Handle VerifyHandle(const std::string &text, const std::string &node_key, const std::string &node_id, int64_t now_ms);

//! The nonces of the handles already used, each kept until its handle expires: a handle installs a
//! principal once.
class NonceLedger {
public:
	//! False when `nonce` was used before and its handle has not expired; otherwise records it until
	//! `exp` and returns true.
	bool Consume(const std::string &nonce, int64_t exp, int64_t now_ms);
	//! True when `nonce` was used and its handle has not expired. Records nothing.
	bool Used(const std::string &nonce, int64_t now_ms);

private:
	//! Drops the nonces whose handles expired, at most every 10 s. Called with lock_ held.
	void Sweep(int64_t now_ms);

	std::mutex lock_;
	std::unordered_map<std::string, int64_t> used_;
	int64_t next_sweep_ms_ = 0;
};

} // namespace qod
