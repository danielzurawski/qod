#include "handle.hpp"

#include "crypto.hpp"
#include "json.hpp"
#include "wire_text.hpp"

#include <cctype>
#include <iterator>
#include <set>
#include <stdexcept>

namespace qod {
namespace {

//! A read-only catalog alias as the manager writes it (FederatedAlias.fold of a valid alias): 1 to 128
//! characters of [a-z0-9_].
bool IsCatalogAlias(const std::string &alias) {
	if (alias.empty() || alias.size() > 128) {
		return false;
	}
	for (auto c : alias) {
		if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
			return false;
		}
	}
	return true;
}

//! True for `<host>:<port>`: a host name or IPv4 address of [A-Za-z0-9.-], or an IPv6 address in brackets, and
//! a port 1 to 65535.
bool IsExchangeAddress(const std::string &address) {
	auto colon = address.rfind(':');
	if (colon == std::string::npos || colon == 0 || address.size() > kMaxStageAddress) {
		return false;
	}
	auto host = address.substr(0, colon);
	auto port = address.substr(colon + 1);
	if (port.empty() || port.size() > 5 || port[0] == '0') {
		return false;
	}
	for (auto c : port) {
		if (c < '0' || c > '9') {
			return false;
		}
	}
	if (std::stol(port) > 65535) {
		return false;
	}
	if (host.front() == '[') {
		if (host.size() < 3 || host.back() != ']') {
			return false;
		}
		for (size_t i = 1; i + 1 < host.size(); i++) {
			auto c = host[i];
			if (!(std::isxdigit(static_cast<unsigned char>(c)) || c == ':' || c == '.')) {
				return false;
			}
		}
		return true;
	}
	for (auto c : host) {
		if (!(std::isalnum(static_cast<unsigned char>(c)) || c == '.' || c == '-')) {
			return false;
		}
	}
	return true;
}

//! A send's `to`: at most kMaxStageDirectiveEntries nodes, each named once, with an address, a credential and
//! partitions below `partitions`; every partition owned by exactly one node, or by one or more when the
//! exchange has a single partition.
std::vector<StageTarget> ReadStageTargets(const JsonValue &to, int64_t partitions) {
	auto bad = std::invalid_argument("bad stage directive: to");
	if (to.array.empty() || static_cast<int64_t>(to.array.size()) > kMaxStageDirectiveEntries) {
		throw bad;
	}
	std::vector<StageTarget> out;
	std::set<std::string> nodes;
	std::vector<int64_t> owners(static_cast<size_t>(partitions), 0);
	for (auto &item : to.array) {
		StageTarget target;
		target.node = item.Get("node", JsonValue::Kind::STRING).string;
		target.address = item.Get("address", JsonValue::Kind::STRING).string;
		target.credential = item.Get("credential", JsonValue::Kind::STRING).string;
		if (!IsExchangeNodeId(target.node) || !nodes.insert(target.node).second || !IsExchangeAddress(target.address) ||
		    target.credential.empty() || target.credential.size() > kMaxStageCredential) {
			throw bad;
		}
		auto &owned = item.Get("partitions", JsonValue::Kind::ARRAY).array;
		if (owned.empty()) {
			throw bad;
		}
		std::set<int64_t> seen;
		for (auto &partition : owned) {
			if (partition.kind != JsonValue::Kind::INTEGER || partition.integer < 0 ||
			    partition.integer >= partitions || !seen.insert(partition.integer).second) {
				throw bad;
			}
			owners[static_cast<size_t>(partition.integer)]++;
			target.partitions.push_back(partition.integer);
		}
		out.push_back(std::move(target));
	}
	for (auto count : owners) {
		if (count == 0 || (partitions > 1 && count > 1)) {
			throw bad;
		}
	}
	return out;
}

//! A read's `senders`: at most kMaxStageDirectiveEntries nodes, each named once, each with a count of at least 0.
std::vector<StageSender> ReadStageSenders(const JsonValue &senders) {
	auto bad = std::invalid_argument("bad stage directive: reads");
	if (static_cast<int64_t>(senders.array.size()) > kMaxStageDirectiveEntries) {
		throw bad;
	}
	std::vector<StageSender> out;
	std::set<std::string> nodes;
	for (auto &item : senders.array) {
		StageSender sender {item.Get("node", JsonValue::Kind::STRING).string,
		                    item.Get("rows", JsonValue::Kind::INTEGER).integer};
		if (!IsExchangeNodeId(sender.node) || !nodes.insert(sender.node).second || sender.rows < 0) {
			throw bad;
		}
		out.push_back(std::move(sender));
	}
	return out;
}

//! The `stage` member of a stage task's handle, checked: a run id of 32 lowercase hex digits, a known codec, at
//! least one exchange to feed or partition to read, each exchange fed once and each partition read once.
StageDirective ReadStageDirective(const JsonValue &stage) {
	auto bad = [](const std::string &why) {
		return std::invalid_argument("bad stage directive: " + why);
	};
	StageDirective out;
	out.run = stage.Get("run", JsonValue::Kind::STRING).string;
	if (out.run.size() != 32 || !IsLowerHex(out.run)) {
		throw bad("run");
	}
	auto &clock = stage.Get("clock", JsonValue::Kind::OBJECT);
	out.clock.start = clock.Get("start", JsonValue::Kind::INTEGER).integer;
	out.clock.time_zone = clock.Get("timeZone", JsonValue::Kind::STRING).string;
	out.clock.calendar = clock.Get("calendar", JsonValue::Kind::STRING).string;
	for (auto *name : {&out.clock.time_zone, &out.clock.calendar}) {
		auto plain = name->size() <= kMaxStageClockName;
		for (auto c : *name) {
			plain = plain && (std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '+' || c == '-' ||
			                  c == '/' || c == '.');
		}
		if (!plain) {
			throw bad("clock");
		}
	}
	try {
		out.codec = ExchangeCodecOf(stage.Get("compression", JsonValue::Kind::STRING).string);
	} catch (std::invalid_argument &) {
		throw bad("compression");
	}
	auto &sends = stage.Get("sends", JsonValue::Kind::ARRAY).array;
	auto &reads = stage.Get("reads", JsonValue::Kind::ARRAY).array;
	if (sends.empty() && reads.empty()) {
		throw bad("nothing to send or read");
	}
	if (static_cast<int64_t>(sends.size()) > kMaxStageDirectiveEntries ||
	    static_cast<int64_t>(reads.size()) > kMaxStageDirectiveEntries) {
		throw bad("too many exchanges");
	}
	std::set<int64_t> fed;
	for (auto &send : sends) {
		StageSend entry {send.Get("exchange", JsonValue::Kind::INTEGER).integer,
		                 send.Get("partitions", JsonValue::Kind::INTEGER).integer, {}};
		if (entry.exchange < 0 || entry.exchange > kMaxStageExchangeId || entry.partitions < 1 ||
		    entry.partitions > kMaxStagePartitions || !fed.insert(entry.exchange).second) {
			throw bad("sends");
		}
		if (auto to = send.GetOptional("to", JsonValue::Kind::ARRAY)) {
			entry.targets = ReadStageTargets(*to, entry.partitions);
		}
		out.sends.push_back(entry);
	}
	std::set<std::pair<int64_t, int64_t>> read;
	for (auto &receive : reads) {
		StageReceive entry {receive.Get("exchange", JsonValue::Kind::INTEGER).integer,
		                    receive.Get("partition", JsonValue::Kind::INTEGER).integer,
		                    ReadStageSenders(receive.Get("senders", JsonValue::Kind::ARRAY))};
		if (entry.exchange < 0 || entry.exchange > kMaxStageExchangeId || entry.partition < 0 ||
		    entry.partition >= kMaxStagePartitions || !read.insert({entry.exchange, entry.partition}).second) {
			throw bad("reads");
		}
		out.receives.push_back(entry);
	}
	return out;
}

} // namespace

ExchangeCodec ExchangeCodecOf(const std::string &name) {
	if (name == "lz4") {
		return ExchangeCodec::LZ4;
	}
	if (name == "zstd") {
		return ExchangeCodec::ZSTD;
	}
	if (name == "none") {
		return ExchangeCodec::NONE;
	}
	throw std::invalid_argument("unknown exchange codec");
}

bool IsExchangeNodeId(const std::string &id) {
	if (id.empty() || id.size() > kMaxExchangeNodeId) {
		return false;
	}
	for (auto c : id) {
		if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' ||
		      c == ':' || c == '-')) {
			return false;
		}
	}
	return true;
}


Handle VerifyHandle(const std::string &text, const std::string &node_key, const std::string &node_id, int64_t now_ms) {
	if (text.size() > kMaxEncodedHandleBytes) {
		throw std::invalid_argument("handle exceeds the payload byte budget");
	}
	auto dot = text.find('.');
	if (dot == std::string::npos || text.find('.', dot + 1) != std::string::npos) {
		throw std::invalid_argument("malformed handle");
	}
	auto mac_hex = text.substr(dot + 1);
	if (mac_hex.size() != 64 || !IsLowerHex(mac_hex)) {
		throw std::invalid_argument("malformed handle MAC");
	}
	std::string payload;
	try {
		payload = FromBase64Url(text.substr(0, dot));
	} catch (std::invalid_argument &) {
		throw std::invalid_argument("malformed handle payload");
	}
	if (payload.size() > kMaxHandlePayloadBytes) {
		throw std::invalid_argument("handle exceeds the payload byte budget");
	}
	auto expected = HmacSha256(node_key, payload);
	if (!ConstantTimeEquals(FromHex(mac_hex), std::string(reinterpret_cast<const char *>(expected.data()), 32))) {
		throw std::invalid_argument("handle MAC does not verify");
	}

	JsonValue json;
	Handle handle;
	try {
		json = ParseJson(payload);
		auto version = json.Get("v", JsonValue::Kind::INTEGER).integer;
		if (version < kOldestHandleVersion || version > kHandleVersion) {
			throw std::invalid_argument("unsupported handle version");
		}
		handle.version = version;
		handle.node = json.Get("node", JsonValue::Kind::STRING).string;
		handle.replica = json.Get("replica", JsonValue::Kind::STRING).string;
		handle.pool = json.Get("pool", JsonValue::Kind::STRING).string;
		handle.policy_version = json.Get("policyVersion", JsonValue::Kind::INTEGER).integer;
		handle.nonce = json.Get("nonce", JsonValue::Kind::STRING).string;
		handle.ctx = json.Get("ctx", JsonValue::Kind::STRING).string;
		handle.creds = json.Get("creds", JsonValue::Kind::STRING).string;
		handle.path = json.Get("path", JsonValue::Kind::STRING).string;
		handle.task = json.Get("task", JsonValue::Kind::STRING).string;
		if (handle.task != "" && handle.task != "facts" && handle.task != "stage") {
			throw std::invalid_argument("bad task");
		}
		auto stage = json.GetOptional("stage", JsonValue::Kind::OBJECT);
		if ((handle.task == "stage") != (stage != nullptr)) {
			throw std::invalid_argument("bad stage directive: a stage task carries one, any other task none");
		}
		if (stage) {
			handle.stage = ReadStageDirective(*stage);
		}
		for (auto &alias : json.Get("readOnly", JsonValue::Kind::ARRAY).array) {
			if (alias.kind != JsonValue::Kind::STRING) {
				throw std::invalid_argument("\"readOnly\" holds a value that is not a string");
			}
			handle.read_only.push_back(alias.string);
		}
		for (auto &p : json.Get("rowPolicies", JsonValue::Kind::ARRAY).array) {
			RowPolicy policy {
			    p.Get("id", JsonValue::Kind::STRING).string, p.Get("catalog", JsonValue::Kind::STRING).string,
			    p.Get("schema", JsonValue::Kind::STRING).string, p.Get("table", JsonValue::Kind::STRING).string,
			    p.Get("sql", JsonValue::Kind::STRING).string};
			if (policy.id.empty() || BlankPolicyScope(policy.catalog) || BlankPolicyScope(policy.schema) ||
			    BlankPolicyScope(policy.table) || policy.sql.empty() || policy.sql.size() > 65536) {
				throw std::invalid_argument("invalid row policy");
			}
			handle.row_policies.push_back(std::move(policy));
		}
		for (auto &p : json.Get("columnPolicies", JsonValue::Kind::ARRAY).array) {
			ColumnPolicy policy {
			    p.Get("id", JsonValue::Kind::STRING).string,     p.Get("catalog", JsonValue::Kind::STRING).string,
			    p.Get("schema", JsonValue::Kind::STRING).string, p.Get("table", JsonValue::Kind::STRING).string,
			    p.Get("column", JsonValue::Kind::STRING).string, p.Get("action", JsonValue::Kind::STRING).string,
			    p.Get("sql", JsonValue::Kind::STRING).string};
			if (policy.id.empty() || BlankPolicyScope(policy.catalog) || BlankPolicyScope(policy.schema) ||
			    BlankPolicyScope(policy.table) || BlankPolicyScope(policy.column) || policy.sql.size() > 4096 ||
			    (policy.action != "deny" && policy.action != "mask") ||
			    (policy.action == "mask" && policy.sql.empty()) || (policy.action == "deny" && !policy.sql.empty())) {
				throw std::invalid_argument("invalid column policy");
			}
			handle.column_policies.push_back(std::move(policy));
		}
		handle.policy_bundle = json.Get("policyBundle", JsonValue::Kind::STRING).string;
		if (!handle.policy_bundle.empty() &&
			(handle.policy_bundle.size() != 64 || !IsLowerHex(handle.policy_bundle) ||
			 (!handle.row_policies.empty() || !handle.column_policies.empty()))) {
			throw std::invalid_argument("invalid row policy bundle");
		}
		handle.exp = json.Get("exp", JsonValue::Kind::INTEGER).integer;
		auto &principal = json.Get("principal", JsonValue::Kind::OBJECT);
		handle.principal.id = principal.Get("id", JsonValue::Kind::STRING).string;
		handle.principal.name = principal.Get("name", JsonValue::Kind::STRING).string;
		auto tenant = principal.GetOptional("tenant", JsonValue::Kind::STRING);
		handle.principal.tenant = tenant ? tenant->string : "";
		handle.principal.superuser = principal.Get("superuser", JsonValue::Kind::BOOLEAN).boolean;
		handle.principal.system = principal.Get("system", JsonValue::Kind::BOOLEAN).boolean;
	} catch (std::invalid_argument &error) {
		throw std::invalid_argument(std::string("malformed handle: ") + error.what());
	}
	if (handle.policy_version < 0 || handle.nonce.size() != 32 || !IsLowerHex(handle.nonce) ||
	    handle.principal.id.empty()) {
		throw std::invalid_argument("malformed handle: bad policyVersion, nonce or principal id");
	}
	if (handle.ctx.size() != 64 || !IsLowerHex(handle.ctx)) {
		throw std::invalid_argument("malformed handle: bad ctx");
	}
	if (!handle.creds.empty() && (handle.creds.size() != 64 || !IsLowerHex(handle.creds))) {
		throw std::invalid_argument("malformed handle: bad creds");
	}
	for (size_t i = 0; i < handle.read_only.size(); i++) {
		// Sorted ascending and none repeated, as the manager writes them: one spelling per set.
		if (!IsCatalogAlias(handle.read_only[i]) || (i > 0 && !(handle.read_only[i - 1] < handle.read_only[i]))) {
			throw std::invalid_argument("malformed handle: bad readOnly");
		}
	}
	if (handle.node != node_id) {
		throw std::invalid_argument("handle is for another node");
	}
	if (handle.exp <= now_ms) {
		throw std::invalid_argument("handle expired");
	}
	if (handle.exp - now_ms > kMaxHandleLifetimeMs) {
		throw std::invalid_argument("handle is valid too long");
	}
	return handle;
}

void NonceLedger::Sweep(int64_t now_ms) {
	if (now_ms < next_sweep_ms_) {
		return;
	}
	for (auto it = used_.begin(); it != used_.end();) {
		it = it->second <= now_ms ? used_.erase(it) : std::next(it);
	}
	next_sweep_ms_ = now_ms + 10 * 1000;
}

bool NonceLedger::Consume(const std::string &nonce, int64_t exp, int64_t now_ms) {
	std::lock_guard<std::mutex> guard(lock_);
	Sweep(now_ms);
	auto found = used_.find(nonce);
	if (found != used_.end() && found->second > now_ms) {
		return false;
	}
	used_[nonce] = exp;
	return true;
}

bool NonceLedger::Used(const std::string &nonce, int64_t now_ms) {
	std::lock_guard<std::mutex> guard(lock_);
	Sweep(now_ms);
	auto found = used_.find(nonce);
	return found != used_.end() && found->second > now_ms;
}

} // namespace qod
