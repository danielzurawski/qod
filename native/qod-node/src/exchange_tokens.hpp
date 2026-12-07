#pragma once

// The two signed texts of a distributed run's exchange (the distributed SELECT engine, plan 4), both minted
// by the manager under the RECEIVING node's key (NodeKeys: no other key is distributed), both
// `<base64url(payload)>.<hex HMAC-SHA256(receiving node's key, <domain> + payload bytes)>`, the payload a
// canonical JSON object:
//
//   the open directive (qod_exchange_open, domain "qod-exchange-open/v1\n"):
//     {"exchanges": [{"exchange": e, "partitions": [p...], "senders": ["<node id>"...]}...],
//      "expires": <ms since the epoch>, "node": "<receiving node id>", "run": "<32 lowercase hex>", "v": 1}
//   the sender credential (a stage directive's `sends[].to[].credential`, domain
//   "qod-exchange-credential/v1\n"):
//     {"exchange": e, "expires": <ms>, "node": "<receiving node id>", "partitions": [p...],
//      "run": "<32 lowercase hex>", "sender": "<sending node id>", "v": 1}
//
// The domain prefix keeps either text from verifying as the other, as a session handle (whose MAC covers the
// payload alone) or as anything else the node key signs.

#include <cstdint>
#include <string>
#include <vector>

namespace qod {

constexpr int64_t kExchangeTokenVersion = 1;
constexpr const char *kOpenDomain = "qod-exchange-open/v1\n";
constexpr const char *kCredentialDomain = "qod-exchange-credential/v1\n";
//! How far ahead of this node's clock an open directive or a credential may expire: the manager sets the
//! statement timeout, which a pool caps well below a day.
constexpr int64_t kMaxExchangeLifetimeMs = 24LL * 60 * 60 * 1000;
//! The longest signed text either takes, and the most entries of each list.
constexpr size_t kMaxExchangeTokenBytes = 1024 * 1024;
constexpr size_t kMaxExchangeTokenEntries = 256;
// A node id the exchange takes: IsExchangeNodeId (handle.hpp), which stage directives use on every build.

//! One exchange a node receives in a run: the partitions it owns and the nodes that send to it.
struct ExchangeOpening {
	int64_t exchange = 0;
	std::vector<int64_t> partitions;
	std::vector<std::string> senders;
	bool operator==(const ExchangeOpening &other) const {
		return exchange == other.exchange && partitions == other.partitions && senders == other.senders;
	}
};

//! What qod_exchange_open registers on the receiving node `node`.
struct OpenDirective {
	std::string node;
	std::string run;
	std::vector<ExchangeOpening> exchanges;
	int64_t expires = 0;
};

//! What a sender presents with each stream: the receiving node, the sender, the run's exchange and the
//! partitions it may send there.
struct ExchangeCredential {
	std::string node;
	std::string sender;
	std::string run;
	int64_t exchange = 0;
	std::vector<int64_t> partitions;
	int64_t expires = 0;
};

//! Verifies `text` under `node_key` for node `node_id` at `now_ms`: the MAC, the version, the node, the expiry
//! (after now, at most kMaxExchangeLifetimeMs ahead) and every member's shape. Throws std::invalid_argument
//! naming what failed, never quoting the text.
OpenDirective VerifyOpenDirective(const std::string &text, const std::string &node_key, const std::string &node_id,
                                  int64_t now_ms);
ExchangeCredential VerifyExchangeCredential(const std::string &text, const std::string &node_key,
                                            const std::string &node_id, int64_t now_ms);

//! The texts the manager mints (plan 5 writes the same bytes in Scala); the tests' mint.
std::string SignOpenDirective(const OpenDirective &directive, const std::string &node_key);
std::string SignExchangeCredential(const ExchangeCredential &credential, const std::string &node_key);

} // namespace qod
