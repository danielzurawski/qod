#include "exchange_tokens.hpp"

#include "crypto.hpp"
#include "handle.hpp"
#include "json.hpp"
#include "json_writer.hpp"
#include "wire_text.hpp"

#include <set>
#include <stdexcept>

namespace qod {
namespace {

std::invalid_argument Bad(const std::string &what) {
	return std::invalid_argument("bad exchange token: " + what);
}

//! The payload of `text` once its MAC verifies under `key` with `domain` before the payload.
std::string VerifiedPayload(const std::string &text, const std::string &key, const std::string &domain) {
	if (text.size() > kMaxExchangeTokenBytes) {
		throw Bad("too large");
	}
	auto dot = text.find('.');
	if (dot == std::string::npos || text.find('.', dot + 1) != std::string::npos) {
		throw Bad("malformed");
	}
	auto mac_hex = text.substr(dot + 1);
	if (mac_hex.size() != 64 || !IsLowerHex(mac_hex)) {
		throw Bad("malformed MAC");
	}
	std::string payload;
	try {
		payload = FromBase64Url(text.substr(0, dot));
	} catch (std::invalid_argument &) {
		throw Bad("malformed payload");
	}
	auto expected = HmacSha256(key, domain + payload);
	if (!ConstantTimeEquals(FromHex(mac_hex), std::string(reinterpret_cast<const char *>(expected.data()), 32))) {
		throw Bad("MAC does not verify");
	}
	return payload;
}

std::string Signed(const JsonValue &payload, const std::string &key, const std::string &domain) {
	auto bytes = CanonicalJson(payload);
	return ToBase64Url(bytes) + "." + Hex(HmacSha256(key, domain + bytes));
}

JsonValue ParsedObject(const std::string &payload) {
	try {
		auto json = ParseJson(payload);
		if (json.kind != JsonValue::Kind::OBJECT) {
			throw Bad("not an object");
		}
		return json;
	} catch (std::invalid_argument &) {
		throw Bad("malformed payload");
	}
}

//! The checks every token shares: version, node, run and expiry.
void CheckCommon(const JsonValue &json, const std::string &node_id, int64_t now_ms, std::string &node,
                 std::string &run, int64_t &expires) {
	if (json.Get("v", JsonValue::Kind::INTEGER).integer != kExchangeTokenVersion) {
		throw Bad("version");
	}
	node = json.Get("node", JsonValue::Kind::STRING).string;
	if (node != node_id) {
		throw Bad("for another node");
	}
	run = json.Get("run", JsonValue::Kind::STRING).string;
	if (run.size() != 32 || !IsLowerHex(run)) {
		throw Bad("run");
	}
	expires = json.Get("expires", JsonValue::Kind::INTEGER).integer;
	if (expires <= now_ms) {
		throw Bad("expired");
	}
	if (expires - now_ms > kMaxExchangeLifetimeMs) {
		throw Bad("expires too far ahead");
	}
}

int64_t ExchangeId(const JsonValue &json) {
	auto exchange = json.Get("exchange", JsonValue::Kind::INTEGER).integer;
	if (exchange < 0 || exchange > kMaxStageExchangeId) {
		throw Bad("exchange");
	}
	return exchange;
}

std::vector<int64_t> Partitions(const JsonValue &json) {
	auto &items = json.Get("partitions", JsonValue::Kind::ARRAY).array;
	if (items.empty() || items.size() > kMaxExchangeTokenEntries) {
		throw Bad("partitions");
	}
	std::set<int64_t> seen;
	std::vector<int64_t> out;
	for (auto &item : items) {
		if (item.kind != JsonValue::Kind::INTEGER || item.integer < 0 || item.integer >= kMaxStagePartitions ||
		    !seen.insert(item.integer).second) {
			throw Bad("partitions");
		}
		out.push_back(item.integer);
	}
	return out;
}

JsonValue PartitionsJson(const std::vector<int64_t> &partitions) {
	std::vector<JsonValue> items;
	for (auto p : partitions) {
		items.push_back(JsonInt(p));
	}
	return JsonArray(items);
}

} // namespace

OpenDirective VerifyOpenDirective(const std::string &text, const std::string &node_key, const std::string &node_id,
                                  int64_t now_ms) {
	auto json = ParsedObject(VerifiedPayload(text, node_key, kOpenDomain));
	OpenDirective out;
	try {
		CheckCommon(json, node_id, now_ms, out.node, out.run, out.expires);
		auto &exchanges = json.Get("exchanges", JsonValue::Kind::ARRAY).array;
		if (exchanges.empty() || exchanges.size() > kMaxExchangeTokenEntries) {
			throw Bad("exchanges");
		}
		std::set<int64_t> seen;
		for (auto &item : exchanges) {
			ExchangeOpening opening;
			opening.exchange = ExchangeId(item);
			if (!seen.insert(opening.exchange).second) {
				throw Bad("exchanges");
			}
			opening.partitions = Partitions(item);
			auto &senders = item.Get("senders", JsonValue::Kind::ARRAY).array;
			if (senders.empty() || senders.size() > kMaxExchangeTokenEntries) {
				throw Bad("senders");
			}
			std::set<std::string> named;
			for (auto &sender : senders) {
				if (sender.kind != JsonValue::Kind::STRING || !IsExchangeNodeId(sender.string) ||
				    !named.insert(sender.string).second) {
					throw Bad("senders");
				}
				opening.senders.push_back(sender.string);
			}
			out.exchanges.push_back(std::move(opening));
		}
	} catch (std::invalid_argument &error) {
		std::string what = error.what();
		throw what.rfind("bad exchange token", 0) == 0 ? error : Bad("malformed payload");
	}
	return out;
}

ExchangeCredential VerifyExchangeCredential(const std::string &text, const std::string &node_key,
                                            const std::string &node_id, int64_t now_ms) {
	auto json = ParsedObject(VerifiedPayload(text, node_key, kCredentialDomain));
	ExchangeCredential out;
	try {
		CheckCommon(json, node_id, now_ms, out.node, out.run, out.expires);
		out.exchange = ExchangeId(json);
		out.partitions = Partitions(json);
		out.sender = json.Get("sender", JsonValue::Kind::STRING).string;
		if (!IsExchangeNodeId(out.sender)) {
			throw Bad("sender");
		}
	} catch (std::invalid_argument &error) {
		std::string what = error.what();
		throw what.rfind("bad exchange token", 0) == 0 ? error : Bad("malformed payload");
	}
	return out;
}

std::string SignOpenDirective(const OpenDirective &directive, const std::string &node_key) {
	std::vector<JsonValue> exchanges;
	for (auto &opening : directive.exchanges) {
		std::vector<JsonValue> senders;
		for (auto &sender : opening.senders) {
			senders.push_back(JsonString(sender));
		}
		exchanges.push_back(JsonObject({{"exchange", JsonInt(opening.exchange)},
		                                {"partitions", PartitionsJson(opening.partitions)},
		                                {"senders", JsonArray(senders)}}));
	}
	return Signed(JsonObject({{"exchanges", JsonArray(exchanges)},
	                          {"expires", JsonInt(directive.expires)},
	                          {"node", JsonString(directive.node)},
	                          {"run", JsonString(directive.run)},
	                          {"v", JsonInt(kExchangeTokenVersion)}}),
	              node_key, kOpenDomain);
}

std::string SignExchangeCredential(const ExchangeCredential &credential, const std::string &node_key) {
	return Signed(JsonObject({{"exchange", JsonInt(credential.exchange)},
	                          {"expires", JsonInt(credential.expires)},
	                          {"node", JsonString(credential.node)},
	                          {"partitions", PartitionsJson(credential.partitions)},
	                          {"run", JsonString(credential.run)},
	                          {"sender", JsonString(credential.sender)},
	                          {"v", JsonInt(kExchangeTokenVersion)}}),
	              node_key, kCredentialDomain);
}

} // namespace qod
