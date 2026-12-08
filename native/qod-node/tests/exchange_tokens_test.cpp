// The exchange's two signed texts (exchange_tokens.hpp): the open directive and the sender credential. The
// golden file pins both byte for byte for the manager's mint (plan 5 replays it in Scala); every refusal names
// the rule that failed and never quotes the text; the domain prefix keeps either text, and a session handle,
// from verifying as another.

#include "crypto.hpp"
#include "exchange_tokens.hpp"

#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

namespace {

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

const int64_t kNow = 1761200000000;
const std::string kNodeId = "quack--acme--db--bi--1";
const std::string kRun = "00112233445566778899aabbccddeeff";

std::string Key() {
	return qod::FromHex("bafdaeb38095c6be835ce8d4b771938bc7fe634c2f4a6e5ca0ea80a617340c70");
}

qod::OpenDirective Directive() {
	qod::OpenDirective open;
	open.node = kNodeId;
	open.run = kRun;
	open.expires = kNow + 300000;
	open.exchanges = {{3, {0, 2}, {"quack--acme--db--bi--1", "quack--acme--db--bi--2"}},
	                  {5, {0}, {"quack--acme--db--bi--3"}}};
	return open;
}

qod::ExchangeCredential Credential() {
	qod::ExchangeCredential credential;
	credential.node = kNodeId;
	credential.sender = "quack--acme--db--bi--2";
	credential.run = kRun;
	credential.exchange = 3;
	credential.partitions = {0, 2};
	credential.expires = kNow + 300000;
	return credential;
}

//! `payload` signed under `key` with `domain`, as the mint signs a canonical payload.
std::string SignRaw(const std::string &payload, const std::string &key, const std::string &domain) {
	return qod::ToBase64Url(payload) + "." + qod::Hex(qod::HmacSha256(key, domain + payload));
}

template <class F>
void ExpectBad(F verify, const std::string &needle, const std::string &what) {
	try {
		verify();
		std::cerr << "FAIL: " << what << ": verified" << std::endl;
		failures++;
	} catch (std::invalid_argument &error) {
		std::string text = error.what();
		if (text != "bad exchange token: " + needle) {
			std::cerr << "FAIL: " << what << ": expected \"bad exchange token: " << needle << "\", got \"" << text
			          << "\"" << std::endl;
			failures++;
		}
	}
}

void ExpectOpenBad(const std::string &payload, const std::string &needle, const std::string &what) {
	ExpectBad([&]() { qod::VerifyOpenDirective(SignRaw(payload, Key(), qod::kOpenDomain), Key(), kNodeId, kNow); },
	          needle, what);
}

void ExpectCredentialBad(const std::string &payload, const std::string &needle, const std::string &what) {
	ExpectBad([&]() {
		qod::VerifyExchangeCredential(SignRaw(payload, Key(), qod::kCredentialDomain), Key(), kNodeId, kNow);
	},
	          needle, what);
}

std::map<std::string, std::string> ReadGolden(const std::string &path) {
	std::map<std::string, std::string> out;
	std::ifstream in(path);
	std::string line;
	while (std::getline(in, line)) {
		if (line.empty() || line[0] == '#') {
			continue;
		}
		auto eq = line.find('=');
		out[line.substr(0, eq)] = line.substr(eq + 1);
	}
	return out;
}

} // namespace

int main(int argc, char **argv) {
	auto open_text = qod::SignOpenDirective(Directive(), Key());
	auto credential_text = qod::SignExchangeCredential(Credential(), Key());
	if (argc < 2) {
		std::cerr << "FAIL: no golden file: run exchange_tokens_test with tests/golden/exchange-tokens-v1.txt"
		          << std::endl;
		return 1;
	}
	auto golden = ReadGolden(argv[1]);
	if (golden.count("open") == 0 || golden.count("credential") == 0) {
		std::cerr << "FAIL: the golden file lacks its texts; these are this build's:\nopen=" << open_text
		          << "\ncredential=" << credential_text << std::endl;
		return 1;
	}
	auto key = Key();
	auto key_hex = qod::Hex(reinterpret_cast<const uint8_t *>(key.data()), key.size());
	Expect(golden["key"] == key_hex && golden["node"] == kNodeId && golden["now"] == std::to_string(kNow),
	       "the golden file's inputs are the test's");
	Expect(open_text == golden["open"], "the open directive is the golden one, byte for byte");
	Expect(credential_text == golden["credential"], "the credential is the golden one, byte for byte");
	auto dot = open_text.find('.');
	Expect(qod::FromBase64Url(open_text.substr(0, dot)) == golden["open.payload"], "the open directive's payload");
	dot = credential_text.find('.');
	Expect(qod::FromBase64Url(credential_text.substr(0, dot)) == golden["credential.payload"],
	       "the credential's payload");

	// Both verify back into what was signed.
	auto open = qod::VerifyOpenDirective(open_text, Key(), kNodeId, kNow);
	Expect(open.node == kNodeId && open.run == kRun && open.expires == kNow + 300000 && open.exchanges.size() == 2 &&
	           open.exchanges[0] == Directive().exchanges[0] && open.exchanges[1] == Directive().exchanges[1],
	       "an open directive reads back");
	auto credential = qod::VerifyExchangeCredential(credential_text, Key(), kNodeId, kNow);
	Expect(credential.sender == "quack--acme--db--bi--2" && credential.exchange == 3 &&
	           credential.partitions == std::vector<int64_t>({0, 2}) && credential.run == kRun,
	       "a credential reads back");

	// The signature, the node and the clock.
	auto other_key = std::string(32, '\x07');
	ExpectBad([&]() { qod::VerifyOpenDirective(open_text, other_key, kNodeId, kNow); }, "MAC does not verify",
	          "another node's key");
	ExpectBad([&]() { qod::VerifyExchangeCredential(credential_text, Key(), "quack--acme--db--bi--9", kNow); },
	          "for another node", "a credential for another node");
	ExpectBad([&]() { qod::VerifyExchangeCredential(credential_text, Key(), kNodeId, kNow + 300000); }, "expired",
	          "a credential at its expiry");
	ExpectBad([&]() { qod::VerifyOpenDirective(open_text, Key(), kNodeId, kNow + 400000); }, "expired",
	          "a directive past its expiry");
	auto far = Credential();
	far.expires = kNow + qod::kMaxExchangeLifetimeMs + 1;
	ExpectBad([&]() { qod::VerifyExchangeCredential(qod::SignExchangeCredential(far, Key()), Key(), kNodeId, kNow); },
	          "expires too far ahead", "a credential living past a day");
	auto tampered = credential_text;
	tampered[3] = tampered[3] == 'A' ? 'B' : 'A';
	ExpectBad([&]() { qod::VerifyExchangeCredential(tampered, Key(), kNodeId, kNow); }, "MAC does not verify",
	          "a payload changed after signing");
	auto upper = credential_text;
	auto mac_at = upper.find('.') + 1;
	for (auto i = mac_at; i < upper.size(); i++) {
		upper[i] = static_cast<char>(std::toupper(upper[i]));
	}
	ExpectBad([&]() { qod::VerifyExchangeCredential(upper, Key(), kNodeId, kNow); }, "malformed MAC",
	          "an uppercase MAC");
	ExpectBad([&]() { qod::VerifyExchangeCredential("abc", Key(), kNodeId, kNow); }, "malformed", "no MAC");
	ExpectBad([&]() { qod::VerifyExchangeCredential(credential_text + ".x", Key(), kNodeId, kNow); }, "malformed",
	          "two dots");
	ExpectBad([&]() { qod::VerifyExchangeCredential(std::string(qod::kMaxExchangeTokenBytes + 1, 'a'), Key(), kNodeId,
	                                                kNow); },
	          "too large", "a text past the limit");

	// Domain separation: neither text verifies as the other, nor as a session handle signs (no domain).
	ExpectBad([&]() { qod::VerifyOpenDirective(credential_text, Key(), kNodeId, kNow); }, "MAC does not verify",
	          "a credential as an open directive");
	ExpectBad([&]() { qod::VerifyExchangeCredential(open_text, Key(), kNodeId, kNow); }, "MAC does not verify",
	          "an open directive as a credential");
	auto payload = golden["credential.payload"];
	auto as_handle = qod::ToBase64Url(payload) + "." + qod::Hex(qod::HmacSha256(Key(), payload));
	ExpectBad([&]() { qod::VerifyExchangeCredential(as_handle, Key(), kNodeId, kNow); }, "MAC does not verify",
	          "a payload signed as a session handle signs");

	// Every member's shape.
	auto credential_with = [](const std::string &members) {
		return "{\"exchange\":3,\"expires\":" + std::to_string(kNow + 1000) + ",\"node\":\"" + kNodeId + "\"," +
		       members + "}";
	};
	ExpectCredentialBad(credential_with("\"partitions\":[0],\"run\":\"" + kRun + "\",\"sender\":\"n-2\",\"v\":2"),
	                    "version", "another version");
	ExpectCredentialBad(credential_with("\"partitions\":[0],\"run\":\"00112233445566778899AABBCCDDEEFF\","
	                                    "\"sender\":\"n-2\",\"v\":1"),
	                    "run", "an uppercase run id");
	ExpectCredentialBad(credential_with("\"partitions\":[],\"run\":\"" + kRun + "\",\"sender\":\"n-2\",\"v\":1"),
	                    "partitions", "no partition");
	ExpectCredentialBad(credential_with("\"partitions\":[1,1],\"run\":\"" + kRun + "\",\"sender\":\"n-2\",\"v\":1"),
	                    "partitions", "a partition twice");
	ExpectCredentialBad(credential_with("\"partitions\":[256],\"run\":\"" + kRun + "\",\"sender\":\"n-2\",\"v\":1"),
	                    "partitions", "a partition past the limit");
	ExpectCredentialBad(credential_with("\"partitions\":[0],\"run\":\"" + kRun + "\",\"sender\":\"n 2\",\"v\":1"),
	                    "sender", "a sender that is no node id");
	ExpectCredentialBad(credential_with("\"partitions\":[0],\"sender\":\"n-2\",\"v\":1"), "malformed payload",
	                    "no run");
	ExpectCredentialBad("[1,2]", "malformed payload", "not an object");
	auto open_with = [](const std::string &exchanges) {
		return "{\"exchanges\":" + exchanges + ",\"expires\":" + std::to_string(kNow + 1000) + ",\"node\":\"" +
		       kNodeId + "\",\"run\":\"" + kRun + "\",\"v\":1}";
	};
	ExpectOpenBad(open_with("[]"), "exchanges", "no exchange");
	ExpectOpenBad(open_with("[{\"exchange\":4096,\"partitions\":[0],\"senders\":[\"n-1\"]}]"), "exchange",
	              "an exchange id past the limit");
	ExpectOpenBad(open_with("[{\"exchange\":1,\"partitions\":[0],\"senders\":[\"n-1\"]},"
	                        "{\"exchange\":1,\"partitions\":[1],\"senders\":[\"n-1\"]}]"),
	              "exchanges", "an exchange twice");
	ExpectOpenBad(open_with("[{\"exchange\":1,\"partitions\":[0],\"senders\":[]}]"), "senders", "no sender");
	ExpectOpenBad(open_with("[{\"exchange\":1,\"partitions\":[0],\"senders\":[\"n-1\",\"n-1\"]}]"), "senders",
	              "a sender twice");

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "exchange_tokens: all passed" << std::endl;
	return 0;
}
