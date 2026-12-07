#include "exchange_node.hpp"

#include <algorithm>
#include <stdexcept>

namespace qod {

ExchangeNode::ExchangeNode(std::string node_id, std::string node_key, std::function<int64_t()> clock,
                           std::shared_ptr<ExchangeStore> store)
    : node_id_(std::move(node_id)), node_key_(std::move(node_key)), clock_(std::move(clock)),
      store_(std::move(store)) {
}

ExchangeNode::~ExchangeNode() {
	{
		std::lock_guard<std::mutex> lock(mutex_);
		stopping_ = true;
	}
	stop_.notify_all();
	if (sweeper_.joinable()) {
		sweeper_.join();
	}
}

ExchangeNode::Opened ExchangeNode::Open(const std::string &directive) {
	Opened opened;
	try {
		auto open = VerifyOpenDirective(directive, node_key_, node_id_, Now());
		opened.run = open.run;
		opened.exchanges = store_->Open(open.run, open.expires, open.exchanges, Now());
	} catch (std::invalid_argument &error) {
		throw std::invalid_argument(std::string(kOpenRefused) + ": " + error.what());
	}
	return opened;
}

size_t ExchangeNode::Close(const std::string &run) {
	return store_->Close(run, Now());
}

ExchangeCredential ExchangeNode::Admit(const std::string &credential, int64_t partition) const {
	ExchangeCredential verified;
	try {
		verified = VerifyExchangeCredential(credential, node_key_, node_id_, Now());
	} catch (std::invalid_argument &error) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": " + error.what());
	}
	if (std::find(verified.partitions.begin(), verified.partitions.end(), partition) == verified.partitions.end()) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": it does not name the partition");
	}
	auto refusal = store_->Refusal(verified.run, verified.exchange, partition, verified.sender, Now());
	if (!refusal.empty()) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": " + refusal);
	}
	return verified;
}

void ExchangeNode::Deliver(const ExchangeCredential &credential, int64_t partition,
                           duckdb::ColumnDataCollection &rows) {
	if (credential.expires <= Now()) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": expired");
	}
	store_->AppendOpen(credential.run, credential.exchange, partition, credential.sender, Now(), rows);
}

size_t ExchangeNode::Expire() {
	return store_->Expire(Now());
}

void ExchangeNode::StartExpiry(std::chrono::milliseconds period) {
	std::lock_guard<std::mutex> lock(mutex_);
	if (sweeper_.joinable()) {
		return;
	}
	sweeper_ = std::thread([this, period]() {
		std::unique_lock<std::mutex> lock(mutex_);
		while (!stop_.wait_for(lock, period, [this]() { return stopping_; })) {
			lock.unlock();
			Expire();
			lock.lock();
		}
	});
}

void ExchangeNode::SetTransport(std::shared_ptr<ExchangeTransport> transport) {
	std::lock_guard<std::mutex> lock(mutex_);
	transport_ = std::move(transport);
}

std::shared_ptr<ExchangeTransport> ExchangeNode::Transport() const {
	std::lock_guard<std::mutex> lock(mutex_);
	return transport_;
}

} // namespace qod
