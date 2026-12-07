#include "exchange_store.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <stdexcept>

namespace qod {

using namespace duckdb;

ExchangeStore::ExchangeStore(DatabaseInstance &db) : buffers_(BufferManager::GetBufferManager(db)) {
}

std::string ExchangeStore::TakesNoRowsLocked(const Key &key) const {
	if (closed_.count(std::get<0>(key)) != 0) {
		return "the run is closed on this node";
	}
	if (read_.count(key) != 0) {
		return "the partition was already read";
	}
	return "";
}

shared_ptr<ColumnDataAllocator> ExchangeStore::Allocator(const std::string &run, int64_t exchange, int64_t partition) {
	std::lock_guard<std::mutex> lock(mutex_);
	Key key(run, exchange, partition);
	auto refusal = TakesNoRowsLocked(key);
	if (!refusal.empty()) {
		throw InvalidInputException(std::string(kExchangeIncomplete) + ": " + refusal);
	}
	return AllocatorLocked(key);
}

shared_ptr<ColumnDataAllocator> ExchangeStore::AllocatorLocked(const Key &key) {
	auto found = allocators_.find(key);
	if (found != allocators_.end()) {
		auto live = found->second.lock();
		if (live) {
			return live;
		}
	}
	auto allocator = make_shared_ptr<ColumnDataAllocator>(buffers_);
	// Set before any collection holds it: from here on it takes its lock for every block it adds or pins.
	allocator->MakeShared();
	if (found != allocators_.end()) {
		found->second = allocator;
	} else {
		allocators_.emplace(key, weak_ptr<ColumnDataAllocator>(allocator));
	}
	return allocator;
}

void ExchangeStore::Append(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
                           ColumnDataCollection &rows) {
	std::lock_guard<std::mutex> lock(mutex_);
	auto refusal = TakesNoRowsLocked(Key(run, exchange, partition));
	if (!refusal.empty()) {
		throw InvalidInputException(std::string(kExchangeIncomplete) + ": " + refusal);
	}
	AppendLocked(run, exchange, partition, sender, rows);
}

void ExchangeStore::AppendLocked(const std::string &run, int64_t exchange, int64_t partition,
                                 const std::string &sender, ColumnDataCollection &rows) {
	auto types = types_.find({run, exchange});
	if (types == types_.end()) {
		types_.emplace(std::make_pair(run, exchange), rows.Types());
	} else if (types->second != rows.Types()) {
		throw InvalidInputException(std::string(kExchangeIncomplete) +
		                            ": the rows sent to an exchange differ in their columns");
	}
	Key key(run, exchange, partition);
	auto target = partitions_.find(key);
	if (target == partitions_.end()) {
		// Made whole before it is stored: a throw leaves no entry behind.
		auto collection = make_shared_ptr<ColumnDataCollection>(AllocatorLocked(key), rows.Types());
		target = partitions_.emplace(key, std::move(collection)).first;
	}
	auto count = static_cast<int64_t>(rows.Count());
	target->second->Combine(rows);
	senders_[key][sender] += count;
}

int64_t ExchangeStore::Rows(const std::string &run, int64_t exchange, int64_t partition) const {
	std::lock_guard<std::mutex> lock(mutex_);
	auto found = partitions_.find(Key(run, exchange, partition));
	return found == partitions_.end() ? 0 : static_cast<int64_t>(found->second->Count());
}

shared_ptr<ColumnDataCollection> ExchangeStore::Partition(const std::string &run, int64_t exchange,
                                                          int64_t partition) {
	std::lock_guard<std::mutex> lock(mutex_);
	Key key(run, exchange, partition);
	if (closed_.count(run) == 0) {
		read_.insert(key);
	}
	auto found = partitions_.find(key);
	return found == partitions_.end() ? nullptr : found->second;
}

bool ExchangeStore::Complete(const std::string &run, int64_t exchange, int64_t partition,
                             const std::vector<StageSender> &senders) const {
	std::lock_guard<std::mutex> lock(mutex_);
	std::map<std::string, int64_t> held;
	auto found = senders_.find(Key(run, exchange, partition));
	if (found != senders_.end()) {
		held = found->second;
	}
	for (auto &sender : senders) {
		auto rows = held.find(sender.node);
		if ((rows == held.end() ? 0 : rows->second) != sender.rows) {
			return false;
		}
		if (rows != held.end()) {
			held.erase(rows);
		}
	}
	for (auto &unlisted : held) {
		if (unlisted.second != 0) {
			return false;
		}
	}
	return true;
}

size_t ExchangeStore::DropLocked(const std::string &run, int64_t closed_until) {
	size_t dropped = 0;
	for (auto it = partitions_.lower_bound(Key(run, INT64_MIN, INT64_MIN));
	     it != partitions_.end() && std::get<0>(it->first) == run;) {
		it = partitions_.erase(it);
		dropped++;
	}
	for (auto it = types_.lower_bound({run, INT64_MIN}); it != types_.end() && it->first.first == run;) {
		it = types_.erase(it);
	}
	for (auto it = allocators_.lower_bound(Key(run, INT64_MIN, INT64_MIN));
	     it != allocators_.end() && std::get<0>(it->first) == run;) {
		it = allocators_.erase(it);
	}
	for (auto it = senders_.lower_bound(Key(run, INT64_MIN, INT64_MIN));
	     it != senders_.end() && std::get<0>(it->first) == run;) {
		it = senders_.erase(it);
	}
	for (auto it = read_.lower_bound(Key(run, INT64_MIN, INT64_MIN)); it != read_.end() && std::get<0>(*it) == run;) {
		it = read_.erase(it);
	}
	auto registered = runs_.find(run);
	if (registered != runs_.end()) {
		closed_until = std::max(closed_until, registered->second.expires);
		runs_.erase(registered);
	}
	owners_.erase(run);
	auto &until = closed_[run];
	until = std::max(until, closed_until);
	return dropped;
}

size_t ExchangeStore::Close(const std::string &run, int64_t now) {
	std::lock_guard<std::mutex> lock(mutex_);
	return DropLocked(run, now + kClosedRunMs);
}

size_t ExchangeStore::Open(const std::string &run, int64_t expires, const std::vector<ExchangeOpening> &exchanges,
                           int64_t now) {
	std::lock_guard<std::mutex> lock(mutex_);
	if (closed_.count(run) != 0) {
		throw std::invalid_argument("QoD: this run was closed on this node; every attempt runs under a run id of its "
		                            "own");
	}
	auto found = runs_.find(run);
	if (found != runs_.end() && found->second.expires <= now) {
		DropLocked(run, now + kClosedRunMs);
		throw std::invalid_argument("QoD: this run expired on this node; every attempt runs under a run id of its "
		                            "own");
	}
	if (found != runs_.end()) {
		for (auto &opening : exchanges) {
			auto held = found->second.exchanges.find(opening.exchange);
			if (held != found->second.exchanges.end() && !(held->second == opening)) {
				throw std::invalid_argument("QoD: exchange " + std::to_string(opening.exchange) +
				                            " of this run is open with other partitions or senders");
			}
		}
	}
	auto &entry = runs_[run];
	entry.expires = std::max(entry.expires, expires);
	for (auto &opening : exchanges) {
		entry.exchanges.emplace(opening.exchange, opening);
	}
	return entry.exchanges.size();
}

std::string ExchangeStore::RefusalLocked(const std::string &run, int64_t exchange, int64_t partition,
                                         const std::string &sender, int64_t now) const {
	auto found = runs_.find(run);
	if (found == runs_.end() || found->second.expires <= now) {
		return "the run is not open on this node";
	}
	auto opening = found->second.exchanges.find(exchange);
	if (opening == found->second.exchanges.end()) {
		return "the exchange is not open on this node";
	}
	auto &senders = opening->second.senders;
	if (std::find(senders.begin(), senders.end(), sender) == senders.end()) {
		return "the sender is not one this exchange expects";
	}
	auto &partitions = opening->second.partitions;
	if (std::find(partitions.begin(), partitions.end(), partition) == partitions.end()) {
		return "the partition is not one this node owns";
	}
	if (read_.count(Key(run, exchange, partition)) != 0) {
		return "the partition was already read";
	}
	return "";
}

std::string ExchangeStore::Refusal(const std::string &run, int64_t exchange, int64_t partition,
                                   const std::string &sender, int64_t now) const {
	std::lock_guard<std::mutex> lock(mutex_);
	return RefusalLocked(run, exchange, partition, sender, now);
}

void ExchangeStore::AppendOpen(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
                               int64_t now, ColumnDataCollection &rows) {
	std::lock_guard<std::mutex> lock(mutex_);
	auto refusal = RefusalLocked(run, exchange, partition, sender, now);
	if (!refusal.empty()) {
		throw std::invalid_argument("QoD: exchange stream refused: " + refusal);
	}
	try {
		AppendLocked(run, exchange, partition, sender, rows);
	} catch (InvalidInputException &error) {
		throw std::invalid_argument(ErrorData(error).RawMessage());
	}
}

size_t ExchangeStore::Expire(int64_t now) {
	std::lock_guard<std::mutex> lock(mutex_);
	std::vector<std::string> expired;
	for (auto &run : runs_) {
		if (run.second.expires <= now) {
			expired.push_back(run.first);
		}
	}
	for (auto &run : expired) {
		DropLocked(run, now + kClosedRunMs);
	}
	for (auto it = closed_.begin(); it != closed_.end();) {
		it = it->second <= now ? closed_.erase(it) : std::next(it);
	}
	return expired.size();
}

bool ExchangeStore::IsOpen(const std::string &run, int64_t now) const {
	std::lock_guard<std::mutex> lock(mutex_);
	auto found = runs_.find(run);
	return found != runs_.end() && found->second.expires > now;
}

bool ExchangeStore::IsClosed(const std::string &run) const {
	std::lock_guard<std::mutex> lock(mutex_);
	return closed_.count(run) != 0;
}

ExchangeStore::Held ExchangeStore::Holding() const {
	std::lock_guard<std::mutex> lock(mutex_);
	std::set<std::string> runs;
	for (auto &run : runs_) {
		runs.insert(run.first);
	}
	for (auto &owner : owners_) {
		runs.insert(owner.first);
	}
	for (auto &partition : partitions_) {
		runs.insert(std::get<0>(partition.first));
	}
	for (auto &sent : senders_) {
		runs.insert(std::get<0>(sent.first));
	}
	Held held;
	held.runs = static_cast<int64_t>(runs.size());
	held.partitions = static_cast<int64_t>(partitions_.size());
	return held;
}

bool ExchangeStore::Claim(const std::string &run, const Principal &principal) {
	std::lock_guard<std::mutex> lock(mutex_);
	if (closed_.count(run) != 0) {
		return false;
	}
	auto held = owners_.emplace(run, principal).first;
	return held->second == principal;
}

} // namespace qod
