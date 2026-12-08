// How stage_sql_diff_test compares a query composed from its stages with the query alone, where SameRows is not the
// whole rule: a query whose ORDER BY leaves ties (SameDetermined) and a query that fails (SameError). Their own tests
// are stage_sql_compare_test's.
#pragma once

#include "stage_runs.hpp"

#include <cctype>
#include <cstddef>
#include <string>
#include <utility>
#include <vector>

namespace stage_test {

using Rows = std::vector<std::vector<std::string>>;

//! Two answers of a query whose ORDER BY, on the result columns `keys`, leaves ties, alike on what the query
//! determines: as many rows, the same keys row by row, and the same rows, as multisets, within each run of rows that
//! tie on every key. When the query alone answers as many rows as its LIMIT of `limit` rows allows (0: it has none),
//! the last run is left out of the multiset check, as the LIMIT may cut it anywhere among its tied rows. The runs are
//! the query alone's (`b`); cells compare as SameRows compares them.
inline bool SameDetermined(const Rows &a, const Rows &b, const std::vector<size_t> &keys,
                           const std::vector<std::string> &types, size_t limit) {
	if (a.size() != b.size()) {
		return false;
	}
	for (auto *rows : {&a, &b}) {
		for (auto &row : *rows) {
			if (row.size() != types.size()) {
				return false;
			}
		}
	}
	auto key_of = [&](const std::vector<std::string> &row) {
		std::vector<std::string> key;
		for (auto k : keys) {
			key.push_back(row[k]);
		}
		return key;
	};
	std::vector<std::string> key_types;
	for (auto k : keys) {
		key_types.push_back(types[k]);
	}
	for (size_t r = 0; r < a.size(); r++) {
		if (!SameRows({key_of(a[r])}, {key_of(b[r])}, true, key_types)) {
			return false;
		}
	}
	auto cut = limit != 0 && b.size() >= limit;
	size_t start = 0;
	for (size_t r = 1; r <= b.size(); r++) {
		if (r < b.size() && key_of(b[r]) == key_of(b[start])) {
			continue;
		}
		if (r == b.size() && cut) {
			break;
		}
		Rows run_a(a.begin() + static_cast<std::ptrdiff_t>(start), a.begin() + static_cast<std::ptrdiff_t>(r));
		Rows run_b(b.begin() + static_cast<std::ptrdiff_t>(start), b.begin() + static_cast<std::ptrdiff_t>(r));
		if (!SameRows(std::move(run_a), std::move(run_b), false, types)) {
			return false;
		}
		start = r;
	}
	return true;
}

//! `message` without DuckDB's excerpt of the statement that failed (QueryErrorContext::Format: the blanks before
//! `LINE <n>:`, at the start of the message or after a blank, that line, and the line of carets under it when there
//! is one), which quotes a stage task on one side and the query on the other. Nothing else is left out.
inline std::string WithoutExcerpt(const std::string &message) {
	std::string out;
	size_t at = 0;
	while (at < message.size()) {
		auto line = message.find("LINE ", at);
		if (line == std::string::npos) {
			out += message.substr(at);
			break;
		}
		auto digits = line + 5;
		auto colon = digits;
		while (colon < message.size() && std::isdigit(static_cast<unsigned char>(message[colon]))) {
			colon++;
		}
		auto opens = line == 0 || std::isspace(static_cast<unsigned char>(message[line - 1]));
		if (!opens || colon == digits || colon >= message.size() || message[colon] != ':') {
			out += message.substr(at, digits - at);
			at = digits;
			continue;
		}
		out += message.substr(at, line - at);
		while (!out.empty() && std::isspace(static_cast<unsigned char>(out.back()))) {
			out.pop_back();
		}
		auto end = message.find('\n', line);
		if (end == std::string::npos) {
			break;
		}
		at = end;
		auto next = end + 1;
		auto blanks = message.find_first_not_of(" \t", next);
		if (blanks != std::string::npos && message[blanks] == '^') {
			auto caret_end = message.find('\n', blanks);
			at = caret_end == std::string::npos ? message.size() : caret_end;
		}
	}
	return out;
}

//! Two errors alike: both sides failed, with the same message once DuckDB's excerpt of each statement is left out.
inline bool SameError(const std::string &a, const std::string &b) {
	return !a.empty() && !b.empty() && WithoutExcerpt(a) == WithoutExcerpt(b);
}

} // namespace stage_test
