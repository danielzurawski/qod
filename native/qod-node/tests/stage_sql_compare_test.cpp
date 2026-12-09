// Tests for how stage_sql_diff_test compares a composed query with the query alone where SameRows is not the whole
// rule (stage_diff.hpp): an answer that fails on both sides is the same error once DuckDB's excerpt of each
// statement is left out, and only then; a query whose ORDER BY leaves ties is compared on what it determines, the
// last run of tied rows left out only when its LIMIT cuts it. The errors are DuckDB's own. Built with
// -DQOD_NODE_TESTS=ON, run by CTest.

#include "stage_diff.hpp"

#include "duckdb.hpp"

#include <iostream>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

//! The error `sql` fails with on `con`, or a failure of the test when it answers.
std::string ErrorOf(duckdb::Connection &con, const std::string &sql) {
	auto answer = Run(con, sql);
	Expect(!answer.error.empty(), sql + ": fails");
	return answer.error;
}

void ErrorCases() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);

	// One binder error from two texts: the excerpts differ (another line, another column), the messages do not.
	auto first = ErrorOf(con, "SELECT nope FROM range(3)");
	auto second = ErrorOf(con, "SELECT 1 AS a,\n nope FROM range(3)");
	Expect(first != second, "the two texts' errors differ by their excerpts:\n" + first + "\n" + second);
	Expect(SameError(first, second), "one binder error from two texts is the same error:\n" + WithoutExcerpt(first) +
	                                     "\n" + WithoutExcerpt(second));
	auto bare = WithoutExcerpt(first);
	Expect(bare.find("Binder Error: Referenced column \"nope\" not found") == 0,
	       "the message is left, from its start: " + bare);
	Expect(bare.find("LINE") == std::string::npos && bare.find("SELECT") == std::string::npos &&
	           bare.find('^') == std::string::npos,
	       "neither the excerpt nor its carets are left: " + bare);
	Expect(bare.back() != '\n' && bare.back() != ' ', "no blank is left before the excerpt: [" + bare + "]");

	// Another column is another error.
	auto other = ErrorOf(con, "SELECT other FROM range(3)");
	Expect(!SameError(first, other), "two binder errors naming two columns are two errors:\n" + first + "\n" + other);

	// A conversion error while running: the same failure from two texts is one error, another value another.
	auto cast = ErrorOf(con, "SELECT CAST('x' || range AS INTEGER) FROM range(3)");
	auto cast_again = ErrorOf(con, "SELECT 2 AS b, CAST('x' || range AS INTEGER) FROM range(3)");
	auto cast_other = ErrorOf(con, "SELECT CAST('y' || range AS INTEGER) FROM range(3)");
	Expect(SameError(cast, cast_again), "one conversion error from two texts is the same error:\n" + cast + "\n" +
	                                        cast_again);
	Expect(!SameError(cast, cast_other), "two conversion errors of two values are two errors:\n" + cast + "\n" +
	                                         cast_other);

	// Only DuckDB's excerpt goes, wherever it is; everything else is left, `LINE` that opens none included.
	Expect(WithoutExcerpt("Conversion Error: x\nmore") == "Conversion Error: x\nmore", "a message with no excerpt");
	Expect(WithoutExcerpt("A\n\nLINE 3: SELECT 1\n        ^\nB") == "A\nB", "an excerpt between two lines");
	Expect(WithoutExcerpt("A\nLINE 1: x\nB") == "A\nB", "an excerpt with no carets under it");
	Expect(WithoutExcerpt("A\n\nLINE 12: SELECT 1\n   ^^") == "A", "an excerpt at the end");
	for (auto kept : {"PIPELINE 1: x", "a LINE b", "LINE 1 no colon", "LINE x: y", "aLINE 1: x"}) {
		Expect(WithoutExcerpt(kept) == kept, std::string("no excerpt in: ") + kept);
	}

	// Both sides must fail.
	Expect(!SameError("", first), "a query that fails is not the same as stages that answer");
	Expect(!SameError(first, ""), "stages that fail are not the same as a query that answers");
	Expect(!SameError("", ""), "two answers are no error");
}

void DeterminedCases() {
	std::vector<std::string> types = {"INTEGER", "VARCHAR"};
	std::vector<size_t> key = {0};
	// The query alone: two runs of rows tied on column 0.
	Rows alone = {{"1", "a"}, {"1", "b"}, {"2", "c"}, {"2", "d"}};
	// The query's LIMIT: none (0), one it answers fewer rows than (5), and one it answers all the rows of (4), which
	// may cut its last run.
	auto same = [&](const Rows &staged, size_t limit) { return SameDetermined(staged, alone, key, types, limit); };
	for (size_t limit : {0, 5, 4}) {
		auto under = " (LIMIT " + std::to_string(limit) + ")";
		auto cut = limit == 4;
		Expect(same(alone, limit), "the same rows" + under);
		Expect(same({{"1", "b"}, {"1", "a"}, {"2", "c"}, {"2", "d"}}, limit), "a run's rows in another order" + under);
		Expect(same({{"1", "a"}, {"1", "b"}, {"2", "d"}, {"2", "c"}}, limit),
		       "the last run's rows in another order" + under);
		Expect(!same({{"1", "a"}, {"1", "x"}, {"2", "c"}, {"2", "d"}}, limit), "another row in a run" + under);
		Expect(!same({{"1", "a"}, {"1", "b"}, {"2", "c"}, {"3", "d"}}, limit), "another key in the last run" + under);
		Expect(!same({{"1", "a"}, {"2", "c"}, {"1", "b"}, {"2", "d"}}, limit), "the keys in another order" + under);
		Expect(!same({{"1", "a"}, {"1", "b"}, {"2", "c"}}, limit), "a row fewer" + under);
		Expect(!same({{"1", "a"}, {"1", "b"}, {"2", "c"}, {"2", "d"}, {"2", "e"}}, limit), "a row more" + under);
		Expect(!same({{"1", "a"}, {"1", "b"}, {"2", "c"}, {"2", "d", "x"}}, limit), "a row of another width" + under);
		// The last run differs on a column that is no key: what a LIMIT cutting it may keep, nothing else.
		Expect(same({{"1", "a"}, {"1", "b"}, {"2", "c"}, {"2", "x"}}, limit) == cut,
		       std::string("another row in the last run, which is ") + (cut ? "cut" : "whole") + under);
	}

	// Several keys, and a DOUBLE cell summed in another order.
	std::vector<std::string> three = {"INTEGER", "VARCHAR", "DOUBLE"};
	Rows tied = {{"1", "a", "0.1"}, {"1", "a", "0.3"}, {"1", "b", "0.5"}};
	Expect(SameDetermined({{"1", "a", "0.30000000000000004"}, {"1", "a", "0.1"}, {"1", "b", "0.5"}}, tied, {0, 1},
	                      three, 0),
	       "a run tied on two keys in another order, a DOUBLE within 1e-9");
	Expect(!SameDetermined({{"1", "a", "0.1"}, {"1", "a", "0.5"}, {"1", "b", "0.3"}}, tied, {0, 1}, three, 0),
	       "a cell moved across runs of two keys");
	Expect(!SameDetermined({{"1", "a", "0.1"}, {"1", "a", "0.3"}, {"1", "c", "0.5"}}, tied, {0, 1}, three, 3),
	       "another second key in the last run, which is cut");
}

} // namespace

int main() {
	ErrorCases();
	DeterminedCases();
	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "stage_sql_compare: all passed" << std::endl;
	return 0;
}
