// Engine tests for the facts call (plan_facts.hpp) through the node's hooks on a real DuckDB: a statement sent
// under a handle whose task is "facts" is decided like any statement, then answered with its plan facts v2, one
// row under the column plan_facts, instead of running. The facts are the statement's own plan, planned again
// without the node's policy insertion: a row policy adds no filter to them, a column policy shows as `masked`.
// pre_optimize leaves a facts call's answer unchecked only while it is the childless chunk the node made: an
// extension that hands it children has them checked. A connection stands in for a quack client connection by
// carrying quack's session tag.

#include "authz.hpp"
#include "decide_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "json.hpp"
#include "json_writer.hpp"
#include "node_hooks.hpp"
#include "plan_facts.hpp"
#include "test_handles.hpp"

#include <iostream>
#include <memory>
#include <string>
#include <vector>

namespace {

using qod_test::MintSpec;
using qod_test::MintWith;
using qod_test::Prelude;

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

void ExpectQuery(duckdb::Connection &con, const std::string &sql, const std::string &needle, const std::string &what) {
	auto result = con.Query(sql);
	if (needle.empty()) {
		if (result->HasError()) {
			std::cerr << "FAIL: " << what << ": " << result->GetError() << std::endl;
			failures++;
		}
	} else if (!result->HasError()) {
		std::cerr << "FAIL: accepted: " << what << std::endl;
		failures++;
	} else if (result->GetError().find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": \"" << result->GetError() << "\" does not mention \"" << needle << "\""
		          << std::endl;
		failures++;
	}
}

struct Answer {
	std::string error;
	std::vector<std::string> names;
	std::vector<std::string> first_row;
	size_t rows = 0;
};

Answer Run(duckdb::Connection &con, const std::string &sql) {
	Answer answer;
	auto result = con.Query(sql);
	if (result->HasError()) {
		answer.error = result->GetError();
		return answer;
	}
	for (auto &name : result->GetNames()) {
		answer.names.push_back(name.GetIdentifierName());
	}
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		if (answer.rows == 0) {
			for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
				answer.first_row.push_back(chunk->GetValue(c, 0).ToString());
			}
		}
		answer.rows += chunk->size();
	}
	return answer;
}

struct FakeQuackSession : public duckdb::ClientContextState {};

void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

int64_t now_ms = 1761200000000;

int decide_calls = 0;

//! Refuses every plan that reads the table `secret`, allows the rest for a minute.
qod::DecideResult Decide(const qod::DecideCall &call) {
	decide_calls++;
	qod::DecideResult result;
	if (call.description.find("\"secret\"") != std::string::npos) {
		result.status = qod::DecideResult::Status::Refuse;
		result.reason = "table secret is not granted";
		return result;
	}
	result.status = qod::DecideResult::Status::Allow;
	result.has_verdict = true;
	result.verdict.expires_at = now_ms + 60000;
	return result;
}

MintSpec Spec(const std::string &principal_id, const std::string &task, bool superuser = false) {
	MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.task = task;
	return spec;
}

//! The facts a facts call under `spec` answered, parsed (ParseJson: integers only, 32 levels at most).
qod::JsonValue FactsOf(duckdb::Connection &con, MintSpec spec, const std::string &sql, const std::string &what) {
	spec.task = "facts";
	ExpectQuery(con, Prelude(MintWith(spec)), "", what + ": the prelude");
	auto answer = Run(con, sql);
	if (!answer.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << answer.error << std::endl;
		failures++;
		return qod::JsonValue();
	}
	Expect(answer.rows == 1, what + ": one row");
	Expect(answer.names == std::vector<std::string> {qod::kPlanFactsColumn}, what + ": one column plan_facts");
	if (answer.first_row.size() != 1) {
		return qod::JsonValue();
	}
	try {
		return qod::ParseJson(answer.first_row[0]);
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << what << ": not JSON: " << error.what() << std::endl;
		failures++;
		return qod::JsonValue();
	}
}

//! While set, an extension registered after qod-node gives a facts call's answer a child: the plan of `SELECT x
//! FROM secret`, bound on the spot, as an extension could rewrite a plan once qod-node's post_bind is done.
bool graft = false;

void GraftOntoAnswer(duckdb::PlannerExtensionInput &input, duckdb::BoundStatement &statement) {
	if (!graft || !statement.plan || statement.plan->type != duckdb::LogicalOperatorType::LOGICAL_CHUNK_GET) {
		return;
	}
	duckdb::Parser parser(input.context);
	parser.ParseQuery("SELECT x FROM secret");
	auto binder = duckdb::Binder::CreateBinder(input.context);
	auto bound = binder->Bind(*parser.statements[0]);
	statement.plan->children.push_back(std::move(bound.plan));
}

std::vector<const qod::JsonValue *> Ops(const qod::JsonValue &facts, const std::string &type) {
	std::vector<const qod::JsonValue *> out;
	if (facts.kind != qod::JsonValue::Kind::OBJECT || !facts.object.count("operators")) {
		return out;
	}
	for (auto &op : facts.object.at("operators").array) {
		if (op.object.at("type").string == type) {
			out.push_back(&op);
		}
	}
	return out;
}

} // namespace

int main() {
	duckdb::DuckDB db(nullptr);
	auto authz = std::make_shared<qod::NodeAuthz>(qod_test::kNode, qod_test::kKey, [] { return now_ms; });
	qod::RegisterNodeAuthz(*db.instance, authz, Decide);
	duckdb::PlannerExtension grafter;
	grafter.post_bind_function = GraftOntoAnswer;
	duckdb::PlannerExtension::Register(duckdb::DBConfig::GetConfig(*db.instance), grafter);

	duckdb::Connection internal(db);
	ExpectQuery(internal,
	            "CREATE TABLE t AS SELECT range::INTEGER AS k, DATE '2020-01-01' + range::INTEGER AS d, "
	            "range * 0.5 AS v FROM range(100)",
	            "", "table t");
	ExpectQuery(internal, "CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)", "",
	            "table u");
	ExpectQuery(internal, "CREATE TABLE secret AS SELECT 1 AS x", "", "table secret");

	duckdb::Connection alice(db);
	TagAsQuackSession(alice);

	// ---- a facts call answers one row, its facts, once decided
	auto before = decide_calls;
	auto facts = FactsOf(alice, Spec("u-alice", ""), "SELECT k, sum(v) AS s FROM t WHERE k < 50 GROUP BY k",
	                     "a table's facts call");
	Expect(decide_calls == before + 1, "a facts call is decided once, not again for its answer");
	if (facts.kind == qod::JsonValue::Kind::OBJECT) {
		Expect(facts.object.at("v").integer == qod::kPlanFactsVersion, "the facts version");
		Expect(facts.object.at("refusal").string.empty(), "no refusal");
		Expect(Ops(facts, "get").size() == 1 && Ops(facts, "aggregate").size() == 1, "a get and an aggregate");
	}

	// ---- the next statement, under an ordinary handle, runs
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", ""))), "", "an ordinary handle");
	auto ran = Run(alice, "SELECT count(*) AS c FROM t");
	Expect(ran.error.empty() && ran.first_row == std::vector<std::string> {"100"}, "an ordinary statement runs");

	// ---- a statement the caller may not run answers its refusal, never facts
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", "facts"))), "", "a facts handle");
	ExpectQuery(alice, "SELECT x FROM secret", "table secret is not granted", "a refused statement's facts call");

	// ---- a superuser's facts call is answered without a decision
	duckdb::Connection root(db);
	TagAsQuackSession(root);
	before = decide_calls;
	auto root_facts = FactsOf(root, Spec("u-root", "", true), "SELECT x FROM secret", "a superuser's facts call");
	Expect(root_facts.kind == qod::JsonValue::Kind::OBJECT, "a superuser's facts");
	Expect(decide_calls == before, "a superuser's facts call asks no decision");

	// ---- the facts are planned without the node's policies; running applies them
	MintSpec rows = Spec("u-alice", "");
	rows.row_policies.push_back({"rl", "memory", "main", "t", "k < 10"});
	auto policed = FactsOf(alice, rows, "SELECT count(*) AS c FROM t", "facts under a row policy");
	Expect(Ops(policed, "filter").empty(), "a row policy adds no filter operator to the facts");
	auto policed_gets = Ops(policed, "get");
	Expect(policed_gets.size() == 1 && qod::CanonicalJson(policed_gets[0]->object.at("filters")) == "[]",
	       "nor a filter on the scan");
	Expect(policed_gets.size() == 1 && policed_gets[0]->object.at("rowFiltered").boolean,
	       "the facts call marks the get its caller's row policy covers");
	rows.task = "";
	ExpectQuery(alice, Prelude(MintWith(rows)), "", "an ordinary handle with the row policy");
	auto counted = Run(alice, "SELECT count(*) AS c FROM t");
	Expect(counted.first_row == std::vector<std::string> {"10"}, "running the statement applies the row policy");

	MintSpec masked = Spec("u-alice", "");
	masked.column_policies.push_back({"cp", "memory", "main", "t", "v", "mask", "CAST(0 AS DECIMAL(21, 1))"});
	auto masked_facts = FactsOf(alice, masked, "SELECT count(*) AS c FROM t WHERE v > 3 AND k < 50",
	                            "facts under a column policy");
	auto masked_gets = Ops(masked_facts, "get");
	Expect(masked_gets.size() == 1 && qod::CanonicalJson(masked_gets[0]->object.at("masked")) == R"(["v"])",
	       "the masked column is listed");
	Expect(masked_gets.size() == 1 &&
	           qod::CanonicalJson(masked_gets[0]->object.at("filters")) ==
	               R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
	       "the filter on the masked column is not reported");

	// ---- a grouped average over an exact type, under a policy covering a table it reads, is refused: the node puts
	// that table behind a policy boundary, where DuckDB cannot prove a column holds no NULL, so one node keeps an
	// average native that the facts (planned without the policies) would turn into SUM / COUNT, whose double differs
	auto refusal_of = [&](const MintSpec &spec, const std::string &sql, const std::string &what) {
		auto answer = FactsOf(alice, spec, sql, what);
		return answer.kind == qod::JsonValue::Kind::OBJECT ? answer.object.at("refusal").string : "no answer";
	};
	const std::string grouped_average = "SELECT k % 3 AS g, avg(k) AS a, count(*) AS c FROM t GROUP BY 1";
	MintSpec row_average = Spec("u-alice", "");
	row_average.row_policies.push_back({"rl", "memory", "main", "t", "k < 10"});
	Expect(refusal_of(row_average, grouped_average, "a grouped average under a row policy") == "policy_average",
	       "a grouped average under a row policy is refused policy_average");
	MintSpec column_average = Spec("u-alice", "");
	column_average.column_policies.push_back({"cp", "memory", "main", "t", "v", "mask", "CAST(0 AS DECIMAL(21, 1))"});
	Expect(refusal_of(column_average, grouped_average, "a grouped average under a column policy") ==
	           "policy_average",
	       "a grouped average under a column policy on another column of its table is refused policy_average");
	Expect(refusal_of(row_average, "SELECT sum(x) AS s FROM (SELECT k % 3 AS g, avg(k) AS x FROM t GROUP BY 1)",
	                  "a grouped average under a row policy, in a subquery") == "policy_average",
	       "a grouped average in a subquery is refused too");
	Expect(refusal_of(Spec("u-alice", ""), grouped_average, "a grouped average under no policy").empty(),
	       "a grouped average under no policy is planned");
	Expect(refusal_of(row_average, "SELECT avg(k) AS a, count(*) AS c FROM t", "an average with no group").empty(),
	       "an average with no group is planned under a policy: DuckDB rewrites it whatever the boundary");
	Expect(refusal_of(row_average, "SELECT k % 3 AS g, avg(k * 0.5::DOUBLE) AS a FROM t GROUP BY 1",
	                  "a grouped average of a DOUBLE")
	           .empty(),
	       "a grouped average of a DOUBLE is planned under a policy: both forms divide the same sum");
	Expect(refusal_of(row_average, "SELECT k % 3 AS g, avg(d::TIMESTAMP) AS a FROM t GROUP BY 1",
	                  "a grouped average of a TIMESTAMP")
	           .empty(),
	       "a grouped average of a TIMESTAMP is not refused for a policy: DuckDB never rewrites one");
	Expect(refusal_of(row_average, "SELECT w, avg(k) AS a FROM u GROUP BY w", "a policy on another table").empty(),
	       "a grouped average is planned when no policy covers a table it reads");
	MintSpec other_column = Spec("u-alice", "");
	other_column.column_policies.push_back({"cp", "memory", "main", "secret", "x", "mask", "0"});
	Expect(refusal_of(other_column, "SELECT w, avg(k) AS a FROM u GROUP BY w", "a column policy on another table")
	           .empty(),
	       "a column policy on another table refuses nothing");

	// ---- v5: shares after the root; plan A's own ids as v4 has them.
	try {
		auto sql = std::string(
		    "SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k >= 300) AS b");
		auto facts = FactsOf(alice, Spec("u-alice", ""), sql, "two similar aggregates");
		Expect(facts.Get("v", qod::JsonValue::Kind::INTEGER).integer == 5, "facts v5");
		auto &shares = facts.Get("shares", qod::JsonValue::Kind::ARRAY).array;
		Expect(shares.size() == 1, "one share");
		auto root = facts.Get("root", qod::JsonValue::Kind::INTEGER).integer;
		auto &ops = facts.Get("operators", qod::JsonValue::Kind::ARRAY).array;
		if (shares.size() == 1) {
			auto &share = shares[0];
			auto cover = share.Get("cover", qod::JsonValue::Kind::INTEGER).integer;
			Expect(cover > root, "the cover comes after the root");
			for (auto &consumer : share.Get("consumers", qod::JsonValue::Kind::ARRAY).array) {
				auto op = consumer.Get("op", qod::JsonValue::Kind::INTEGER).integer;
				auto replacement = consumer.Get("replacement", qod::JsonValue::Kind::INTEGER).integer;
				Expect(op <= root && replacement > cover, "a consumer in plan A, its compensation after the cover");
				auto &consumer_op = ops.at(static_cast<size_t>(op));
				auto &replacement_op = ops.at(static_cast<size_t>(replacement));
				Expect(consumer.Get("from", qod::JsonValue::Kind::ARRAY).array.size() ==
				           replacement_op.Get("output", qod::JsonValue::Kind::ARRAY).array.size(),
				       "one from entry per output");
				Expect(qod::CanonicalJson(consumer_op.Get("output", qod::JsonValue::Kind::ARRAY)) ==
				           qod::CanonicalJson(replacement_op.Get("output", qod::JsonValue::Kind::ARRAY)),
				       "a compensation answers its consumer's column ids");
			}
		}
		// Plan A is v4's: the same statement's operators up to the root do not depend on the shares.
		auto lone = FactsOf(alice, Spec("u-alice", ""), "SELECT (SELECT count(*) FROM t WHERE k < 100) AS a",
		                    "one aggregate");
		Expect(lone.Get("shares", qod::JsonValue::Kind::ARRAY).array.empty(), "nothing to share: shares is empty");
	} catch (std::exception &error) {
		Expect(false, std::string("v5 facts: ") + error.what());
	}

	// ---- refusals come back as facts, not errors
	auto refused = FactsOf(alice, Spec("u-alice", ""), "SELECT random() AS r", "a volatile statement's facts call");
	Expect(refused.kind == qod::JsonValue::Kind::OBJECT && refused.object.at("refusal").string == "volatile_function",
	       "a volatile function is refused in the facts");

	// ---- an answer is left unchecked only as the node made it: one an extension gave a child is checked again
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", "facts"))), "", "a facts handle");
	graft = true;
	ExpectQuery(alice, "SELECT count(*) AS c FROM t", "table secret is not granted",
	            "a facts call's answer with a child that reads secret");
	graft = false;

	// ---- a statement prepared under an ordinary handle, executed after a facts call, rebinds and runs
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", ""))), "", "an ordinary handle before a prepare");
	auto prepared = alice.Prepare("SELECT count(*) AS c FROM t WHERE k < 5");
	Expect(!prepared->HasError(), "a statement prepares: " + prepared->GetError());
	FactsOf(alice, Spec("u-alice", ""), "SELECT k FROM t", "a facts call between the prepare and the execute");
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", ""))), "", "an ordinary handle again");
	auto executed = prepared->Execute();
	Expect(!executed->HasError(), "the prepared statement runs: " + executed->GetError());
	if (!executed->HasError()) {
		auto chunk = executed->Fetch();
		Expect(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).ToString() == "5", "and answers its rows");
	}
	ExpectQuery(alice, "SELECT x FROM secret", "table secret is not granted",
	            "an ordinary statement after a facts call is checked");

	// ---- plan E's planning call (task "plan") is gone: its handle does not verify (node protocol 13)
	ExpectQuery(alice, Prelude(MintWith(Spec("u-alice", "plan"))), "bad task", "a planning handle");

	std::cout << "plan_facts_engine_test: " << failures << " failures\n";
	return failures ? 1 : 0;
}
