CREATE TABLE region AS SELECT range::INTEGER AS r_regionkey,
  ['AFRICA', 'AMERICA', 'ASIA', 'EUROPE', 'MIDDLE EAST'][range + 1] AS r_name,
  'region ' || range AS r_comment
FROM range(5);
CREATE TABLE nation AS SELECT range::INTEGER AS n_nationkey,
  ['ALGERIA', 'ARGENTINA', 'BRAZIL', 'CANADA', 'EGYPT', 'ETHIOPIA', 'FRANCE', 'GERMANY', 'INDIA', 'INDONESIA',
   'IRAN', 'IRAQ', 'JAPAN', 'JORDAN', 'KENYA', 'MOROCCO', 'MOZAMBIQUE', 'PERU', 'CHINA', 'ROMANIA',
   'SAUDI ARABIA', 'VIETNAM', 'RUSSIA', 'UNITED KINGDOM', 'UNITED STATES'][range + 1] AS n_name,
  (range % 5)::INTEGER AS n_regionkey,
  'nation ' || range AS n_comment
FROM range(25);
CREATE TABLE supplier AS SELECT (range + 1)::BIGINT AS s_suppkey,
  'Supplier#' || lpad((range + 1)::VARCHAR, 9, '0') AS s_name,
  'address ' || range AS s_address,
  (range % 25)::INTEGER AS s_nationkey,
  ((range % 25) + 10)::VARCHAR || '-555-' || lpad(range::VARCHAR, 4, '0') AS s_phone,
  (range * 7.31 % 10000 - 999.99)::DECIMAL(15, 2) AS s_acctbal,
  CASE WHEN range % 20 = 0 THEN 'Customer Complaints noted' ELSE 'supplier ' || range END AS s_comment
FROM range(100);
CREATE TABLE customer AS SELECT (range + 1)::BIGINT AS c_custkey,
  'Customer#' || lpad((range + 1)::VARCHAR, 9, '0') AS c_name,
  'address ' || range AS c_address,
  (range % 25)::INTEGER AS c_nationkey,
  ((range % 25) + 10)::VARCHAR || '-555-' || lpad(range::VARCHAR, 4, '0') AS c_phone,
  (range * 3.17 % 10000 - 999.99)::DECIMAL(15, 2) AS c_acctbal,
  ['AUTOMOBILE', 'BUILDING', 'FURNITURE', 'HOUSEHOLD', 'MACHINERY'][range % 5 + 1] AS c_mktsegment,
  'customer ' || range AS c_comment
FROM range(1500);
CREATE TABLE part AS SELECT (range + 1)::BIGINT AS p_partkey,
  ['green', 'forest', 'blue', 'red', 'almond'][range % 5 + 1] || ' part ' || range AS p_name,
  'Manufacturer#' || (range % 5 + 1) AS p_mfgr,
  'Brand#' || (range % 5 + 1) || (range % 5 + 1) AS p_brand,
  ['ECONOMY ANODIZED STEEL', 'PROMO BRUSHED COPPER', 'STANDARD POLISHED BRASS', 'MEDIUM POLISHED TIN',
   'LARGE BRUSHED NICKEL'][range % 5 + 1] AS p_type,
  (range % 50 + 1)::INTEGER AS p_size,
  ['SM CASE', 'MED BOX', 'LG PACK', 'WRAP CASE', 'JUMBO PKG'][range % 5 + 1] AS p_container,
  (900 + range % 1000 * 0.1)::DECIMAL(15, 2) AS p_retailprice,
  'part ' || range AS p_comment
FROM range(2000);
CREATE TABLE partsupp AS SELECT (range // 4 + 1)::BIGINT AS ps_partkey,
  ((range // 4 + range % 4 * 25) % 100 + 1)::BIGINT AS ps_suppkey,
  (range % 9999 + 1)::BIGINT AS ps_availqty,
  (range % 1000 + 1.5)::DECIMAL(15, 2) AS ps_supplycost,
  'partsupp ' || range AS ps_comment
FROM range(8000);
CREATE TABLE orders AS SELECT (range + 1)::BIGINT AS o_orderkey,
  (range % 1500 + 1)::BIGINT AS o_custkey,
  ['F', 'O', 'P'][range % 3 + 1] AS o_orderstatus,
  (range % 100000 * 1.5)::DECIMAL(15, 2) AS o_totalprice,
  DATE '1992-01-01' + (range % 2400)::INTEGER AS o_orderdate,
  ['1-URGENT', '2-HIGH', '3-MEDIUM', '4-NOT SPECIFIED', '5-LOW'][range % 5 + 1] AS o_orderpriority,
  'Clerk#' || lpad((range % 1000)::VARCHAR, 9, '0') AS o_clerk,
  0::INTEGER AS o_shippriority,
  CASE WHEN range % 50 = 0 THEN 'special requests' ELSE 'order ' || range END AS o_comment
FROM range(15000);
CREATE TABLE lineitem AS SELECT (range // 4 + 1)::BIGINT AS l_orderkey,
  (range % 2000 + 1)::BIGINT AS l_partkey,
  (range % 100 + 1)::BIGINT AS l_suppkey,
  (range % 4 + 1)::BIGINT AS l_linenumber,
  (range % 50 + 1)::DECIMAL(15, 2) AS l_quantity,
  (range % 100000 * 0.9 + 900)::DECIMAL(15, 2) AS l_extendedprice,
  (range % 11 * 0.01)::DECIMAL(15, 2) AS l_discount,
  (range % 9 * 0.01)::DECIMAL(15, 2) AS l_tax,
  ['A', 'N', 'R'][range % 3 + 1] AS l_returnflag,
  ['F', 'O'][range % 2 + 1] AS l_linestatus,
  DATE '1992-01-02' + (range % 2500)::INTEGER AS l_shipdate,
  DATE '1992-01-31' + (range % 2500)::INTEGER AS l_commitdate,
  DATE '1992-01-10' + (range % 2520)::INTEGER AS l_receiptdate,
  ['DELIVER IN PERSON', 'COLLECT COD', 'NONE', 'TAKE BACK RETURN'][range % 4 + 1] AS l_shipinstruct,
  ['AIR', 'AIR REG', 'MAIL', 'SHIP', 'TRUCK', 'RAIL', 'FOB'][range % 7 + 1] AS l_shipmode,
  'lineitem ' || range AS l_comment
FROM range(60000);
