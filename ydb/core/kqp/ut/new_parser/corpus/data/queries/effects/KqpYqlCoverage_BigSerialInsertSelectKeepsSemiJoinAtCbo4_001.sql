PRAGMA ydb.CostBasedOptimizationLevel = '4';
INSERT INTO totals (emp, total)
SELECT m.emp AS emp, m.amount AS total
FROM movements AS m INNER JOIN employees AS e ON m.emp = e.emp
LEFT SEMI JOIN rules AS r ON e.emp = r.emp AND e.dept = r.dept;
