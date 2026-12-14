import unittest
from pipeline import FIRST, SECOND, ingest, local


class TestLedger(unittest.TestCase):
    def setUp(self):
        self.db = local()
        self.addCleanup(self.db.close)

    def rows(self, sql):
        return self.db.execute(sql).fetchall()

    def test_as_of_region_and_cancellation(self):
        self.assertEqual(self.rows('SELECT * FROM gold_sales ORDER BY ordered_on'),
                         [('2026-01-30', 'West', 1, 12500), ('2026-02-01', 'North', 1, 8000)])
        self.assertEqual(self.rows('SELECT * FROM discrepancies'), [])

    def test_replay_late_records(self):
        ingest(self.db, SECOND + FIRST)
        self.assertEqual(self.rows('SELECT count(*) FROM bronze_orders'), [(5,)])
        self.assertEqual(self.rows('SELECT * FROM discrepancies'), [])

    def test_equal_totals_wrong_order(self):
        self.db.execute("UPDATE source_snapshot SET order_id='X' WHERE order_id='C'")
        self.assertEqual(self.rows('SELECT sum(amount_cents) FROM source_snapshot'),
                         self.rows('SELECT sum(revenue_cents) FROM gold_sales'))
        self.assertEqual(self.rows('SELECT order_id FROM discrepancies ORDER BY order_id'),
                         [('C',), ('X',)])

    def test_missing_customer(self):
        self.db.execute("DELETE FROM bronze_customers WHERE customer_id='C1'")
        self.assertEqual(len(self.rows("SELECT * FROM discrepancies WHERE reason='unmapped_customer'")), 2)

    def test_conflict_rolls_back(self):
        with self.assertRaises(ValueError):
            ingest(self.db, [('D', 1, *FIRST[0][2:]), (*FIRST[0][:4], 1, 'UPSERT')])
        self.assertEqual(self.rows("SELECT * FROM bronze_orders WHERE order_id='D'"), [])

    def test_optional_channel(self):
        self.assertEqual(self.rows("SELECT channel FROM bronze_orders WHERE order_id='C'"), [('web',)])
