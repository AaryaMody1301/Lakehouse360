"""Run with Python 3.10+ or import run_spark from a Databricks notebook."""
import csv
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CUSTOMERS = [('C1', 'West', '2026-01-01'), ('C1', 'North', '2026-02-01'),
             ('C2', 'South', '2026-01-01')]
FIRST = [('A', 1, 'C1', '2026-01-30', 12000, 'UPSERT'),
         ('B', 1, 'C2', '2026-01-31', 8000, 'UPSERT')]
SECOND = [('A', 2, 'C1', '2026-01-30', 12500, 'UPSERT'),
          ('B', 2, 'C2', '2026-01-31', 0, 'DELETE'),
          ('C', 1, 'C1', '2026-02-01', 8000, 'UPSERT', 'web'),
          FIRST[0]]
SNAPSHOT = [('A', '2026-01-30', 'West', 12500),
            ('C', '2026-02-01', 'North', 8000)]
SCHEMAS = {
    'bronze_orders': 'order_id STRING, revision INT, customer_id STRING, ordered_on STRING, amount_cents BIGINT, operation STRING, channel STRING',
    'bronze_customers': 'customer_id STRING, region STRING, valid_from STRING',
    'source_snapshot': 'order_id STRING, ordered_on STRING, region STRING, amount_cents BIGINT'
}


def normalize(batch):
    for event in batch:
        if len(event) == 6:
            event = (*event, None)
        if len(event) != 7 or event[5] not in ('UPSERT', 'DELETE') or event[4] < 0:
            raise ValueError(event)
        yield event


def ingest(db, batch):
    with db:
        for row in normalize(batch):
            old = db.execute('SELECT * FROM bronze_orders WHERE order_id=? AND revision=?',
                             row[:2]).fetchone()
            if old and old != row:
                raise ValueError(f'Conflicting revision {row[:2]}')
            if not old:
                db.execute('INSERT INTO bronze_orders VALUES (?,?,?,?,?,?,?)', row)


def local():
    db = sqlite3.connect(':memory:')
    for name, schema in SCHEMAS.items():
        db.execute(f'CREATE TABLE {name} ({schema.replace("STRING", "TEXT")})')
    db.executemany('INSERT INTO bronze_customers VALUES (?,?,?)', CUSTOMERS)
    db.executemany('INSERT INTO source_snapshot VALUES (?,?,?,?)', SNAPSHOT)
    db.executescript((ROOT / 'model.sql').read_text())
    ingest(db, FIRST)
    ingest(db, SECOND)
    return db


def run_spark(spark, output):
    """Use a fresh, dedicated Unity Catalog volume subdirectory for each demo."""
    if not output.startswith('/Volumes/') or not output.endswith('/lakehouse360-demo'):
        raise ValueError('Choose a new /Volumes/.../lakehouse360-demo directory')
    from delta.tables import DeltaTable
    for name, rows in [('bronze_customers', CUSTOMERS), ('source_snapshot', SNAPSHOT),
                       ('bronze_orders', list(normalize(FIRST)))]:
        dest = output + '/' + name
        spark.createDataFrame(rows, SCHEMAS[name]).write.format('delta').mode('errorifexists').save(dest)
        spark.read.format('delta').load(dest).createOrReplaceTempView(name)
    target = DeltaTable.forPath(spark, output + '/bronze_orders')
    updates = spark.createDataFrame(list(normalize(SECOND)), SCHEMAS['bronze_orders'])
    for _ in range(2):
        (target.alias('t').merge(updates.alias('s'),
         't.order_id=s.order_id AND t.revision=s.revision')
         .whenNotMatchedInsertAll().execute())
    spark.read.format('delta').load(output + '/bronze_orders').createOrReplaceTempView('bronze_orders')
    for sql in (ROOT / 'model.sql').read_text().split(';'):
        if sql.strip():
            spark.sql(sql.replace('CREATE TEMPORARY VIEW', 'CREATE OR REPLACE TEMPORARY VIEW'))
    if spark.table('discrepancies').count() or spark.table('bronze_orders').count() != 5:
        raise ValueError('Reconciliation failed')
    for name in ('customer_history', 'silver_orders', 'gold_sales'):
        spark.table(name).write.format('delta').mode('errorifexists').save(output + '/' + name)
    return spark.table('gold_sales').orderBy('ordered_on', 'region')


if __name__ == '__main__':
    conn = local()
    errors = conn.execute('SELECT * FROM discrepancies').fetchall()
    if errors:
        raise SystemExit(errors)
    result = conn.execute('SELECT * FROM gold_sales ORDER BY ordered_on, region')
    with open('gold_sales.csv', 'w', newline='', encoding='utf-8') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow([c[0] for c in result.description])
        writer.writerows(result)
    print('Reconciled. See gold_sales.csv')
