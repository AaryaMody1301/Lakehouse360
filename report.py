"""Render the two-region fixture report without external packages."""
import csv
from html import escape

with open('gold_sales.csv', encoding='utf-8') as f:
    rows = list(csv.DictReader(f))
totals = {}
orders = 0
for row in rows:
    region = row['region']
    totals[region] = totals.get(region, 0) + int(row['revenue_cents'])
    orders += int(row['orders'])
revenue = sum(totals.values()) / 100
height = 290 + len(totals) * 62
parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="{height}" viewBox="0 0 1000 {height}">',
         '<rect width="100%" height="100%" rx="18" fill="#09182a"/>',
         '<g font-family="Arial,sans-serif" fill="#f4f8ff">']


def label(x, y, text, size=22, color="#f4f8ff"):
    parts.append(f'<text x="{x}" y="{y}" fill="{color}" font-size="{size}">{escape(str(text))}</text>')


label(46, 51, 'LAKEHOUSE360    /    SYNTHETIC ORDERS', 20, '#54e4d2')
label(635, 51, min(r['ordered_on'] for r in rows) + '  —  ' + max(r['ordered_on'] for r in rows), 21)
for i, (key, value) in enumerate([('Revenue', f'${revenue:,.2f}'), ('Orders', orders),
                                  ('Average order', f'${revenue/orders:,.2f}')]):
    x = 46 + i * 310
    label(x, 115, key, 23, '#afc7df')
    label(x, 168, value, 46)
label(46, 236, 'Revenue by region at order date', 24)
for i, (region, cents) in enumerate(sorted(totals.items(), key=lambda pair: -pair[1])):
    y = 287 + i * 62
    label(46, y + 10, region)
    width = round(620 * cents / max(totals.values()))
    parts.append(f'<rect x="185" y="{y-12}" width="{width}" height="24" rx="6" fill="#53dccc"/>')
    label(837, y + 10, f'${cents/100:,.2f}')
parts.append('</g></svg>')
with open('dashboard.svg', 'w', encoding='utf-8', newline='') as out:
    out.write('\n'.join(parts) + '\n')
