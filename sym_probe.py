import sqlite3
c = sqlite3.connect('file:/home/kalian/moexbot/futoi.db?mode=ro', uri=True).cursor()
for t, col in (('candles_cache','begin'), ('trubin_bars','bar_ts'), ('trubin_whale_flow','bar_ts')):
    print('--', t)
    q = f"SELECT symbol, COUNT(*), MIN({col}), MAX({col}) FROM {t}"
    if t == 'candles_cache': q += " WHERE period='5min'"
    for r in c.execute(q + " GROUP BY symbol ORDER BY symbol"):
        print('  ', r)
