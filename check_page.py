import runpy, time, sqlite3, datetime as dt
c = sqlite3.connect('file:/home/kalian/moexbot/futoi.db?mode=ro', uri=True).cursor()
lo, hi = c.execute("SELECT MIN(begin), MAX(begin) FROM candles_cache "
                   "WHERE period='5min' AND symbol IN ('SiZ6','CRZ6')").fetchone()
print('сегодня:', dt.date.today(), '| данные:', lo[:10], '→', hi[:10])
t0 = time.time()
runpy.run_path('pages/📈_Trubin_November.py', run_name='__main__')
print('RUN OK %.1fs' % (time.time() - t0))
