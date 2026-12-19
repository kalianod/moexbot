import runpy, time
t0 = time.time()
runpy.run_path('pages/📈_Trubin_November.py', run_name='__main__')
print('RUN OK %.1fs' % (time.time() - t0))
