"""Sort one feature's rows from one h0 partition the way hexbuild repartition sorts one
id range (hexbuild 0.24.1 internals), under a DuckDB memory limit, and report peak memory,
DuckDB spill and time (SchmidtDSE/hexbuild#442). Writes only to local disk.

Env: CHUNKS, SOURCE, H0, FID, MEMORY_LIMIT."""
import json, os, threading, time, glob
from hexbuild.vector.repartition import _connect, _describe_chunks

def cg(name):
    try:
        return open(f'/sys/fs/cgroup/{name}').read()
    except OSError:
        return ''

def anon():
    for line in cg('memory.stat').splitlines():
        if line.startswith('anon '):
            return int(line.split()[1])
    return 0

def du(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total

peak = {'anon': 0, 'spill': 0}
stop = threading.Event()
def sample():
    while not stop.is_set():
        peak['anon'] = max(peak['anon'], anon())
        peak['spill'] = max(peak['spill'], du('.tmp'))
        stop.wait(2)
threading.Thread(target=sample, daemon=True).start()

h0, fid = int(os.environ['H0']), int(os.environ['FID'])
con, limit = _connect(os.environ['MEMORY_LIMIT'])
chunks = _describe_chunks(con, os.environ['CHUNKS'], os.environ['SOURCE'])
q = chunks.join_sql.format(h0=h0, lo=fid, hi=fid)
sql = f'SELECT * FROM ({q}) ORDER BY "{chunks.id_col}", "{chunks.finest_h}"'
print('QUERY', sql[:2000], flush=True)
os.makedirs('/tmp/hex', exist_ok=True)
out = '/tmp/hex/feature.parquet'
t0 = time.monotonic()
err = None
try:
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")
except Exception as e:  # report, don't hide
    err = f'{type(e).__name__}: {e}'
secs = time.monotonic() - t0
stop.set()
rows = None if err else con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]
print('RESULT ' + json.dumps({
    'h0': h0, 'fid': fid, 'memory_limit': limit, 'rows': rows, 'seconds': round(secs, 1),
    'peak_cgroup_gib': round(int(cg('memory.peak') or 0) / 2**30, 2),
    'peak_anon_gib': round(peak['anon'] / 2**30, 2),
    'peak_spill_gib': round(peak['spill'] / 2**30, 2),
    'out_gib': None if err else round(os.path.getsize(out) / 2**30, 2),
    'error': err}), flush=True)
