"""Feed ordered, independently checked Xatu balance/nonce diffs to accountfill."""
import argparse, hashlib, json, struct, sys
from pathlib import Path
import duckdb

ROW = struct.Struct(">IIB20s32sQ")
ZERO = bytes(32)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("root", type=Path)
    p.add_argument("files", type=Path, help="address-diff parquet hash inventory")
    p.add_argument("manifest", type=Path)
    args = p.parse_args()
    if duckdb.__version__ != "1.2.2":
        raise ValueError("Use the same DuckDB as v20_reader.py (1.2.2)")
    windows = json.loads(args.manifest.read_bytes())
    files = json.loads(args.files.read_bytes())
    db = duckdb.connect(config={"threads": 1, "memory_limit": "1250MiB"})
    db.execute("set enable_progress_bar=false")
    db.execute("set temp_directory=''")
    out = sys.stdout.buffer
    for w in windows:
        for n in range(w['first']//1000*1000, w['last']+1, 1000):
            lo, hi = max(w['first'], n), min(w['last'], n+999)
            paths = []
            for table in ('balance_diffs','nonce_diffs'):
                f = args.root / table / (str(n)+'.parquet')
                size, digest = files[str(n)][table]
                if f.stat().st_size != size or hashlib.sha256(f.read_bytes()).hexdigest() != digest:
                    raise ValueError(f"projected file mismatch {f}")
                paths.append(str(f))
            query = """
            with bal as (
                select block_number b, transaction_index tx, from_hex(substr(decode(address),3)) a, to_value v
                from read_parquet(?) where block_number between ? and ?
            ), nonce as (
                select block_number b, transaction_index tx, from_hex(substr(decode(address),3)) a, to_value v
                from read_parquet(?) where block_number between ? and ?
            )
            select b,tx,a,x.v,y.v from bal x full join nonce y using (b,tx,a)
            order by b,tx,a
            """
            cur = db.execute(query,[paths[0],lo,hi,paths[1],lo,hi])
            while batch := cur.fetchmany(8192):
                buf = bytearray()
                for b,tx,a,bal,nonce in batch:
                    if len(a)!=20 or (bal is not None and len(bal)!=32):
                        raise ValueError(f"invalid fields at {b}/{tx}")
                    mask = (bal is not None) + 2*(nonce is not None)
                    if not mask:
                        raise ValueError(f"null write at {b}/{tx}")
                    buf.extend(ROW.pack(b,tx,mask,a,bal[::-1] if bal is not None else ZERO,nonce or 0))
                out.write(buf)
        out.write(ROW.pack(w['last'],0,0,b'',b'',0))
        out.flush()
    db.close()

if __name__ == "__main__":
    main()
