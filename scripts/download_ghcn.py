"""Download the full GHCN-Daily archive (by_year CSV.gz) + station metadata
from the NOAA Open Data bucket on AWS into /data/raw.

Runs inside the setup Job on the cluster. Resumable: files whose size already
matches the S3 listing are skipped.
"""
import concurrent.futures as cf
import os
import re
import sys
import time
import urllib.request

BUCKET = "https://noaa-ghcn-pds.s3.amazonaws.com"
OUT = sys.argv[1] if len(sys.argv) > 1 else "/data/raw"


def list_prefix(prefix):
    keys, token = [], None
    while True:
        url = f"{BUCKET}/?list-type=2&prefix={prefix}&max-keys=1000"
        if token:
            url += "&continuation-token=" + urllib.parse.quote(token)
        body = urllib.request.urlopen(url, timeout=60).read().decode()
        keys += [(k, int(s)) for k, s in re.findall(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", body)]
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", body)
        if not m:
            return keys
        token = m.group(1)


def fetch(key, size, dest):
    if os.path.exists(dest) and os.path.getsize(dest) == size:
        return key, size, 0.0, "skip"
    tmp = dest + ".part"
    t0 = time.time()
    for attempt in range(5):
        try:
            with urllib.request.urlopen(f"{BUCKET}/{key}", timeout=120) as r, open(tmp, "wb") as f:
                while chunk := r.read(4 << 20):
                    f.write(chunk)
            if os.path.getsize(tmp) == size:
                os.replace(tmp, dest)
                return key, size, time.time() - t0, "ok"
        except Exception as e:  # noqa: BLE001
            print(f"retry {key}: {e}", flush=True)
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"failed {key}")


def main():
    os.makedirs(f"{OUT}/by_year", exist_ok=True)
    jobs = [(k, s, f"{OUT}/by_year/{os.path.basename(k)}") for k, s in list_prefix("csv.gz/by_year/")]
    for meta in ("ghcnd-stations.txt", "ghcnd-inventory.txt", "ghcnd-version.txt"):
        jobs += [(k, s, f"{OUT}/{meta}") for k, s in list_prefix(meta)]
    total = sum(s for _, s, _ in jobs)
    print(f"{len(jobs)} files, {total/1e9:.2f} GB", flush=True)
    t0, done = time.time(), 0
    with cf.ThreadPoolExecutor(8) as ex:
        for key, size, dt, status in ex.map(lambda j: fetch(*j), jobs):
            done += size
            print(f"{status} {key} {size/1e6:.0f}MB {dt:.1f}s  [{done/total:.0%}]", flush=True)
    print(f"DONE {total/1e9:.2f} GB in {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    import urllib.parse  # noqa: F401

    main()
