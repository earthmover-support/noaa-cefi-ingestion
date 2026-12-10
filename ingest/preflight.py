#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12,<3.14"
# dependencies = [
#   "arraylake>=1.9",
#   "obstore>=0.5",
#   "h5py",
#   "numpy",
# ]
# ///
"""Fast S3 + HDF5 header preflight audit for any NOAA CEFI release prefix.

Usage:
  ./ingest/preflight.py --list
  ./ingest/preflight.py --prefix northwest_atlantic/full_domain/decadal_forecast/
  ./ingest/preflight.py --prefix northeast_pacific/full_domain/seasonal_reforecast/monthly/raw/r20250922/ --all
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import hashlib
import io
import os
import time
from collections import defaultdict

import numpy as np

ORG = "noaa-cefi"
BUCKET = "noaa-oar-cefi-regional-mom6-pds"
REGION = "us-east-1"


def make_store():
    import obstore as obs

    return obs.store.S3Store(
        BUCKET,
        region=REGION,
        skip_signature=True,
        client_options={"timeout": "120s", "connect_timeout": "20s"},
    )


class Reader(io.RawIOBase):
    def __init__(self, r):
        self.r = r

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.r.tell()

    def seek(self, o, w=0):
        return self.r.seek(o, w)

    def readinto(self, b):
        d = bytes(self.r.read(len(b)))
        b[: len(d)] = d
        return len(d)


def _scalar(v):
    if isinstance(v, bytes):
        return v.decode()
    if isinstance(v, np.generic):
        return v.item()
    return v


def list_catalog(store) -> int:
    from arraylake import Client

    releases: list[tuple[str, int, float]] = []
    frontier: list[str | None] = [None]

    with cf.ThreadPoolExecutor(16) as pool:
        while frontier:
            next_frontier: list[str | None] = []
            for p, res in zip(frontier, pool.map(lambda pre: store.list_with_delimiter(prefix=pre), frontier)):
                nc_objs = [o for o in res["objects"] if o["path"].endswith(".nc")]
                if nc_objs and p:
                    total_gb = sum(o["size"] for o in nc_objs) / 1e9
                    releases.append((p, len(nc_objs), total_gb))
                for cp in res["common_prefixes"]:
                    next_frontier.append(cp.rstrip("/") + "/")
            frontier = next_frontier

    print(f"=== Live S3 Releases (s3://{BUCKET}) ===")
    for r, n_files, gb in sorted(releases):
        print(f"  {r:<82s} | {n_files:4d} .nc | {gb:7.1f} GB")

    print(f"\n=== Live Arraylake Repos ({ORG}) ===")
    for repo in sorted(Client().list_repos(ORG), key=lambda x: x.name):
        print(f"  {repo.name}")
    return 0


def _inspect_file(job: tuple[str, str, str]) -> tuple[list[str], list[tuple]]:
    import h5py
    import obstore as obs

    release_dir, var_prefix, path = job
    store = make_store()
    local_issues: list[str] = []
    local_sigs: list[tuple] = []

    with h5py.File(Reader(obs.open_reader(store, path, buffer_size=128 * 1024)), "r") as f:
        data_vars = sorted(
            k for k in f.keys() if isinstance(f[k], h5py.Dataset) and len(f[k].shape) >= 3
        )
        if not data_vars:
            local_issues.append(f"[NO 3D+ VARS] {path}: found no datasets with ndim >= 3")
            return local_issues, local_sigs

        for nm in data_vars:
            d = f[nm]
            if d.chunks is None:
                local_issues.append(
                    f"[UNCHUNKED / NON-VIRTUAL] {path}/{nm}: chunks=None (compression={d.compression})"
                )
            attr_fill = d.attrs.get("_FillValue")
            attr_fill = None if attr_fill is None else float(np.asarray(_scalar(attr_fill)).ravel()[0])
            local_sigs.append(
                (release_dir, var_prefix, nm, d.shape, d.chunks, d.compression, str(d.dtype), repr(attr_fill))
            )

    return local_issues, local_sigs

def diff_and_audit(store, out_md: str | None, workers: int) -> int:
    from pathlib import Path
    from arraylake import Client

    # 1. Map live Arraylake repos -> (domain_prefix, exp, freq) -> current release(s)
    client = Client()
    repo_releases: dict[str, str] = {}
    for summary in client.list_repos(ORG):
        repo = client.get_repo(f"{ORG}/{summary.name}")
        meta = getattr(repo, "metadata", None) or getattr(summary, "metadata", None) or {}
        repo_releases[summary.name] = str(meta.get("release", ""))

    # 2. Walk S3 release folders and keep the latest rYYYYMMDD per (domain, exp, freq, grid)
    latest_s3: dict[tuple[str, str, str, str], tuple[str, str, int, float]] = {}
    frontier: list[str | None] = [None]
    with cf.ThreadPoolExecutor(16) as pool:
        while frontier:
            next_frontier: list[str | None] = []
            for p, res in zip(frontier, pool.map(lambda pre: store.list_with_delimiter(prefix=pre), frontier)):
                nc_objs = [o for o in res["objects"] if o["path"].endswith(".nc")]
                if nc_objs and p:
                    parts = p.rstrip("/").split("/")
                    # e.g. northeast_pacific/full_domain/seasonal_reforecast/monthly/raw/r20250922
                    if len(parts) >= 6:
                        key = (parts[0], parts[2], parts[3], parts[4])
                        rel = parts[5]
                        prev = latest_s3.get(key)
                        if prev is None or rel > prev[0]:
                            latest_s3[key] = (rel, p, len(nc_objs), sum(o["size"] for o in nc_objs) / 1e9)
                for cp in res["common_prefixes"]:
                    next_frontier.append(cp.rstrip("/") + "/")
            frontier = next_frontier

    # 3. Check whether each latest S3 release appears in the matching Arraylake repo's metadata
    all_live_rel_text = " ".join(repo_releases.values())
    new_releases: list[tuple[str, int, float]] = []
    for (dom, exp, freq, grid), (rel, path, n_files, gb) in sorted(latest_s3.items()):
        if rel not in all_live_rel_text:
            new_releases.append((path, n_files, gb))

    if not new_releases:
        print("[diff] All latest S3 releases are already ingested in Arraylake.")
        return 0

    lines = ["## New NOAA CEFI S3 Releases Detected\n"]
    for path, n_files, gb in new_releases:
        print(f"[diff] NEW: {path} ({n_files} .nc, {gb:.1f} GB)", flush=True)
        rc = run_preflight(path, workers=workers, scan_all=False)
        badge = "PASSED (virtual-ready)" if rc == 0 else "FAILED (check chunking/layout)"
        lines.append(f"- `{path}` ({n_files} `.nc`, {gb:.1f} GB) — Preflight: **{badge}**")

    if out_md:
        Path(out_md).write_text("\n".join(lines) + "\n")
    return 10  # distinct exit code signaling updates found

def run_preflight(prefix: str, workers: int, scan_all: bool) -> int:
    store = make_store()
    t0 = time.time()
    norm_prefix = prefix.removeprefix(f"s3://{BUCKET}/").lstrip("/")

    # Group non-static NetCDF objects by (parent_release_dir, var_prefix)
    groups: dict[tuple[str, str], list[tuple[str, float]]] = defaultdict(list)
    statics: list[str] = []
    for batch in store.list(prefix=norm_prefix):
        for o in batch:
            p = o["path"]
            if not p.endswith(".nc"):
                continue
            fname = p.rsplit("/", 1)[-1]
            if fname.endswith("_static.nc"):
                statics.append(p)
                continue
            release_dir = p.rsplit("/", 1)[0] + "/"
            var_prefix = fname.split(".", 1)[0]
            groups[(release_dir, var_prefix)].append((p, o["size"] / 1e6))

    if not groups:
        print(f"No data .nc files found under s3://{BUCKET}/{norm_prefix}")
        return 1

    issues: list[str] = []
    # Check file count consistency within each release_dir
    counts_by_dir: dict[str, dict[str, int]] = defaultdict(dict)
    for (rdir, vpre), rows in groups.items():
        counts_by_dir[rdir][vpre] = len(rows)
    for rdir, vcounts in sorted(counts_by_dir.items()):
        if len(set(vcounts.values())) > 1:
            issues.append(f"[COUNT MISMATCH] {rdir}: unequal file counts per variable {vcounts}")

    # Pick deterministic anchors + every file whose size deviates >15% from group median
    jobs: list[tuple[str, str, str]] = []
    n_outliers = 0
    for (rdir, vpre), rows in sorted(groups.items()):
        rows.sort(key=lambda x: x[0])
        med_mb = float(np.median([x[1] for x in rows]))
        paths = [x[0] for x in rows]
        seed = int(hashlib.sha1(f"{rdir}{vpre}".encode()).hexdigest()[:8], 16)
        rng = np.random.default_rng(seed)
        rand_picks = set(rng.choice(paths, size=min(3, len(paths)), replace=False).tolist())
        must_check = {paths[0], paths[-1]} | rand_picks

        for p, mb in rows:
            is_outlier = abs(mb - med_mb) > 0.15 * med_mb
            if is_outlier:
                n_outliers += 1
            if scan_all or p in must_check or is_outlier:
                jobs.append((rdir, vpre, p))

    total_files = sum(len(v) for v in groups.values())
    mode = "full" if scan_all else f"smart sample + {n_outliers} size outlier(s)"
    print(
        f"[preflight] Scanning {len(jobs)}/{total_files} S3 headers ({mode}, {workers} processes, "
        f"{len(statics)} static file(s))...",
        flush=True,
    )

    sigs: dict[tuple[str, str, str], set] = defaultdict(set)
    with cf.ProcessPoolExecutor(min(workers, max(1, len(jobs)))) as pool:
        for i, (loc_iss, loc_sigs) in enumerate(pool.map(_inspect_file, jobs), 1):
            issues.extend(loc_iss)
            for s in loc_sigs:
                sigs[(s[0], s[1], s[2])].add(s[3:])
            if i % 50 == 0 or i == len(jobs):
                print(f"  [preflight] {i}/{len(jobs)} files ({time.time() - t0:.1f}s)", flush=True)

    cur_dir = None
    for (rdir, vpre, nm), variants in sorted(sigs.items()):
        if rdir != cur_dir:
            print(f"\n=== {rdir} ===", flush=True)
            cur_dir = rdir
        mb_vals = [x[1] for x in groups[(rdir, vpre)]]
        size_str = f"{min(mb_vals):.1f}..{max(mb_vals):.1f} MB ({len(mb_vals)} files)"
        if len(variants) > 1:
            issues.append(f"[INCONSISTENT LAYOUT] {rdir}{nm} varies across files: {variants}")
        shape, chunks, comp, dt, fv = next(iter(variants))
        status = "WARN (NON-VIRTUAL!)" if chunks is None else "OK (virtual-ready)"
        print(
            f"  [{status:19s}] {nm:16s} | shape={str(shape):22s} | chunks={str(chunks):22s} "
            f"| comp={str(comp):5s} | _FillValue={fv:8s} | {size_str}",
            flush=True,
        )

    print(f"\n[preflight] Completed in {time.time() - t0:.1f}s.", flush=True)
    if issues:
        print(f"[preflight] FAILED — {len(issues)} issue(s):")
        for msg in issues[:20]:
            print(f"  ! {msg}")
        if len(issues) > 20:
            print(f"  ... and {len(issues) - 20} more.")
        return 2

    print("[preflight] PASSED — all checked 3D+ variables are chunked, uniform, and ready for virtualization.")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--list", action="store_true", help="List all S3 release prefixes and Arraylake repos")
    g.add_argument("--prefix", help="S3 prefix to audit (domain, experiment, grid, or specific rYYYYMMDD folder)")
    g.add_argument("--diff", action="store_true", help="Detect un-ingested S3 releases and run preflight on them")
    ap.add_argument("--diff-md", help="Write Markdown summary to this path when --diff finds new releases")
    ap.add_argument("--all", action="store_true", help="Inspect every .nc file header instead of anchors + size outliers")
    ap.add_argument("--workers", type=int, default=min(16, os.cpu_count() or 8))
    args = ap.parse_args()

    if args.diff:
        return diff_and_audit(make_store(), args.diff_md, args.workers)

    if args.list:
        return list_catalog(make_store())
    return run_preflight(args.prefix, args.workers, args.all)


if __name__ == "__main__":
    raise SystemExit(main())