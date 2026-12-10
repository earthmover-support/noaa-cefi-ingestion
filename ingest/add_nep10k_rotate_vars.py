#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12,<3.14"
# dependencies = [
#   "arraylake>=1.9",
#   "virtualizarr[hdf] @ git+https://github.com/zarr-developers/VirtualiZarr.git@de4e669f18e323b2814f0625785dbd5766d65652",
#   "icechunk>=2.0.5", "obstore>=0.5", "obspec-utils>=0.2", "xarray", "zarr>=3", "numpy", "pandas",
#   "h5py", "h5netcdf", "scipy",
# ]
# ///
"""Append the 16 missing *_rotate variables (raw -> native/<freq>, regrid -> regrid/<freq>)
into `noaa-cefi/nep10k-hindcast` on branch `add-rotate-vars`.

Workflow:
  1. ./ingest/add_nep10k_rotate_vars.py --scan
  2. ./ingest/add_nep10k_rotate_vars.py --parse --local        (or omit --local to use Coiled)
  3. ./ingest/add_nep10k_rotate_vars.py --build
  4. ./ingest/add_nep10k_rotate_vars.py --validate --local
  5. ./ingest/add_nep10k_rotate_vars.py --promote
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures as cf
import hashlib
import os
import pickle
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from utilities import _read_json, _write_json  # noqa: E402


ORG = "noaa-cefi"
REPO = f"{ORG}/nep10k-hindcast"
BRANCH = "add-rotate-vars"
BUCKET = "noaa-oar-cefi-regional-mom6-pds"
SOURCE_URL = f"s3://{BUCKET}"
REGION = "us-east-1"
BASE_PREFIX = "northeast_pacific/full_domain/hindcast"
FREQS = ("daily", "monthly")
GRIDS = ("raw", "regrid")
DEFAULT_RELEASE = "r20260701"

TARGET_VARS = (
    "S_adx_2d_rotate",
    "S_ady_2d_rotate",
    "T_adx_2d_rotate",
    "T_ady_2d_rotate",
    "tauuo_rotate",
    "tauvo_rotate",
    "udml_restrat_rotate",
    "uhml_rotate",
    "uml_restrat_rotate",
    "umo_2d_rotate",
    "uo_rotate",
    "vdml_restrat_rotate",
    "vhml_rotate",
    "vml_restrat_rotate",
    "vmo_2d_rotate",
    "vo_rotate",
)

GRID_COORDS = {
    ("jh", "ih"): "geolon geolat",
    ("jq", "iq"): "geolon_c geolat_c",
    ("jh", "iq"): "geolon_u geolat_u",
    ("jq", "ih"): "geolon_v geolat_v",
}
BUNDLED_COORDS = ("geolon", "geolat", "geolon_c", "geolat_c")
TIME_EXTRAS = ("time_bnds", "average_T1", "average_T2", "average_DT")
LOADABLE = [
    "time", "nv", *TIME_EXTRAS,
    "ih", "jh", "iq", "jq", "xB", "yB", "lat", "lon",
    "z_l", "zi", "z_i", "ct", *BUNDLED_COORDS,
]
DROP_VAR_ATTRS = (
    "_FillValue", "missing_value", "coordinates",
    "_Netcdf4Coordinates", "_Netcdf4Dimid",
    "DIMENSION_LIST", "REFERENCE_LIST", "CLASS", "NAME",
)

CACHE = Path(__file__).resolve().parent / ".cache" / "nep10k_rotate"
N_WINDOWS_2D, N_WINDOWS_4D = 40, 60
SPAN_RX = re.compile(r"\.(\d{6})-(\d{6})\.nc$")


def source_store():
    import obstore as obs
    return obs.store.S3Store(BUCKET, region=REGION, skip_signature=True)


def target_group_of(freq: str, grid: str) -> str:
    return f"{'native' if grid == 'raw' else 'regrid'}/{freq}"


class Reader:
    def __new__(cls, r):
        import io as _io

        class _R(_io.RawIOBase):
            def readable(self): return True
            def seekable(self): return True
            def tell(self): return r.tell()
            def seek(self, o, w=0): return r.seek(o, w)
            def readinto(self, b):
                d = bytes(r.read(len(b)))
                b[:len(d)] = d
                return len(d)

        return _R()


def chunk_slices(shape, chunks, idx):
    return tuple(slice(i * c, min((i + 1) * c, n)) for i, c, n in zip(idx, chunks, shape))


def sha(a) -> str:
    return hashlib.sha1(np.ascontiguousarray(a, dtype="<f4").tobytes()).hexdigest()


def hash_f8(a) -> str:
    return hashlib.sha1(np.ascontiguousarray(a, dtype="<f8").tobytes()).hexdigest()


def _json_safe(v):
    if isinstance(v, bytes):
        return v.decode()
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, np.ndarray):
        return [_json_safe(x) for x in v.tolist()]
    if isinstance(v, (list, tuple)):
        return [_json_safe(x) for x in v]
    return v


def decode_days(units: str, values) -> np.ndarray:
    base = pd.Timestamp(units.split("since ")[1].strip().split()[0])
    v = np.asarray(values, "float64")
    return (base + pd.to_timedelta(v.ravel(), unit="D")).values.reshape(v.shape)


# ------------------------------- scan -------------------------------------- #

def discover_files(release_filter: str | None = None) -> tuple[list[dict], list[dict]]:
    """Return (full_period_jobs, per_year_series) across daily/monthly and raw/regrid."""
    store = source_store()
    wanted = set(TARGET_VARS)
    grouped: dict[tuple[str, str, str, str], list[tuple[str, int]]] = defaultdict(list)

    for freq in FREQS:
        for grid in GRIDS:
            pre = f"{BASE_PREFIX}/{freq}/{grid}/"
            for batch in store.list(prefix=pre):
                for obj in batch:
                    path = obj["path"]
                    if not path.endswith(".nc") or path.endswith("_static.nc"):
                        continue
                    # northeast_pacific/full_domain/hindcast/{freq}/{grid}/{release}/{fname}
                    parts = path.split("/")
                    if len(parts) < 7:
                        continue
                    rel, fname = parts[5], parts[6]
                    if release_filter and rel != release_filter:
                        continue
                    var = fname.split(".")[0]
                    if var in wanted:
                        grouped[(freq, grid, rel, var)].append((path, int(obj["size"])))

    full_jobs, per_year = [], []
    for (freq, grid, rel, var), files in sorted(grouped.items()):
        files = sorted(files)
        if len(files) == 1:
            m = SPAN_RX.search(files[0][0])
            span = f"{m.group(1)}-{m.group(2)}" if m else "single"
            full_jobs.append({
                "freq": freq, "grid": grid, "release": rel, "var": var,
                "path": files[0][0], "size": files[0][1], "span": span,
            })
        else:
            per_year.append({
                "freq": freq, "grid": grid, "release": rel, "var": var,
                "n_files": len(files),
                "total_gb": sum(s for _, s in files) / 1e9,
                "sample": files[0][0],
            })
    return full_jobs, per_year


def phase_scan(release: str | None) -> None:
    import zarr
    from arraylake import Client

    full_jobs, per_year = discover_files(release)
    print(f"Scanned s3://{BUCKET}/{BASE_PREFIX}/ (release filter: {release or 'ALL'})")
    print(f"  Full-period virtualizable files found : {len(full_jobs)}")
    print(f"  Multi-file (per-year) series found    : {len(per_year)}\n")

    by_bucket = defaultdict(list)
    for j in full_jobs:
        by_bucket[(j["freq"], j["grid"], j["release"])].append(j["var"])
    for (freq, grid, rel), vars_ in sorted(by_bucket.items()):
        missing = sorted(set(TARGET_VARS) - set(vars_))
        print(f"  [{freq:7s} | {grid:6s} | {rel}] {len(vars_):2d}/16 full-period vars "
              f"-> {target_group_of(freq, grid)}"
              + (f"  (not here: {missing})" if missing else "  (ALL 16 PRESENT)"))

    if per_year:
        print("\n  !! Per-year file series detected (check time chunking; P2 requires native ingest if chunk=100):")
        for item in per_year:
            print(f"     {item['freq']}/{item['grid']}/{item['release']} {item['var']}: "
                  f"{item['n_files']} files ({item['total_gb']:.2f} GB compressed)")

    try:
        repo = Client().get_repo(REPO)
        root = zarr.open_group(repo.readonly_session(branch="main").store, mode="r")
        print(f"\nChecking live repo {REPO} (branch 'main'):")
        for freq in FREQS:
            for grid in GRIDS:
                tg = target_group_of(freq, grid)
                if tg in root:
                    existing = set(dict(root[tg].arrays()))
                    already = sorted(existing & set(TARGET_VARS))
                    print(f"  {tg:15s}: {len(existing):3d} existing arrays | "
                          f"target *_rotate already present: {len(already)} {already or ''}")
    except Exception as exc:  # noqa: BLE001
        print(f"\n(Skipped live Arraylake repo check: {exc})")


# ------------------------------- parse ------------------------------------- #

def parse_task(job: dict) -> dict:
    import traceback
    try:
        return _parse_file(job)
    except Exception as exc:  # noqa: BLE001
        return {**job, "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                "trace": traceback.format_exc()[-1500:]}


def _parse_file(job: dict) -> dict:
    import h5py
    import obstore as obs
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from virtualizarr.parsers import HDFParser

    path, freq, grid, var = job["path"], job["freq"], job["grid"], job["var"]
    store = source_store()
    reg = ObjectStoreRegistry({SOURCE_URL: store})

    f = h5py.File(Reader(obs.open_reader(store, path, buffer_size=1024 * 1024)), "r")
    assert var in f, f"{path}: variable {var!r} missing from file"
    d = f[var]
    assert d.shape[0] > 0 and d.chunks is not None, f"{path}: empty time axis or unchunked"
    n_alloc = int(d.id.get_num_chunks())
    storage_bytes = int(d.id.get_storage_size())
    assert n_alloc > 0 and storage_bytes > 0, (
        f"{path}: EMPTY HDF5 CHUNK INDEX (0 chunks / 0 bytes allocated, file size {job['size']} B)"
    )

    bundled = sorted(k for k, v in f.items() if k != var and getattr(v, "ndim", 0) >= 3)
    ds = vz.open_virtual_dataset(
        f"{SOURCE_URL}/{path}",
        registry=reg,
        parser=HDFParser(drop_variables=bundled or None),
        loadable_variables=LOADABLE,
        decode_times=False,
    )

    attr_fill = d.attrs.get("_FillValue")
    attr_fill = None if attr_fill is None else float(np.asarray(attr_fill).ravel()[0])
    hdf_fill = float(np.asarray(d.fillvalue).ravel()[0])
    grid_shape = tuple(-(-n // c) for n, c in zip(d.shape, d.chunks))
    expected = int(np.prod(grid_shape))
    nwritten = len(ds[var].data.manifest.dict())
    assert nwritten == expected, f"{path}: unwritten chunks ({nwritten} of {expected})"

    raw_attrs = {k: _json_safe(v) for k, v in d.attrs.items() if k not in DROP_VAR_ATTRS}
    coords_hashes = {
        c: hash_f8(ds[c].values)
        for c in ("ih", "jh", "iq", "jq", "xB", "yB", "lat", "lon", "z_l", "zi")
        if c in ds.variables
    }
    chk = {
        "shape": d.shape,
        "chunks": d.chunks,
        "dims": tuple(ds[var].dims),
        "attr_fill": attr_fill,
        "hdf_fill": hdf_fill,
        "nchunks": nwritten,
        "expected_chunks": expected,
        "bundled_dropped": bundled,
        "time_units": str(ds["time"].attrs.get("units")),
        "time_calendar": str(ds["time"].attrs.get("calendar", "")),
        "time_values": np.asarray(ds["time"].values, "float64"),
        "coords_hashes": coords_hashes,
        "clean_attrs": raw_attrs,
    }

    nwin = N_WINDOWS_4D if d.ndim == 4 else N_WINDOWS_2D
    rng = np.random.default_rng(int(hashlib.sha1(f"{freq}/{grid}/{var}".encode()).hexdigest()[:8], 16))
    idxs = {tuple(0 for _ in grid_shape), tuple(n - 1 for n in grid_shape)}
    while len(idxs) < min(nwin + 2, expected):
        idxs.add(tuple(int(rng.integers(n)) for n in grid_shape))

    truth, cls = {}, {"nan": 0, "attr": 0, "hdf": 0, "other": 0, "valid": 0}
    for idx in sorted(idxs):
        a = d[chunk_slices(d.shape, d.chunks, idx)]
        truth[idx] = sha(a)
        nan = np.isnan(a)
        at = (a == np.float32(attr_fill)) if attr_fill is not None and not np.isnan(attr_fill) else np.zeros(a.shape, bool)
        hd = (a == np.float32(hdf_fill)) if not np.isnan(hdf_fill) else np.zeros(a.shape, bool)
        big = np.abs(np.nan_to_num(a, nan=0.0)) > 1e15
        cls["nan"] += int(nan.sum())
        cls["attr"] += int(at.sum())
        cls["hdf"] += int((hd & ~at).sum())
        cls["other"] += int((big & ~at & ~hd).sum())
        cls["valid"] += int((~nan & ~big).sum())
    chk["classes"] = cls
    return {**job, "ma": ds[var].data, "chk": chk, "truth": truth}


class remote_cluster:
    def __init__(self, label: str, workspace: str, software: str, n: int = 16):
        self.label, self.workspace, self.software, self.n = label, workspace, software, n

    def __enter__(self):
        import coiled
        from distributed import Client
        self.cluster = coiled.Cluster(
            name=f"cefi-nep10k-rotate-{self.label}",
            workspace=self.workspace,
            software=self.software,
            n_workers=self.n,
            region=REGION,
            spot_policy="spot_with_fallback",
            worker_cpu=2,
            worker_memory="8GiB",
            worker_options={"nthreads": 1},
            idle_timeout="10 minutes",
            shutdown_on_close=True,
        )
        print(f"  [coiled] cluster up: {self.cluster.name} ({self.n} workers)", flush=True)
        self.client = Client(self.cluster)
        return self.client

    def __exit__(self, *exc):
        self.cluster.close()
        print("  [coiled] cluster closed", flush=True)


def _cache_path(job: dict) -> Path:
    return CACHE / f"{job['freq']}__{job['grid']}__{job['release']}__{job['var']}.pkl"


def load_cached(release: str) -> list[dict]:
    out = []
    for p in sorted(CACHE.glob(f"*__{release}__*.pkl")):
        out.append(pickle.loads(p.read_bytes()))
    return out


def phase_parse(release: str, local: bool, workspace: str, software: str) -> None:
    full_jobs, _ = discover_files(release)
    assert full_jobs, f"No matching full-period files found for release {release!r}; run --scan first"
    CACHE.mkdir(parents=True, exist_ok=True)

    todo = []
    for j in full_jobs:
        cp = _cache_path(j)
        if cp.exists() and "error" not in pickle.loads(cp.read_bytes()):
            continue
        todo.append(j)

    print(f"[parse] {len(full_jobs)} files ({len(full_jobs) - len(todo)} cached, {len(todo)} to parse) "
          f"mode={'local' if local else 'Coiled'}", flush=True)
    t0 = time.time()

    if todo and local:
        with cf.ProcessPoolExecutor(min(8, os.cpu_count() or 4)) as pool:
            for i, fut in enumerate(cf.as_completed([pool.submit(parse_task, j) for j in todo]), 1):
                r = fut.result()
                _cache_path(r).write_bytes(pickle.dumps(r))
                status = f"FAILED: {r['error']}" if "error" in r else "OK"
                print(f"  [{i}/{len(todo)}] {r['freq']}/{r['grid']}/{r['var']}: {status} ({time.time() - t0:.0f}s)", flush=True)
    elif todo:
        from distributed import as_completed
        with remote_cluster("parse", workspace, software, n=min(24, len(todo))) as client:
            futs = [client.submit(parse_task, j, retries=1, pure=False) for j in todo]
            for i, fut in enumerate(as_completed(futs), 1):
                r = fut.result()
                _cache_path(r).write_bytes(pickle.dumps(r))
                status = f"FAILED: {r['error']}" if "error" in r else "OK"
                print(f"  [{i}/{len(todo)}] {r['freq']}/{r['grid']}/{r['var']}: {status} ({time.time() - t0:.0f}s)", flush=True)

    bad = [r for r in load_cached(release) if "error" in r]
    if bad:
        print(f"\n[parse] {len(bad)} file(s) FAILED:", flush=True)
        for r in bad:
            print(f"  - {r['path']}: {r['error']}")
        raise SystemExit(2)
    print(f"[parse] All {len(full_jobs)} files cached cleanly in {CACHE}", flush=True)


# ------------------------------- build ------------------------------------- #

def array_fill(r: dict) -> tuple[str, float]:
    c, k = r["chk"], r["chk"]["classes"]
    assert c["nchunks"] == c["expected_chunks"], f"{r['path']}: unwritten chunks"
    assert k["other"] == 0, f"{r['path']}: out-of-range garbage values detected: {k}"
    kinds = [kk for kk in ("nan", "attr", "hdf") if k[kk]]
    assert len(kinds) <= 1, f"{r['path']}: mixes multiple fill sentinels: {k}"
    kind = kinds[0] if kinds else ("nan" if c["attr_fill"] is None or np.isnan(c["attr_fill"]) else "attr")
    value = {"attr": c["attr_fill"], "hdf": c["hdf_fill"], "nan": float("nan")}[kind]
    return kind, float(value)


def coords_attr_for(grid: str, dims: tuple[str, ...], existing_group) -> str | None:
    if grid == "raw":
        h = tuple(d for d in dims if d in ("jh", "jq", "ih", "iq"))
        return GRID_COORDS.get(h)
    arrays = dict(existing_group.arrays())
    coord_names = {
        n for n, a in arrays.items()
        if len(a.metadata.dimension_names or ()) == 1 and (a.metadata.dimension_names or ())[0] == n
    }
    cs = [d for d in dims if d in coord_names]
    return " ".join(cs) if cs else None


def write_virtual_array_ic2(session_store, group_path: str, var: str, r: dict, coords_attr: str | None) -> int:
    """Write zarr.json + Icechunk v2 VirtualChunkSpecs directly into `group_path/var`."""
    import icechunk as ic
    from zarr.core.sync import sync

    kind, fill_val = array_fill(r)
    ma = r["ma"]
    doc = ma.metadata.to_dict()
    doc["fill_value"] = "NaN" if np.isnan(fill_val) else float(np.float32(fill_val))
    doc["dimension_names"] = list(r["chk"]["dims"])

    attrs = dict(r["chk"]["clean_attrs"])
    if kind != "nan" and not np.isnan(fill_val):
        v32 = float(np.float32(fill_val))
        attrs["_FillValue"] = base64.b64encode(np.float64(v32).tobytes()).decode()
        attrs["missing_value"] = v32
    if coords_attr:
        attrs["coordinates"] = coords_attr
    doc["attributes"] = attrs

    node = f"{group_path.strip('/')}/{var}"
    _write_json(session_store, f"{node}/zarr.json", doc)

    refs = [
        ic.VirtualChunkSpec(
            [int(x) for x in key.split(".")],
            ent["path"],
            int(ent["offset"]),
            int(ent["length"]),
        )
        for key, ent in ma.manifest.dict().items()
    ]
    failed = sync(session_store.set_virtual_refs_async("/" + node, refs, validate_containers=True))
    if failed:
        raise ValueError(f"{node}: {len(failed)} virtual refs point outside authorized containers")
    return len(refs)


def phase_build(release: str, overwrite: bool) -> None:
    import xarray as xr
    import zarr
    from arraylake import Client

    results = load_cached(release)
    assert results and not [r for r in results if "error" in r], "Run --parse cleanly before --build"

    repo = Client().get_repo(REPO)
    if BRANCH not in repo.list_branches():
        tip = repo.lookup_branch("main")
        repo.create_branch(BRANCH, tip)
        print(f"Created scratch branch {BRANCH!r} from main ({tip})", flush=True)

    by_target: dict[str, list[dict]] = defaultdict(list)
    for r in results:
        by_target[target_group_of(r["freq"], r["grid"])].append(r)

    # NOAA's NEP *_rotate files label horizontal dims yh/xh; map to nep10k-hindcast's jh/ih
    dim_map = {"yh": "jh", "xh": "ih", "yq": "jq", "xq": "iq"}

    for tg, rs in sorted(by_target.items()):
        ro_store = repo.readonly_session(branch=BRANCH).store
        ds_existing = xr.open_zarr(ro_store, group=tg, consolidated=False, zarr_format=3)
        repo_time = ds_existing["time"].values

        session = repo.writable_session(BRANCH)
        zgrp = zarr.open_group(session.store, path=tg, mode="r+")
        existing_arrays = dict(zgrp.arrays())
        written = 0

        for r in sorted(rs, key=lambda x: x["var"]):
            var = r["var"]
            if var in existing_arrays and not overwrite:
                print(f"  [{tg}] skipping {var} (already exists; pass --overwrite to replace)", flush=True)
                continue

            # 1. Verify decoded time matches existing group exactly
            file_time = decode_days(r["chk"]["time_units"], r["chk"]["time_values"])
            assert file_time.shape == repo_time.shape and (file_time == repo_time).all(), (
                f"{r['path']}: decoded time axis does not match {tg}/time"
            )

            # 2. Normalize yh/xh -> jh/ih and verify every dimension exists with matching length/values
            src_dims = tuple(r["chk"]["dims"])
            dst_dims = tuple(dim_map.get(d, d) for d in src_dims)
            for i, (src_d, dst_d) in enumerate(zip(src_dims, dst_dims)):
                assert dst_d in existing_arrays, (
                    f"{tg}: required dimension {dst_d!r} (from {src_d!r}) missing from group"
                )
                assert existing_arrays[dst_d].shape == (r["chk"]["shape"][i],), (
                    f"{r['path']}: {src_d} length {r['chk']['shape'][i]} != {tg}/{dst_d} length {existing_arrays[dst_d].shape}"
                )
                if src_d in r["chk"]["coords_hashes"]:
                    got_hash = hash_f8(np.asarray(existing_arrays[dst_d][...], "float64"))
                    assert got_hash == r["chk"]["coords_hashes"][src_d], (
                        f"{r['path']}: coordinate {src_d!r} values differ from {tg}/{dst_d}"
                    )

            r_norm = {**r, "chk": {**r["chk"], "dims": dst_dims}}
            coords_attr = coords_attr_for(r["grid"], dst_dims, zgrp)
            if var in existing_arrays and overwrite:
                del zgrp[var]
            n_refs = write_virtual_array_ic2(session.store, tg, var, r_norm, coords_attr)
            kind, fv = array_fill(r)
            print(f"  [{tg}/{var}] dims={dst_dims} chunks={r['chk']['chunks']} "
                  f"fill={kind}({fv:g}) coords={coords_attr!r} ({n_refs} virtual refs)", flush=True)
            written += 1

        if written:
            snap = session.commit(f"Add {written} missing *_rotate virtual variables to {tg} ({release})")
            print(f"Committed {snap} on branch {BRANCH!r} ({tg})\n", flush=True)


# ------------------------------- validate ---------------------------------- #

def window_task(store, tg: str, var: str, windows: dict) -> list:
    import zarr
    arr = zarr.open_group(store, mode="r", path=tg)[var]
    bad = []
    for idx, want in windows.items():
        sl = chunk_slices(arr.shape, arr.chunks, idx)
        for attempt in range(4):
            try:
                a = arr[sl]
                break
            except Exception:  # noqa: BLE001
                if attempt == 3:
                    raise
        if sha(a) != want:
            bad.append((tg, var, idx))
    return bad


def pick_windows(truth: dict, max_windows: int) -> list[tuple[tuple[int, ...], str]]:
    items = sorted(truth.items())
    if max_windows <= 0 or len(items) <= max_windows:
        return items
    # Always includes items[0] (first corner) and items[-1] (last partial edge chunk)
    idxs = np.round(np.linspace(0, len(items) - 1, max_windows)).astype(int)
    return [items[i] for i in sorted(set(idxs))]


def phase_validate(release: str, local: bool, workspace: str, software: str, max_windows: int = 0) -> None:
    import xarray as xr
    import zarr
    from arraylake import Client

    results = load_cached(release)
    assert results, "No cached parse results found"
    repo = Client().get_repo(REPO)
    store = repo.readonly_session(branch=BRANCH).store

    by_target = defaultdict(list)
    for r in results:
        by_target[target_group_of(r["freq"], r["grid"])].append(r)

    # 1. Consumer-level Xarray check (1 spatial chunk per variable, parallelized)
    spatial = {"jh", "ih", "jq", "iq", "lat", "lon"}
    for tg, rs in sorted(by_target.items()):
        ds = xr.open_zarr(store, group=tg, consolidated=False, zarr_format=3)

        def check_xr(r, ds=ds, tg=tg):
            v = r["var"]
            assert v in ds.data_vars, f"{tg}: {v} missing when opened with xarray"
            if r["grid"] == "raw":
                assert any(c.startswith("geolon") for c in ds[v].coords), f"{tg}/{v}: 2-D geolon/geolat not attached"
            sel = {d: (slice(0, 200) if d in spatial else 0) for d in ds[v].dims}
            sample = ds[v].isel(sel).values
            leaked = int((np.abs(np.nan_to_num(sample, nan=0.0)) > 1e19).sum())
            assert leaked == 0, f"{tg}/{v}: {leaked} unmasked 1e20/9.97e36 fill cells leaked through xarray!"

        with cf.ThreadPoolExecutor(16) as pool:
            list(pool.map(check_xr, rs))
        print(f"  [xarray] {tg}: all {len(rs)} *_rotate variables open cleanly with proper coords & NaN masking", flush=True)

    # 2. Bit-exact SHA-1 chunk window check (flattened across 16 threads)
    if local:
        zgroups = {tg: zarr.open_group(store, mode="r", path=tg) for tg in by_target}
        flat_items = [
            (target_group_of(r["freq"], r["grid"]), r["var"], idx, want)
            for r in results
            for idx, want in pick_windows(r["truth"], max_windows)
        ]
        print(f"  [sha1] validating {len(flat_items)} chunk windows across {len(results)} arrays (16 threads)...", flush=True)
        t0 = time.time()
        bad = []

        def check_one(item):
            tg, var, idx, want = item
            arr = zgroups[tg][var]
            sl = chunk_slices(arr.shape, arr.chunks, idx)
            for attempt in range(4):
                try:
                    a = arr[sl]
                    break
                except Exception:  # noqa: BLE001
                    if attempt == 3:
                        raise
            return None if sha(a) == want else (tg, var, idx)

        with cf.ThreadPoolExecutor(16) as pool:
            for n, err in enumerate(pool.map(check_one, flat_items), 1):
                if err is not None:
                    bad.append(err)
                if n % 50 == 0 or n == len(flat_items):
                    print(f"    checked {n}/{len(flat_items)} windows ({time.time() - t0:.0f}s)", flush=True)
        n_checked = len(flat_items)
    else:
        jobs = [
            (target_group_of(r["freq"], r["grid"]), r["var"], dict(pick_windows(r["truth"], max_windows)))
            for r in results
        ]
        bad = []
        with remote_cluster("validate", workspace, software, n=min(16, len(jobs))) as client:
            futs = [client.submit(window_task, store, tg, v, tr, pure=False, retries=2) for tg, v, tr in jobs]
            for f in futs:
                bad.extend(f.result())
        n_checked = sum(len(j[2]) for j in jobs)

    assert not bad, f"SHA-1 chunk mismatches found: {bad[:5]}"
    print(f"  [sha1] OK: {n_checked} sampled chunk windows across {len(results)} arrays match S3 NetCDFs bit-for-bit", flush=True)

# ------------------------------- promote ----------------------------------- #

def phase_promote() -> None:
    from arraylake import Client
    repo = Client().get_repo(REPO)
    main_tip = repo.lookup_branch("main")
    branch_tip = repo.lookup_branch(BRANCH)

    # Ensure main has not moved since add-rotate-vars was branched (true fast-forward)
    branch_ancestors = {snap.id for snap in repo.ancestry(branch=BRANCH)}
    assert main_tip in branch_ancestors, (
        f"main ({main_tip}) has new commits not in {BRANCH!r}; "
        f"delete {BRANCH!r} and re-run --build so nothing on main is overwritten."
    )

    tag_name = f"before-rotate-{main_tip[:8]}"
    if tag_name not in repo.list_tags():
        repo.create_tag(tag_name, main_tip)
    repo.reset_branch("main", branch_tip, from_snapshot_id=main_tip)
    repo.delete_branch(BRANCH)
    print(f"Promoted {BRANCH!r} ({branch_tip}) -> main (previous main tagged {tag_name!r})", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group(required=True)
    for flag in ("scan", "parse", "build", "validate", "promote"):
        g.add_argument(f"--{flag}", action="store_true")
    ap.add_argument("--release", default=DEFAULT_RELEASE, help=f"S3 release dir (default: {DEFAULT_RELEASE}; use '' with --scan for all)")
    ap.add_argument("--local", action="store_true", help="Run --parse / --validate locally without Coiled")
    ap.add_argument("--max-windows", type=int, default=0, help="--validate: cap windows per array (0 = all cached)")
    ap.add_argument("--overwrite", action="store_true", help="Overwrite if a target variable already exists on the branch")
    ap.add_argument("--workspace", default=os.environ.get("COILED_WORKSPACE", "earthmover-devs"))
    ap.add_argument("--software", default=os.environ.get("COILED_SOFTWARE", "cefi-ingest-2"))
    args = ap.parse_args()

    if args.scan:
        phase_scan(args.release or None)
    elif args.parse:
        phase_parse(args.release, args.local, args.workspace, args.software)
    elif args.build:
        phase_build(args.release, args.overwrite)
    elif args.validate:
        phase_validate(args.release, args.local, args.workspace, args.software, args.max_windows)
    elif args.promote:
        phase_promote()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())