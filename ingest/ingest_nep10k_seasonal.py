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
"""Ingest NEP seasonal forecast (r20260716) and seasonal reforecast (r20250922) directly into the
restructured layout: `noaa-cefi/nep10k-seasonal-{forecast,reforecast}`.

Groups written per repo:
  native/static   37 native static arrays (34 from ocean_static.nc + CELL_AREA/COSROT/SINROT from ice_static.nc on
                  (jh, ih); gap-free geolon/geolat/geolon_c/geolat_c from nep10k-hindcast; land fill -> NaN)
  native/monthly  Virtual FMRC (time=init, member=1..10, step=0..11, jh=816, ih=342): btm_o2, tob, tos + *_anom
  regrid/monthly  Virtual FMRC (time=init, member=1..10, step=0..11, lat=815, lon=341): btm_o2, tob, tos + *_anom

Usage:
  ./ingest/ingest_nep10k_seasonal.py --product forecast --parse
  ./ingest/ingest_nep10k_seasonal.py --product forecast --dry-run
  ./ingest/ingest_nep10k_seasonal.py --product forecast --write
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures as cf
import hashlib
import io
import itertools
import json
import os
import pickle
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from utilities import _write_json  # noqa: E402

ORG = "noaa-cefi"
HINDCAST_REPO = f"{ORG}/nep10k-hindcast"
BUCKET = "noaa-oar-cefi-regional-mom6-pds"
SOURCE_URL = f"s3://{BUCKET}"
NICKNAME = BUCKET
SOURCE_NICKNAME = f"{BUCKET}-source"
REGION = "us-east-1"
GRIDS = ("raw", "regrid")
NSTEP = 12
MEMBERS = tuple(range(1, 11))

PRODUCTS = {
    "forecast": {
        "repo": f"{ORG}/nep10k-seasonal-forecast",
        "exp": "seasonal_forecast",
        "release": "r20260716",
        "transpose": True,
        "full_inits": ("202610",),
        "desc": (
            "NOAA CEFI MOM6 NE Pacific (nep10k) seasonal forecast, monthly, r20260716. "
            "Groups: native/{monthly,static}, regrid/monthly. Virtual FMRC (time=init, member, step) incl. *_anom."
        ),
    },
    "reforecast": {
        "repo": f"{ORG}/nep10k-seasonal-reforecast",
        "exp": "seasonal_reforecast",
        "release": "r20250922",
        "transpose": False,
        "full_inits": ("199304", "200810", "202410"),
        "desc": (
            "NOAA CEFI MOM6 NE Pacific (nep10k) seasonal reforecast, monthly, r20250922. "
            "Groups: native/{monthly,static}, regrid/monthly. Virtual FMRC (time=init, member, step) incl. *_anom."
        ),
    },
}

SCALARS = ("init", "month", "valid_time")
LOADABLE = ["lead", "member", "jh", "ih", "lat", "lon", *SCALARS]
TIME_ENCODING = {"units": "days since 1993-01-01 00:00:00", "calendar": "gregorian", "dtype": "float64"}
NAN_FILL_B64 = base64.b64encode(np.float64(np.nan).tobytes()).decode()
DEGREE_UNITS = {"degrees_east", "degree_east", "degrees_north", "degree_north"}
DROP_VAR_ATTRS = (
    "_FillValue", "missing_value", "coordinates",
    "_Netcdf4Coordinates", "_Netcdf4Dimid",
    "DIMENSION_LIST", "REFERENCE_LIST", "CLASS", "NAME",
)
DROP_FILE_ATTRS = (
    "coordinates", "title", "cefi_filename", "cefi_ori_filename",
    "cefi_variable", "cefi_init_date", "associated_files",
)

Q_VARS = {"geolon_c", "geolat_c", "wet_c", "areacello_bu", "Coriolis"}
U_VARS = {"geolon_u", "geolat_u", "wet_u", "dxCu", "dyCu", "areacello_cu"}
V_VARS = {"geolon_v", "geolat_v", "wet_v", "dxCv", "dyCv", "areacello_cv"}
GEO_ALL = {"geolon", "geolat", "geolon_c", "geolat_c", "geolon_u", "geolat_u", "geolon_v", "geolat_v"}
GRID_COORDS = {
    ("jh", "ih"): "geolon geolat",
    ("jq", "iq"): "geolon_c geolat_c",
    ("jh", "iq"): "geolon_u geolat_u",
    ("jq", "ih"): "geolon_v geolat_v",
}


def cfg_of(product: str) -> dict:
    c = PRODUCTS[product]
    assert len(c["desc"]) <= 255, len(c["desc"])
    return c


def prefix_of(product: str, grid: str) -> str:
    c = cfg_of(product)
    return f"northeast_pacific/full_domain/{c['exp']}/monthly/{grid}/{c['release']}/"


def cache_dir(product: str) -> Path:
    return Path(__file__).resolve().parent / ".cache" / f"nep10k_seasonal_{product}"


def target_group(grid: str) -> str:
    return "native/monthly" if grid == "raw" else "regrid/monthly"


_SHARED_STORE = None


def source_store():
    global _SHARED_STORE
    if _SHARED_STORE is None:
        import obstore as obs
        _SHARED_STORE = obs.store.S3Store(
            BUCKET,
            region=REGION,
            skip_signature=True,
            client_options={"timeout": "300s", "connect_timeout": "30s"},
        )
    return _SHARED_STORE


class Reader(io.RawIOBase):
    def __init__(self, r): self.r = r
    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.r.tell()
    def seek(self, o, w=0): return self.r.seek(o, w)
    def readinto(self, b):
        d = bytes(self.r.read(len(b)))
        b[:len(d)] = d
        return len(d)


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


def sha(a) -> str:
    return hashlib.sha1(np.ascontiguousarray(a, dtype="<f4").tobytes()).hexdigest()


def hash_f8(a) -> str:
    return hashlib.sha1(np.ascontiguousarray(a, dtype="<f8").tobytes()).hexdigest()


def chunk_slices(shape, chunks, idx):
    return tuple(slice(i * c, min((i + 1) * c, n)) for i, c, n in zip(idx, chunks, shape))


def list_nc(store, product: str, grid: str) -> list[str]:
    return sorted(
        o["path"]
        for b in store.list(prefix=prefix_of(product, grid))
        for o in b
        if o["path"].endswith(".nc")
    )


def parse_name(path: str) -> tuple[str, str] | None:
    name = path.rsplit("/", 1)[-1]
    if name.endswith("_static.nc"):
        return None
    return name.split(".", 1)[0], name.rsplit(".i", 1)[1].removesuffix(".nc")


def classify_values(a: np.ndarray, attr_fill: float | None, hdf_fill: float, cls: dict) -> None:
    nan = np.isnan(a)
    at = (a == np.float32(attr_fill)) if (attr_fill is not None and not np.isnan(attr_fill)) else np.zeros(a.shape, bool)
    hd = (a == np.float32(hdf_fill)) if not np.isnan(hdf_fill) else np.zeros(a.shape, bool)
    big = np.abs(np.nan_to_num(a, nan=0.0)) > 1e15
    cls["nan"] += int(nan.sum())
    cls["attr"] += int(at.sum())
    cls["hdf"] += int((hd & ~at).sum())
    cls["other"] += int((big & ~at & ~hd).sum())
    cls["valid"] += int((~nan & ~big).sum())


# --------------------------------------------------------------------------- #
# Phase 1: Parse (supports both chunked and contiguous HDF5 datasets)
# --------------------------------------------------------------------------- #

def parse_task(path: str, product: str, grid: str, init: str, var: str, retries: int = 4) -> dict:
    import random
    import traceback

    for attempt in range(1, retries + 1):
        try:
            return _parse_file(path, product, grid, init, var)
        except (AssertionError, ValueError, KeyError) as exc:
            return {
                "path": path, "grid": grid, "init": init, "var": var,
                "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                "trace": traceback.format_exc()[-1500:],
            }
        except Exception as exc:  # noqa: BLE001 — catches obstore GenericError + OSError
            if attempt == retries:
                return {
                    "path": path, "grid": grid, "init": init, "var": var,
                    "error": f"{type(exc).__name__} (after {retries} attempts): {str(exc)[:300]}",
                    "trace": traceback.format_exc()[-1500:],
                }
            time.sleep((1.5 ** attempt) + random.uniform(0.2, 1.0))


def _parse_file(path: str, product: str, grid: str, init: str, var: str) -> dict:
    import h5py
    import obstore as obs
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from virtualizarr.parsers import HDFParser

    store = source_store()
    raw_bytes = bytes(obs.get(store, path).bytes())
    mem_store = obs.store.MemoryStore()
    obs.put(mem_store, path, raw_bytes)
    f = h5py.File(io.BytesIO(raw_bytes), "r")

    try:
        file_attrs = {k: _json_safe(v) for k, v in f.attrs.items() if k not in DROP_FILE_ATTRS}
        chk: dict = {
            "member": tuple(int(m) for m in np.asarray(f["member"][:]).ravel()),
            "lead": tuple(int(k) for k in np.asarray(f["lead"][:]).ravel()),
            "lead_units": _json_safe(f["lead"].attrs.get("units", "")),
            "init_units": str(_json_safe(f["init"].attrs["units"])),
            "init_value": int(np.asarray(f["init"][()]).ravel()[0]),
            "month": int(np.asarray(f["month"][()]).ravel()[0]),
            "valid_time": None if "valid_time" not in f else tuple(int(v) for v in np.asarray(f["valid_time"][:]).ravel()),
            "valid_time_units": None if "valid_time" not in f else str(_json_safe(f["valid_time"].attrs["units"])),
            "file_attrs": file_attrs,
        }

        coord_arrays = {}
        for c in ("jh", "ih", "lat", "lon"):
            if c in f:
                vals = np.asarray(f[c][:], dtype="float64")
                chk[f"coord_{c}"] = hash_f8(vals)
                c_attrs = {k: _json_safe(v) for k, v in f[c].attrs.items() if k not in DROP_VAR_ATTRS}
                coord_arrays[c] = (vals, c_attrs)

        names = (var, f"{var}_anom")
        for nm in names:
            assert nm in f, f"{path}: expected array {nm!r} missing"

        chunked_names = [nm for nm in names if f[nm].chunks is not None]

        vz_ds = None
        if chunked_names:
            reg = ObjectStoreRegistry({SOURCE_URL: mem_store})
            other_3d = [k for k in f.keys() if k not in chunked_names and getattr(f[k], "ndim", 0) >= 3]
            drop = sorted(set(other_3d + list(SCALARS)))
            vz_ds = vz.open_virtual_dataset(
                f"{SOURCE_URL}/{path}",
                registry=reg,
                parser=HDFParser(drop_variables=drop or None),
                loadable_variables=[c for c in LOADABLE if c not in SCALARS],
                decode_times=False,
            )

        is_full = init in cfg_of(product)["full_inits"]
        arrays_meta: dict = {}
        truth: dict = {}

        for nm in names:
            d = f[nm]
            assert d.ndim == 4 and d.dtype == np.float32, f"{path}/{nm}: unexpected {d.shape} {d.dtype}"
            dims = tuple(d.dims[i][0].name.lstrip("/") for i in range(4))
            attr_fill = d.attrs.get("_FillValue")
            attr_fill = None if attr_fill is None else float(np.asarray(attr_fill).ravel()[0])
            hdf_fill = float(np.asarray(d.fillvalue).ravel()[0])
            clean_attrs = {k: _json_safe(v) for k, v in d.attrs.items() if k not in DROP_VAR_ATTRS}
            cls = {"nan": 0, "attr": 0, "hdf": 0, "other": 0, "valid": 0}
            t_win: dict = {}

            if d.chunks is None:
                assert nm != var, f"{path}/{nm}: expected chunked HDF5 dataset, got chunks=None"
                ref_chunks = tuple(int(x) for x in f[var].chunks)
                grid_shape = tuple(-(-n // c) for n, c in zip(d.shape, ref_chunks))
                if is_full:
                    pick = list(itertools.product(*[range(n) for n in grid_shape]))
                else:
                    seed = int(hashlib.sha1(f"{grid}/{init}/{nm}".encode()).hexdigest()[:8], 16)
                    rng = np.random.default_rng(seed)
                    pick = [tuple(int(rng.integers(n)) for n in grid_shape)]
                full_arr = np.asarray(d[...], dtype=np.float32)
                for idx in pick:
                    block = full_arr[chunk_slices(d.shape, ref_chunks, idx)]
                    t_win[idx] = sha(block)
                    classify_values(block, attr_fill, hdf_fill, cls)

                arrays_meta[nm] = {
                    "dims": dims,
                    "shape": tuple(int(x) for x in d.shape),
                    "chunks": None,
                    "contiguous": True,
                    "attr_fill": attr_fill,
                    "hdf_fill": hdf_fill,
                    "clean_attrs": clean_attrs,
                    "zarr_meta": None,
                    "manifest": {},
                    "classes": cls,
                }
            else:
                eff_chunks = tuple(int(x) for x in d.chunks)
                grid_shape = tuple(-(-n // c) for n, c in zip(d.shape, eff_chunks))
                expected = int(np.prod(grid_shape))
                n_hdf = int(d.id.get_num_chunks())
                ma = vz_ds[nm].data
                m_dict = ma.manifest.dict()
                assert n_hdf == expected and len(m_dict) == expected and int(d.id.get_storage_size()) > 0, (
                    f"{path}/{nm}: incomplete chunks (hdf={n_hdf}, manifest={len(m_dict)}, expected={expected})"
                )
                zarr_meta = ma.metadata.to_dict()
                manifest = {
                    tuple(int(x) for x in k.split(".")): (f"{SOURCE_URL}/{path}", int(ent["offset"]), int(ent["length"]))
                    for k, ent in m_dict.items()
                }
                if is_full:
                    pick = list(itertools.product(*[range(n) for n in grid_shape]))
                else:
                    seed = int(hashlib.sha1(f"{grid}/{init}/{nm}".encode()).hexdigest()[:8], 16)
                    rng = np.random.default_rng(seed)
                    pick = [tuple(int(rng.integers(n)) for n in grid_shape)]
                for idx in pick:
                    block = d[chunk_slices(d.shape, eff_chunks, idx)]
                    t_win[idx] = sha(block)
                    classify_values(block, attr_fill, hdf_fill, cls)

                arrays_meta[nm] = {
                    "dims": dims,
                    "shape": tuple(int(x) for x in d.shape),
                    "chunks": eff_chunks,
                    "contiguous": False,
                    "attr_fill": attr_fill,
                    "hdf_fill": hdf_fill,
                    "clean_attrs": clean_attrs,
                    "zarr_meta": zarr_meta,
                    "manifest": manifest,
                    "classes": cls,
                }

            if t_win:
                truth[nm] = t_win

        return {
            "path": path, "grid": grid, "init": init, "var": var,
            "chk": chk, "coords": coord_arrays if init == cfg_of(product)["full_inits"][0] else {},
            "arrays": arrays_meta, "truth": truth,
        }
    finally:
        f.close()


def _cache_file(product: str, grid: str, init: str, var: str) -> Path:
    return cache_dir(product) / f"{grid}__{init}__{var}.pkl"


def load_cached(product: str) -> list[dict]:
    cdir = cache_dir(product)
    return [pickle.loads(p.read_bytes()) for p in sorted(cdir.glob("*.pkl"))]

# --------------------------------------------------------------------------- #
# PRE-FLIGHT CHECKS
# --------------------------------------------------------------------------- #

def _preflight_worker(job: tuple[str, str, str, str, bool]) -> tuple[list[str], list[tuple]]:
    import h5py
    import obstore as obs

    grid, var, _, path, check_extra_vars = job
    store = source_store()
    local_issues: list[str] = []
    local_sigs: list[tuple] = []
    expected_vars = {var, f"{var}_anom"} | ({"geolon", "geolat"} if grid == "raw" else set())

    with h5py.File(Reader(obs.open_reader(store, path, buffer_size=128 * 1024)), "r") as f:
        if check_extra_vars:
            found_2d = {k for k in f.keys() if isinstance(f[k], h5py.Dataset) and len(f[k].shape) >= 2}
            extra = found_2d - expected_vars
            if extra:
                local_issues.append(f"[EXTRA VAR] {path}: unexpected dataset(s) {sorted(extra)}")

        for nm in (var, f"{var}_anom"):
            if nm not in f:
                local_issues.append(f"[MISSING VAR] {path}: missing {nm!r}")
                continue
            d = f[nm]
            if d.chunks is None:
                local_issues.append(f"[UNCHUNKED / NON-VIRTUAL] {path}/{nm}: chunks=None (compression={d.compression})")
            attr_fill = d.attrs.get("_FillValue")
            attr_fill = None if attr_fill is None else float(np.asarray(attr_fill).ravel()[0])
            local_sigs.append((grid, nm, d.shape, d.chunks, d.compression, str(d.dtype), repr(attr_fill)))

    return local_issues, local_sigs


def phase_preflight(product: str, workers: int = 8, scan_all: bool = False) -> int:
    store = source_store()
    t0 = time.time()
    issues: list[str] = []
    sigs: dict[tuple[str, str], set] = defaultdict(set)
    by_gv: dict[tuple[str, str], list[tuple[str, str, float]]] = defaultdict(list)

    # 1. Fast S3 listing check across 100% of files (~0.4s)
    raw_pre = prefix_of(product, "raw")
    raw_listing = {o["path"] for b in store.list(prefix=raw_pre) for o in b}
    for st in ("ocean_static.nc", "ice_static.nc"):
        if raw_pre + st not in raw_listing:
            issues.append(f"[MISSING STATIC] {raw_pre + st}")

    for grid in GRIDS:
        pre = prefix_of(product, grid)
        for b in store.list(prefix=pre):
            for o in b:
                if not o["path"].endswith(".nc"):
                    continue
                info = parse_name(o["path"])
                if info:
                    var, init = info
                    by_gv[(grid, var)].append((init, o["path"], o["size"] / 1e6))

    init_sets = {gv: frozenset(x[0] for x in rows) for gv, rows in by_gv.items()}
    if len(set(init_sets.values())) > 1:
        issues.append(
            f"[INIT MISMATCH] Inconsistent init counts across (grid, var): "
            f"{ {k: len(v) for k, v in init_sets.items()} }"
        )

    # 2. Pick anchors + random sample + any file whose S3 byte size deviates >15% from median
    anchor_inits = set(cfg_of(product)["full_inits"])
    jobs: list[tuple[str, str, str, str, bool]] = []
    n_outliers = 0

    for (grid, var), rows in sorted(by_gv.items()):
        rows.sort(key=lambda x: x[0])
        med_mb = float(np.median([x[2] for x in rows]))
        inits = [x[0] for x in rows]
        rng = np.random.default_rng(int(hashlib.sha1(f"{product}/{grid}/{var}".encode()).hexdigest()[:8], 16))
        rand_picks = set(rng.choice(inits, size=min(3, len(inits)), replace=False).tolist())
        must_check = anchor_inits | {inits[0], inits[-1]} | rand_picks

        for init, path, mb in rows:
            is_size_outlier = abs(mb - med_mb) > 0.15 * med_mb
            if is_size_outlier:
                n_outliers += 1
            if scan_all or init in must_check or is_size_outlier:
                jobs.append((grid, var, init, path, init in anchor_inits))

    total_files = sum(len(v) for v in by_gv.values())
    mode = "full" if scan_all else f"smart sample + {n_outliers} size outlier(s)"
    print(f"[preflight:{product}] Scanning {len(jobs)}/{total_files} S3 headers ({mode}, {workers} processes)...", flush=True)

    with cf.ProcessPoolExecutor(min(workers, max(1, len(jobs)))) as pool:
        for i, (loc_iss, loc_sigs) in enumerate(pool.map(_preflight_worker, jobs), 1):
            issues.extend(loc_iss)
            for s in loc_sigs:
                sigs[(s[0], s[1])].add(s[2:])
            if i % 50 == 0 or i == len(jobs):
                print(f"  [preflight:{product}] {i}/{len(jobs)} files ({time.time() - t0:.1f}s)", flush=True)

    for (grid, nm), variants in sorted(sigs.items()):
        bv = nm.removesuffix("_anom")
        mb_vals = [x[2] for x in by_gv[(grid, bv)]]
        size_str = f"{min(mb_vals):.1f}..{max(mb_vals):.1f} MB"
        if len(variants) > 1:
            issues.append(f"[INCONSISTENT LAYOUT] {grid}/{nm} varies across inits: {variants}")
        shape, chunks, comp, dt, fv = next(iter(variants))
        status = "WARN (NON-VIRTUAL!)" if chunks is None else "OK (virtual-ready)"
        print(
            f"  [{status:19s}] {grid:6s}/{nm:12s} | shape={shape} | chunks={str(chunks):18s} "
            f"| comp={str(comp):5s} | _FillValue={fv:6s} | file_size={size_str}",
            flush=True,
        )

    print(f"[preflight:{product}] Completed in {time.time() - t0:.1f}s.", flush=True)
    if issues:
        print(f"\n[preflight:{product}] FAILED — {len(issues)} upstream fidelity / virtualization issue(s):")
        for msg in issues[:15]:
            print(f"  ! {msg}")
        if len(issues) > 15:
            print(f"  ... and {len(issues) - 15} more.")
        return 2

    print(f"[preflight:{product}] PASSED — all checked variables are chunked, uniform, and ready for pure virtualization.")
    return 0

# --------------------------------------------------------------------------- #
# PARSE
# --------------------------------------------------------------------------- #

def phase_parse(product: str, workers: int) -> None:
    store = source_store()
    cdir = cache_dir(product)
    cdir.mkdir(parents=True, exist_ok=True)

    all_jobs = []
    for grid in GRIDS:
        for p in list_nc(store, product, grid):
            info = parse_name(p)
            if info:
                all_jobs.append((p, product, grid, info[1], info[0]))

    todo = []
    for job in all_jobs:
        cf_path = _cache_file(product, job[2], job[3], job[4])
        if cf_path.exists() and "error" not in pickle.loads(cf_path.read_bytes()):
            continue
        todo.append(job)

    print(f"[parse:{product}] {len(all_jobs)} files ({len(all_jobs) - len(todo)} cached, {len(todo)} to parse, "
          f"{workers} local processes)", flush=True)
    t0 = time.time()
    n_bad = 0

    if todo:
        with cf.ThreadPoolExecutor(workers) as pool:
            futs = [pool.submit(parse_task, *j) for j in todo]
            for i, fut in enumerate(cf.as_completed(futs), 1):
                r = fut.result()
                _cache_file(product, r["grid"], r["init"], r["var"]).write_bytes(pickle.dumps(r))
                if "error" in r:
                    n_bad += 1
                    print(f"  FAILED {r['path']}: {r['error']}", flush=True)
                if i % 25 == 0 or i == len(todo):
                    print(f"  [parse:{product}] {i}/{len(todo)} ({n_bad} failed) ({time.time() - t0:.0f}s)", flush=True)

    bad = [r for r in load_cached(product) if "error" in r]
    if bad:
        print(f"[parse:{product}] {len(bad)} failed file(s); re-run --parse to retry.", flush=True)
        for r in bad[:10]:
            print(f"  - {r['path']}: {r['error']}")
        raise SystemExit(2)
    print(f"[parse:{product}] All {len(all_jobs)} files cached OK in {cdir} ({time.time() - t0:.0f}s)", flush=True)


# --------------------------------------------------------------------------- #
# Statics (`native/static`): NetCDF3 or NetCDF4 + gap-free hindcast coords
# --------------------------------------------------------------------------- #

def _dims_of_static_2d(name: str) -> tuple[str, str]:
    if name in Q_VARS:
        return ("jq", "iq")
    if name in U_VARS:
        return ("jh", "iq")
    if name in V_VARS:
        return ("jq", "ih")
    return ("jh", "ih")


def _masked_f32(a: np.ndarray) -> np.ndarray:
    f = a.astype("float32")
    return np.where(np.abs(np.nan_to_num(f, nan=0.0)) > 1e19, np.float32(np.nan), f)


def _read_static_file(store, path: str) -> dict[str, tuple[tuple[str, ...], np.ndarray, dict]]:
    import h5py
    import obstore as obs
    from scipy.io import netcdf_file

    raw = bytes(obs.get(store, path).bytes())
    out = {}
    if raw[:4] == b"\x89HDF":
        f = h5py.File(io.BytesIO(raw), "r")
        for k in sorted(f.keys()):
            ds = f[k]
            dims = tuple(ds.dims[i][0].name.lstrip("/") if len(ds.dims[i]) else k for i in range(ds.ndim))
            arr = np.array(ds[()])
            arr = arr.astype(arr.dtype.newbyteorder("="))
            attrs = {ak: _json_safe(av) for ak, av in ds.attrs.items() if ak not in DROP_VAR_ATTRS}
            out[k] = (dims, arr, attrs)
    else:
        nc = netcdf_file(io.BytesIO(raw), mmap=False)
        for k, v in sorted(nc.variables.items()):
            arr = np.array(v.data)
            arr = arr.astype(arr.dtype.newbyteorder("="))
            attrs = {ak: _json_safe(getattr(v, ak)) for ak in v._attributes if ak not in DROP_VAR_ATTRS}
            out[k] = (tuple(v.dimensions), arr, attrs)
    return out


def build_static_plan(product: str, results: list[dict]) -> tuple[dict, str]:
    import h5py
    import obstore as obs
    import zarr
    from arraylake import Client

    store = source_store()
    raw_pre = prefix_of(product, "raw")
    ocean_path = raw_pre + "ocean_static.nc"
    ice_path = raw_pre + "ice_static.nc"
    ocean = _read_static_file(store, ocean_path)
    ice = _read_static_file(store, ice_path)

    hc_store = Client().get_repo(HINDCAST_REPO).readonly_session(branch="main").store
    hc_static = zarr.open_group(hc_store, path="native/static", mode="r")

    out = {}
    for n, (_, a, attrs) in ocean.items():
        if a.ndim == 1:
            if a.dtype.kind == "f" and attrs.get("units") in DEGREE_UNITS:
                attrs = {**attrs}
                attrs["nominal_units"] = attrs.pop("units")
            out[n] = ((n,), a, attrs)
        else:
            out[n] = (_dims_of_static_2d(n), _masked_f32(a), attrs)

    # Gap-free 2-D coordinates from nep10k-hindcast/native/static
    for n in ("geolon", "geolat", "geolon_c", "geolat_c"):
        g = np.asarray(hc_static[n][...], dtype="float32")
        assert np.isfinite(g).all(), f"hindcast {n} unexpectedly contains NaNs"
        ok = ~np.isnan(out[n][1])
        assert g.shape == out[n][1].shape and np.allclose(g[ok], out[n][1][ok], rtol=0, atol=1e-4), (
            f"{n}: release ocean_static.nc disagrees with nep10k-hindcast where unmasked"
        )
        c_attrs = {
            **out[n][2],
            "comment": (
                "gap-free values from noaa-cefi/nep10k-hindcast native/static; "
                "equal to this release's ocean_static.nc wherever unmasked (masked on land in static file)"
            ),
        }
        if n == "geolon":
            c_attrs["standard_name"] = "longitude"
        elif n == "geolat":
            c_attrs["standard_name"] = "latitude"
        out[n] = (out[n][0], g, c_attrs)

    for n in ("CELL_AREA", "COSROT", "SINROT"):
        _, a, attrs = ice[n]
        out[n] = (
            ("jh", "ih"),
            _masked_f32(a),
            {
                **attrs,
                "comment": "from ice_static.nc on the ocean's (jh, ih) dims (named yT, xT in file); land fill stored as NaN",
            },
        )

    for n in ("geolon", "geolat"):
        assert np.allclose(_masked_f32(ice[n][1]), _masked_f32(ocean[n][1]), rtol=0, atol=1e-4, equal_nan=True), (
            f"ice_static {n} differs from ocean_static {n}"
        )

    for n, (dims, a, attrs) in list(out.items()):
        if len(dims) == 2 and n not in GEO_ALL and dims in GRID_COORDS:
            out[n] = (dims, a, {**attrs, "coordinates": GRID_COORDS[dims]})

    # Cross-check land/sea mask against first init of raw `tos`
    tos_r = sorted((r for r in results if r["grid"] == "raw" and r["var"] == "tos"), key=lambda x: x["init"])[0]
    f_tos = h5py.File(Reader(obs.open_reader(store, tos_r["path"], buffer_size=512 * 1024)), "r")
    slab = np.asarray(f_tos["tos"][0, 0], dtype="float64")
    data_valid = np.isfinite(slab) & (np.abs(np.nan_to_num(slab, nan=0.0)) < 1e19)
    wet_ok = np.isfinite(out["wet"][1]) & (out["wet"][1] == 1)
    dep_ok = np.isfinite(out["deptho"][1]) & (out["deptho"][1] > 0)
    mismatches = {
        "data_not_wet": int((data_valid & ~wet_ok).sum()),
        "wet_no_data": int((wet_ok & ~data_valid).sum()),
        "data_no_depth": int((data_valid & ~dep_ok).sum()),
    }
    assert not any(mismatches.values()), f"Static land/sea mask mismatch vs {tos_r['path']}: {mismatches}"
    print(f"  [statics] {len(out)} arrays verified; wet==1 ({int(wet_ok.sum())} cells) matches raw tos bit-for-bit", flush=True)

    source_note = (
        f"{ocean_path} (34 fields/axes) and {ice_path} (CELL_AREA, COSROT, SINROT); "
        f"geolon/geolat/geolon_c/geolat_c from {HINDCAST_REPO}/native/static (gap-free on land)"
    )
    return out, source_note


# --------------------------------------------------------------------------- #
# Phase 2: Build Plan & Write Direct to Restructured Layout
# --------------------------------------------------------------------------- #

def decide_sentinel(per_init_meta: list[dict], label: str) -> tuple[str, float]:
    cls = {k: sum(m["classes"][k] for m in per_init_meta) for k in ("nan", "attr", "hdf", "other", "valid")}
    assert cls["other"] == 0, f"{label}: unexpected out-of-range values: {cls}"
    kinds = [k for k in ("nan", "attr", "hdf") if cls[k] > 0]
    assert len(kinds) <= 1, f"{label}: mixes multiple fill sentinels across files: {cls}"
    attr_vals = {repr(m["attr_fill"]) for m in per_init_meta}
    assert len(attr_vals) == 1, f"{label}: _FillValue attribute varies across inits: {attr_vals}"
    a0 = per_init_meta[0]["attr_fill"]
    kind = kinds[0] if kinds else ("nan" if (a0 is None or np.isnan(a0)) else "attr")
    val = {"nan": float("nan"), "attr": a0, "hdf": per_init_meta[0]["hdf_fill"]}[kind]
    return kind, float(val)


def valid_times_2d(inits: list[str]) -> np.ndarray:
    rows = []
    for init in inits:
        t0 = pd.Timestamp(f"{init[:4]}-{init[4:]}-01")
        rows.append([np.datetime64(t0 + pd.DateOffset(months=k), "ns") for k in range(NSTEP)])
    return np.array(rows, dtype="datetime64[ns]")


def build_plan(product: str, results: list[dict], allow_native_fallback: bool = False) -> dict:
    transpose = cfg_of(product)["transpose"]
    static_arrays, static_source = build_static_plan(product, results)
    plan: dict = {"static": static_arrays, "static_source": static_source, "groups": {}}

    for grid in GRIDS:
        rs = [r for r in results if r["grid"] == grid]
        by_init: dict[str, dict[str, dict]] = defaultdict(dict)
        for r in rs:
            by_init[r["init"]][r["var"]] = r

        inits = sorted(by_init)
        var_sets = {tuple(sorted(v)) for v in by_init.values()}
        assert len(var_sets) == 1, f"[{grid}] inconsistent variable sets across inits: {var_sets}"
        base_vars = list(next(iter(var_sets)))

        # Step-5 cross-file invariant assertions
        coord_hashes = defaultdict(set)
        for init in inits:
            t0 = pd.Timestamp(f"{init[:4]}-{init[4:]}-01")
            for bvar, r in by_init[init].items():
                c = r["chk"]
                assert c["member"] == MEMBERS, (grid, init, bvar, c["member"])
                assert c["lead"] == tuple(range(NSTEP)), (grid, init, bvar, c["lead"])
                assert c["month"] == t0.month, (grid, init, bvar, c["month"])
                base_dt = pd.Timestamp(c["init_units"].split("since ")[1].strip().split()[0])
                assert base_dt + pd.Timedelta(days=c["init_value"]) == t0, (grid, init, c["init_units"], c["init_value"])
                if c["valid_time"] is not None:
                    v_base = pd.Timestamp(c["valid_time_units"].split("since ")[1].strip().split()[0])
                    got_vt = [v_base + pd.Timedelta(days=d) for d in c["valid_time"]]
                    want_vt = [t0 + pd.DateOffset(months=k) for k in range(NSTEP)]
                    assert got_vt == want_vt, (grid, init, bvar, got_vt, want_vt)
                for ck in ("coord_jh", "coord_ih", "coord_lat", "coord_lon"):
                    if ck in c:
                        coord_hashes[ck].add(c[ck])

        assert all(len(v) == 1 for v in coord_hashes.values()), f"[{grid}] spatial coords differ between files"
        coord_carrier = next(r for r in rs if r["coords"])
        if grid == "raw":
            for ax in ("jh", "ih"):
                assert np.array_equal(coord_carrier["coords"][ax][0], static_arrays[ax][1]), f"raw {ax} != static {ax}"

        all_array_names = [nm for bv in base_vars for nm in (bv, f"{bv}_anom")]
        arrays_plan = {}
        for nm in all_array_names:
            bv = nm[: -len("_anom")] if nm.endswith("_anom") else nm
            per_init = [by_init[i][bv]["arrays"][nm] for i in inits]
            chunked_inits = [m for m in per_init if not m["contiguous"]]
            if chunked_inits:
                sigs = {
                    (m["dims"], m["shape"], m["chunks"], json.dumps(m["zarr_meta"]["codecs"], sort_keys=True))
                    for m in chunked_inits
                }
                assert len(sigs) == 1, f"[{grid}/{nm}] layout/chunks/codecs vary across chunked inits: {sigs}"
                m0 = chunked_inits[0]
                src_chunks = m0["chunks"]
                template_meta = m0["zarr_meta"]
            else:
                assert nm != bv, f"[{grid}/{nm}] primary variable has no chunked initializations"
                bv_m0 = by_init[inits[0]][bv]["arrays"][bv]
                assert not bv_m0["contiguous"], f"[{grid}/{bv}] base variable is also contiguous"
                m0 = per_init[0]
                src_chunks = bv_m0["chunks"]
                template_meta = bv_m0["zarr_meta"]

            for i, m in zip(inits, per_init):
                assert (m["dims"], m["shape"]) == (m0["dims"], m0["shape"]), (
                    f"[{grid}/{nm}] outlier init {i} shape/dims {(m['dims'], m['shape'])} != {(m0['dims'], m0['shape'])}"
                )

            expected_lead_mem = ("lead", "member") if transpose else ("member", "lead")
            expected_spatial = ("jh", "ih") if grid == "raw" else ("lat", "lon")
            assert m0["dims"][:2] == expected_lead_mem and m0["dims"][2:] == expected_spatial, (grid, nm, m0["dims"])

            kind, fill_val = decide_sentinel(per_init, f"{grid}/{nm}")
            attrs = dict(m0["clean_attrs"])
            if nm.endswith("_anom"):
                base_attrs = by_init[inits[0]][bv]["arrays"][bv]["clean_attrs"]
                attrs.setdefault("long_name", f"{base_attrs.get('long_name', bv)} anomaly")
                if "units" not in attrs and "units" in base_attrs:
                    attrs["units"] = base_attrs["units"]
                attrs["comment"] = (
                    f"`{nm}` as published alongside `{bv}` in the same NOAA source files; "
                    "the reference climatology is not described in the files"
                )
                attrs["cefi_base_variable"] = bv

            native_inits = [
                (t_idx, by_init[init][bv]["path"])
                for t_idx, (init, m) in enumerate(zip(inits, per_init))
                if m["contiguous"]
            ]

            arrays_plan[nm] = {
                "base_var": bv,
                "transpose": transpose,
                "contiguous": not bool(chunked_inits),
                "src_shape": m0["shape"],
                "src_chunks": src_chunks,
                "spatial_dims": expected_spatial,
                "fill_kind": kind,
                "fill_val": fill_val,
                "attrs": attrs,
                "template_meta": template_meta,
                "per_init_manifests": [{} if m["contiguous"] else m["manifest"] for m in per_init],
                "native_inits": native_inits,
            }
            extra = f" | native_outliers={len(native_inits)}" if native_inits else ""
            print(f"  [{target_group(grid)}/{nm:12s}] {len(inits)} inits | src_chunks={src_chunks} "
                  f"contiguous={not bool(chunked_inits)} | fill={kind}({fill_val:g}){extra}", flush=True)

        plan["groups"][grid] = {
            "target": target_group(grid),
            "inits": inits,
            "coords": coord_carrier["coords"],
            "file_attrs": coord_carrier["chk"]["file_attrs"],
            "arrays": arrays_plan,
        }

    non_virtual = [
        (gp["target"], nm, len(ap["native_inits"]), ap["src_shape"])
        for gp in plan["groups"].values()
        for nm, ap in gp["arrays"].items()
        if ap["native_inits"]
    ]
    if non_virtual:
        print("\n" + "!" * 78, flush=True)
        print("  WARNING: UPSTREAM UNCHUNKED ARRAYS DETECTED (VIRTUALIZATION BROKEN)", flush=True)
        for tg, nm, n_sl, shp in non_virtual:
            raw_gb = (n_sl * int(np.prod(shp)) * 4) / 1e9
            print(f"  - {tg}/{nm}: {n_sl} init slice(s) have chunks=None (~{raw_gb:.1f} GB uncompressed to backfill natively)", flush=True)
        print("!" * 78 + "\n", flush=True)
        if not allow_native_fallback:
            raise SystemExit(
                "Aborting: pass --allow-native-fallback to write unchunked slices natively, "
                "or wait for upstream S3 re-chunking."
            )
    
    return plan


def write_static_group(store, static_arrays: dict, static_source: str) -> None:
    import zarr
    from zarr.codecs import BloscCodec

    codec = BloscCodec(cname="zstd", clevel=3, shuffle="shuffle")
    g = zarr.open_group(store, path="native/static", mode="w")
    g.update_attributes({"applies_to": ["native/monthly"], "source": static_source})

    for name, (dims, arr, attrs) in sorted(static_arrays.items()):
        is_float = arr.dtype.kind == "f"
        z_attrs = dict(attrs)
        if is_float:
            z_attrs["_FillValue"] = NAN_FILL_B64
        za = g.create_array(
            name,
            shape=arr.shape,
            chunks=arr.shape,
            dtype=arr.dtype,
            dimension_names=dims,
            fill_value=float("nan") if is_float else 0,
            compressors=codec,
            attributes=z_attrs,
        )
        za[...] = arr


def write_data_group(store, grid: str, gplan: dict, static_arrays: dict) -> None:
    import icechunk as ic
    import xarray as xr
    import zarr
    from zarr.core.metadata.v3 import ArrayV3Metadata
    from zarr.core.sync import sync

    tg = gplan["target"]
    inits = gplan["inits"]
    t_vals = np.array([np.datetime64(pd.Timestamp(f"{i[:4]}-{i[4:]}-01"), "ns") for i in inits], dtype="datetime64[ns]")
    vt_vals = valid_times_2d(inits)

    ds_coords = xr.Dataset(
        coords={
            "time": ("time", t_vals, {"standard_name": "forecast_reference_time", "long_name": "forecast initialization time"}),
            "member": ("member", np.arange(1, 11, dtype="int32"), {"long_name": "ensemble member"}),
            "step": (
                "step",
                np.arange(NSTEP, dtype="int32"),
                {
                    "standard_name": "forecast_period",
                    "long_name": "forecast lead (months since initialization)",
                    "units": "months",
                    "comment": "0 = the initialization month; see valid_time",
                },
            ),
            "valid_time": (("time", "step"), vt_vals, {"standard_name": "time", "long_name": "valid time (month start)"}),
        }
    )
    ds_coords["time"].encoding = dict(TIME_ENCODING)
    ds_coords["valid_time"].encoding = dict(TIME_ENCODING)

    for ax, (vals, c_attrs) in gplan["coords"].items():
        clean_c = dict(c_attrs)
        if grid == "raw" and clean_c.get("units") in DEGREE_UNITS:
            clean_c["nominal_units"] = clean_c.pop("units")
        ds_coords = ds_coords.assign_coords({ax: (ax, vals, clean_c)})

    if grid == "raw":
        for geo in ("geolon", "geolat"):
            dims, arr, g_attrs = static_arrays[geo]
            ds_coords = ds_coords.assign_coords({geo: (dims, arr, dict(g_attrs))})

    grp_attrs = {
        **gplan["file_attrs"],
        "featureType": "forecast_model_run_collection",
        "cefi_init_date": "i" + ",i".join(inits),
    }
    if grid == "raw":
        grp_attrs["static_group"] = "native/static"
    ds_coords.attrs = grp_attrs
    ds_coords.to_zarr(store, group=tg, mode="w", consolidated=False, zarr_format=3)

    zgrp = zarr.open_group(store, path=tg, mode="r+")
    if "coordinates" in dict(zgrp.attrs):
        del zgrp.attrs["coordinates"]

    # Write virtual 5-D FMRC arrays
    n_inits = len(inits)
    for nm, ap in sorted(gplan["arrays"].items()):
        ny, nx = ap["src_shape"][2], ap["src_shape"][3]
        if ap["transpose"]:
            cl, cm, cy, cx = ap["src_chunks"]
        else:
            cm, cl, cy, cx = ap["src_chunks"]

        doc = dict(ap["template_meta"])
        doc["shape"] = [n_inits, 10, NSTEP, ny, nx]
        doc["chunk_grid"] = {"name": "regular", "configuration": {"chunk_shape": [1, cm, cl, cy, cx]}}
        doc["dimension_names"] = ["time", "member", "step", *ap["spatial_dims"]]

        if ap["transpose"]:
            doc["codecs"] = [{"name": "transpose", "configuration": {"order": [0, 2, 1, 3, 4]}}] + list(doc["codecs"])

        attrs = dict(ap["attrs"])
        if ap["fill_kind"] != "nan" and not np.isnan(ap["fill_val"]):
            v32 = float(np.float32(ap["fill_val"]))
            doc["fill_value"] = v32
            attrs["_FillValue"] = base64.b64encode(np.float64(v32).tobytes()).decode()
            attrs["missing_value"] = v32
        else:
            doc["fill_value"] = "NaN"

        attrs["coordinates"] = (
            "geolon geolat valid_time" if grid == "raw" else "time member step lat lon valid_time"
        )
        doc["attributes"] = attrs
        # Normalize through zarr-python's v3 metadata validator
        validated_doc = ArrayV3Metadata.from_dict(doc).to_dict()

        node = f"{tg}/{nm}"
        _write_json(store, f"{node}/zarr.json", validated_doc)

        refs = []
        for t_idx, manifest in enumerate(ap["per_init_manifests"]):
            for idx4, (url, off, length) in manifest.items():
                if ap["transpose"]:
                    c_coord = [t_idx, idx4[1], idx4[0], idx4[2], idx4[3]]
                else:
                    c_coord = [t_idx, idx4[0], idx4[1], idx4[2], idx4[3]]
                refs.append(ic.VirtualChunkSpec(c_coord, url, int(off), int(length)))

        if refs:
            failed = sync(store.set_virtual_refs_async("/" + node, refs, validate_containers=True))
            if failed:
                raise ValueError(f"{node}: {len(failed)} virtual refs point outside authorized containers")

def dry_run_t_indices(plan: dict, results: list[dict], grid: str, max_windows: int) -> dict[str, set[int]] | None:
    if max_windows <= 0:
        return None
    t_map = {init: k for k, init in enumerate(plan["groups"][grid]["inits"])}
    per_nm = defaultdict(list)
    for r in results:
        if r["grid"] != grid:
            continue
        t_idx = t_map[r["init"]]
        for nm, win_dict in r["truth"].items():
            for idx4 in sorted(win_dict):
                per_nm[nm].append(t_idx)
    out = {}
    for nm, t_list in per_nm.items():
        if len(t_list) > max_windows:
            picks = sorted(set(np.round(np.linspace(0, len(t_list) - 1, max_windows)).astype(int)))
            t_list = [t_list[i] for i in picks]
        out[nm] = {0, *t_list}
    return out


def backfill_native_outliers(
    store, gplan: dict, only_t: dict[str, set[int]] | None = None, workers: int = 4
) -> None:
    if not any(ap["native_inits"] for ap in gplan["arrays"].values()):
        return
    import h5py
    import obstore as obs
    import zarr

    s3 = source_store()
    zgrp = zarr.open_group(store, path=gplan["target"], mode="r+")

    def fetch_slice(nm: str, ap: dict, t_idx: int, s3_path: str) -> tuple[int, np.ndarray]:
        with h5py.File(Reader(obs.open_reader(s3, s3_path, buffer_size=8 * 1024 * 1024)), "r") as f:
            arr = np.asarray(f[nm][...], dtype=np.float32)
        if ap["fill_kind"] == "nan" or np.isnan(ap["fill_val"]):
            arr = _masked_f32(arr)
        if ap["transpose"]:
            arr = np.transpose(arr, (1, 0, 2, 3))
        return t_idx, arr

    for nm, ap in sorted(gplan["arrays"].items()):
        todo = [
            (t_idx, p) for t_idx, p in ap["native_inits"]
            if only_t is None or t_idx in only_t.get(nm, set())
        ]
        if not todo:
            continue
        za = zgrp[nm]
        t0 = time.time()
        with cf.ThreadPoolExecutor(workers) as pool:
            futs = [pool.submit(fetch_slice, nm, ap, t_idx, p) for t_idx, p in todo]
            for i, fut in enumerate(cf.as_completed(futs), 1):
                t_idx, arr = fut.result()
                za[t_idx, :, :, :, :] = arr
                if i % 10 == 0 or i == len(todo):
                    print(
                        f"  [native-backfill] {gplan['target']}/{nm}: {i}/{len(todo)} slices ({time.time() - t0:.0f}s)",
                        flush=True,
                    )

# --------------------------------------------------------------------------- #
# Phase 3: Validation (Xarray consumer check + parallel SHA-1 verification)
# --------------------------------------------------------------------------- #

def validate_store(store, product: str, plan: dict, results: list[dict], max_windows: int = 0) -> None:
    import xarray as xr
    import zarr

    transpose = cfg_of(product)["transpose"]

    # 1. Xarray consumer check on all 3 groups
    ds_static = xr.open_zarr(store, group="native/static", consolidated=False, zarr_format=3)
    assert len(ds_static.variables) == 37, f"native/static expected 37 variables, got {len(ds_static.variables)}"
    print(f"  [xarray] native/static: {len(ds_static.data_vars)} data_vars, {len(ds_static.coords)} coords", flush=True)

    for grid in GRIDS:
        tg = target_group(grid)
        ds = xr.open_zarr(store, group=tg, consolidated=False, zarr_format=3)
        assert len(ds.data_vars) == 6, f"{tg}: expected 6 data_vars, got {list(ds.data_vars)}"
        for v in ds.data_vars:
            assert ds[v].dims[:3] == ("time", "member", "step"), (tg, v, ds[v].dims)
            assert "valid_time" in ds[v].coords, (tg, v, "valid_time missing")
            if grid == "raw":
                assert "geolon" in ds[v].coords and "geolat" in ds[v].coords, (tg, v, "geolon/geolat missing")
            for attempt in range(4):
                try:
                    sample = ds[v].isel(time=0, member=0, step=0).isel(
                        {d: slice(0, 200) for d in ds[v].dims[3:]}
                    ).values
                    break
                except Exception:  # noqa: BLE001
                    if attempt == 3:
                        raise
                    time.sleep(0.5 * (attempt + 1))
            leaked = int((np.abs(np.nan_to_num(sample, nan=0.0)) > 1e19).sum())
            assert leaked == 0, f"{tg}/{v}: {leaked} unmasked 1e20 fill cells leaked through xarray!"
        print(f"  [xarray] {tg}: 6 variables open cleanly with coords & NaN masking; sizes={dict(ds.sizes)}", flush=True)

    # 2. Flattened 16-thread SHA-1 chunk-window check
    zgroups = {target_group(g): zarr.open_group(store, mode="r", path=target_group(g)) for g in GRIDS}
    t_lookup = {
        g: {init: k for k, init in enumerate(plan["groups"][g]["inits"])}
        for g in GRIDS
    }

    per_array_items = defaultdict(list)
    for r in results:
        g = r["grid"]
        t_idx = t_lookup[g][r["init"]]
        for nm, win_dict in r["truth"].items():
            win_chunks = r["arrays"][nm]["chunks"]
            for idx4, want_sha in sorted(win_dict.items()):
                per_array_items[(g, nm)].append((g, nm, t_idx, idx4, win_chunks, want_sha))

    flat_items = []
    for key in sorted(per_array_items):
        items = per_array_items[key]
        if max_windows > 0 and len(items) > max_windows:
            picks = sorted(set(np.round(np.linspace(0, len(items) - 1, max_windows)).astype(int)))
            items = [items[i] for i in picks]
        flat_items.extend(items)

    print(f"  [sha1] verifying {len(flat_items)} chunk windows across {len(per_array_items)} arrays (16 threads)...", flush=True)
    t0 = time.time()
    bad = []

    def check_one(item):
        g, nm, t_idx, idx4, win_chunks, want = item
        arr = zgroups[target_group(g)][nm]
        if transpose:
            src_shape = (arr.shape[2], arr.shape[1], *arr.shape[3:])
            src_chunks = win_chunks or (arr.chunks[2], arr.chunks[1], *arr.chunks[3:])
            sl_src = chunk_slices(src_shape, src_chunks, idx4)
            sl_zarr = (t_idx, sl_src[1], sl_src[0], *sl_src[2:])
        else:
            src_chunks = win_chunks or arr.chunks[1:]
            sl_zarr = (t_idx, *chunk_slices(arr.shape[1:], src_chunks, idx4))

        for attempt in range(4):
            try:
                a = arr[sl_zarr]
                break
            except Exception:  # noqa: BLE001
                if attempt == 3:
                    raise
        if transpose:
            a = np.transpose(a, (1, 0, 2, 3))
        return None if sha(a) == want else (target_group(g), nm, t_idx, idx4)

    with cf.ThreadPoolExecutor(16) as pool:
        for i, err in enumerate(pool.map(check_one, flat_items), 1):
            if err is not None:
                bad.append(err)
            if i % 100 == 0 or i == len(flat_items):
                print(f"    checked {i}/{len(flat_items)} windows ({time.time() - t0:.0f}s)", flush=True)

    assert not bad, f"SHA-1 mismatches found: {bad[:5]}"
    print(f"  [sha1] OK: all {len(flat_items)} sampled chunk windows match S3 NetCDFs bit-for-bit", flush=True)


def ensure_org_setup(client) -> None:
    if SOURCE_NICKNAME not in {b.nickname for b in client.list_bucket_configs(org=ORG)}:
        raise SystemExit(f"bucket config {SOURCE_NICKNAME!r} missing")
    assert any(
        p.url_prefix.rstrip("/") == SOURCE_URL and p.subprefix == ""
        for p in client.list_virtual_chunk_access_policies(ORG)
    ), "VCAP missing"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--product", choices=list(PRODUCTS), required=True)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--preflight", action="store_true")
    g.add_argument("--parse", action="store_true")
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--write", action="store_true")
    g.add_argument("--validate", action="store_true")
    ap.add_argument("--workers", type=int, default=min(12, os.cpu_count() or 4))
    ap.add_argument("--max-windows", type=int, default=0, help="Cap SHA-1 windows per array during validation (0 = all)")
    ap.add_argument(
        "--allow-native-fallback",
        action="store_true",
        help="Allow writing unchunked (chunks=None) variables as native Zarr chunks instead of aborting",
    )
    ap.add_argument(
        "--preflight-all",
        action="store_true",
        help="Scan every S3 file header during --preflight instead of anchors + size outliers",
    )
    args = ap.parse_args()

    product = args.product
    c = cfg_of(product)

    if args.preflight:
        return phase_preflight(product, args.workers, scan_all=args.preflight_all)
    
    if args.parse:
        phase_parse(product, args.workers)
        return 0

    results = load_cached(product)
    assert results and not [r for r in results if "error" in r], "Cache empty or has errors; run --parse first"
    print(f"Loaded {len(results)} cached parse records for {product!r}", flush=True)
    plan = build_plan(product, results, allow_native_fallback=args.allow_native_fallback)

    if args.dry_run:
        import icechunk as ic
        import xarray as xr

        cfg = ic.RepositoryConfig.default()
        cfg.set_virtual_chunk_container(ic.VirtualChunkContainer(f"{SOURCE_URL}/", ic.s3_store(region=REGION, anonymous=True)))
        mem = ic.Repository.create(
            ic.in_memory_storage(),
            config=cfg,
            authorize_virtual_chunk_access=ic.containers_credentials({f"{SOURCE_URL}/": ic.s3_anonymous_credentials()}),
        )
        s = mem.writable_session("main")
        write_static_group(s.store, plan["static"], plan["static_source"])
        for grid in GRIDS:
            write_data_group(s.store, grid, plan["groups"][grid], plan["static"])
            only_t = dry_run_t_indices(plan, results, grid, args.max_windows)
            backfill_native_outliers(s.store, plan["groups"][grid], only_t=only_t, workers=args.workers)
        s.commit("dry-run")

        ro = mem.readonly_session("main").store
        for grp in ("native/static", "native/monthly", "regrid/monthly"):
            print(f"\n--- {grp} ---\n{xr.open_zarr(ro, group=grp, consolidated=False, zarr_format=3)}", flush=True)
        validate_store(ro, product, plan, results, args.max_windows)
        print("\n[dry-run] Passed cleanly; nothing written to Arraylake.")
        return 0

    from arraylake import Client
    client = Client()

    if args.validate:
        repo = client.get_repo(c["repo"])
        validate_store(repo.readonly_session(branch="main").store, product, plan, results, args.max_windows)
        return 0

    ensure_org_setup(client)
    short_name = c["repo"].split("/")[1]
    if short_name in {r.name for r in client.list_repos(ORG)}:
        print(f"Repo {c['repo']} already exists; refusing to overwrite.", file=sys.stderr)
        return 1

    repo = client.create_repo(
        c["repo"],
        bucket_config_nickname=NICKNAME,
        description=c["desc"],
        authorize_virtual_chunk_access={SOURCE_URL: SOURCE_NICKNAME},
    )
    print(f"Created repo {c['repo']}", flush=True)

    s = repo.writable_session("main")
    write_static_group(s.store, plan["static"], plan["static_source"])
    print(f"Committed native/static: {s.commit('Add native/static (full ocean_static + ice CELL_AREA/COSROT/SINROT, land as NaN)')}", flush=True)

    for grid in GRIDS:
        gp = plan["groups"][grid]
        s = repo.writable_session("main")
        write_data_group(s.store, grid, gp, plan["static"])
        backfill_native_outliers(s.store, gp, workers=args.workers)
        msg = f"Add {gp['target']}: virtual FMRC ({len(gp['inits'])} inits x 6 vars incl. *_anom, {c['release']})"
        print(f"Committed {gp['target']}: {s.commit(msg)}", flush=True)

    client.modify_repo(
        c["repo"],
        update_metadata={
            "model": "MOM6-COBALT",
            "domain": "nep10k",
            "region": "northeast_pacific",
            "experiment": c["exp"],
            "experiment_kind": "forecast",
            "frequency": ["monthly"],
            "release": c["release"],
            "license": "CC-BY-4.0",
        },
    )
    validate_store(repo.readonly_session(branch="main").store, product, plan, results, args.max_windows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())