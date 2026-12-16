"""Extractor: external source -> staging -> Unity Catalog Volume.

Reads config/sources.yml, downloads each enabled source over HTTP, and uploads the raw
file to the landing Volume as:

    /Volumes/<catalog>/<schema>/<volume>/<source>/load_date=YYYY-MM-DD/<filename>

A per-source manifest (<volume>/_manifest/<source>.json) records the ETag, Last-Modified,
size and SHA-256 of what was landed, so re-runs skip files that have not changed.
The config itself is published to <volume>/_config/sources.yml so notebooks read the
same definitions.

Usage:
    python extractor/extract.py --source all
    python extractor/extract.py --source ppd_yearly --years 2024 2025
    python extractor/extract.py --source ppd_monthly --dry-run     # download only, no upload

Auth for upload comes from the Databricks SDK (browser login via the CLI, or environment).
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml

LOG = logging.getLogger("extractor")
ROOT = Path(__file__).resolve().parents[1]
STAGING = ROOT / "data" / "staging"
CHUNK = 1024 * 1024  # 1 MiB


def load_config(path: Path) -> dict:
    with path.open(encoding="utf-8-sig") as fh:
        return yaml.safe_load(fh)


def volume_root(cfg: dict) -> str:
    t = cfg["target"]
    return f"/Volumes/{t['catalog']}/{t['schema']}/{t['volume']}"


def resolve_latest_monthly(url_template: str, months_back: int = 6) -> tuple[str, str]:
    """Probe backwards from this month for the newest published monthly file."""
    now = datetime.now(timezone.utc)
    year, month = now.year, now.month
    for _ in range(months_back + 1):
        ym = f"{year}-{month:02d}"
        url = url_template.format(yyyy_mm=ym)
        resp = requests.head(url, allow_redirects=True, timeout=60)
        if resp.status_code == 200:
            return url, ym
        month -= 1
        if month == 0:
            month, year = 12, year - 1
    raise RuntimeError(f"no published file found in the last {months_back} months: {url_template}")


def build_jobs(source: dict, years: list[int] | None) -> list[dict]:
    """Expand a source definition into concrete (url, filename) download jobs."""
    ext = source["extract"]
    if "url_template_monthly" in ext:
        url, ym = resolve_latest_monthly(ext["url_template_monthly"], ext.get("probe_months", 6))
        return [{"url": url, "filename": ext["filename_template"].format(yyyy_mm=ym), "key": ym}]
    if "url_template" in ext:
        chosen = years or ext["years"]
        return [
            {"url": ext["url_template"].format(year=y), "filename": f"pp-{y}.csv", "key": str(y)}
            for y in chosen
        ]
    return [{"url": ext["url"], "filename": ext["filename"], "key": "latest"}]


def head(url: str) -> dict:
    resp = requests.head(url, allow_redirects=True, timeout=60)
    resp.raise_for_status()
    return {
        "etag": resp.headers.get("ETag"),
        "last_modified": resp.headers.get("Last-Modified"),
        "content_length": resp.headers.get("Content-Length"),
    }


def download(url: str, dest: Path) -> tuple[str, int]:
    """Stream to disk, returning (sha256, bytes)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    sha = hashlib.sha256()
    size = 0
    with requests.get(url, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        with dest.open("wb") as out:
            for chunk in resp.iter_content(CHUNK):
                out.write(chunk)
                sha.update(chunk)
                size += len(chunk)
    return sha.hexdigest(), size


def get_client():
    from databricks.sdk import WorkspaceClient  # imported lazily so --dry-run needs no SDK

    return WorkspaceClient()


def publish_config(client, cfg_path: Path, vol: str) -> None:
    """Copy sources.yml into the Volume so notebooks read the same config."""
    with cfg_path.open("rb") as fh:
        client.files.upload(f"{vol}/_config/sources.yml", fh, overwrite=True)
    LOG.info("published config to %s/_config/sources.yml", vol)


def read_manifest(client, vol: str, source: str) -> dict:
    path = f"{vol}/_manifest/{source}.json"
    try:
        return json.loads(client.files.download(path).contents.read())
    except Exception:  # first run, or manifest not yet written
        return {}


def write_manifest(client, vol: str, source: str, manifest: dict) -> None:
    payload = io.BytesIO(json.dumps(manifest, indent=2).encode())
    client.files.upload(f"{vol}/_manifest/{source}.json", payload, overwrite=True)


def run_source(cfg: dict, source: dict, years, dry_run: bool, client) -> None:
    name = source["name"]
    vol = volume_root(cfg)
    load_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    manifest = {} if dry_run else read_manifest(client, vol, name)

    for job in build_jobs(source, years):
        meta = head(job["url"])
        prev = manifest.get(job["key"], {})
        unchanged = (
            prev
            and meta["etag"] == prev.get("etag")
            and meta["last_modified"] == prev.get("last_modified")
        )
        if unchanged:
            LOG.info("%s/%s unchanged, skipping", name, job["key"])
            continue

        local = STAGING / name / job["filename"]
        LOG.info("%s/%s downloading %s", name, job["key"], job["url"])
        sha, size = download(job["url"], local)

        if dry_run:
            LOG.info("dry run: %s (%d bytes) left in %s", job["filename"], size, local)
            continue

        target = f"{vol}/{name}/load_date={load_date}/{job['filename']}"
        with local.open("rb") as fh:
            client.files.upload(target, fh, overwrite=True)
        LOG.info("%s/%s uploaded to %s", name, job["key"], target)

        manifest[job["key"]] = {
            **meta,
            "sha256": sha,
            "bytes": size,
            "landed_path": target,
            "landed_at": datetime.now(timezone.utc).isoformat(),
            "source_url": job["url"],
        }
        local.unlink(missing_ok=True)

    if not dry_run:
        write_manifest(client, vol, name, manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--config", type=Path, default=ROOT / "config" / "sources.yml")
    parser.add_argument("--source", default="all", help="source name from sources.yml, or 'all'")
    parser.add_argument("--years", nargs="*", type=int, help="override years for yearly sources")
    parser.add_argument("--dry-run", action="store_true", help="download to data/staging, skip upload")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config(args.config)

    sources = [s for s in cfg["sources"] if s.get("enabled", True)]
    if args.source != "all":
        sources = [s for s in sources if s["name"] == args.source]
        if not sources:
            LOG.error("no enabled source named %r in %s", args.source, args.config)
            return 2

    client = None if args.dry_run else get_client()
    if client:
        publish_config(client, args.config, volume_root(cfg))

    failures = 0
    for source in sources:
        try:
            run_source(cfg, source, args.years, args.dry_run, client)
        except Exception:
            failures += 1
            LOG.exception("source %s failed", source["name"])
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())