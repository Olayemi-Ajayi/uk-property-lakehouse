"""Unit tests for the extractor's pure logic and the source config (no network, no Databricks)."""
import sys
from datetime import datetime
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "extractor"))

import extract  # noqa: E402


def fixed_now(year, month, day):
    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(year, month, day, tzinfo=tz)

    return Fixed


class FakeResponse:
    def __init__(self, status_code):
        self.status_code = status_code


def fake_head_factory(published, calls):
    def fake_head(url, allow_redirects=True, timeout=60):
        calls.append(url)
        return FakeResponse(200 if any(p in url for p in published) else 404)

    return fake_head


def test_volume_root():
    cfg = {"target": {"catalog": "c", "schema": "s", "volume": "v"}}
    assert extract.volume_root(cfg) == "/Volumes/c/s/v"


def test_build_jobs_yearly_expands_one_job_per_year():
    source = {"extract": {"url_template": "https://h/pp-{year}.csv", "years": [2023, 2024]}}
    jobs = extract.build_jobs(source, None)
    assert [j["key"] for j in jobs] == ["2023", "2024"]
    assert jobs[0]["url"] == "https://h/pp-2023.csv"
    assert jobs[0]["filename"] == "pp-2023.csv"


def test_build_jobs_years_override():
    source = {"extract": {"url_template": "https://h/pp-{year}.csv", "years": [2023, 2024]}}
    jobs = extract.build_jobs(source, [2025])
    assert [j["key"] for j in jobs] == ["2025"]


def test_build_jobs_fixed_url():
    source = {"extract": {"url": "https://h/f.csv", "filename": "f.csv"}}
    assert extract.build_jobs(source, None) == [
        {"url": "https://h/f.csv", "filename": "f.csv", "key": "latest"}
    ]


def test_resolve_latest_monthly_probes_backwards(monkeypatch):
    calls = []
    monkeypatch.setattr(extract, "datetime", fixed_now(2026, 12, 19))
    monkeypatch.setattr(extract.requests, "head", fake_head_factory(["2026-09"], calls))
    url, ym = extract.resolve_latest_monthly("https://h/UK-HPI-{yyyy_mm}.csv", 6)
    assert ym == "2026-09"
    assert url == "https://h/UK-HPI-2026-09.csv"
    assert [c[-11:-4] for c in calls] == ["2026-12", "2026-11", "2026-10", "2026-09"]


def test_resolve_latest_monthly_crosses_year_boundary(monkeypatch):
    monkeypatch.setattr(extract, "datetime", fixed_now(2027, 1, 10))
    monkeypatch.setattr(extract.requests, "head", fake_head_factory(["2026-11"], []))
    _, ym = extract.resolve_latest_monthly("https://h/{yyyy_mm}.csv", 6)
    assert ym == "2026-11"


def test_resolve_latest_monthly_gives_up(monkeypatch):
    monkeypatch.setattr(extract, "datetime", fixed_now(2026, 12, 19))
    monkeypatch.setattr(extract.requests, "head", fake_head_factory([], []))
    with pytest.raises(RuntimeError):
        extract.resolve_latest_monthly("https://h/{yyyy_mm}.csv", 2)


def test_load_config_tolerates_utf8_bom(tmp_path):
    path = tmp_path / "sources.yml"
    path.write_bytes(b"\xef\xbb\xbftarget:\n  catalog: workspace\n")
    assert extract.load_config(path)["target"]["catalog"] == "workspace"


CONFIG = yaml.safe_load((ROOT / "config" / "sources.yml").read_text(encoding="utf-8-sig"))
NAMES = {s["name"] for s in CONFIG["sources"]}
ENABLED = [s for s in CONFIG["sources"] if s.get("enabled", True)]


def test_target_block_is_complete():
    assert {"catalog", "schema", "volume"} <= set(CONFIG["target"])


def test_source_names_are_unique():
    names = [s["name"] for s in CONFIG["sources"]]
    assert len(names) == len(set(names))


@pytest.mark.parametrize("source", ENABLED, ids=lambda s: s["name"])
def test_enabled_source_is_fully_defined(source):
    for field in ("extract", "format", "file_glob", "bronze_table"):
        assert field in source, f"{source['name']} is missing {field}"
    assert any(k in source["extract"] for k in ("url", "url_template", "url_template_monthly"))
    if "columns_from" in source:
        assert source["columns_from"] in NAMES
    else:
        assert source.get("columns") or source.get("infer_schema_from_header")