#!/usr/bin/env python3
"""Cross-market incremental financial-report monitor for Linux servers.

Supported sources are the official endpoints used by this project:
SEC EDGAR, TSMC IR, Samsung IR, OpenDART, and CNINFO.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import random
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import unquote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup


LOG = logging.getLogger("financial-report-monitor")
APP_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = APP_DIR / "config.json"
SEC_TICKERS = "https://www.sec.gov/files/company_tickers.json"


@dataclass
class Candidate:
    company_key: str
    company_name: str
    source: str
    source_id: str
    published_date: str
    period_start: str
    period_end: str
    document_type: str
    url: str
    extension: str
    metadata: dict[str, Any]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_component(value: str) -> str:
    value = re.sub(r"[\\/:*?\"<>|\x00-\x1f]", "_", value).strip(" .")
    return value[:140] or "unknown"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        config = json.load(handle)
    root = Path(os.environ.get("FIN_REPORT_ROOT", config.get("output_root", "/data/financial-reports")))
    config["output_root"] = str(root.expanduser().resolve())
    return config


class State:
    def __init__(self, root: Path) -> None:
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / ".monitor-state.sqlite3"
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(
            """
            CREATE TABLE IF NOT EXISTS reports (
                source_id TEXT PRIMARY KEY,
                company_key TEXT NOT NULL,
                company_name TEXT NOT NULL,
                source TEXT NOT NULL,
                published_date TEXT NOT NULL,
                period_start TEXT NOT NULL,
                period_end TEXT NOT NULL,
                document_type TEXT NOT NULL,
                source_url TEXT NOT NULL,
                local_file TEXT NOT NULL,
                sha256 TEXT NOT NULL,
                downloaded_at TEXT NOT NULL,
                metadata_json TEXT NOT NULL
            )
            """
        )
        self.db.execute(
            """
            CREATE TABLE IF NOT EXISTS failures (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                company_key TEXT NOT NULL,
                source TEXT NOT NULL,
                source_id TEXT NOT NULL,
                failed_at TEXT NOT NULL,
                error TEXT NOT NULL
            )
            """
        )
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def known(self, source_id: str) -> bool:
        row = self.db.execute("SELECT local_file FROM reports WHERE source_id = ?", (source_id,)).fetchone()
        return bool(row and Path(row["local_file"]).is_file())

    def add(self, candidate: Candidate, local_file: Path) -> None:
        self.db.execute(
            """INSERT OR REPLACE INTO reports VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                candidate.source_id, candidate.company_key, candidate.company_name,
                candidate.source, candidate.published_date, candidate.period_start,
                candidate.period_end, candidate.document_type, candidate.url,
                str(local_file), sha256(local_file), utc_now(),
                json.dumps(candidate.metadata, ensure_ascii=False, sort_keys=True),
            ),
        )
        self.db.commit()

    def failure(self, candidate: Candidate, exc: Exception) -> None:
        self.db.execute(
            "INSERT INTO failures(company_key, source, source_id, failed_at, error) VALUES (?, ?, ?, ?, ?)",
            (candidate.company_key, candidate.source, candidate.source_id, utc_now(), str(exc)[:2000]),
        )
        self.db.commit()

    def previous_end(self, company_key: str, before: str, annual_only: bool = False) -> str | None:
        sql = "SELECT period_end FROM reports WHERE company_key = ? AND period_end < ?"
        params: list[Any] = [company_key, before]
        if annual_only:
            sql += " AND document_type IN ('10-K', '20-F', 'annual_report', 'dart_annual')"
        sql += " ORDER BY period_end DESC LIMIT 1"
        row = self.db.execute(sql, params).fetchone()
        return row["period_end"] if row else None

    def company_rows(self, company_key: str) -> list[sqlite3.Row]:
        return list(self.db.execute("SELECT * FROM reports WHERE company_key = ? ORDER BY period_end, published_date", (company_key,)))

    def all_rows(self) -> list[sqlite3.Row]:
        return list(self.db.execute("SELECT * FROM reports ORDER BY company_key, period_end, published_date"))


class Http:
    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": os.environ.get("SEC_USER_AGENT", config.get("sec_user_agent", "financial-report-monitor contact@example.com")),
            "Accept-Encoding": "gzip, deflate",
        })
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or config.get("proxy")
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})

    def get(self, url: str, **kwargs: Any) -> requests.Response:
        timeout = kwargs.pop("timeout", self.config.get("request_timeout", 90))
        last: Exception | None = None
        for attempt in range(int(self.config.get("request_retries", 3))):
            try:
                response = self.session.get(url, timeout=timeout, **kwargs)
                response.raise_for_status()
                return response
            except requests.RequestException as exc:
                last = exc
                time.sleep(min(2 ** attempt, 8) + random.random())
        assert last is not None
        raise last

    def post(self, url: str, **kwargs: Any) -> requests.Response:
        timeout = kwargs.pop("timeout", self.config.get("request_timeout", 90))
        response = self.session.post(url, timeout=timeout, **kwargs)
        response.raise_for_status()
        return response

    def browser_bytes(self, url: str) -> tuple[bytes, str]:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError as exc:
            raise RuntimeError("Playwright fallback requested but playwright is not installed") from exc
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page()
            response = page.goto(url, wait_until="networkidle", timeout=120_000)
            if response is None:
                browser.close()
                raise RuntimeError(f"Browser returned no response for {url}")
            body = response.body()
            content_type = response.headers.get("content-type", "")
            browser.close()
            return body, content_type

    def download(self, url: str, allow_browser: bool = True) -> tuple[bytes, str, dict[str, str]]:
        response = self.get(url, timeout=120)
        body = response.content
        content_type = response.headers.get("content-type", "")
        if allow_browser and "text/html" in content_type and url.lower().split("?", 1)[0].endswith(".pdf") and not body.startswith(b"%PDF"):
            body, content_type = self.browser_bytes(url)
        return body, content_type, dict(response.headers)


def parse_inline_periods(content: bytes, report_end: str, min_days: int, max_days: int) -> list[str]:
    soup = BeautifulSoup(content, "html.parser")
    end = date.fromisoformat(report_end)
    starts: set[str] = set()
    for context in soup.find_all(lambda tag: tag.name and tag.name.lower().endswith("context")):
        start_node = context.find(lambda tag: tag.name and tag.name.lower().endswith("startdate"))
        end_node = context.find(lambda tag: tag.name and tag.name.lower().endswith("enddate"))
        if not start_node or not end_node:
            continue
        try:
            start = date.fromisoformat(start_node.get_text(strip=True))
            finish = date.fromisoformat(end_node.get_text(strip=True))
        except ValueError:
            continue
        if finish == end and min_days <= (finish - start).days <= max_days:
            starts.add(start.isoformat())
    return sorted(starts)


def sec_blocks(http: Http, cik: str, backfill: bool, since_year: int) -> list[dict[str, Any]]:
    root = http.get(f"https://data.sec.gov/submissions/CIK{cik}.json").json()
    blocks = [root["filings"]["recent"]]
    if backfill:
        for historical in root["filings"].get("files", []):
            if int(historical.get("filingTo", "9999")[:4]) >= since_year:
                blocks.append(http.get(f"https://data.sec.gov/submissions/{historical['name']}").json())
                time.sleep(0.15)
    return blocks


def sec_candidates(profile: dict[str, Any], http: Http, backfill: bool, since_year: int) -> list[Candidate]:
    records: dict[str, Candidate] = {}
    for cik in profile["ciks"]:
        for block in sec_blocks(http, cik, backfill, since_year):
            for index, form in enumerate(block.get("form", [])):
                if form not in {"10-Q", "10-K"}:
                    continue
                filed = block["filingDate"][index]
                report_end = block["reportDate"][index]
                if not report_end or int(filed[:4]) < since_year:
                    continue
                accession = block["accessionNumber"][index]
                document = block["primaryDocument"][index]
                accession_path = accession.replace("-", "")
                url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession_path}/{document}"
                source_id = f"sec:{accession}:{document}"
                records[source_id] = Candidate(
                    profile["key"], profile["name"], "sec", source_id, filed,
                    "", report_end, form, url, ".html",
                    {"accession": accession, "cik": cik, "form": form},
                )
    return list(records.values())


def finalize_sec(candidate: Candidate, content: bytes, state: State) -> Candidate:
    if candidate.document_type == "10-Q":
        starts = parse_inline_periods(content, candidate.period_end, 70, 110)
        previous = state.previous_end(candidate.company_key, candidate.period_end)
        start = starts[0] if starts else ((date.fromisoformat(previous) + timedelta(days=1)).isoformat() if previous else (date.fromisoformat(candidate.period_end) - timedelta(days=90)).isoformat())
        candidate.metadata["period_source"] = "SEC inline XBRL" if starts else "previous filing boundary fallback"
    else:
        starts = parse_inline_periods(content, candidate.period_end, 320, 385)
        previous = state.previous_end(candidate.company_key, candidate.period_end, annual_only=True)
        start = starts[0] if starts else ((date.fromisoformat(previous) + timedelta(days=1)).isoformat() if previous else (date.fromisoformat(candidate.period_end) - timedelta(days=364)).isoformat())
        candidate.metadata["period_source"] = "SEC inline XBRL" if starts else "previous annual boundary fallback"
    candidate.period_start = start
    return candidate


def tsmc_candidates(profile: dict[str, Any], http: Http, backfill: bool, since_year: int) -> list[Candidate]:
    page = profile["url"]
    soup = BeautifulSoup(http.get(page).content, "html.parser")
    found: list[Candidate] = []
    for anchor in soup.find_all("a", href=True):
        href = urljoin(page, anchor["href"].strip())
        if "/financial-report/" not in href or not href.lower().split("?", 1)[0].endswith(".pdf"):
            continue
        label = " ".join(anchor.get_text(" ", strip=True).split())
        year_match = re.search(r"(20\d{2})", label + " " + unquote(href))
        if not year_match:
            continue
        year = int(year_match.group(1))
        if year < since_year:
            continue
        decoded = unquote(href)
        qmatch = re.search(rf"{year}Q([1-4])", decoded, re.I)
        quarter = int(qmatch.group(1)) if qmatch else (1 if "First Quarter" in label else 2 if "Six Months" in label else 3 if "Nine Months" in label else 4)
        end = {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}[quarter]
        kind = "unconsolidated" if "Unconsolidated" in decoded else "consolidated"
        source_id = "tsmc-ir:" + href
        found.append(Candidate(profile["key"], profile["name"], "tsmc_ir", source_id, "发布日期未核实", f"{year}-01-01", f"{year}-{end}", f"financial_statement_{kind}", href, ".pdf", {"label": label, "quarter": quarter}))
    return found


def samsung_ir_candidates(profile: dict[str, Any], http: Http, backfill: bool, since_year: int) -> list[Candidate]:
    page = profile["url"]
    soup = BeautifulSoup(http.get(page).content, "html.parser")
    found: list[Candidate] = []
    for anchor in soup.find_all("a", href=True):
        href = urljoin(page, anchor["href"].strip())
        match = re.search(r"(20\d{2})_con_quarter0?([1-4])_all\.pdf", href, re.I)
        if not match:
            continue
        year, quarter = int(match.group(1)), int(match.group(2))
        if year < since_year:
            continue
        end = {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}[quarter]
        found.append(Candidate(profile["key"], profile["name"], "samsung_ir", "samsung-ir:" + href, "发布日期未核实", f"{year}-01-01", f"{year}-{end}", "financial_statement_consolidated", href, ".pdf", {"quarter": quarter}))
    return found


def dart_candidates(profile: dict[str, Any], http: Http, backfill: bool, since_year: int) -> list[Candidate]:
    api_key = os.environ.get("DART_API_KEY")
    if not api_key:
        LOG.warning("Skipping DART source for %s: DART_API_KEY is not set", profile["name"])
        return []
    today = date.today()
    begin = date(since_year, 1, 1) if backfill else today - timedelta(days=60)
    page = 1
    found: list[Candidate] = []
    while True:
        payload = http.get(
            "https://opendart.fss.or.kr/api/list.json",
            params={"crtfc_key": api_key, "corp_code": profile["corp_code"], "bgn_de": begin.strftime("%Y%m%d"), "end_de": today.strftime("%Y%m%d"), "pblntf_ty": "A", "page_no": page, "page_count": 100},
        ).json()
        if payload.get("status") == "013":
            break
        if payload.get("status") != "000":
            raise RuntimeError(f"DART list error for {profile['name']}: {payload.get('message')}")
        for item in payload.get("list", []):
            name = item.get("report_nm", "")
            period_match = re.search(r"\((20\d{2})\.(\d{2})\)", name)
            if not period_match:
                continue
            year, month = int(period_match.group(1)), int(period_match.group(2))
            if month not in {3, 6, 9, 12}:
                continue
            receipt = item["rcept_no"]
            doc_type = "dart_annual" if "사업보고서" in name and "반기" not in name and "분기" not in name else "dart_interim"
            end = f"{year}-{month:02d}-{ {3:31,6:30,9:30,12:31}[month]:02d}"
            found.append(Candidate(profile["key"], profile["name"], "dart", f"dart:{receipt}", datetime.strptime(item["rcept_dt"], "%Y%m%d").strftime("%Y-%m-%d"), f"{year}-01-01", end, doc_type, "https://opendart.fss.or.kr/api/document.xml", ".zip", {"receipt": receipt, "report_name": name}))
        if page >= int(payload.get("total_page", 1)):
            break
        page += 1
    return found


def cninfo_candidates(profile: dict[str, Any], http: Http, backfill: bool, since_year: int) -> list[Candidate]:
    today = date.today()
    begin = date(since_year, 1, 1) if backfill else today - timedelta(days=60)
    page = 1
    found: list[Candidate] = []
    headers = {"Referer": "https://www.cninfo.com.cn/", "X-Requested-With": "XMLHttpRequest"}
    while True:
        response = http.post(
            "https://www.cninfo.com.cn/new/hisAnnouncement/query",
            headers=headers,
            data={
                "pageNum": page, "pageSize": 30, "column": "sse", "tabName": "fulltext", "plate": "sh",
                "stock": f"{profile['code']},{profile['org_id']}", "searchkey": "", "secid": "",
                "category": "category_ndbg_szsh;category_bndbg_szsh;category_yjdbg_szsh;category_sjdbg_szsh",
                "trade": "", "seDate": f"{begin.isoformat()}~{today.isoformat()}", "sortName": "", "sortType": "", "isHLtitle": "true",
            },
        )
        payload = response.json()
        items = payload.get("announcements") or []
        for item in items:
            title = re.sub(r"<[^>]+>", "", item.get("announcementTitle", ""))
            if "摘要" in title or "取消" in title:
                continue
            year_match = re.search(r"(20\d{2})年", title)
            if not year_match:
                continue
            year = int(year_match.group(1))
            if "第一季度" in title or "一季度" in title:
                month, day, doc_type = 3, 31, "quarterly_report"
            elif "半年度" in title or "半年" in title:
                month, day, doc_type = 6, 30, "half_year_report"
            elif "第三季度" in title or "三季度" in title:
                month, day, doc_type = 9, 30, "nine_month_report"
            elif "年度报告" in title or "年报" in title:
                month, day, doc_type = 12, 31, "annual_report"
            else:
                continue
            url = "https://static.cninfo.com.cn/" + item["adjunctUrl"]
            published = datetime.fromtimestamp(item["announcementTime"] / 1000).strftime("%Y-%m-%d")
            announcement_id = str(item.get("announcementId") or item["adjunctUrl"])
            found.append(Candidate(profile["key"], profile["name"], "cninfo", f"cninfo:{announcement_id}", published, f"{year}-01-01", f"{year}-{month:02d}-{day:02d}", doc_type, url, ".pdf", {"title": title, "code": profile["code"]}))
        if page * 30 >= int(payload.get("totalAnnouncement") or 0) or not items:
            break
        page += 1
    return found


ADAPTERS = {
    "sec": sec_candidates,
    "tsmc_ir": tsmc_candidates,
    "samsung_ir": samsung_ir_candidates,
    "dart": dart_candidates,
    "cninfo": cninfo_candidates,
}


def validate_content(candidate: Candidate, content: bytes, content_type: str) -> None:
    if candidate.extension == ".pdf" and not content.startswith(b"%PDF"):
        raise ValueError(f"Expected PDF but received {content_type or 'unknown type'}")
    if candidate.extension == ".zip" and not content.startswith(b"PK"):
        text = content[:500].decode("utf-8", errors="ignore")
        raise ValueError(f"Expected ZIP but DART returned: {text}")
    if candidate.extension == ".html":
        prefix = content[:8192].lower()
        if b"<html" not in prefix and b"<!doctype html" not in prefix:
            raise ValueError("Expected HTML filing")


def download_candidate(candidate: Candidate, http: Http, state: State, root: Path) -> Path:
    if candidate.source == "dart":
        api_key = os.environ.get("DART_API_KEY")
        if not api_key:
            raise RuntimeError("DART_API_KEY is not set")
        response = http.get(candidate.url, params={"crtfc_key": api_key, "rcept_no": candidate.metadata["receipt"]}, timeout=120)
        content, content_type = response.content, response.headers.get("content-type", "")
    else:
        content, content_type, headers = http.download(candidate.url, allow_browser=True)
        if candidate.published_date == "发布日期未核实" and headers.get("Last-Modified"):
            try:
                candidate.published_date = parsedate_to_datetime(headers["Last-Modified"]).date().isoformat()
            except (TypeError, ValueError):
                pass
    validate_content(candidate, content, content_type)
    if candidate.source == "sec":
        candidate = finalize_sec(candidate, content, state)
    directory = root / clean_component(candidate.company_name)
    directory.mkdir(parents=True, exist_ok=True)
    published = candidate.published_date or "发布日期未核实"
    base = clean_component(f"{candidate.company_name}_{published}_{candidate.period_start}-{candidate.period_end}_{candidate.document_type}")
    target = directory / f"{base}{candidate.extension}"
    if target.exists():
        suffix = hashlib.sha1(candidate.source_id.encode("utf-8")).hexdigest()[:8]
        target = directory / f"{base}_{suffix}{candidate.extension}"
    with tempfile.NamedTemporaryFile(prefix=".download-", dir=directory, delete=False) as handle:
        handle.write(content)
        temporary = Path(handle.name)
    temporary.replace(target)
    return target


def write_company_manifest(state: State, root: Path, profile: dict[str, Any]) -> None:
    directory = root / clean_component(profile["name"])
    directory.mkdir(parents=True, exist_ok=True)
    fields = ["company", "source", "published_date", "period_start", "period_end", "document_type", "source_id", "source_url", "local_file", "sha256", "downloaded_at", "metadata"]
    with (directory / "manifest.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in state.company_rows(profile["key"]):
            writer.writerow({
                "company": row["company_name"], "source": row["source"], "published_date": row["published_date"],
                "period_start": row["period_start"], "period_end": row["period_end"], "document_type": row["document_type"],
                "source_id": row["source_id"], "source_url": row["source_url"], "local_file": row["local_file"],
                "sha256": row["sha256"], "downloaded_at": row["downloaded_at"], "metadata": row["metadata_json"],
            })
    readme = f"""# {profile['name']} 财报目录

本目录由 Linux 财报监控器自动维护。文件均来自官方来源，内容未经转换或编辑。

命名规则：`公司_发布日期_报告开始日期-报告截止日期_文件类型.原扩展名`。

增量去重依据是监管申报编号或官方源 URL；详情与 SHA-256 校验值见 `manifest.csv`。
"""
    (directory / "说明.md").write_text(readme, encoding="utf-8")


def notify(config: dict[str, Any], downloaded: list[Candidate]) -> None:
    if not downloaded:
        return
    message = "财报监控发现新文件：\n" + "\n".join(f"- {item.company_name}: {item.document_type}, {item.period_start} 至 {item.period_end}" for item in downloaded)
    LOG.info(message)
    webhook = os.environ.get("REPORT_WEBHOOK_URL") or config.get("webhook_url")
    if webhook:
        requests.post(webhook, json={"text": message, "content": message}, timeout=30).raise_for_status()


def selected_profiles(config: dict[str, Any], requested: list[str]) -> list[dict[str, Any]]:
    profiles = config["companies"]
    if not requested or requested == ["all"]:
        return [item for item in profiles if item.get("enabled", True)]
    aliases: dict[str, dict[str, Any]] = {}
    for profile in profiles:
        for value in [profile["key"], profile["name"], *profile.get("aliases", [])]:
            aliases[value.lower()] = profile
    selected = []
    for value in requested:
        profile = aliases.get(value.lower())
        if not profile:
            raise ValueError(f"Unknown company: {value}")
        if profile not in selected:
            selected.append(profile)
    return selected


def sync(config: dict[str, Any], companies: list[str], backfill: bool, dry_run: bool) -> int:
    root = Path(config["output_root"])
    state = State(root)
    try:
        http = Http(config)
        since_year = int(config.get("since_year", 2006))
        downloaded: list[Candidate] = []
        for profile in selected_profiles(config, companies):
            LOG.info("Checking %s", profile["name"])
            candidates: dict[str, Candidate] = {}
            for source in profile["sources"]:
                adapter = ADAPTERS[source["type"]]
                merged = dict(profile)
                merged.update(source)
                try:
                    for candidate in adapter(merged, http, backfill, since_year):
                        candidates[candidate.source_id] = candidate
                except Exception:
                    LOG.exception("Source %s failed for %s", source["type"], profile["name"])
            new = [item for item in candidates.values() if not state.known(item.source_id)]
            LOG.info("%s: %d discovered, %d new", profile["name"], len(candidates), len(new))
            if dry_run:
                for item in new:
                    print(json.dumps(asdict(item), ensure_ascii=False))
                continue
            for candidate in sorted(new, key=lambda item: (item.published_date, item.period_end, item.source_id)):
                try:
                    local_file = download_candidate(candidate, http, state, root)
                    state.add(candidate, local_file)
                    downloaded.append(candidate)
                    LOG.info("Saved %s", local_file)
                except Exception as exc:
                    state.failure(candidate, exc)
                    LOG.exception("Failed %s", candidate.source_id)
            write_company_manifest(state, root, profile)
        try:
            notify(config, downloaded)
        except Exception:
            LOG.exception("Webhook notification failed")
        LOG.info("Cycle complete: %d files downloaded", len(downloaded))
        return len(downloaded)
    finally:
        state.close()


def verify(config: dict[str, Any]) -> int:
    root = Path(config["output_root"])
    state = State(root)
    try:
        rows = state.all_rows()
        missing = []
        corrupt = []
        for row in rows:
            path = Path(row["local_file"])
            if not path.is_file():
                missing.append(str(path))
            elif sha256(path) != row["sha256"]:
                corrupt.append(str(path))
        record_count = len(rows)
    finally:
        state.close()
    print(json.dumps({"records": record_count, "missing": missing, "hash_mismatch": corrupt}, ensure_ascii=False, indent=2))
    return 1 if missing or corrupt else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Incremental cross-market financial report monitor")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sync_parser = sub.add_parser("sync", help="Run one monitoring cycle")
    sync_parser.add_argument("--company", action="append", default=[])
    sync_parser.add_argument("--backfill", action="store_true", help="Scan history since config.since_year")
    sync_parser.add_argument("--dry-run", action="store_true")
    watch_parser = sub.add_parser("watch", help="Run continuously")
    watch_parser.add_argument("--company", action="append", default=[])
    watch_parser.add_argument("--interval", type=int, default=3600)
    watch_parser.add_argument("--backfill-first", action="store_true")
    sub.add_parser("verify", help="Verify local files against stored SHA-256 values")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = load_config(args.config)
    if args.command == "sync":
        sync(config, args.company, args.backfill, args.dry_run)
        return 0
    if args.command == "verify":
        return verify(config)
    stop = False
    def request_stop(signum: int, frame: Any) -> None:
        nonlocal stop
        stop = True
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    first = True
    while not stop:
        try:
            sync(config, args.company, args.backfill_first and first, False)
        except Exception:
            LOG.exception("Monitoring cycle failed")
        first = False
        deadline = time.monotonic() + max(args.interval, 60)
        while not stop and time.monotonic() < deadline:
            time.sleep(max(0.1, min(5, deadline - time.monotonic())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
