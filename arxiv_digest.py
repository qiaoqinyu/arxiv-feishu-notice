#!/usr/bin/env python3
"""Build a daily AI-for-Science digest from arXiv category feeds.

Three layers:
  1. arXiv Atom feed      -> complete daily index of the target categories
  2. LLM batch screening  -> which entries are AI for Science, grouped by topic
  3. alphaXiv MCP         -> optional AI report / full text for the top hits

Usage:
    python3 arxiv_digest.py                      # full run, write ~/arxiv-digest/<date>.md
    python3 arxiv_digest.py --limit 40 --seed 7  # small sample, same pipeline
    python3 arxiv_digest.py --no-enrich          # skip alphaXiv summarisation
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import http.client
import itertools
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Callable, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import NamedTuple, TypeVar

ARCHIVES = ("cond-mat.mtrl-sci", "cs.LG", "cs.AI", "physics.chem-ph")
FEED_URL = "https://rss.arxiv.org/atom/" + "+".join(ARCHIVES)

LLM_MODEL = "deepseek-v4.1-flash"  # any model the endpoint serves


class LLM(NamedTuple):
    base: str
    api_key: str
    model: str


T = TypeVar("T")

ALPHAXIV_ENDPOINT = "https://api.alphaxiv.org/mcp/v1"
FEISHU_API = "https://open.feishu.cn/open-apis"
ALPHAXIV_ABS = "https://www.alphaxiv.org/abs/{}"

CREDENTIAL_FILE = Path.home() / ".config" / "api-keys.env"
STATE_FILE = Path.home() / ".cache" / "arxiv-daily" / "state.json"

# A paper is marked pushed only after it reached the reader. One alphaXiv cannot serve yet
# is carried to the next run, up to MAX_DEFERRALS runs, then pushed without a summary.
MAX_DEFERRALS = 3
# Digests are ~20 KB each; keep a year's worth so the directory stays small without
# losing anything a reader would go back for.
KEEP_DIGEST_DAYS = 365
# An entry whose screening keeps failing for this long describes a batch the feed no
# longer carries, so re-screening it every run can never turn it into a hit.
UNSCREENED_MAX_AGE_DAYS = 14
# Pushed IDs are kept as long as the stale-cross window, so a late cross-listing of a paper
# already delivered is not sent twice.
PUSHED_RETENTION_DAYS = 400
# rss.arxiv.org rolls over at 00:00 US Eastern (13:00 Asia/Shanghai in winter, 12:00 in
# summer). A run that starts earlier sees the prior day's feed or an empty feed, so it
# retries until a new announcement appears or this local clock time passes.
WAIT_UNTIL = "13:30"
WAIT_INTERVAL = 900
PENDING_FIELDS = ("id", "title", "categories", "primary", "published", "topic", "why")
OUT_DIR = Path.home() / "arxiv-digest"

NS = {"a": "http://www.w3.org/2005/Atom", "arxiv": "http://arxiv.org/schemas/atom"}

# Materials and chemistry entries are few and high-signal: keep the whole abstract
# whenever the entry carries one of these categories, primary or cross-listed.
FULL_ABSTRACT_CATS = ("cond-mat.mtrl-sci", "physics.chem-ph")
SHORT_ABSTRACT_CHARS = 300
FULL_ABSTRACT_CHARS = 1600

SCREEN_BATCH = 60
SCREEN_BUDGETS = (6000, 14000, 24000)
# Characters of alphaXiv content fed to the summary call. The screening model has a
# 1M-token context, so 20k chars (~10-15k tokens) leaves the whole method and results
# section in view instead of only the abstract and introduction.
ENRICH_CHARS = 20000
ENRICH_WORKERS = 4

# Output order; 分子晶体 first because it is the primary research area.
TOPICS = ("分子晶体", "材料", "分子", "化学")
TOPIC_RANK = {topic: i for i, topic in enumerate(TOPICS)}

# urllib wraps connect failures in URLError (an OSError), but a reset or short read
# during response.read() surfaces as a bare OSError or an http.client.HTTPException.
NETWORK_ERRORS = (OSError, http.client.HTTPException)

RETRY_DELAYS = (5, 20)
RETRY_AFTER_CAP = 60

LLM_STALL_TIMEOUT = 120
LLM_WALL_TIMEOUT = 900

# A cross entry is an existing paper newly listed in a target category. Its arXiv ID
# encodes the first-submission month; older than this means it is not new work.
STALE_CROSS_MONTHS = 12

# Summary budgets escalate the same way screening does: reasoning tokens can eat the
# first budget and leave content cut mid-sentence.
SUMMARY_BUDGETS = (1200, 3600)
SUMMARY_MAX_CHARS = 420

# Feishu rejects post messages over 30 KB (error 230025). The limit is on bytes; keep a
# margin for the part header added when a long digest is split.
FEISHU_MAX_BYTES = 28000

SCREEN_SYSTEM = (
    "你是科研文献筛选助手。判断每篇 arXiv 论文是否属于「AI for Science」中的"
    "材料、分子、化学三个方向。\n"
    "命中需要：研究对象是材料、晶体、小分子、有机分子、分子晶体、配体、化学反应或分子体系；"
    "且核心贡献依赖机器学习、深度学习、生成模型、图神经网络或大模型。"
    "为这些对象构建数据集、基准、力场或模拟器也算命中。\n"
    "分子晶体优先：有机分子晶体、晶体结构预测、多晶型、共晶与盐型、溶剂化物与水合物、"
    "结晶过程、空间群与晶胞判定，这类论文 topic 一律标为 分子晶体。\n"
    "蛋白质、核酸、基因、细胞、组学、抗体、药物临床研究一律不算，即使涉及分子建模。\n"
    "不算：物理系统、生物医学、临床、地球与天体；纯机器学习方法与理论（可解释性、优化器、"
    "训练技巧、智能体框架）；NLP、推荐、金融、社会科学；只在科学数据上跑通用实验的 ML 论文。\n"
    "topic 只能是 分子晶体、材料、分子、化学 四者之一。只输出 JSON，不要解释。"
)

SUMMARY_SYSTEM = "你是科研写作助手，用中文总结论文，只输出总结正文。"


# ---------------------------------------------------------------- credentials


def load_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE / export KEY=VALUE lines without executing the file."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = re.match(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$", line)
        if not match:
            continue
        value = match.group(2).strip()
        # The file is also read by hand, so entries carry trailing comments. Strip them:
        # `KEY="v"  # note` and `KEY=v # note` both parse to `v`, or the value would carry
        # the comment into an Authorization header and come back 401.
        if value[:1] in "\"'":
            end = value.find(value[0], 1)
            if end > 0:
                value = value[1:end]
        else:
            value = value.split(" #", 1)[0].strip()
        values[match.group(1)] = value
    return values


def get_env(env: dict[str, str], name: str, *, required: bool = False) -> str:
    value = os.environ.get(name) or env.get(name, "")
    if required and not value:
        raise SystemExit(f"missing credential {name} (env or {CREDENTIAL_FILE})")
    return value


# --------------------------------------------------------------------- http


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 429 or exc.code >= 500
    if isinstance(exc, urllib.error.URLError):
        return not isinstance(exc.reason, TimeoutError)
    if isinstance(exc, TimeoutError):
        return False
    return isinstance(exc, (ConnectionError, http.client.HTTPException))


def retry_wait(exc: BaseException, default: int) -> int:
    if isinstance(exc, urllib.error.HTTPError) and exc.headers is not None:
        value = (exc.headers.get("Retry-After") or "").strip()
        if value.isdigit():
            return min(int(value), RETRY_AFTER_CAP)
    return default


def with_retry(label: str, action: Callable[[], T]) -> T:
    for attempt in range(len(RETRY_DELAYS) + 1):
        try:
            return action()
        except NETWORK_ERRORS as exc:
            if attempt == len(RETRY_DELAYS) or not is_transient(exc):
                raise
            wait = retry_wait(exc, RETRY_DELAYS[attempt])
            print(
                f"warning: {label} {type(exc).__name__}: {exc}; retry {attempt + 1} in {wait}s",
                file=sys.stderr,
            )
            time.sleep(wait)
    raise AssertionError("unreachable")


def open_url(request: urllib.request.Request, timeout: int) -> tuple[bytes, http.client.HTTPMessage]:
    def attempt() -> tuple[bytes, http.client.HTTPMessage]:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read(), response.headers

    return with_retry(request.full_url, attempt)


# --------------------------------------------------------------------- feed


def months_since_submission(arxiv_id: str, announced: str) -> int | None:
    """Months from the ID's YYMM to the announcement month; None for pre-2007 IDs."""
    match = re.match(r"^(\d{2})(\d{2})\.\d{4,5}$", arxiv_id)
    if not match:
        return None
    day = date.fromisoformat(announced)
    return (day.year - 2000 - int(match.group(1))) * 12 + day.month - int(match.group(2))


def fetch_entries(timeout: int = 90) -> tuple[list[dict], dict]:
    """Return new/cross entries plus stats: announcement date and skip counts.

    The feed's `published` is the announcement date for every entry (replacements of
    years-old papers carry it too), so its most common value labels the digest.
    An empty feed is normal: arXiv announces nothing on Friday and Saturday nights.
    """
    request = urllib.request.Request(FEED_URL, headers={"User-Agent": "arxiv-daily/1.0"})
    payload, _ = open_url(request, timeout)
    nodes = ET.fromstring(payload).findall("a:entry", NS)

    dates = collections.Counter((node.findtext("a:published", "", NS))[:10] for node in nodes)
    stats = {
        "announced": dates.most_common(1)[0][0] if dates else None,
        "replace": 0,
        "stale_cross": 0,
    }

    entries: list[dict] = []
    for node in nodes:
        announce = node.find("arxiv:announce_type", NS)
        announce_type = (announce.text or "").strip() if announce is not None else "new"
        if announce_type not in ("new", "cross"):
            stats["replace"] += 1
            continue

        raw_id = node.find("a:id", NS).text.split(":")[-1]
        arxiv_id = re.sub(r"v\d+$", "", raw_id)
        if announce_type == "cross":
            age = months_since_submission(arxiv_id, stats["announced"])
            if age is None or age > STALE_CROSS_MONTHS:
                stats["stale_cross"] += 1
                continue

        title = " ".join((node.find("a:title", NS).text or "").split())
        abstract = " ".join((node.find("a:summary", NS).text or "").split())
        categories = [c.get("term") for c in node.findall("a:category", NS) if c.get("term")]

        entries.append(
            {
                "id": arxiv_id,
                "title": title,
                "abstract": abstract,
                "categories": categories,
                "primary": categories[0] if categories else "",
                "announce_type": announce_type,
                "published": stats["announced"],
            }
        )

    return entries, stats


def wait_deadline(clock: str) -> datetime | None:
    try:
        hours, minutes = (int(part) for part in clock.split(":"))
        at = datetime.now().replace(hour=hours, minute=minutes, second=0, microsecond=0)
    except (ValueError, TypeError):
        raise SystemExit(f"--wait-until must be HH:MM, got {clock!r}")
    return at if at > datetime.now() else None


def wait_for_announcement(
    state: dict, wait_until: str, interval: int, *, wait_for_new: bool = True
) -> tuple[list[dict], dict]:
    def ready(announced: str | None) -> bool:
        if announced is None:
            return bool(state["pending"] or state["unscreened"])
        stamp = state["last_pushed"].get(announced)
        today = date.today().isoformat()
        return not wait_for_new or not stamp or announced >= today or stamp[:10] >= today

    entries, stats = fetch_entries()
    if ready(stats["announced"]):
        return entries, stats

    deadline = wait_deadline(wait_until)
    if deadline is None:
        print(f"no new announcement and {wait_until} has passed; not waiting", file=sys.stderr)
        return entries, stats

    last_error: Exception | None = None
    while (left := (deadline - datetime.now()).total_seconds()) > 0:
        delay = min(interval, left)
        print(
            f"no new announcement (feed: {stats['announced']}); retry in {delay:.0f} s"
            f" (until {wait_until})",
            file=sys.stderr,
        )
        time.sleep(delay)
        try:
            entries, stats = fetch_entries()
        except (*NETWORK_ERRORS, ET.ParseError) as exc:
            last_error = exc
            print(f"warning: feed check failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        last_error = None
        if ready(stats["announced"]):
            return entries, stats
    if last_error is not None:
        raise last_error
    return entries, stats


def select_entries(
    entries: list[dict], limit: int, include: list[str], seed: int
) -> list[dict]:
    if not limit or limit >= len(entries):
        return entries

    primary_order = ["cond-mat.mtrl-sci", "physics.chem-ph", "cs.AI", "cs.LG"]

    buckets: dict[str, list[dict]] = {}
    for entry in entries:
        buckets.setdefault(entry["primary"], []).append(entry)

    rng = random.Random(seed)
    for bucket in buckets.values():
        rng.shuffle(bucket)

    selected: list[dict] = []
    ordered_primaries = [p for p in primary_order if p in buckets] + [p for p in buckets if p not in primary_order]
    while len(selected) < limit and any(buckets[p] for p in ordered_primaries):
        for primary in ordered_primaries:
            if len(selected) >= limit:
                break
            if buckets[primary]:
                selected.append(buckets[primary].pop())

    known_ids = {entry["id"] for entry in selected}
    for arxiv_id in include:
        match = next((e for e in entries if e["id"] == arxiv_id), None)
        if match is None:
            print(f"warning: --include id {arxiv_id} not in today's feed", file=sys.stderr)
        elif arxiv_id not in known_ids:
            selected.append(match)
            known_ids.add(arxiv_id)

    return selected


# ---------------------------------------------------------------- screening


def read_stream(response: http.client.HTTPResponse) -> tuple[str, str]:
    started = time.time()
    parts: list[str] = []
    finish = ""
    done = False
    for raw in response:
        if time.time() - started > LLM_WALL_TIMEOUT:
            raise TimeoutError(f"stream still open after {LLM_WALL_TIMEOUT}s")
        line = raw.decode("utf-8", "replace").strip()
        if not line.startswith("data:"):
            continue  # keep-alive comment, blank separator, or an event: line
        body = line[5:].strip()
        if body == "[DONE]":
            done = True
            break
        try:
            chunk = json.loads(body)
        except ValueError:
            continue
        for choice in chunk.get("choices") or []:
            parts.append((choice.get("delta") or {}).get("content") or "")
            finish = choice.get("finish_reason") or finish
    if not done and not finish:
        raise http.client.IncompleteRead(b"")
    return "".join(parts).strip(), finish


def chat(system: str, user: str, llm: LLM, max_tokens: int) -> tuple[str, str]:
    payload = {
        "model": llm.model,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": True,
    }
    url = f"{llm.base}/chat/completions"
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Authorization": f"Bearer {llm.api_key}", "Content-Type": "application/json"},
        method="POST",
    )

    def attempt() -> tuple[str, str]:
        with urllib.request.urlopen(request, timeout=LLM_STALL_TIMEOUT) as response:
            stream_type = response.headers.get("Content-Type") or ""
            if "event-stream" not in stream_type.lower():
                # A relay that ignores stream=true answers with one complete response.
                data = json.loads(response.read().decode("utf-8", "replace"))
                choice = data["choices"][0]
                return (choice["message"].get("content") or "").strip(), choice.get("finish_reason") or ""
            return read_stream(response)

    return with_retry(url, attempt)


def clean_reason(reason: str, limit: int = 40) -> str:
    """One line, with a ceiling that only stops runaway output.

    The prompt asks for 20 characters, but the model lands at 6-29 (38 hits measured), and
    ASCII names like MACE-POLAR inflate the count. Cutting at 20 put an ellipsis on about a
    tenth of reasons, mid-word; 40 leaves every observed reason whole.
    """
    reason = " ".join(str(reason).split())
    if len(reason) <= limit:
        return reason
    head = reason[:limit]
    for mark in ("，", "、", "；", ";", ",", " "):
        cut = head.rfind(mark)
        if cut >= limit // 2:
            return head[:cut] + "…"
    return head + "…"


def trim_sentences(text: str, limit: int) -> str:
    """Cut at a sentence boundary so a summary never ends mid-clause."""
    text = " ".join(text.split())
    if len(text) <= limit:
        return text
    kept = ""
    for sentence in re.split(r"(?<=[。！？!?；;])", text):
        if not sentence:
            continue
        if len(kept) + len(sentence) > limit:
            break
        kept += sentence
    if kept.strip():
        return kept.strip()
    # A single run-on sentence: cut on a clause mark rather than mid-word.
    return text[:limit].rstrip("，,、;； ") + "…"


def screen_batch(batch: list[dict], llm: LLM) -> list[dict]:
    items = [
        {
            "i": index,
            "t": entry["title"],
            "a": entry["abstract"][
                : FULL_ABSTRACT_CHARS
                if any(c in FULL_ABSTRACT_CATS for c in entry["categories"])
                else SHORT_ABSTRACT_CHARS
            ],
            "c": ",".join(entry["categories"][:3]),
        }
        for index, entry in enumerate(batch)
    ]
    prompt = (
        "下面是若干 arXiv 论文。返回一个 JSON 数组，只包含判定为 AI for Science 的条目，"
        '每项格式 {"i": 序号, "topic": "分子晶体|材料|分子|化学", "why": "不超过20字，必须点出被研究的科学对象"}。'
        "没有命中就返回 []。\n\n"
        + json.dumps(items, ensure_ascii=False)
    )
    judged = None
    problem = ""
    for budget in SCREEN_BUDGETS:
        raw, finish = chat(SCREEN_SYSTEM, prompt, llm, max_tokens=budget)
        if finish == "length" or not raw:
            problem = f"output cut at max_tokens={budget}"
            continue
        try:
            start, end = raw.find("["), raw.rfind("]")
            if start < 0 or end <= start:
                raise ValueError("no JSON array in model output")
            judged = json.loads(raw[start : end + 1])
            break
        except (ValueError, json.JSONDecodeError) as exc:
            problem = f"{exc}: {raw[:120]}"
    if judged is None:
        raise RuntimeError(f"unparsable screening output ({problem})")

    hits: list[dict] = []
    for item in judged:
        index = item.get("i")
        if not isinstance(index, int) or not 0 <= index < len(batch):
            continue
        topic = str(item.get("topic") or "").strip()
        if topic not in TOPIC_RANK:
            print(f"warning: {batch[index]['id']} returned out-of-scope topic {topic!r}, dropped", file=sys.stderr)
            continue
        entry = dict(batch[index])
        entry["topic"] = topic
        entry["why"] = clean_reason(item.get("why") or "")
        hits.append(entry)
    return hits


def screen_all(entries: list[dict], llm: LLM) -> tuple[list[dict], list[int], list[str]]:
    """Return (hits, failed batch indices, one error message per failed batch)."""
    batches = [entries[i : i + SCREEN_BATCH] for i in range(0, len(entries), SCREEN_BATCH)]
    hits: list[dict] = []
    failed: list[int] = []
    errors: list[str] = []

    def run(pair: tuple[int, list[dict]]) -> tuple[int, list[dict], str, float]:
        index, batch = pair
        started = time.time()
        try:
            return index, screen_batch(batch, llm), "", time.time() - started
        except (*NETWORK_ERRORS, RuntimeError, KeyError, ValueError) as exc:
            return index, [], f"{type(exc).__name__}: {exc}", time.time() - started

    retry: list[int] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(batches) or 1)) as pool:
        for index, batch_hits, error, elapsed in pool.map(run, enumerate(batches)):
            if error:
                print(f"warning: batch {index} failed after {elapsed:.0f}s: {error}", file=sys.stderr)
                retry.append(index)
                continue
            print(f"batch {index}: {elapsed:.0f}s, {len(batch_hits)} hits", file=sys.stderr)
            hits.extend(batch_hits)

    for index in retry:
        index, batch_hits, error, elapsed = run((index, batches[index]))
        if error:
            failed.append(index)
            errors.append(error)
            print(f"warning: batch {index} failed twice after {elapsed:.0f}s: {error}", file=sys.stderr)
            continue
        print(f"batch {index}: retry ok in {elapsed:.0f}s, {len(batch_hits)} hits", file=sys.stderr)
        hits.extend(batch_hits)

    seen: set[str] = set()
    unique = [h for h in hits if not (h["id"] in seen or seen.add(h["id"]))]
    return unique, failed, errors


# ---------------------------------------------------------------- alphaXiv


class AlphaXiv:
    def __init__(self, api_key: str) -> None:
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": "arxiv-daily/1.0",
        }
        self._ids = itertools.count(2)
        self._handshake()

    def _post(
        self, payload: dict, timeout: int, tolerate_empty: bool = False
    ) -> tuple[dict, http.client.HTTPMessage]:
        request = urllib.request.Request(
            ALPHAXIV_ENDPOINT, data=json.dumps(payload).encode(), headers=self.headers, method="POST"
        )
        raw, headers = open_url(request, timeout)
        body = raw.decode("utf-8", "replace")
        if not body.strip():
            if tolerate_empty:
                return {}, headers
            raise ValueError("empty MCP response body")
        return self._parse(body), headers

    @staticmethod
    def _parse(text: str) -> dict:
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            for line in text.splitlines():
                if line.startswith("data:"):
                    try:
                        return json.loads(line[5:].strip())
                    except json.JSONDecodeError:
                        continue
            raise ValueError(f"no MCP payload in response: {text[:120]}")

    def _handshake(self) -> None:
        result, headers = self._post(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "arxiv-daily", "version": "1.0"},
                },
            },
            timeout=45,
        )
        if "result" not in result:
            raise RuntimeError(f"alphaXiv initialize failed: {result.get('error')}")
        session = headers.get("mcp-session-id")
        if session:
            self.headers["Mcp-Session-Id"] = session
        self.headers["MCP-Protocol-Version"] = result["result"]["protocolVersion"]
        self._post(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}, timeout=30, tolerate_empty=True
        )

    def paper_content(self, arxiv_id: str) -> str:
        result, _ = self._post(
            {
                "jsonrpc": "2.0",
                "id": next(self._ids),
                "method": "tools/call",
                "params": {
                    "name": "get_paper_content",
                    "arguments": {"url": f"https://arxiv.org/abs/{arxiv_id}"},
                },
            },
            timeout=120,
        )
        content = result.get("result", {}).get("content") or []
        text = "\n".join(part.get("text", "") for part in content if isinstance(part, dict))
        if not text or "Paper not found" in text:
            raise RuntimeError("paper content unavailable")
        return text


def summarize(content: str, llm: LLM) -> str:
    """One summary per paper, escalating the budget if the model's reasoning ate it."""
    problem = ""
    for budget in SUMMARY_BUDGETS:
        text, finish = chat(
            SUMMARY_SYSTEM,
            "用三句中文总结这篇论文：做了什么、方法是什么、结论是什么。"
            "严格三句，每句不超过 60 字，不要小标题，不要客套，不要罗列数字清单。\n\n" + content,
            llm,
            max_tokens=budget,
        )
        if finish == "length":
            problem = f"cut at max_tokens={budget}"
            continue
        if not text:
            problem = f"empty at max_tokens={budget}"
            continue
        return trim_sentences(text, SUMMARY_MAX_CHARS)
    raise RuntimeError(f"summary unavailable ({problem})")


def enrich(hits: list[dict], api_key: str, llm: LLM, top: int) -> None:
    """Attach summaries; flag `alphaxiv_missing` where alphaXiv has no content yet.

    A fresh batch is not indexed until some hours after its release, so the flag is
    what decides whether a paper is pushed now or carried to the next run.
    """
    if not hits:
        return

    targets = hits if top <= 0 else hits[:top]
    try:
        client = AlphaXiv(api_key)
    except (*NETWORK_ERRORS, RuntimeError, ValueError) as exc:
        print(f"warning: alphaXiv unavailable, digest will omit summaries: {exc}", file=sys.stderr)
        for entry in targets:
            entry["alphaxiv_missing"] = True
        return

    def worker(entry: dict) -> None:
        try:
            content = client.paper_content(entry["id"])[:ENRICH_CHARS]
        except (*NETWORK_ERRORS, RuntimeError, ValueError) as exc:
            print(f"warning: alphaXiv {entry['id']}: {exc}", file=sys.stderr)
            entry["alphaxiv_missing"] = True
            return

        try:
            entry["summary"] = summarize(content, llm)
        except (*NETWORK_ERRORS, RuntimeError, KeyError, ValueError) as exc:
            print(f"warning: summary {entry['id']}: {exc}", file=sys.stderr)

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(ENRICH_WORKERS, len(targets))) as pool:
        list(pool.map(worker, targets))


# ------------------------------------------------------------------- render


def render(
    hits: list[dict],
    scanned: int,
    stats: dict,
    failed: list[int],
    digest_date: str,
    carried: int = 0,
    deferred: int = 0,
    missed: Sequence[str] = (),
    announced: str | None = None,
) -> str:
    announced_label = announced or stats["announced"] or "无新公告"
    lines = [
        f"# arXiv AI for Science 日报 · {digest_date}",
        "",
        f"arXiv 公告日 {announced_label}，扫描 {scanned} 条（new + cross，覆盖 {', '.join(ARCHIVES)}），"
        f"本次推送分子晶体/材料/分子/化学方向 **{len(hits)}** 条。",
        f"跳过 replace 版本更新 {stats['replace']} 条，"
        f"首次提交超过 {STALE_CROSS_MONTHS} 个月的老论文 cross {stats['stale_cross']} 条。",
    ]
    if carried:
        lines.append(f"其中 {carried} 条是前次因 alphaXiv 尚未收录全文而顺延的论文。")
    if deferred:
        lines.append(f"另有 {deferred} 条 alphaXiv 尚未收录全文，顺延到下次推送。")
    if failed:
        lines.append(f"⚠️ 第 {', '.join(str(i + 1) for i in failed)} 批筛选失败，该批次下次重新筛选。")
    if missed:
        lines.append(
            f"⚠️ 上次推送后有未筛选的工作日公告（{', '.join(missed)}）；"
            "如非 arXiv 节假日停更，feed 只保留当前公告无法补回。"
        )
    lines.append("")

    if not hits:
        lines.append("今天没有分子晶体 / 材料 / 分子 / 化学方向的条目。")
        return "\n".join(lines) + "\n"

    grouped: dict[str, list[dict]] = {}
    for entry in hits:
        grouped.setdefault(entry["topic"], []).append(entry)

    for topic in TOPICS:
        bucket = grouped.get(topic)
        if not bucket:
            continue
        lines.append(f"## {topic}（{len(bucket)}）")
        lines.append("")
        for entry in bucket:
            link = f"https://arxiv.org/abs/{entry['id']}"
            lines.append(f"### [{entry['title']}]({link})")
            lines.append(f"- `arXiv:{entry['id']}` · {entry['published']} · {', '.join(entry['categories'][:3])}")
            if entry.get("why"):
                lines.append(f"- 入选理由：{entry['why']}")
            if entry.get("summary"):
                lines.append(f"- {entry['summary']}")
            elif entry.get("deferral_expired"):
                lines.append(f"- 已顺延 {MAX_DEFERRALS} 次，alphaXiv 仍未收录全文，先推送标题与理由。")
            elif entry.get("alphaxiv_missing"):
                lines.append("- alphaXiv 暂未收录全文。")
            lines.append(f"- 全文：{ALPHAXIV_ABS.format(entry['id'])}")
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


# ------------------------------------------------------------------- feishu


def feishu_call(url: str, payload: dict, headers: dict) -> dict:
    """POST to the Feishu open API; every failure becomes RuntimeError carrying Feishu's code.

    Feishu reports business errors (230025 message too long, 230013 user outside the bot's
    availability) as HTTP 400 with the code in the body. urlopen raises before that body is
    read, so without this the caller sees a bare `HTTP Error 400` and a traceback.
    """
    request = urllib.request.Request(
        url, data=json.dumps(payload).encode(), headers=headers, method="POST"
    )
    try:
        raw, _ = open_url(request, 180)
        data = json.loads(raw.decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        try:
            data = json.loads(exc.read().decode("utf-8", "replace"))
        except (ValueError, OSError):
            raise RuntimeError(f"HTTP {exc.code} from {url.split('?')[0]}") from exc
    except NETWORK_ERRORS as exc:
        raise RuntimeError(f"{type(exc).__name__}: {exc}") from exc
    except ValueError as exc:
        raise RuntimeError(f"unparsable response from {url.split('?')[0]}: {exc}") from exc
    if data.get("code") != 0:
        raise RuntimeError(f"feishu {data.get('code')}: {data.get('msg')}")
    return data


def feishu_markdown(text: str) -> str:
    """Rewrite headings the way lark-cli does: Feishu's post md tag renders only small ones."""
    return re.sub(
        r"(?m)^(#{1,6}) ",
        lambda m: "#### " if len(m.group(1)) == 1 else "##### ",
        text,
    )


def feishu_post_json(text: str) -> str:
    return json.dumps({"zh_cn": {"content": [[{"tag": "md", "text": text}]]}}, ensure_ascii=False)


def post_bytes(text: str) -> int:
    return len(feishu_post_json(text).encode("utf-8"))


def split_for_feishu(text: str, limit: int = FEISHU_MAX_BYTES) -> list[str]:
    """Split at entry boundaries so every part stays under Feishu's post size limit.

    The limit is on bytes, not characters: CJK text runs about 1.6 bytes per character,
    so a character cap lets a long day through to a 230025 rejection.
    """
    blocks = re.split(r"(?m)^(?=#{4,5} )", text)
    # A topic heading on its own would end one part and leave its entries in the next,
    # so glue each `##### 材料（9）` line onto the entry that follows it.
    joined: list[str] = []
    carry = ""
    for block in blocks:
        if re.match(r"^#{4,5} \S+（\d+）\s*$", block.strip()):
            carry += block
            continue
        joined.append(carry + block)
        carry = ""
    if carry:
        joined.append(carry)

    base_bytes = post_bytes("")
    parts: list[str] = []
    current: list[str] = []
    current_bytes = base_bytes
    for block in joined:
        if not block:
            continue
        block_bytes = len(json.dumps(block, ensure_ascii=False).encode("utf-8")) - 2
        if current and current_bytes + block_bytes > limit:
            parts.append("".join(current).rstrip())
            current = [block]
            current_bytes = base_bytes + block_bytes
        else:
            current.append(block)
            current_bytes += block_bytes
    tail = "".join(current)
    if tail.strip():
        parts.append(tail.rstrip())

    note = "\n\n（本段过长已截断，完整内容见本地文件）"
    fitted = []
    for part in parts:
        if post_bytes(part) > limit:
            suffix = note if post_bytes(note) <= limit else ""
            while part and post_bytes(part + suffix) > limit:
                part = part[: int(len(part) * 0.9)].rstrip()
            part += suffix
        fitted.append(part)
    return fitted


def post_to_feishu(report: str, target: str, app_id: str, app_secret: str) -> int:
    """Send the digest to a Feishu user (ou_) or chat (oc_) as the app bot; return part count.

    Talks to the open API directly so the scheduler host needs no CLI and no login state.
    Raises RuntimeError on any failure; the digest file is already on disk by then, so a
    delivery failure never loses the run.
    """
    if target.startswith("oc_"):
        id_type = "chat_id"
    elif target.startswith("ou_"):
        id_type = "open_id"
    else:
        raise RuntimeError(f"target must start with oc_ or ou_, got {target!r}")

    token = feishu_call(
        f"{FEISHU_API}/auth/v3/tenant_access_token/internal",
        {"app_id": app_id, "app_secret": app_secret},
        {"Content-Type": "application/json"},
    )["tenant_access_token"]

    parts = split_for_feishu(feishu_markdown(report))
    for index, part in enumerate(parts, 1):
        text = part if len(parts) == 1 else f"**（第 {index}/{len(parts)} 部分）**\n\n{part}"
        try:
            feishu_call(
                f"{FEISHU_API}/im/v1/messages?receive_id_type={id_type}",
                {"receive_id": target, "msg_type": "post", "content": feishu_post_json(text)},
                {"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
        except RuntimeError as exc:
            raise RuntimeError(f"part {index}/{len(parts)}: {exc}") from exc
    return len(parts)


# ------------------------------------------------------------------- ledger


def empty_state() -> dict:
    return {"pushed": {}, "pending": {}, "unscreened": [], "last_run": "", "last_pushed": {}, "last_screened": ""}


def load_state() -> dict:
    """Read the per-paper ledger; an unreadable file stops the run instead of re-pushing all."""
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return empty_state()
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"ledger {STATE_FILE} unreadable: {exc}") from exc
    state = empty_state()
    state.update({key: data[key] for key in state if key in data})
    return state


def save_state(state: dict) -> None:
    today = date.today()
    cutoff = (today - timedelta(days=PUSHED_RETENTION_DAYS)).isoformat()
    state["pushed"] = {key: day for key, day in state["pushed"].items() if day >= cutoff}
    last_pushed = state.get("last_pushed") or {}
    if last_pushed:
        valid_days: list[str] = []
        for day in last_pushed:
            try:
                date.fromisoformat(day)
            except (TypeError, ValueError):
                continue
            valid_days.append(day)
        newest = max(valid_days) if valid_days else None
        state["last_pushed"] = {
            day: stamp for day, stamp in last_pushed.items() if day in valid_days and (day >= cutoff or day == newest)
        }
    unscreened_cutoff = (today - timedelta(days=UNSCREENED_MAX_AGE_DAYS)).isoformat()
    state["unscreened"] = [
        entry for entry in state.get("unscreened", []) if (entry.get("published") or unscreened_cutoff) >= unscreened_cutoff
    ]
    state["last_run"] = datetime.now().isoformat(timespec="seconds")
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    scratch = STATE_FILE.with_suffix(".tmp")
    scratch.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    scratch.replace(STATE_FILE)


def missed_announcements(state: dict, current_date: str) -> list[str]:
    try:
        current = date.fromisoformat(current_date)
    except (TypeError, ValueError):
        return []
    seen = list(state.get("last_pushed") or ())
    if state.get("last_screened"):
        seen.append(state["last_screened"])
    prior: list[date] = []
    for day_str in seen:
        try:
            day = date.fromisoformat(day_str)
        except (TypeError, ValueError):
            continue
        if day < current:
            prior.append(day)
    if not prior:
        return []
    start = max(prior)
    return [
        (start + timedelta(days=offset)).isoformat()
        for offset in range(1, (current - start).days)
        if (start + timedelta(days=offset)).weekday() < 5
    ]


def prune_outputs(out_dir: Path, keep_days: int = KEEP_DIGEST_DAYS) -> int:
    """Delete digests this script wrote and that are older than keep_days.

    Only names it produces itself are candidates (`<YYYY-MM-DD>.md`, `<YYYY-MM-DD>.partial.md`),
    so nothing else in the directory is touched.
    """
    cutoff = date.today() - timedelta(days=keep_days)
    removed = 0
    for path in out_dir.glob("*.md"):
        stem = path.name.split(".")[0]
        try:
            written = date.fromisoformat(stem)
        except ValueError:
            continue
        if written < cutoff and path.is_file():
            path.unlink()
            removed += 1
    return removed


def keep_pending(state: dict, entries: list[dict], bump: bool) -> None:
    """Record entries as not yet delivered; `bump` counts an alphaXiv miss, once per day.

    Counting per day rather than per run keeps a few manual reruns from using up the
    MAX_DEFERRALS days a fresh batch needs to be indexed.
    """
    today = date.today().isoformat()
    for entry in entries:
        previous = state["pending"].get(entry["id"], {})
        record = {field: entry[field] for field in PENDING_FIELDS if field in entry}
        deferrals = previous.get("deferrals", entry.get("deferrals", 0))
        last_miss = previous.get("last_miss", entry.get("last_miss"))
        if bump and last_miss != today:
            deferrals += 1
            last_miss = today
        record["deferrals"] = deferrals
        if last_miss:
            record["last_miss"] = last_miss
        record["deferred_since"] = previous.get("deferred_since", entry.get("deferred_since", today))
        state["pending"][entry["id"]] = record


# --------------------------------------------------------------------- main

def alert(message: str, env: dict[str, str]) -> None:
    """Best-effort Feishu notice when a run produced no digest; never raises.

    Without it an expired key or a provider outage stops the digest silently, and a
    weekday with no message looks the same as a Friday with no announcement.
    """
    target = get_env(env, "FEISHU_TARGET")
    app_id = get_env(env, "FEISHU_APP_ID")
    app_secret = get_env(env, "FEISHU_APP_SECRET")
    if not (target and app_id and app_secret):
        return
    notice = (
        f"# ⚠️ arXiv 日报生成失败\n\n{message}\n\n"
        "今天没有生成日报。详情见运行日志（VPS 上为 `journalctl -u arxiv-daily.service`）。"
    )
    try:
        post_to_feishu(notice, target, app_id, app_secret)
        print("alert: failure notice sent", file=sys.stderr)
    except RuntimeError as exc:
        print(f"warning: failure notice not sent: {exc}", file=sys.stderr)


def _run(args: argparse.Namespace, env: dict[str, str]) -> int:
    llm_base = get_env(env, "OCTOPUS_BASE_URL")
    if not llm_base:
        raise SystemExit("set OCTOPUS_BASE_URL to an OpenAI-compatible /v1 endpoint (env or ~/.config/api-keys.env)")
    llm = LLM(llm_base.rstrip("/"), get_env(env, "OCTOPUS_API_KEY", required=True), args.model)
    alpha_key = None if args.no_enrich else get_env(env, "ALPHAXIV_API_KEY", required=True)

    feishu_target = None if args.no_feishu else args.feishu
    if feishu_target == "auto":
        feishu_target = get_env(env, "FEISHU_TARGET") or None
        if not feishu_target:
            print("warning: FEISHU_TARGET is unset, so the digest will not be pushed", file=sys.stderr)
    # The ledger records what reached the reader, so only a pushing run reads or writes it;
    # a --no-feishu preview never consumes the pending queue or marks anything pushed.
    state = load_state() if feishu_target else empty_state()

    entries, stats = wait_for_announcement(
        state, args.wait_until, args.wait_interval, wait_for_new=not (args.force or args.date is not None)
    )
    if stats["announced"] is None and not state["pending"] and not state["unscreened"]:
        print(
            "no announcement in feed: arXiv announces nothing on Friday/Saturday nights and holidays;"
            " nothing pending either, nothing written",
            file=sys.stderr,
        )
        return 0
    digest_date = args.date or stats["announced"] or date.today().isoformat()

    if feishu_target and not args.force:
        stamp = state["last_pushed"].get(digest_date, "")
        if stamp:
            print(
                f"already pushed for announcement {digest_date} ({stamp});"
                " skipping, pass --force to run anyway",
                file=sys.stderr,
            )
            return 0

    known = set(state["pushed"]) | set(state["pending"])
    fresh = [entry for entry in entries if entry["id"] not in known]
    fresh_ids = {entry["id"] for entry in fresh}
    retry = [e for e in state["unscreened"] if e["id"] not in known and e["id"] not in fresh_ids]
    include = [x.strip() for x in args.include.split(",") if x.strip()]
    selected = select_entries(fresh, args.limit, include, args.seed) + retry

    print(
        f"feed: announced {stats['announced']}, {len(entries)} new/cross entries"
        f" ({len(entries) - len(fresh)} already pushed or pending), {len(retry)} unscreened retried,"
        f" {len(state['pending'])} pending carried; screening {len(selected)}"
        f" (replace skipped: {stats['replace']}, stale cross skipped: {stats['stale_cross']})",
        file=sys.stderr,
    )
    if args.print_screened:
        for entry in selected:
            print(f"  [{entry['primary']}] {entry['id']} {entry['title'][:70]}", file=sys.stderr)

    hits, failed, errors = screen_all(selected, llm) if selected else ([], [], [])
    print(f"screening: {len(hits)} hits", file=sys.stderr)
    failed_entries = [e for index in failed for e in selected[index * SCREEN_BATCH : (index + 1) * SCREEN_BATCH]]

    batch_count = -(-len(selected) // SCREEN_BATCH)
    if batch_count and len(failed) == batch_count:
        print("error: every screening batch failed; existing digest left untouched", file=sys.stderr)
        if feishu_target:
            state["unscreened"] = failed_entries
            save_state(state)
        if not args.no_feishu:
            alert(
                f"{batch_count} 批筛选全部失败（公告日 {digest_date}，共 {len(selected)} 条）。首个错误：{errors[0]}",
                env,
            )
        return 1

    carried = [dict(record) for record in state["pending"].values()]
    carried_ids = {entry["id"] for entry in carried}
    candidates = carried + [hit for hit in hits if hit["id"] not in carried_ids]
    candidates.sort(key=lambda entry: TOPIC_RANK[entry["topic"]])

    if alpha_key:
        enrich(candidates, alpha_key, llm, args.top)

    # A paper alphaXiv cannot serve yet waits for the next run instead of going out bare;
    # after MAX_DEFERRALS it is pushed anyway so nothing waits forever.
    ready, deferred = [], []
    for entry in candidates:
        if feishu_target and entry.get("alphaxiv_missing"):
            if entry.get("deferrals", 0) < MAX_DEFERRALS:
                deferred.append(entry)
                continue
            entry["deferral_expired"] = True
        ready.append(entry)
    carried_ready = sum(1 for entry in ready if entry["id"] in carried_ids)

    missed = missed_announcements(state, digest_date) if feishu_target and stats["announced"] else []
    if missed:
        print(
            f"warning: missed weekday announcement(s) since last push: {', '.join(missed)}",
            file=sys.stderr,
        )
    report = render(
        ready,
        len(selected),
        stats,
        failed,
        digest_date,
        carried_ready,
        len(deferred),
        missed,
        announced=stats["announced"] or args.date,
    )

    out_dir = Path(args.out).expanduser()
    out_dir.mkdir(parents=True, exist_ok=True)
    # A partially screened digest must never replace a complete one for the same date.
    target = out_dir / f"{digest_date}{'.partial' if failed else ''}.md"
    target.write_text(report, encoding="utf-8")
    dropped = prune_outputs(out_dir)
    print(f"written: {target}" + (f" (pruned {dropped} old digest(s))" if dropped else ""), file=sys.stderr)

    if feishu_target:
        if stats["announced"] and not failed:
            state["last_screened"] = max(state.get("last_screened", ""), stats["announced"])
        if not ready:
            print(f"feishu: nothing ready to push; {len(deferred)} deferred to the next run", file=sys.stderr)
            keep_pending(state, deferred, bump=True)
            state["unscreened"] = failed_entries
            save_state(state)
            print(report)
            return 2 if failed else 0
        try:
            app_id = get_env(env, "FEISHU_APP_ID")
            app_secret = get_env(env, "FEISHU_APP_SECRET")
            if not (app_id and app_secret):
                raise RuntimeError("FEISHU_APP_ID / FEISHU_APP_SECRET unset")
            parts = post_to_feishu(report, feishu_target, app_id, app_secret)
        except RuntimeError as exc:
            # Nothing reached the reader, so nothing is marked: every candidate stays pending.
            keep_pending(state, deferred, bump=True)
            keep_pending(state, ready, bump=False)
            state["unscreened"] = failed_entries
            save_state(state)
            print(f"error: feishu delivery failed: {exc}", file=sys.stderr)
            return 3
        print(
            f"feishu: sent to {feishu_target} ({parts} part{'s' if parts > 1 else ''});"
            f" {len(ready)} pushed, {len(deferred)} deferred",
            file=sys.stderr,
        )
        today = date.today().isoformat()
        if stats["announced"]:
            state["last_pushed"][stats["announced"]] = datetime.now().isoformat(timespec="seconds")
        for entry in ready:
            state["pushed"][entry["id"]] = today
            state["pending"].pop(entry["id"], None)
        keep_pending(state, deferred, bump=True)
        state["unscreened"] = failed_entries
        save_state(state)

    print(report)
    return 2 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Daily AI-for-Science arXiv digest")
    parser.add_argument("--limit", type=int, default=0, help="sample N entries (0 = all)")
    parser.add_argument("--include", default="", help="comma-separated arXiv IDs to force-include")
    parser.add_argument("--seed", type=int, default=7, help="sampling seed")
    parser.add_argument("--top", type=int, default=0, help="summarise only the first N hits (0 = all)")
    parser.add_argument("--no-enrich", action="store_true", help="skip alphaXiv summaries")
    parser.add_argument("--model", default=LLM_MODEL)
    parser.add_argument("--out", default=str(OUT_DIR), help="digest output directory")
    parser.add_argument("--date", default=None, help="digest label (default: the feed's arXiv announcement date)")
    parser.add_argument("--print-screened", action="store_true", help="print the screened sample")
    parser.add_argument(
        "--feishu",
        default="auto",
        nargs="?",
        const="auto",
        help="push the digest to Feishu: ou_ user or oc_ chat (bare flag reads FEISHU_TARGET)",
    )
    parser.add_argument("--no-feishu", action="store_true", help="write the digest only, skip the Feishu push")
    parser.add_argument(
        "--wait-until",
        default=WAIT_UNTIL,
        help=f"keep polling for the announcement until this local time (default {WAIT_UNTIL})",
    )
    parser.add_argument(
        "--wait-interval",
        type=int,
        default=WAIT_INTERVAL,
        help=f"seconds between announcement checks (default {WAIT_INTERVAL})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="push again even when this announcement was already delivered",
    )
    args = parser.parse_args()
    env = load_env_file(CREDENTIAL_FILE)
    try:
        return _run(args, env)
    except Exception as exc:
        # Anything uncaught (feed unreachable, provider down) means no digest today.
        if not args.no_feishu:
            alert(f"{type(exc).__name__}: {exc}", env)
        raise


if __name__ == "__main__":
    sys.exit(main())
