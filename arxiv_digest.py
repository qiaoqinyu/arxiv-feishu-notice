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
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from pathlib import Path

FEED_URL = "https://rss.arxiv.org/atom/cond-mat.mtrl-sci+cs.LG+cs.AI+physics.chem-ph"
ARCHIVES = ("cond-mat.mtrl-sci", "cs.LG", "cs.AI", "physics.chem-ph")

# No default endpoint is shipped: set LLM_BASE_URL to any OpenAI-compatible
# /chat/completions service (self-hosted relay, vLLM, DeepSeek, ...).
LLM_BASE = ""  # resolved from LLM_BASE_URL at startup
LLM_MODEL = "deepseek-v4.1-flash"  # any model the endpoint serves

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

# Output order; 分子晶体 first because it is the primary research area.
TOPICS = ("分子晶体", "材料", "分子", "化学")

# urllib wraps connect failures in URLError (an OSError), but a reset or short read
# during response.read() surfaces as a bare OSError or an http.client.HTTPException.
NETWORK_ERRORS = (OSError, http.client.HTTPException)

# Waits before retry 1 and 2 on 429, 5xx, or a dropped connection. Timeouts are not
# retried: a 180 s LLM call that timed out once would triple the run time.
RETRY_DELAYS = (5, 20)
RETRY_AFTER_CAP = 60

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


def get_credential(name: str) -> str:
    value = os.environ.get(name)
    if value:
        return value
    value = load_env_file(CREDENTIAL_FILE).get(name, "")
    if not value:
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


def open_url(request: urllib.request.Request, timeout: int) -> tuple[bytes, http.client.HTTPMessage]:
    """Read a URL, retrying transient failures with backoff. Returns (body, headers)."""
    for attempt in range(len(RETRY_DELAYS) + 1):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read(), response.headers
        except NETWORK_ERRORS as exc:
            if attempt == len(RETRY_DELAYS) or not is_transient(exc):
                raise
            wait = retry_wait(exc, RETRY_DELAYS[attempt])
            print(
                f"warning: {request.full_url} {type(exc).__name__}: {exc}; retry {attempt + 1} in {wait}s",
                file=sys.stderr,
            )
            time.sleep(wait)
    raise AssertionError("unreachable")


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


def http_json(url: str, payload: dict, headers: dict, timeout: int = 180) -> dict:
    body = json.dumps(payload).encode()
    request = urllib.request.Request(url, data=body, headers=headers, method="POST")
    raw, _ = open_url(request, timeout)
    return json.loads(raw.decode())


def chat(system: str, user: str, api_key: str, model: str, max_tokens: int) -> tuple[str, str]:
    """Single model call. Returns (content, finish_reason); content may be cut short."""
    data = http_json(
        f"{LLM_BASE}/chat/completions",
        {
            "model": model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "max_tokens": max_tokens,
            "temperature": 0,
            "stream": False,
        },
        {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
    )
    choice = data["choices"][0]
    return (choice["message"].get("content") or "").strip(), choice.get("finish_reason") or ""


def abstract_for(entry: dict) -> str:
    full = any(category in FULL_ABSTRACT_CATS for category in entry["categories"])
    return entry["abstract"][: FULL_ABSTRACT_CHARS if full else SHORT_ABSTRACT_CHARS]


def parse_json_array(text: str) -> list[dict]:
    start = text.find("[")
    end = text.rfind("]")
    if start < 0 or end <= start:
        raise ValueError("no JSON array in model output")
    return json.loads(text[start : end + 1])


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


def screen_batch(batch: list[dict], api_key: str, model: str) -> list[dict]:
    items = [
        {
            "i": index,
            "t": entry["title"],
            "a": abstract_for(entry),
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
        raw, finish = chat(SCREEN_SYSTEM, prompt, api_key, model, max_tokens=budget)
        if finish == "length" or not raw:
            problem = f"output cut at max_tokens={budget}"
            continue
        try:
            judged = parse_json_array(raw)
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
        if topic not in TOPICS:
            print(f"warning: {batch[index]['id']} returned out-of-scope topic {topic!r}, dropped", file=sys.stderr)
            continue
        entry = dict(batch[index])
        entry["topic"] = topic
        entry["why"] = clean_reason(item.get("why") or "")
        hits.append(entry)
    return hits


def screen_all(entries: list[dict], api_key: str, model: str) -> tuple[list[dict], list[int], list[str]]:
    """Return (hits, failed batch indices, one error message per failed batch)."""
    batches = [entries[i : i + SCREEN_BATCH] for i in range(0, len(entries), SCREEN_BATCH)]
    hits: list[dict] = []
    failed: list[int] = []
    errors: list[str] = []

    def run(pair: tuple[int, list[dict]]) -> tuple[int, list[dict], str]:
        index, batch = pair
        try:
            return index, screen_batch(batch, api_key, model), ""
        except (*NETWORK_ERRORS, RuntimeError, KeyError, ValueError) as exc:
            return index, [], f"{type(exc).__name__}: {exc}"

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(batches) or 1)) as pool:
        for index, batch_hits, error in pool.map(run, enumerate(batches)):
            if error:
                failed.append(index)
                errors.append(error)
                print(f"warning: batch {index} failed: {error}", file=sys.stderr)
            hits.extend(batch_hits)

    seen: set[str] = set()
    unique = [h for h in hits if not (h["id"] in seen or seen.add(h["id"]))]
    # Feed `published` is the announcement date for every entry, so it cannot order hits.
    # Topic order puts 分子晶体 first for enrichment; the sort is stable, so feed order
    # holds inside each topic.
    unique.sort(key=lambda entry: TOPICS.index(entry["topic"]))
    return unique, failed, errors


# ---------------------------------------------------------------- alphaXiv


class AlphaXiv:
    """Minimal MCP streamable-HTTP client: initialize once, then tool calls."""

    def __init__(self, api_key: str) -> None:
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": "arxiv-daily/1.0",
        }
        self.session = None
        self._handshake()

    def _post(self, payload: dict, timeout: int, tolerate_empty: bool = False) -> dict:
        request = urllib.request.Request(
            ALPHAXIV_ENDPOINT, data=json.dumps(payload).encode(), headers=self.headers, method="POST"
        )
        raw, headers = open_url(request, timeout)
        if self.session is None:
            self.session = headers.get("mcp-session-id")
        body = raw.decode("utf-8", "replace")
        if not body.strip():
            if tolerate_empty:
                return {}
            raise ValueError("empty MCP response body")
        return self._parse(body)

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
        result = self._post(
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
        if self.session:
            self.headers["Mcp-Session-Id"] = self.session
        self.headers["MCP-Protocol-Version"] = result["result"]["protocolVersion"]
        self._post(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}, timeout=30, tolerate_empty=True
        )

    def paper_content(self, arxiv_id: str) -> str:
        result = self._post(
            {
                "jsonrpc": "2.0",
                "id": 2,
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


def summarize(content: str, llm_key: str, model: str) -> str:
    """One summary per paper, escalating the budget if the model's reasoning ate it."""
    problem = ""
    for budget in SUMMARY_BUDGETS:
        text, finish = chat(
            SUMMARY_SYSTEM,
            "用三句中文总结这篇论文：做了什么、方法是什么、结论是什么。"
            "严格三句，每句不超过 60 字，不要小标题，不要客套，不要罗列数字清单。\n\n" + content,
            llm_key,
            model,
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


def enrich(hits: list[dict], api_key: str, llm_key: str, model: str, top: int) -> None:
    """Attach summaries; flag `alphaxiv_missing` where alphaXiv has no content yet.

    A fresh batch is not indexed until some hours after its 09:00 release, so the flag is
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

    for entry in targets:
        try:
            content = client.paper_content(entry["id"])[:ENRICH_CHARS]
        except (*NETWORK_ERRORS, RuntimeError, ValueError) as exc:
            print(f"warning: alphaXiv {entry['id']}: {exc}", file=sys.stderr)
            entry["alphaxiv_missing"] = True
            continue

        try:
            entry["summary"] = summarize(content, llm_key, model)
        except (*NETWORK_ERRORS, RuntimeError, KeyError, ValueError) as exc:
            print(f"warning: summary {entry['id']}: {exc}", file=sys.stderr)


# ------------------------------------------------------------------- render


def render(
    hits: list[dict],
    scanned: int,
    stats: dict,
    failed: list[int],
    digest_date: str,
    carried: int = 0,
    deferred: int = 0,
    meta: dict | None = None,
) -> str:
    announced = stats["announced"] or "无新公告"
    lines = [
        f"# arXiv AI for Science 日报 · {digest_date}",
        "",
        f"arXiv 公告日 {announced}，扫描 {scanned} 条（new + cross，覆盖 {', '.join(ARCHIVES)}），"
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
    if meta and meta.get("gap_hours"):
        lines.append(
            f"⚠️ 距上次成功运行已 {meta['gap_hours']:.0f} 小时。feed 只保留当前公告，"
            "中间批次未能筛选，无法从 RSS 补回。"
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
    try:
        data = http_json(url, payload, headers)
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
    lines = []
    for line in text.split("\n"):
        match = re.match(r"^(#{1,6}) ", line)
        if match:
            level = len(match.group(1))
            line = ("####" if level == 1 else "#####") + line[level:]
        lines.append(line)
    return "\n".join(lines)


def post_bytes(text: str) -> int:
    post = {"zh_cn": {"content": [[{"tag": "md", "text": text}]]}}
    return len(json.dumps(post, ensure_ascii=False).encode("utf-8"))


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

    parts: list[str] = []
    current = ""
    for block in joined:
        if current and post_bytes(current + block) > limit:
            parts.append(current.rstrip())
            current = block
        else:
            current += block
    if current.strip():
        parts.append(current.rstrip())

    note = "\n\n（本段过长已截断，完整内容见本地文件）"
    fitted = []
    for part in parts:
        while post_bytes(part) > limit:
            part = part[: int(len(part) * 0.9)].rstrip() + note
            note = ""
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
        post = {"zh_cn": {"content": [[{"tag": "md", "text": text}]]}}
        try:
            feishu_call(
                f"{FEISHU_API}/im/v1/messages?receive_id_type={id_type}",
                {"receive_id": target, "msg_type": "post", "content": json.dumps(post, ensure_ascii=False)},
                {"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
        except RuntimeError as exc:
            raise RuntimeError(f"part {index}/{len(parts)}: {exc}") from exc
    return len(parts)


# ------------------------------------------------------------------- ledger


def empty_state() -> dict:
    return {"pushed": {}, "pending": {}, "unscreened": [], "last_run": ""}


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
    """Prune old pushed IDs and stale unscreened entries, then replace the ledger atomically."""
    cutoff = (date.today() - timedelta(days=PUSHED_RETENTION_DAYS)).isoformat()
    state["pushed"] = {key: day for key, day in state["pushed"].items() if day >= cutoff}
    drop_stale_unscreened(state)
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    scratch = STATE_FILE.with_suffix(".tmp")
    scratch.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    scratch.replace(STATE_FILE)


def coverage_gap(state: dict) -> float:
    """Hours since the last completed run; 0 when there is no history yet.

    The RSS feed only carries the current announcement, so a run gap longer than a day
    means the batches announced in between were never screened and cannot be recovered
    from that feed. Detecting the gap is the only way the reader learns about it.
    """
    stamp = state.get("last_run")
    if not stamp:
        return 0.0
    try:
        last = datetime.fromisoformat(stamp)
    except ValueError:
        return 0.0
    return (datetime.now() - last).total_seconds() / 3600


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


def drop_stale_unscreened(state: dict, max_age_days: int = UNSCREENED_MAX_AGE_DAYS) -> int:
    cutoff = (date.today() - timedelta(days=max_age_days)).isoformat()
    keep = [entry for entry in state.get("unscreened", []) if (entry.get("published") or cutoff) >= cutoff]
    dropped = len(state.get("unscreened", [])) - len(keep)
    state["unscreened"] = keep
    return dropped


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

# Set once arguments parse, so a run started with --no-feishu never sends an alert.
ALERTS_ENABLED = False


def alert(message: str) -> None:
    """Best-effort Feishu notice when a run produced no digest; never raises.

    Without it an expired key or a provider outage stops the digest silently, and a
    weekday with no message looks the same as a Friday with no announcement.
    """
    if not ALERTS_ENABLED:
        return
    settings = load_env_file(CREDENTIAL_FILE)

    def pick(name: str) -> str | None:
        return os.environ.get(name) or settings.get(name)

    target, app_id, app_secret = pick("FEISHU_TARGET"), pick("FEISHU_APP_ID"), pick("FEISHU_APP_SECRET")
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
    args = parser.parse_args()

    global LLM_BASE, ALERTS_ENABLED
    ALERTS_ENABLED = not args.no_feishu
    LLM_BASE = os.environ.get("OCTOPUS_BASE_URL") or load_env_file(CREDENTIAL_FILE).get("OCTOPUS_BASE_URL", "")
    if not LLM_BASE:
        raise SystemExit("set OCTOPUS_BASE_URL to an OpenAI-compatible /v1 endpoint (env or ~/.config/api-keys.env)")

    llm_key = get_credential("OCTOPUS_API_KEY")
    alpha_key = None if args.no_enrich else get_credential("ALPHAXIV_API_KEY")

    feishu_target = None if args.no_feishu else args.feishu
    if feishu_target == "auto":
        feishu_target = os.environ.get("FEISHU_TARGET") or load_env_file(CREDENTIAL_FILE).get("FEISHU_TARGET")
        if not feishu_target:
            print("warning: FEISHU_TARGET is unset, so the digest will not be pushed", file=sys.stderr)
    # The ledger records what reached the reader, so only a pushing run reads or writes it;
    # a --no-feishu preview never consumes the pending queue or marks anything pushed.
    state = load_state() if feishu_target else empty_state()
    gap_hours = coverage_gap(state) if feishu_target else 0.0

    entries, stats = fetch_entries()
    if stats["announced"] is None and not state["pending"] and not state["unscreened"]:
        print(
            "no announcement in feed: arXiv announces nothing on Friday/Saturday nights and holidays;"
            " nothing pending either, nothing written",
            file=sys.stderr,
        )
        return 0
    digest_date = args.date or stats["announced"] or date.today().isoformat()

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

    hits, failed, errors = screen_all(selected, llm_key, args.model) if selected else ([], [], [])
    print(f"screening: {len(hits)} hits", file=sys.stderr)
    failed_entries = [e for index in failed for e in selected[index * SCREEN_BATCH : (index + 1) * SCREEN_BATCH]]

    batch_count = -(-len(selected) // SCREEN_BATCH)
    if batch_count and len(failed) == batch_count:
        print("error: every screening batch failed; existing digest left untouched", file=sys.stderr)
        if feishu_target:
            state["unscreened"] = failed_entries
            state["last_run"] = datetime.now().isoformat(timespec="seconds")
            save_state(state)
        alert(f"{batch_count} 批筛选全部失败（公告日 {digest_date}，共 {len(selected)} 条）。首个错误：{errors[0]}")
        return 1

    carried = []
    for record in state["pending"].values():
        entry = dict(record)
        entry.pop("alphaxiv_missing", None)
        entry.pop("summary", None)
        carried.append(entry)
    carried_ids = {entry["id"] for entry in carried}
    candidates = carried + [hit for hit in hits if hit["id"] not in carried_ids]
    candidates.sort(key=lambda entry: TOPICS.index(entry["topic"]))

    if alpha_key:
        enrich(candidates, alpha_key, llm_key, args.model, args.top)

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

    # More than a day between runs means a whole announcement was never screened.
    meta = {"gap_hours": gap_hours if gap_hours > 30 else 0}
    if meta["gap_hours"]:
        print(f"warning: {gap_hours:.0f} h since the last run; a batch may have been skipped", file=sys.stderr)
        alert(
            f"距上次成功运行 {gap_hours:.0f} 小时。feed 只保留当前公告，"
            "这段时间内公告的批次没有被筛选，需要人工核对。"
        )
    report = render(ready, len(selected), stats, failed, digest_date, carried_ready, len(deferred), meta)

    out_dir = Path(args.out).expanduser()
    out_dir.mkdir(parents=True, exist_ok=True)
    # A partially screened digest must never replace a complete one for the same date.
    target = out_dir / f"{digest_date}{'.partial' if failed else ''}.md"
    target.write_text(report, encoding="utf-8")
    dropped = prune_outputs(out_dir)
    print(f"written: {target}" + (f" (pruned {dropped} old digest(s))" if dropped else ""), file=sys.stderr)

    if feishu_target:
        if not ready:
            print(f"feishu: nothing ready to push; {len(deferred)} deferred to the next run", file=sys.stderr)
            keep_pending(state, deferred, bump=True)
            state["unscreened"] = failed_entries
            state["last_run"] = datetime.now().isoformat(timespec="seconds")
            save_state(state)
            print(report)
            return 2 if failed else 0
        try:
            app_id = os.environ.get("FEISHU_APP_ID") or load_env_file(CREDENTIAL_FILE).get("FEISHU_APP_ID")
            app_secret = os.environ.get("FEISHU_APP_SECRET") or load_env_file(CREDENTIAL_FILE).get("FEISHU_APP_SECRET")
            if not (app_id and app_secret):
                raise RuntimeError("FEISHU_APP_ID / FEISHU_APP_SECRET unset")
            parts = post_to_feishu(report, feishu_target, app_id, app_secret)
        except RuntimeError as exc:
            # Nothing reached the reader, so nothing is marked: every candidate stays pending.
            keep_pending(state, deferred, bump=True)
            keep_pending(state, ready, bump=False)
            state["unscreened"] = failed_entries
            state["last_run"] = datetime.now().isoformat(timespec="seconds")
            save_state(state)
            print(f"error: feishu delivery failed: {exc}", file=sys.stderr)
            return 3
        print(
            f"feishu: sent to {feishu_target} ({parts} part{'s' if parts > 1 else ''});"
            f" {len(ready)} pushed, {len(deferred)} deferred",
            file=sys.stderr,
        )
        today = date.today().isoformat()
        for entry in ready:
            state["pushed"][entry["id"]] = today
            state["pending"].pop(entry["id"], None)
        keep_pending(state, deferred, bump=True)
        state["unscreened"] = failed_entries
        state["last_run"] = datetime.now().isoformat(timespec="seconds")
        save_state(state)

    print(report)
    return 2 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        # Anything uncaught (feed unreachable, provider down) means no digest today.
        alert(f"{type(exc).__name__}: {exc}")
        raise