---
name: arxiv-daily
description: Scan today's arXiv listings for AI-for-Science papers across cond-mat.mtrl-sci, physics.chem-ph, cs.LG and cs.AI, keep only molecular crystals / materials / molecules / chemistry, and emit a grouped Chinese digest. Use when asked for today's AI for molecular crystals, materials, molecular or chemistry papers, a daily arXiv digest, or what is new in those categories.
when_to_use: "今天的 arxiv, arXiv 日报, AI for Science 最新文章, 材料 AI 论文, 分子/化学 AI 论文, 每日论文推送, daily arxiv digest"
dispatch_intent: "Scan the four arXiv categories for today's molecular-crystal/materials/molecular/chemistry AI papers and produce a digest"
---

# arXiv Daily Digest

Three layers, in order of necessity:

1. **arXiv Atom feed** — the complete daily index of `cond-mat.mtrl-sci` + `cs.LG` + `cs.AI` + `physics.chem-ph`. One request, no key, no quota.
2. **LLM screening** — `deepseek-v4.1-flash` reads title + truncated abstract and decides "is this AI for Science", plus a topic bucket.
3. **alphaXiv MCP** — AI report or full text for every hit, first 20k characters fed to a three-sentence Chinese summary.

Do not replace layer 1 with alphaXiv: its `discover_papers` returns 5–15 ranked candidates and cannot enumerate a category.

## Run it

```bash
python3 ~/.agents/skills/arxiv-daily/arxiv_digest.py                 # full day, write + push to Feishu
python3 ~/.agents/skills/arxiv-daily/arxiv_digest.py --limit 40      # sample 40 entries
python3 ~/.agents/skills/arxiv-daily/arxiv_digest.py --no-enrich     # skip alphaXiv, faster
python3 ~/.agents/skills/arxiv-daily/arxiv_digest.py --no-feishu     # local file only, no push
```

The digest goes to stdout and to `~/arxiv-digest/<date>.md`, where `<date>` is the feed's arXiv announcement date, not the local run date. Rerunning against the same announcement overwrites the same file. stderr carries progress and warnings.

| Exit | Meaning | File written |
|---|---|---|
| `0` | every batch screened (papers alphaXiv cannot serve yet are carried, not dropped) | `<date>.md` |
| `0` | feed is empty and nothing is pending (Friday/Saturday nights and holidays) | none |
| `1` | every batch failed (bad key, provider down), or an uncaught error such as the feed being unreachable | none; an existing digest stays untouched; a Feishu alert carries the first error |
| `2` | some batches failed | `<date>.partial.md`; the failed batch is re-screened next run; everything pushed is marked |
| `3` | digest written but the Feishu push failed | unchanged; the local file is complete; stderr carries Feishu's error code |

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--limit N` | `0` (all) | Stratified sample of N entries across the primary categories |
| `--include id1,id2` | — | Force-include arXiv IDs (must be in today's feed) |
| `--seed N` | `7` | Sampling seed, so a sample is reproducible |
| `--top N` | `0` (all) | Summarise only the first N hits; `0` means every hit gets a summary |
| `--no-enrich` | off | Skip alphaXiv entirely |
| `--model` | `deepseek-v4.1-flash` | Screening model; any model the endpoint serves |
| `--out DIR` | `~/arxiv-digest` | Digest output directory |
| `--date` | announcement date | Override the digest label and filename |
| `--print-screened` | off | Print the screened sample to stderr, for judging coverage |
| `--feishu [TARGET]` | **on** | Push the digest to Feishu as the app bot over the open API; `TARGET` is an `ou_` user or `oc_` chat, omitted reads `FEISHU_TARGET` |
| `--no-feishu` | off | Skip the push and only write the local file |

## What it reads

| Resource | Purpose | Credential |
|---|---|---|
| `https://rss.arxiv.org/atom/cond-mat.mtrl-sci+cs.LG+cs.AI+physics.chem-ph` | daily entries, title + full abstract + categories + `announce_type` | none |
| `$OCTOPUS_BASE_URL/chat/completions` | batch screening, Chinese summaries | `OCTOPUS_BASE_URL`, `OCTOPUS_API_KEY` |
| `https://api.alphaxiv.org/mcp/v1` | `get_paper_content` per hit | `ALPHAXIV_API_KEY` |
| `https://open.feishu.cn/open-apis` | tenant token, then `im/v1/messages` | `FEISHU_APP_ID`, `FEISHU_APP_SECRET`, `FEISHU_TARGET` |

Every credential is read from the process environment first, then from `~/.config/api-keys.env`, so the script runs under systemd, cron, and non-interactive shells with no shell setup. The file parser takes `KEY=value`, `export KEY=value`, quoted values, and strips trailing `# comments`; an unstripped comment once reached the `Authorization` header and came back 401.

## Rules

- **Skip `replace` / `replace-cross`.** They are version bumps, not new work; the digest reports how many were skipped.
- **Skip `cross` entries first submitted more than 12 months before the announcement** (`STALE_CROSS_MONTHS`), judged from the `YYMM` in the arXiv ID; pre-2007 IDs count as stale. A cross entry is an existing paper newly listed in a target category, so an old ID means old work. On a verified day 141 of 144 cross entries were under 6 months and the other 3 were over 12, so the cutoff sits in an empty gap.
- **Label the digest by announcement date.** Every feed entry's `published` is the announcement date, including replacements of years-old papers; the script takes its most common value.
- **An empty feed is not an error.** arXiv announces Sunday to Thursday at 20:00 US Eastern; the feed is empty on the other days. The script writes nothing and exits 0.
- **Retry only what can recover.** HTTP 429, 5xx, and dropped connections retry twice after 5 s and 20 s, honoring a numeric `Retry-After` up to 60 s. Timeouts and other 4xx fail at once; retrying a 180 s timeout would triple the run.
- **Keep the full abstract for any entry tagged `cond-mat.mtrl-sci` or `physics.chem-ph`**, primary or cross-listed; truncate everything else to 300 chars. Molecular-crystal work often lands primary in `physics.chem-ph` or cross-listed from `cs.LG`, so the primary category alone is not enough.
- **Related is a judgement, not a keyword match.** A plain regex gate scored 5 hits out of 377 on a verified day; do not reintroduce it as the primary filter.
- **The model does not police its own lengths.** `入选理由` targets 20 chars in the prompt but lands at 6–29, so `clean_reason` only applies a 40-char ceiling against runaway output (a 20-char cut put an ellipsis on a tenth of reasons); a summary is cut at a sentence boundary
  (`clean_reason`, `trim_sentences`); never render model output raw, or a reply that ignores the length instruction
  shows up as a half-sentence in the digest.
- **A summary that ended early was truncated, not short.** `finish_reason == length` on the summary call means the
  reasoning budget ate the answer; `summarize()` retries with a larger budget instead of shipping the fragment.
- **Feed the summary call 20k characters, not the abstract.** `ENRICH_CHARS = 20000` keeps the method and results
  sections in view; the screening model has a 1M-token context, so this costs tokens, not capability.
- **alphaXiv failure must never block the digest.** Missing summaries degrade the output, they do not abort it.
- **A Feishu push is the default and happens after the file is written, so it never costs the digest.** `--no-feishu` opts out. The script calls the open API directly (tenant token, then `im/v1/messages`) so the scheduler host needs no `lark-cli`, Node, or login state. Keep app credentials and the target ID in `~/.config/api-keys.env`, never in the skill or the script.
- **Feishu errors arrive as HTTP 400 with the real code in the body.** `feishu_call()` reads that body and raises `RuntimeError("feishu <code>: <msg>")`, so a rejection exits 3 with a diagnosable message instead of a traceback. Codes seen: 230025 message too long, 230013 user outside the bot's availability, 99992351 invalid receive_id.
- **Feishu caps a post message at 30 KB of bytes, not characters.** CJK text runs about 1.6 bytes per character; a 41-hit day was 22.5 KB. `split_for_feishu()` cuts at entry boundaries into parts of at most `FEISHU_MAX_BYTES = 28000`, keeps each topic heading with its first entry, and numbers the parts.
- **Rewrite headings before sending.** The post `md` tag renders only small headings, so `feishu_markdown()` maps `#` to `####` and `##`–`######` to `#####`, matching what `lark-cli` did. The local file keeps the original levels.
- **A run that produces no digest sends one alert.** Every batch failing, or any uncaught exception, posts a short
  `⚠️ arXiv 日报生成失败` notice with the first error, so an expired key or an outage is not mistaken for a day
  with no announcement. `--no-feishu` suppresses it, and a failed push (exit 3) cannot alert through the channel
  that just failed.
- **Track per paper, not per day.** `~/.cache/arxiv-daily/state.json` holds `pushed` (id to date), `pending`
  (paper fields plus `deferrals` / `deferred_since` / `last_miss`), `unscreened` (entries whose screening batch
  failed) and `last_run`. Only a paper that actually reached the reader is marked pushed, so a rerun sends exactly what
  was still missing instead of skipping the day.
- **A paper alphaXiv has not indexed yet is carried, not degraded.** A fresh batch is unreadable until some hours
  after its 09:00 release, so anything alphaXiv returns no content for waits in `pending` and rides along with a
  later digest, which says so in its header. After `MAX_DEFERRALS = 3` days it is pushed anyway with title and
  reason only, so nothing waits forever.
- **Deferrals count once per day.** `keep_pending(bump=True)` only increments when `last_miss` is an earlier date;
  a few manual reruns therefore cannot use up the three days a batch needs to appear in alphaXiv.
- **A failed push marks nothing.** If Feishu rejects the message, every candidate returns to `pending` so the next
  run re-sends them; `--no-feishu` previews neither read nor write the ledger.
- **A two-day run gap is detected, not silently absorbed.** `state.json` carries `last_run`, and a gap over 30
  hours puts a warning line in the digest and sends one alert. The RSS feed only holds the current announcement,
  so a batch announced during an outage is unrecoverable from it; the point is that the reader is told rather
  than left assuming nothing was published.
- **Retention is bounded on both sides.** Digests are about 20 KB each, so `prune_outputs()` deletes its own
  `<YYYY-MM-DD>.md` files older than `KEEP_DIGEST_DAYS = 365` (7 MB a year, nothing a reader would revisit is
  lost); `save_state()` drops `unscreened` entries older than 14 days, since a batch the feed no longer carries
  can never turn into a hit, and prunes `pushed` after 400 days. Only names the script writes are candidates,
  so nothing else in the output directory is touched.
- **Server-side growth is already capped.** journald runs with `SystemMaxUse=500M` system-wide (251 MB used at
  deployment) and one digest run adds about 25 KB of log lines; no extra log rotation is needed.
- **Run once a day from the scheduler only.** A local run also pushes and consumes the queue, so keep previews at
  `--no-feishu` while the VPS owns the 08:50 schedule.
- **A failed batch is disclosed, not hidden.** The digest header names the batch, the file gets a `.partial` suffix, and the exit code is non-zero; do not silently report a lower count.
- **Never let a failed run replace a good digest.** All-failed runs write nothing; partial runs write `.partial.md`.
- **Scope is 分子晶体 / 材料 / 分子 / 化学 only.** Physics, biology, medicine, and generic ML methodology are out of scope by request; the screening prompt excludes them explicitly and any hit the model labels outside the four topics is dropped with a warning. Do not widen the scope without asking.

## Output

Markdown, grouped by 分子晶体 / 材料 / 分子 / 化学, feed order inside each group. 分子晶体 leads because molecular crystals are the primary research area; organic molecular crystals, crystal structure prediction, polymorphs, co-crystals, solvates, crystallization, space-group and unit-cell work are tagged there. Every hit gets an alphaXiv summary by default (`--top N` limits it); summaries follow the same topic order, so 分子晶体 is summarised first. The feed's `published` field is the announcement date for every entry, so it cannot rank hits. Each entry carries the arXiv link, categories, the one-line inclusion reason, the alphaXiv three-sentence summary when available, and an alphaXiv link for full text.

## Deployment

Runs are scheduled, not interactive: reuse the script as-is.

| Item | Value |
|---|---|
| Code | install `arxiv_digest.py` wherever the scheduler can read it |
| Credentials | `~/.config/api-keys.env`, mode 600, holding the variables listed under "What it reads" |
| Units | a `oneshot` service running as the owning user with `PYTHONUNBUFFERED=1`, plus a timer with `OnCalendar=*-*-* 08:50:00 <your timezone>` and `Persistent=true` |
| Logs | `journalctl -u <service>` |
| Output | `<out dir>/<date>.md`, ledger at `~/.cache/arxiv-daily/state.json` |

Trigger a run with `systemctl start --no-block <service>`; a blocking `start` waits the full 3–4 minutes, and killing that client cancels the run. The timer starts at 08:50 so the digest arrives by 09:00. Consequence to expect: the newest feed batch is released at 09:00, so it is always still unindexed at run time and is carried to the next day by design; the papers a run actually pushes are the previous release, which alphaXiv has indexed.