# arxiv-feishu-notice

Daily arXiv digest for AI-for-Science papers, screened by an LLM, summarised from
[alphaXiv](https://www.alphaxiv.org) full text, and pushed to Feishu (Lark).

It runs headless: one Python file, standard library only, no agent runtime, no Node, no MCP client.

## What it does

1. **Fetch** — one request to the arXiv Atom feed covers `cond-mat.mtrl-sci`, `cs.LG`, `cs.AI`
   and `physics.chem-ph`, including title, full abstract, categories and `announce_type`.
   `replace` version bumps are skipped, and so are `cross` entries whose arXiv ID is more than
   12 months old (an old paper newly cross-listed is not new work).
2. **Screen** — batches of 60 entries go to an OpenAI-compatible `/chat/completions` endpoint,
   which returns the ones that are AI for Science plus a one-line reason and a topic bucket.
3. **Summarise** — each hit's first 20k characters of alphaXiv full text become a three-sentence
   Chinese summary.
4. **Push** — the digest is written to `<out dir>/<date>.md` and posted to Feishu as a rich-text
   message, split at entry boundaries when it would exceed Feishu's 30 KB limit.

A paper alphaXiv has not indexed yet is **not** dropped: it waits in the ledger and rides along
with a later digest, for up to three days, then goes out with title and reason only.

## Requirements

- Python 3.10+ (standard library only)
- An OpenAI-compatible chat endpoint (self-hosted relay, vLLM, DeepSeek, …)
- An [alphaXiv](https://www.alphaxiv.org/docs/mcp) API key
- A Feishu custom app with bot ability (`im:message:send_as_bot`), plus your own `open_id` or a
  chat `chat_id` as the target

## Configuration

Credentials are read from the process environment first, then from `~/.config/api-keys.env`
(mode 600). See `config.example.env`.

| Variable | Purpose |
|---|---|
| `OCTOPUS_BASE_URL` | Base URL of the chat endpoint, e.g. `https://your-endpoint.example/v1` |
| `OCTOPUS_API_KEY` | API key for that endpoint |
| `ALPHAXIV_API_KEY` | alphaXiv API key, sent as a Bearer token to its MCP endpoint |
| `FEISHU_APP_ID` | Feishu app id |
| `FEISHU_APP_SECRET` | Feishu app secret |
| `FEISHU_TARGET` | `ou_...` (user `open_id`) or `oc_...` (chat id) |

## Usage

```bash
python3 arxiv_digest.py                 # full day, write the digest and push to Feishu
python3 arxiv_digest.py --no-feishu     # local file only
python3 arxiv_digest.py --limit 40      # screen a sample instead of the whole day
python3 arxiv_digest.py --no-enrich     # skip alphaXiv summaries
python3 arxiv_digest.py --feishu oc_xxx # push somewhere else once
```

Exit codes: `0` done, `1` every screening batch failed (an alert is sent), `2` some batches
failed (the failed batch is re-screened next run), `3` the digest was written but the push failed.

## Scheduling

Run it once a day from systemd or cron. See `deploy/` for units.

The digest is labelled with the arXiv announcement date, not the run date, so reruns overwrite
the same file. The `OnCalendar` time matters: a batch is released at 20:00 US Eastern and indexed
by alphaXiv some hours later, so a run scheduled *before* the release hour pushes the previous
batch and carries the new one to the next day.

## Editing the topic scope

`TOPICS` and `SCREEN_SYSTEM` at the top of `arxiv_digest.py` define the field. The default is
molecular crystals, materials, molecules and chemistry; change the prompt and the topic tuple
together.

## Licence

MIT — see `LICENSE`.