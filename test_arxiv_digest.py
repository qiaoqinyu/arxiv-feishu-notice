import http.client
import io
import json
import tempfile
import threading
import time
import unittest
import urllib.error
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import arxiv_digest as digest


class AnnouncementPolling(unittest.TestCase):
    def setUp(self):
        self.today = date.today().isoformat()
        self.old = (date.today() - timedelta(days=1)).isoformat()
        self.state = digest.empty_state()
        self.state['last_pushed'][self.old] = self.old + 'T13:02:00'

    def poll(self, days, **kwargs):
        feeds = [([], {'announced': day}) for day in days]
        start = datetime.now()
        times = [start + timedelta(seconds=i * 30) for i in range(len(days) + 2)]
        with (patch.object(digest, 'fetch_entries', side_effect=feeds),
              patch.object(digest, 'wait_deadline', return_value=times[len(days)]),
              patch.object(digest, 'datetime') as clock,
              patch.object(digest.time, 'sleep')):
            clock.now.side_effect = times
            return digest.wait_for_announcement(self.state, '13:00', 30, **kwargs)[1]['announced']

    def test_polls_past_repeated_delivered_feed(self):
        self.assertEqual(self.poll([self.old, self.old, self.today]), self.today)

    def test_same_day_rerun_returns_immediately(self):
        self.state['last_pushed'][self.old] = self.today + 'T08:00:00'
        self.assertEqual(self.poll([self.old]), self.old)

    def test_unseen_older_feed_returns_immediately(self):
        self.state['last_pushed'].clear()
        self.assertEqual(self.poll([self.old]), self.old)

    def test_empty_feed_does_not_delay_backlog(self):
        for key, value in [('pending', {'paper': {}}), ('unscreened', [{'id': 'paper'}])]:
            with self.subTest(key=key):
                self.state = digest.empty_state()
                self.state[key] = value
                self.assertIsNone(self.poll([None]))

    def test_carried_paper_does_not_make_delivered_feed_new(self):
        self.state['pending'] = {'paper': {}}
        self.assertEqual(self.poll([self.old, self.today]), self.today)

    def test_override_accepts_delivered_feed(self):
        self.assertEqual(self.poll([self.old], wait_for_new=False), self.old)

    def test_final_sleep_ends_at_deadline(self):
        start = datetime.now()
        deadline = start + timedelta(seconds=8)
        with (patch.object(digest, 'fetch_entries', return_value=([], {'announced': self.old})),
              patch.object(digest, 'wait_deadline', return_value=deadline),
              patch.object(digest, 'datetime') as clock,
              patch.object(digest.time, 'sleep') as sleep):
            clock.now.side_effect = [start, deadline]
            self.assertEqual(digest.wait_for_announcement(self.state, '13:00', 30)[1]['announced'], self.old)
            sleep.assert_called_once_with(8)

    def test_stale_feed_after_deadline_does_not_sleep(self):
        with (patch.object(digest, 'fetch_entries', return_value=([], {'announced': self.old})),
              patch.object(digest, 'wait_deadline', return_value=None),
              patch.object(digest.time, 'sleep', side_effect=AssertionError)):
            self.assertEqual(digest.wait_for_announcement(self.state, '13:00', 30)[1]['announced'], self.old)

    def test_default_wait_until_clears_eastern_midnight_rollover(self):
        self.assertGreaterEqual(digest.WAIT_UNTIL, '13:30')


class GapDetectionAndAlerts(unittest.TestCase):
    def _run_main_with_state(self, state, announced, screen_result=None):
        sent = []
        entry = {
            'id': '2612.11853',
            'title': 'Crystal Graph Test',
            'abstract': 'ML for crystals.',
            'categories': ['cond-mat.mtrl-sci'],
            'primary': 'cond-mat.mtrl-sci',
            'announce_type': 'new',
            'published': announced,
        }
        hit = {**entry, 'topic': '材料', 'why': '晶体图神经网络'}
        if screen_result is None:
            screen_result = ([hit], [], [])
        stats = {'announced': announced, 'replace': 0, 'stale_cross': 0}

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / 'api-keys.env'
            env_file.write_text(
                'OCTOPUS_BASE_URL=https://example.invalid/v1\n'
                'OCTOPUS_API_KEY=test-llm\n'
                'ALPHAXIV_API_KEY=test-alpha\n'
                'FEISHU_TARGET=ou_test\n'
                'FEISHU_APP_ID=cli_test\n'
                'FEISHU_APP_SECRET=sec_test\n',
                encoding='utf-8',
            )
            state_file = tmp_path / 'state.json'
            state_file.write_text(digest.json.dumps(state), encoding='utf-8')
            out_dir = tmp_path / 'out'

            def fake_post(report, target, app_id, app_secret):
                sent.append(report)
                return 1

            argv = ['arxiv_digest.py', '--no-enrich', '--out', str(out_dir)]
            with (patch.object(digest, 'CREDENTIAL_FILE', env_file),
                  patch.object(digest, 'STATE_FILE', state_file),
                  patch.object(digest, 'wait_for_announcement', return_value=([entry], stats)),
                  patch.object(digest, 'screen_all', return_value=screen_result),
                  patch.object(digest, 'post_to_feishu', side_effect=fake_post),
                  patch.object(digest.sys, 'argv', argv),
                  patch.dict(digest.os.environ, {}, clear=True)):
                code = digest.main()
            saved = digest.json.loads(state_file.read_text(encoding='utf-8'))
        return code, sent, saved

    def test_weekend_gap_sends_only_digest_without_failure_alert_or_warning(self):
        state = digest.empty_state()
        state['last_run'] = '2026-12-05T10:31:53'
        state['last_pushed'] = {'2026-12-04': '2026-12-05T10:31:53'}

        code, sent, saved = self._run_main_with_state(state, '2026-12-07')

        self.assertEqual(code, 0)
        self.assertEqual(len(sent), 1)
        self.assertNotIn('日报生成失败', sent[0])
        self.assertNotIn('⚠️', sent[0])
        self.assertIn('2026-12-07', saved['last_pushed'])

    def test_37h_consecutive_announcement_sends_only_digest_without_failure_alert(self):
        state = digest.empty_state()
        state['last_run'] = '2026-12-08T21:52:33'
        state['last_pushed'] = {'2026-12-08': '2026-12-08T21:52:33'}

        code, sent, _ = self._run_main_with_state(state, '2026-12-09')

        self.assertEqual(code, 0)
        self.assertEqual(len(sent), 1)
        self.assertNotIn('日报生成失败', sent[0])
        self.assertNotIn('⚠️', sent[0])

    def test_real_missed_weekday_warns_in_digest_only_not_failure_alert(self):
        state = digest.empty_state()
        state['last_run'] = '2026-12-07T13:02:06'
        state['last_pushed'] = {'2026-12-07': '2026-12-07T13:02:06'}

        code, sent, _ = self._run_main_with_state(state, '2026-12-09')

        self.assertEqual(code, 0)
        self.assertEqual(len(sent), 1)
        self.assertNotIn('日报生成失败', sent[0])
        self.assertIn('⚠️', sent[0])
        self.assertIn('2026-12-08', sent[0])

    def test_carry_only_empty_feed_does_not_warn_missed_announcements(self):
        state = digest.empty_state()
        state['last_pushed'] = {'2026-12-07': '2026-12-07T13:02:06'}
        state['pending'] = {
            '2612.11853': {
                'id': '2612.11853',
                'title': 'Carried Paper',
                'categories': ['cond-mat.mtrl-sci'],
                'primary': 'cond-mat.mtrl-sci',
                'published': '2026-12-07',
                'topic': '材料',
                'why': '晶体',
                'deferrals': 1,
                'deferred_since': '2026-12-07',
            }
        }
        sent = []
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / 'api-keys.env'
            env_file.write_text(
                'OCTOPUS_BASE_URL=https://example.invalid/v1\n'
                'OCTOPUS_API_KEY=test-llm\n'
                'FEISHU_TARGET=ou_test\n'
                'FEISHU_APP_ID=cli_test\n'
                'FEISHU_APP_SECRET=sec_test\n',
                encoding='utf-8',
            )
            state_file = tmp_path / 'state.json'
            state_file.write_text(digest.json.dumps(state), encoding='utf-8')
            argv = ['arxiv_digest.py', '--no-enrich', '--out', str(tmp_path / 'out')]
            with (patch.object(digest, 'CREDENTIAL_FILE', env_file),
                  patch.object(digest, 'STATE_FILE', state_file),
                  patch.object(digest, 'wait_for_announcement', return_value=([], {'announced': None, 'replace': 0, 'stale_cross': 0})),
                  patch.object(digest, 'post_to_feishu', side_effect=lambda r, *a: (sent.append(r), 1)[1]),
                  patch.object(digest.sys, 'argv', argv),
                  patch.dict(digest.os.environ, {}, clear=True)):
                code = digest.main()
            saved = digest.json.loads(state_file.read_text(encoding='utf-8'))

        self.assertEqual(code, 0)
        self.assertEqual(len(sent), 1)
        self.assertNotIn('⚠️', sent[0])
        self.assertEqual(list(saved['last_pushed'].keys()), ['2026-12-07'])

    def test_all_batches_failed_sends_failure_alert_and_exits_1(self):
        state = digest.empty_state()
        state['last_run'] = '2026-12-08T10:30:00'
        state['last_pushed'] = {'2026-12-08': '2026-12-08T10:30:00'}

        code, sent, _ = self._run_main_with_state(
            state, '2026-12-09', screen_result=([], [0], ['RuntimeError: relay down'])
        )

        self.assertEqual(code, 1)
        self.assertEqual(len(sent), 1)
        self.assertIn('日报生成失败', sent[0])
        self.assertIn('relay down', sent[0])

    def test_missed_announcements_edge_cases(self):
        cases = [
            ('weekend_gap', {'2026-12-04': 't'}, '2026-12-07', []),
            ('consecutive_weekdays', {'2026-12-08': 't'}, '2026-12-09', []),
            ('single_missed_weekday', {'2026-12-07': 't'}, '2026-12-09', ['2026-12-08']),
            ('multi_missed_across_weekend', {'2026-12-03': 't'}, '2026-12-08', ['2026-12-04', '2026-12-07']),
            ('empty_history', {}, '2026-12-09', []),
            ('rerun_same_day_with_prior', {'2026-12-08': 't', '2026-12-09': 't'}, '2026-12-09', []),
            ('rerun_same_day_only', {'2026-12-09': 't'}, '2026-12-09', []),
            ('unparsable_current_date', {'2026-12-08': 't'}, 'not-a-date', []),
            ('ignores_unparsable_prior_key', {'bad': 't', '2026-12-07': 't'}, '2026-12-09', ['2026-12-08']),
        ]
        for label, last_pushed, current_date, expected in cases:
            with self.subTest(label=label):
                state = digest.empty_state()
                state['last_pushed'] = last_pushed
                self.assertEqual(digest.missed_announcements(state, current_date), expected)

    def test_uncaught_exception_alerts_only_when_feishu_enabled(self):
        for no_feishu, expect_alert in [(False, True), (True, False)]:
            with self.subTest(no_feishu=no_feishu):
                sent = []
                with tempfile.TemporaryDirectory() as tmp:
                    tmp_path = Path(tmp)
                    env_file = tmp_path / 'api-keys.env'
                    env_file.write_text(
                        'OCTOPUS_BASE_URL=https://example.invalid/v1\n'
                        'OCTOPUS_API_KEY=test-llm\n'
                        'FEISHU_TARGET=ou_test\n'
                        'FEISHU_APP_ID=cli_test\n'
                        'FEISHU_APP_SECRET=sec_test\n',
                        encoding='utf-8',
                    )
                    argv = ['arxiv_digest.py', '--no-enrich'] + (['--no-feishu'] if no_feishu else [])
                    with (patch.object(digest, 'CREDENTIAL_FILE', env_file),
                          patch.object(digest, 'STATE_FILE', tmp_path / 'state.json'),
                          patch.object(digest, 'wait_for_announcement', side_effect=RuntimeError('feed down')),
                          patch.object(digest, 'post_to_feishu', side_effect=lambda msg, *_: sent.append(msg) or 1),
                          patch.object(digest.sys, 'argv', argv),
                          patch.dict(digest.os.environ, {}, clear=True)):
                        with self.assertRaises(RuntimeError):
                            digest.main()
                self.assertEqual(len(sent), 1 if expect_alert else 0)
                if expect_alert:
                    self.assertIn('feed down', sent[0])


class FormattingAndEnrichmentBehavior(unittest.TestCase):
    def test_feishu_markdown_maps_h1_to_h4_and_deeper_to_h5(self):
        md = '# Title\n\n## 材料（1）\n### Paper\nbody\n###### Note'
        expected = '#### Title\n\n##### 材料（1）\n##### Paper\nbody\n##### Note'
        self.assertEqual(digest.feishu_markdown(md), expected)

    def test_split_for_feishu_respects_byte_limit_and_keeps_topic_headings_attached(self):
        header = '#### arXiv 日报\n\n摘要头\n\n'
        topic = '##### 材料（4）\n\n'
        entries = [
            f'##### [Paper {i}](https://arxiv.org/abs/2612.0000{i})\n'
            f'- 总结：{"测试中文摘要内容" * 18}\n\n'
            for i in range(4)
        ]
        text = header + topic + ''.join(entries)
        limit = 900
        parts = digest.split_for_feishu(text, limit=limit)

        self.assertGreater(len(parts), 1)
        for part in parts:
            self.assertLessEqual(digest.post_bytes(part), limit)
            self.assertFalse(part.rstrip().endswith('##### 材料（4）'))
        for i in range(4):
            self.assertTrue(any(f'Paper {i}' in part for part in parts))

    def test_enrich_runs_papers_concurrently_and_isolates_missing_content(self):
        hits = [
            {'id': f'2612.0000{i}', 'title': f'P{i}', 'topic': '材料'}
            for i in range(4)
        ]
        barrier = threading.Barrier(4, timeout=1.0)

        class FakeAlphaXiv:
            def __init__(self, key):
                pass

            def paper_content(self, arxiv_id):
                barrier.wait()
                if arxiv_id.endswith('2'):
                    raise RuntimeError('paper content unavailable')
                return f'content for {arxiv_id}'

        def fake_summarize(content, *args, **kwargs):
            return f'sum:{content}'

        with (patch.object(digest, 'AlphaXiv', FakeAlphaXiv),
              patch.object(digest, 'summarize', side_effect=fake_summarize)):
            llm = digest.LLM('https://example.invalid/v1', 'llm-key', 'model')
            digest.enrich(hits, 'alpha-key', llm, 0)

        self.assertEqual(hits[0]['summary'], 'sum:content for 2612.00000')
        self.assertEqual(hits[1]['summary'], 'sum:content for 2612.00001')
        self.assertTrue(hits[2].get('alphaxiv_missing'))
        self.assertNotIn('summary', hits[2])
        self.assertEqual(hits[3]['summary'], 'sum:content for 2612.00003')

    def test_split_for_feishu_exact_byte_boundary_and_oversized_block(self):
        block_a = '##### [A "quoted" \\ path](https://arxiv.org/abs/1)\n- 中文\t内容\n\n'
        block_b = '##### [B](https://arxiv.org/abs/2)\n- 更多中文\n\n'
        combined = block_a + block_b
        exact_limit = digest.post_bytes(combined)

        parts_fit = digest.split_for_feishu(combined, limit=exact_limit)
        self.assertEqual(len(parts_fit), 1)
        self.assertLessEqual(digest.post_bytes(parts_fit[0]), exact_limit)

        parts_split = digest.split_for_feishu(combined, limit=exact_limit - 1)
        self.assertEqual(len(parts_split), 2)
        for part in parts_split:
            self.assertLessEqual(digest.post_bytes(part), exact_limit - 1)

        huge = '##### [Huge](https://arxiv.org/abs/3)\n- ' + ('分子晶体摘要' * 120)
        parts_huge = digest.split_for_feishu(huge, limit=500)
        self.assertEqual(len(parts_huge), 1)
        self.assertLessEqual(digest.post_bytes(parts_huge[0]), 500)
        self.assertIn('本段过长已截断', parts_huge[0])

    def test_alphaxiv_finalizes_headers_and_assigns_unique_rpc_ids(self):
        seen_ids = []
        seen_headers = []
        lock = threading.Lock()

        def fake_open(request, timeout):
            payload = json.loads(request.data.decode('utf-8'))
            method = payload['method']
            headers = http.client.HTTPMessage()
            if method == 'initialize':
                headers['mcp-session-id'] = 'sess-123'
                body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'result': {'protocolVersion': '2025-03-26'}})
                return body.encode(), headers
            if method == 'notifications/initialized':
                return b'', headers
            with lock:
                seen_ids.append(payload['id'])
                seen_headers.append(dict(request.header_items()))
            body = json.dumps({'jsonrpc': '2.0', 'id': payload['id'], 'result': {'content': [{'text': 'ok'}]}})
            return body.encode(), headers

        with patch.object(digest, 'open_url', side_effect=fake_open):
            client = digest.AlphaXiv('alpha-key')
            with digest.concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                results = list(pool.map(client.paper_content, [f'2612.0000{i}' for i in range(4)]))

        self.assertEqual(results, ['ok'] * 4)
        self.assertEqual(sorted(seen_ids), [2, 3, 4, 5])
        for hdrs in seen_headers:
            lowered = {k.lower(): v for k, v in hdrs.items()}
            self.assertEqual(lowered.get('mcp-session-id'), 'sess-123')
            self.assertEqual(lowered.get('mcp-protocol-version'), '2025-03-26')

    def test_chat_retries_transient_errors_and_never_retries_timeout_or_401(self):
        llm = digest.LLM('https://example.invalid/v1', 'llm-key', 'model')

        class FakeResponse:
            def __init__(self, body: bytes):
                self._body = body
                self.headers = http.client.HTTPMessage()
                self.headers['Content-Type'] = 'application/json'

            def read(self):
                return self._body

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        ok_body = json.dumps({'choices': [{'message': {'content': 'hi'}, 'finish_reason': 'stop'}]}).encode()
        retry_headers = http.client.HTTPMessage()
        retry_headers['Retry-After'] = '7'
        err_429 = urllib.error.HTTPError(
            'https://example.invalid/v1/chat/completions', 429, 'Too Many Requests', retry_headers, io.BytesIO(b'')
        )
        with (patch.object(digest.urllib.request, 'urlopen', side_effect=[err_429, ConnectionResetError('drop'), FakeResponse(ok_body)]),
              patch.object(digest.time, 'sleep') as sleep):
            content, finish = digest.chat('sys', 'usr', llm, 100)
        self.assertEqual((content, finish), ('hi', 'stop'))
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [7, digest.RETRY_DELAYS[1]])

        with (patch.object(digest.urllib.request, 'urlopen', side_effect=TimeoutError('stalled')) as urlopen,
              patch.object(digest.time, 'sleep') as sleep):
            with self.assertRaises(TimeoutError):
                digest.chat('sys', 'usr', llm, 100)
        self.assertEqual(urlopen.call_count, 1)
        sleep.assert_not_called()

        err_401 = urllib.error.HTTPError(
            'https://example.invalid/v1/chat/completions', 401, 'Unauthorized', http.client.HTTPMessage(), io.BytesIO(b'')
        )
        with (patch.object(digest.urllib.request, 'urlopen', side_effect=err_401) as urlopen,
              patch.object(digest.time, 'sleep') as sleep):
            with self.assertRaises(urllib.error.HTTPError):
                digest.chat('sys', 'usr', llm, 100)
        self.assertEqual(urlopen.call_count, 1)
        sleep.assert_not_called()

    def test_read_stream_raises_incomplete_read_on_truncated_sse(self):
        truncated = [b'data: {"choices":[{"delta":{"content":"partial"}}]}\n', b'\n']
        with self.assertRaises(http.client.IncompleteRead):
            digest.read_stream(truncated)

        complete = [
            b'data: {"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]}\n',
            b'data: [DONE]\n',
        ]
        self.assertEqual(digest.read_stream(complete), ('done', 'stop'))

    def test_all_deferred_weekday_records_last_screened_so_next_day_does_not_warn(self):
        state = digest.empty_state()
        state['last_pushed'] = {'2026-12-04': '2026-12-05T10:31:53'}
        entry = {
            'id': '2612.06520',
            'title': 'Fresh Monday Paper',
            'abstract': 'MLIP for crystals.',
            'categories': ['cond-mat.mtrl-sci'],
            'primary': 'cond-mat.mtrl-sci',
            'announce_type': 'new',
            'published': '2026-12-07',
        }
        hit = {**entry, 'topic': '材料', 'why': '机器学习势'}
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / 'api-keys.env'
            env_file.write_text(
                'OCTOPUS_BASE_URL=https://example.invalid/v1\n'
                'OCTOPUS_API_KEY=test-llm\n'
                'ALPHAXIV_API_KEY=test-alpha\n'
                'FEISHU_TARGET=ou_test\n'
                'FEISHU_APP_ID=cli_test\n'
                'FEISHU_APP_SECRET=sec_test\n',
                encoding='utf-8',
            )
            state_file = tmp_path / 'state.json'
            state_file.write_text(digest.json.dumps(state), encoding='utf-8')
            argv = ['arxiv_digest.py', '--out', str(tmp_path / 'out')]

            def mark_missing(hits, *args, **kwargs):
                for item in hits:
                    item['alphaxiv_missing'] = True

            with (patch.object(digest, 'CREDENTIAL_FILE', env_file),
                  patch.object(digest, 'STATE_FILE', state_file),
                  patch.object(digest, 'wait_for_announcement', return_value=([entry], {'announced': '2026-12-07', 'replace': 0, 'stale_cross': 0})),
                  patch.object(digest, 'screen_all', return_value=([hit], [], [])),
                  patch.object(digest, 'enrich', side_effect=mark_missing),
                  patch.object(digest, 'post_to_feishu', side_effect=AssertionError('nothing ready to push')),
                  patch.object(digest.sys, 'argv', argv),
                  patch.dict(digest.os.environ, {}, clear=True)):
                code = digest.main()
            saved = digest.json.loads(state_file.read_text(encoding='utf-8'))

        self.assertEqual(code, 0)
        self.assertEqual(saved['last_screened'], '2026-12-07')
        self.assertNotIn('2026-12-07', saved['last_pushed'])
        self.assertEqual(digest.missed_announcements(saved, '2026-12-08'), [])

    def test_polling_raises_when_feed_outage_lasts_through_deadline(self):
        old = (date.today() - timedelta(days=1)).isoformat()
        state = digest.empty_state()
        state['last_pushed'][old] = old + 'T13:02:00'
        start = datetime.now()
        deadline = start + timedelta(seconds=60)
        with (patch.object(digest, 'fetch_entries', side_effect=[([], {'announced': old}), ConnectionError('down')]),
              patch.object(digest, 'wait_deadline', return_value=deadline),
              patch.object(digest, 'datetime') as clock,
              patch.object(digest.time, 'sleep')):
            clock.now.side_effect = [start, deadline]
            with self.assertRaises(ConnectionError):
                digest.wait_for_announcement(state, '13:30', 60)

    def test_save_state_prunes_old_records_and_updates_last_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_file = Path(tmp) / 'state.json'
            older_day = (date.today() - timedelta(days=digest.PUSHED_RETENTION_DAYS + 10)).isoformat()
            old_day = (date.today() - timedelta(days=digest.PUSHED_RETENTION_DAYS + 5)).isoformat()
            recent_day = date.today().isoformat()
            state = digest.empty_state()
            state['pushed'] = {'old': old_day, 'new': recent_day}
            state['last_pushed'] = {
                older_day: older_day + 'T10:00:00',
                old_day: old_day + 'T10:00:00',
            }
            with patch.object(digest, 'STATE_FILE', state_file):
                digest.save_state(state)
            saved = digest.json.loads(state_file.read_text(encoding='utf-8'))

        self.assertNotIn('old', saved['pushed'])
        self.assertIn('new', saved['pushed'])
        self.assertNotIn(older_day, saved['last_pushed'])
        self.assertIn(old_day, saved['last_pushed'])
        self.assertTrue(saved['last_run'])
