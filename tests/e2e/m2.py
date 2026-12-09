#!/usr/bin/env python3
"""M2 acceptance: real foreground and engine-launched Pi, no installed plugin."""
import argparse
import ctypes
import json
import os
import re
from pathlib import Path
from threading import Event

import run as h


def roles(req, role, *, frontend):
    assert req['model'] == h.role_model(role) and req['reasoning_effort'] == h.THINKING[role], role
    names = {t['function']['name'] for t in req['tools']}
    required = {'send', 'delegate'} if frontend or role == 'alfred' else {'send'}
    assert required <= names, f'{role} missing M2 tools {required - names}; got {names}'


def session_roles(req, role, *, frontend):
    # Allow this independent scenario to run before either transport is implemented.
    assert req['model'] == h.role_model(role) and req['reasoning_effort'] == h.THINKING[role], role
    if frontend:
        names = {t['function']['name'] for t in req['tools']}
        assert {'delegate', 'session_status'} <= names, f'missing session tools: {names}'


def receipt(body, task, *, native=True):
    assert body['task_id'] == task and body['disposition'] in ('queued', 'handled'), body
    if native:
        assert re.fullmatch(r'dokana-input-\d+', body['rpc_id']), body
    else:
        assert re.fullmatch(r'dokana-live-\d+', body['delivery_id']) and 'rpc_id' not in body, body
    return body


def worker_receipt(pi, last, task, *, native=True):
    try:
        body = json.loads(h.text(last))
    except json.JSONDecodeError:
        call = last.get('tool_call_id')
        saved = h.saved_tool_result(pi, call) or {}
        raise AssertionError(('worker send failed', call, task, h.text(last), saved.get('details'))) from None
    return receipt(body, task, native=native)


def bodies(req):
    return [h.text(m) for m in req['messages'] if m['role'] == 'user']


def single(messages, marker):
    found = [s for s in messages if marker in s]
    assert sum(s.count(marker) for s in found) == 1, (marker, found)
    return found[0]


class Foreground:
    def __init__(self):
        self.calls = {}
        self.requests = []

    def reply(self, req):
        self.requests.append(req)
        last = req['messages'][-1]
        if last['role'] == 'user' and h.text(last) in self.calls:
            return self.calls[h.text(last)]
        return 'foreground acknowledged'

    def call(self, pi, key, name, **args):
        self.calls[key] = h.tool(key, name, **args)
        start = pi.prompt(key)
        ev = pi.wait(key, lambda e: e.get('type') == 'tool_execution_end' and e.get('toolCallId') == key, start)
        assert not ev['isError'], ev
        pi.settled(start)
        # Drive the next call with the receipt the model actually saw, not Pi-only details.
        result, = [m for m in self.requests[-1]['messages'] if m.get('tool_call_id') == key]
        return json.loads(h.text(result))

    def probe(self, pi, label):
        before = len(self.requests)
        start = pi.prompt(label)
        pi.settled(start)
        req, = [r for r in self.requests[before:] if label in bodies(r)]
        return bodies(req)


def assigned_task(users, marker):
    # Learn the ID from the parent's real downlink, not the supervisor environment.
    match = re.search(r'edge=([a-zA-Z0-9_-]+)', single(users, marker))
    assert match, users
    return match[1]


def direct(binary, engine):
    front = Foreground()
    busy, release, reported, finish = (Event() for _ in range(4))
    progress, terminal = 'sample-714 halfway', 'final verdict 927'
    down, after = 'adjust sample 348', 'also verify 623'
    worker = []

    def reply(req, pid):
        if pid == pi.proc.pid:
            return front.reply(req)
        users = bodies(req)
        worker.append(users)
        if len(worker) == 1:
            busy.set()
            assert release.wait(h.TIMEOUT * 2)
            return 'initial response'
        task = assigned_task(users, down)
        if len(worker) == 2:
            assert not any(after in s for s in users)
            return h.tool('report', 'send', task_id=task, mode='steer', message=progress)
        assert not any(progress in s for s in users), 'child received own uplink'
        if len(worker) == 3:
            last = req['messages'][-1]
            assert last.get('tool_call_id') == 'report', last
            print('progress receipt:', worker_receipt(pi, last, task, native=False), flush=True)
            reported.set()
            assert finish.wait(h.TIMEOUT * 2)
            return 'adjustment complete'
        assert len(worker) == 4
        single(users, after)
        return terminal

    with h.launch(binary, reply, [h.FRONTEND], engine, role_check=roles) as pi:
        try:
            task = front.call(pi, 'assign', 'delegate', role='explorer', prompt='inspect sample')['task_id']
            assert busy.wait(h.TIMEOUT), pi.diagnostics()
            a, b = [receipt(front.call(pi, mode, 'send', task_id=task, message=msg, mode=mode), task)
                    for mode, msg in [('steer', f'{down} edge={task}'), ('follow_up', after)]]
            assert a['rpc_id'] != b['rpc_id']
            print('downlink receipts:', a, b, flush=True)
            count = len(front.requests)
            release.set()
            assert reported.wait(h.TIMEOUT), pi.diagnostics()
            # Bound the negative observation across >2 frontend polling intervals. The
            # explicit probe below also has to see the progress with the worker still held.
            assert not finish.wait(1.25) and len(front.requests) == count, 'progress started an idle turn'
            early = front.probe(pi, 'first observation')
            body = single(early, progress)
            assert task in body and re.search('child|explorer|worker', body, re.I) and 'untrusted' in body.lower(), body
            assert not any(terminal in s for s in early)
            print('pre-terminal model context:', body, flush=True)
            finish.set()
            pi.delivery(terminal, task)
            # M1 terminal results may trigger a foreground turn, unlike live progress.
            h.until('foreground idle', lambda: True if not pi.rpc('get_state')['isStreaming'] else None)
            seen = front.probe(pi, 'last observation')
            result = single(seen, terminal)
            assert task in result and 'completed' in result and result != single(seen, progress), seen
            with h.journal(pi) as db:
                (row,) = db.execute('SELECT status,result FROM events WHERE task_id=?', (task,)).fetchall()
                assert row[0] == 'completed' and terminal in row[1] and progress not in row[1], row
            assert len(worker) == 4
            print('terminal model context:', result, flush=True)
        finally:
            release.set()
            finish.set()


def abort_branch(binary, engine, mode):
    """Abort after a real busy uplink receipt but before the gated inference returns."""
    front = Foreground()
    busy, resume_http, acked, finish_child = (Event() for _ in range(4))
    marker = f'private {mode} specimen 812'
    dest_label, hold = 'public sibling notebook', 'hold owner inference'
    calls = []

    def reply(req, pid):
        if pid == pi.proc.pid:
            answer = front.reply(req)
            if h.text(req['messages'][-1]) == hold:
                busy.set()
                assert resume_http.wait(3 * h.TIMEOUT), 'foreground request not aborted'
            return answer
        calls.append(req)
        if len(calls) == 1:
            assert busy.wait(h.TIMEOUT), 'child never observed foreground gate'
            # The returned task ID must also be in this worker's actual startup context.
            assert any(task in h.text(m) for m in req['messages'] if m['role'] in ('system', 'developer'))
            return h.tool('busy_report', 'send', task_id=task, mode=mode, message=marker)
        last = req['messages'][-1]
        assert len(calls) == 2 and last.get('tool_call_id') == 'busy_report', last
        r = worker_receipt(pi, last, task, native=False)
        assert r['disposition'] == 'queued', r
        print('busy child receipt:', json.dumps(r), flush=True)
        acked.set()
        assert finish_child.wait(3 * h.TIMEOUT), 'child terminal not released'
        return 'owner-only final'

    def current_branch(pi):
        tree = pi.rpc('get_entries')
        entries = {e['id']: e for e in tree['entries'] if 'id' in e}
        leaf = tree['leafId']
        path = []
        while leaf:
            entry = entries[leaf]
            path.append(entry)
            leaf = entry.get('parentId')
        return path

    with h.launch(binary, reply, [h.FRONTEND, h.HERE/'probe.ts'], engine, role_check=roles) as pi:
        try:
            front.probe(pi, 'shared root')
            seed = pi.leaf()
            front.probe(pi, dest_label)
            destination = pi.leaf()
            pi.navigate(seed)
            task = front.call(pi, 'private_job', 'delegate', role='explorer', prompt='private examination')['task_id']
            start = pi.prompt(hold)
            def acknowledged():
                assert not pi.errors and pi.proc.poll() is None, pi.diagnostics()
                return True if acked.is_set() else None
            h.until('busy child send acknowledged', acknowledged, pi.diagnostics)
            assert pi.rpc('get_state')['isStreaming'], 'foreground no longer busy'
            assert not any(marker in json.dumps(r['messages']) for r in front.requests)
            assert not any(e.get('type') == 'message_end' and marker in json.dumps(e['message'])
                           for e in pi.events[start:]), 'message consumed before abort'
            # Do not clear Pi queues: the test is precisely whether navigation can
            # transfer an accepted but unconsumed message after an interrupted turn.
            pi.rpc('abort')
            resume_http.set()
            pi.settled(start)
            pi.wait('owner inference aborted', lambda e: e.get('type') == 'message_end'
                    and e['message'].get('stopReason') == 'aborted', start)
            source = pi.leaf()
            nav_start = len(pi.events)
            pi.rpc('prompt', message=f'/e2e-navigate {destination}')
            if pi.leaf() != destination:
                # probe.ts throws this specific command error on cancelled navigation.
                # A generic RPC failure/timeout, or a move elsewhere, isn't a safe denial.
                assert pi.leaf() == source, 'navigation moved to an unexpected branch'
                pi.wait('explicitly cancelled tree navigation', lambda e: e.get('type') == 'extension_error'
                        and e.get('extensionPath') == 'command:e2e-navigate'
                        and e.get('error') == f'Could not navigate to {destination}', nav_start)
                # Give the owner a turn to consume any retained input, then retry.
                pi.settled(pi.prompt('resume owner work'))
                pi.navigate(destination)
            # Inspect the real persisted branch and all provider requests on that
            # branch, including an extra inference driven by a stale follow-up.
            pi.settled(pi.prompt('continue public notebook'))
            branch = current_branch(pi)
            assert destination in [e['id'] for e in branch] and dest_label in json.dumps(branch), branch
            requests = [r['messages'] for r in front.requests if dest_label in bodies(r)]
            assert any('continue public notebook' in [h.text(m) for m in ms] for ms in requests), requests
            leaked = [h.text(m) for ms in requests for m in ms if marker in h.text(m)]
            assert not leaked and marker not in json.dumps(branch), ('busy uplink crossed tree branch', task, leaked,
                                                                     [e for e in branch if marker in json.dumps(e)])
        finally:
            busy.set()
            resume_http.set()
            finish_child.set()


def sessions(binary, engine):
    front = Foreground()
    jobs = ['examine violet', 'continue investigation', 'start independent']
    answers = ['violet evidence 314', 'second evidence 589', 'independent evidence 702']
    workers = []

    def reply(req, pid):
        if pid == pi.proc.pid:
            return front.reply(req)
        i = jobs.index(bodies(req)[-1])
        history = [h.text(m) for m in req['messages'] if m['role'] == 'assistant']
        if i == 1:
            assert jobs[0] in bodies(req) and answers[0] in history, req['messages']
        elif i == 2:
            assert bodies(req) == [jobs[2]] and not history, req['messages']
        workers.append((i, pid))
        return answers[i]

    with h.launch(binary, reply, [h.FRONTEND], engine, role_check=session_roles) as pi:
        ids = []
        for i, job in enumerate(jobs):
            selector = {'session_id': ids[0][0]} if i == 1 else {'role': 'explorer'}
            r = front.call(pi, f'assign_{i}', 'delegate', prompt=job, **selector)
            session, task = r['session_id'], r['task_id']
            ids.append((session, task))
            pi.delivery(answers[i], task)
            h.until('foreground idle', lambda: True if not pi.rpc('get_state')['isStreaming'] else None)
            status = front.call(pi, f'status_{i}', 'session_status', session_id=session)
            assert (status['session_id'], status['last_task_id'], status['identity'], status['can_resume']) == (
                session, task, 'explorer', True), status
            assert status['active_task_id'] is None and status['status'] == 'completed', status
        assert ids[0][0] == ids[1][0] != ids[2][0] and len({t for _, t in ids}) == 3, ids
        assert [i for i, _ in workers] == [0, 1, 2] and len({pid for _, pid in workers}) == 3, workers
        print('session/task pairs:', ids, flush=True)


def backend(binary, engine):
    child_busy, parent_busy, uplink, parked = (Event() for _ in range(4))
    down, up, late = 'check sector 217', 'sector note 381', 'late note 492'
    child, parent = [], []
    edge = {}

    def reply(req, pid):
        users, last = bodies(req), req['messages'][-1]
        if req['model'] == h.role_model('explorer'):
            child.append(users)
            assert not any(up in s or late in s for s in users), 'uplink looped to child'
            if len(child) == 1:
                child_busy.set()
                assert parent_busy.wait(h.TIMEOUT)
                return 'initial inspection'
            t = assigned_task(users, down)
            if len(child) == 2:
                return h.tool('up', 'send', task_id=t, mode='steer', message=up)
            if len(child) == 3:
                assert last.get('tool_call_id') == 'up', last
                edge['up'] = worker_receipt(pi, last, t)
                uplink.set()
                assert parked.wait(h.TIMEOUT)
                return h.tool('late', 'send', task_id=t, mode='follow_up', message=late)
            assert len(child) == 4 and last.get('tool_call_id') == 'late', last
            return 'sector finished'
        assert pid != pi.proc.pid, 'RPC-seeded parent must not use the foreground'
        parent.append(users)
        assert not any(late in s for s in users)
        if len(parent) == 1:
            return h.tool('spawn', 'delegate', role='explorer', prompt='inspect sector')
        if len(parent) == 2:
            t = json.loads(h.text(last))['task_id']
            edge['child'] = t
            assert child_busy.wait(h.TIMEOUT)
            return h.tool('down', 'send', task_id=t, mode='steer', message=f'{down} edge={t}')
        if len(parent) == 3:
            assert last.get('tool_call_id') == 'down'
            edge['down'] = worker_receipt(pi, last, edge['child'])
            parent_busy.set()
            assert uplink.wait(h.TIMEOUT)
            return 'review in progress'
        delivered = single(users, up)
        assert edge['child'] in delivered and 'child' in delivered.lower(), delivered
        if len(parent) == 4:
            print('pre-terminal parent model context:', delivered, flush=True)
        if len(parent) in (4, 5):
            return h.tool(f'wait_{len(parent)}', 'wait', task_id=edge['child'])
        assert len(parent) == 6 and last.get('tool_call_id') == 'wait_5', last
        assert json.loads(h.text(last))['task_id'] == edge['child'] and 'sector finished' in h.text(last), last
        print('separate terminal wait result:', h.text(last), flush=True)
        return 'parent complete'

    with h.launch(binary, reply, [h.FRONTEND], engine, role_check=roles) as pi, h.observe(pi) as (rpc, _):
        try:
            task, _ = h.submit_alfred(rpc, 'coordinate sector')
            def waiting():
                status = rpc('task_status', task_id=task)
                assert not pi.errors, pi.diagnostics()
                return True if status['status'] == 'waiting' and not status['accepting_messages'] else None
            h.until('parent parked while child still active', waiting, pi.diagnostics)
            assert edge['up']['rpc_id'] != edge['down']['rpc_id'], edge
            parked.set()
            msg = h.until('parked parent send refusal', lambda: h.saved_tool_result(pi, 'late'), pi.diagnostics)
            assert msg['isError'] and msg['details']['delivery_status'] == 'not_sent', msg
            print('parent:', task, 'edge receipts:', edge, 'parked:', msg['details'], h.text(msg), flush=True)
            h.until('parent completed', lambda: True if rpc('task_status', task_id=task)['status'] == 'completed' else None,
                    pi.diagnostics)
            assert len(child) == 4 and len(parent) == 6 and edge['child'] != task
        finally:
            parent_busy.set()
            uplink.set()
            parked.set()


def main():
    cases = {'direct': direct, 'sessions': sessions, 'backend': backend,
             'abort-steer': lambda b, e: abort_branch(b, e, 'steer'),
             'abort-follow-up': lambda b, e: abort_branch(b, e, 'follow_up')}
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('case', choices=cases)
    p.add_argument('--engine', type=Path, default=h.REPO/'target/debug/dokana-engine')
    p.add_argument('--pi', default=os.getenv('PI_CLI', 'pi'))
    args = p.parse_args()
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'PR_SET_CHILD_SUBREAPER')
    cases[args.case](h.resolve_pi(args.pi), args.engine.resolve(strict=True))
    print('PASS M2', args.case)


if __name__ == '__main__':
    main()
