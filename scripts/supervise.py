#!/usr/bin/env python3
"""Own just this bridge's processes; launchd restarts this supervisor after login.

Configuration and status are private, never command-line prompts or credentials.
Children restart independently with capped backoff. SIGTERM stops both children.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import time
import stat
import hashlib
from datetime import datetime, timezone


def atomic_json(path, data):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w') as out:
        json.dump(data, out)
        out.flush()
        os.fsync(out.fileno())
    tmp.replace(path)

def process_identity(pid):
    """Bind a child PID/process group to its original start time across exec.

    macOS's system Python is a launcher which changes its executable after Popen
    returns. Command text therefore cannot identify the same child across exec.
    """
    result=subprocess.run(['ps','-p',str(pid),'-o','stat=','-o','lstart='],capture_output=True,text=True)
    if result.returncode:return None
    status,identity=result.stdout.strip().split(None,1)
    if status.startswith('Z'):return None
    try:
        if os.getpgid(pid)!=pid:return None
    except ProcessLookupError:return None
    return hashlib.sha256((str(pid)+':'+identity).encode()).hexdigest()

def stop_orphans(root):
    previous=root/'supervisor-status.json'
    if not previous.exists():return
    state=json.loads(previous.read_text())
    for child in state.get('children',{}).values():
        pid=child.get('pid');identity=child.get('process_identity')
        if not pid or not identity or process_identity(pid)!=identity:continue
        try:os.killpg(pid,signal.SIGTERM)
        except ProcessLookupError:continue
        deadline=time.monotonic()+20
        while time.monotonic()<deadline and process_identity(pid)==identity:time.sleep(.1)
        if process_identity(pid)==identity:
            try:os.killpg(pid,signal.SIGKILL)
            except ProcessLookupError:pass


def control_enabled(path, field):
    """Read one private switch for one child."""
    path = Path(path)
    if not path.is_absolute():raise ValueError('child control path must be absolute')
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_size > 4096:
        raise ValueError('child control file must be private and owned by the service user')
    state = json.loads(path.read_text())
    if type(state) is not dict or type(state.get('version')) is not int or state['version'] != 1 or type(state.get(field)) is not bool:
        raise ValueError('invalid child control state')
    return state[field]


def web_enabled(path):
    return control_enabled(path, 'enabled')


def run(config_path):
    os.umask(0o077)
    config_path = Path(config_path).resolve()
    info=config_path.stat()
    if info.st_uid!=os.getuid() or info.st_mode & 0o077:raise ValueError('supervisor config must be private')
    cfg = json.loads(config_path.read_text())
    root = config_path.parent
    lock = (root / 'supervisor.lock').open('a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    stop_orphans(root)
    children, stopping = {}, False

    def stop(_sig, _frame):
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop)
    for name in ('browser', 'bridge'):
        spec = cfg[name]
        if type(spec.get('paused', False)) is not bool:raise ValueError('service paused flag must be boolean')
        if not spec['argv'] or not Path(spec['argv'][0]).is_absolute() or not Path(spec['cwd']).is_absolute():
            raise ValueError('service commands and working directories must be absolute')
        children[name] = dict(process=None, failures=0, next_start=0, started=0, spec=spec, identity=None, paused=spec.get('paused', False), stop_deadline=None)
    try:
        while not stopping:
            now = time.monotonic()
            control_error = None
            if cfg.get('web_control_path'):
                try:children['browser']['paused'] = not web_enabled(cfg['web_control_path'])
                except (OSError, ValueError, TypeError):
                    children['browser']['paused'] = True
                    control_error = 'control state unavailable or invalid'
            publisher_error = None
            if 'publisher_control_path' in cfg:
                try:
                    enabled = control_enabled(cfg['publisher_control_path'], 'publisher_enabled')
                    children['bridge']['paused'] = cfg['bridge'].get('paused', False) or not enabled
                except (OSError, ValueError, TypeError, RecursionError):
                    children['bridge']['paused'] = True
                    publisher_error = 'control state unavailable or invalid'
            for name, state in children.items():
                process = state['process']
                if process is not None and process.poll() is not None:
                    if state['stop_deadline'] is not None:
                        state['failures'], state['next_start'] = 0, 0
                    else:
                        state['failures'] = 0 if now - state['started'] >= 120 else state['failures'] + 1
                        state['next_start'] = now + min(120, 2 ** min(state['failures'], 7))
                    state['process'] = None
                    state['identity'] = None
                    state['stop_deadline'] = None
                if state['paused'] or state['stop_deadline'] is not None:
                    process = state['process']
                    if process is not None and state['identity'] and process_identity(process.pid) == state['identity']:
                        if state['stop_deadline'] is None:
                            state['stop_deadline'] = now + 5
                            try:os.killpg(process.pid, signal.SIGTERM)
                            except ProcessLookupError:pass
                        # Let the publisher drain. Report a stuck stop rather than
                        # forcing a kill while it may still be recording a receipt.
                        elif name == 'browser' and now >= state['stop_deadline']:
                            try:os.killpg(process.pid, signal.SIGKILL)
                            except ProcessLookupError:pass
                    continue
                if state['process'] is None and now >= state['next_start']:
                    spec = state['spec']
                    log_path = root / (name + '-supervised.log')
                    if log_path.exists() and log_path.stat().st_size > 20 * 1024 * 1024:
                        log_path.replace(root / (name + '-supervised.previous.log'))
                    with log_path.open('ab', buffering=0) as out:
                        state['process'] = subprocess.Popen(spec['argv'], cwd=spec['cwd'],
                            env={**os.environ, **cfg.get('environment', {}), **spec.get('environment', {})},
                            stdin=subprocess.DEVNULL, stdout=out, stderr=out, start_new_session=True)
                    state['started'] = now
                    state['identity']=process_identity(state['process'].pid)
                    if spec.get('metadata_path'):
                        metadata_path=Path(spec['metadata_path'])
                        if not metadata_path.is_absolute():raise ValueError('process metadata path must be absolute')
                        stamp=datetime.now(timezone.utc).isoformat()
                        atomic_json(metadata_path,{**spec.get('metadata',{}),'pid':state['process'].pid,'started_at':stamp,'startedAt':stamp,'supervised':True})
            atomic_json(root / 'supervisor-status.json', {
                'version': 1, 'pid': os.getpid(), 'checked_at': time.time(),
                'publisher_control_error': publisher_error,
                'web_control_path': cfg.get('web_control_path'), 'web_control_error': control_error,
                'children': {name: {'pid': state['process'].pid if state['process'] else None,
                    'process_identity':state['identity'],
                    'running': state['process'] is not None and state['process'].poll() is None,
                    'paused':state['paused'], 'stopping':state['stop_deadline'] is not None,
                    'consecutive_failures': state['failures']} for name, state in children.items()}})
            time.sleep(1)
    finally:
        for state in children.values():
            proc = state['process']
            if proc is not None and proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
        deadline = time.monotonic() + 20
        for state in children.values():
            proc = state['process']
            if proc is not None:
                try:
                    proc.wait(timeout=max(0.1, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
        atomic_json(root / 'supervisor-status.json', {'version': 1, 'pid': os.getpid(), 'stopped': True, 'checked_at': time.time()})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    run(parser.parse_args().config)
