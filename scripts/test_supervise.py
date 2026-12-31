import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from supervise import process_identity, atomic_json, web_enabled

class SupervisorTests(unittest.TestCase):
    def test_dynamic_web_control_keeps_bridge_pid_and_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);control=root/'web-control.json'
            def set_enabled(value):
                atomic_json(control, {'version':1,'enabled':value});control.chmod(0o600)
            set_enabled(False)
            config={name:{'argv':[sys.executable,'-c','import time;time.sleep(60)'],'cwd':d} for name in ('bridge','browser')}
            # The durable state must override the old static pause on both transitions.
            config['browser']['paused']=True
            # Exercise forced stop without blocking bridge supervision.
            config['browser']['argv']=[sys.executable,'-c','import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)']
            config['web_control_path']=str(control)
            path=root/'services.json';path.write_text(json.dumps(config));path.chmod(0o600)
            argv=[sys.executable,str(Path(__file__).with_name('supervise.py')),'--config',str(path)]
            def wait_for(proc, predicate):
                deadline=time.monotonic()+15
                while time.monotonic()<deadline:
                    try:
                        state=json.loads((root/'supervisor-status.json').read_text())
                        if state.get('pid')==proc.pid and 'children' in state and predicate(state):return state
                    except (FileNotFoundError,json.JSONDecodeError):pass
                    time.sleep(.1)
                self.fail('dynamic control did not converge')
            proc=subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            try:
                initial=wait_for(proc,lambda s:s['children']['bridge']['running'])
                bridge=initial['children']['bridge']['pid']
                self.assertIsNone(initial['children']['browser']['pid'])
                self.assertEqual(initial['web_control_path'],str(control))
                set_enabled(True)
                started=wait_for(proc,lambda s:s['children']['browser']['running'])
                browser=started['children']['browser']['pid']
                self.assertEqual(started['children']['bridge']['pid'],bridge)
                # Corrupt state must stop browser access even while the bridge runs.
                control.write_text('{}')
                stopped=wait_for(proc,lambda s:s['children']['browser']['pid'] is None and s['web_control_error'])
                self.assertIsNone(process_identity(browser))
                self.assertEqual(stopped['children']['bridge']['pid'],bridge)
                set_enabled(True)
                restarted=wait_for(proc,lambda s:s['children']['browser']['running'])
                self.assertNotEqual(restarted['children']['browser']['pid'],browser)
                self.assertEqual(restarted['children']['bridge']['pid'],bridge)
                set_enabled(False)
                wait_for(proc,lambda s:s['children']['browser']['pid'] is None)
            finally:proc.terminate();proc.wait(timeout=25)
            proc=subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            try:
                state=wait_for(proc,lambda s:s['children']['bridge']['running'])
                self.assertTrue(state['children']['browser']['paused'])
                self.assertIsNone(state['children']['browser']['pid'])
            finally:proc.terminate();proc.wait(timeout=25)

    def test_control_schema_and_permissions_fail_closed(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'control.json'
            for state in ({},{'version':True,'enabled':True},{'version':2,'enabled':True},{'version':1,'enabled':'true'},{'version':1,'enabled':None}):
                path.write_text(json.dumps(state));path.chmod(0o600)
                with self.assertRaises(ValueError):web_enabled(path)
            path.write_text('{"version":1,"enabled":true}');path.chmod(0o644)
            with self.assertRaises(ValueError):web_enabled(path)
            path.chmod(0o600);self.assertTrue(web_enabled(path))
            alias=Path(d)/'alias.json';alias.symlink_to(path)
            with self.assertRaises(ValueError):web_enabled(alias)

    def test_independent_restart_and_clean_shutdown(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            config={name:{'argv':[sys.executable,'-c','import time;time.sleep(60)'],'cwd':d} for name in ('bridge','browser')}
            path=root/'services.json';path.write_text(json.dumps(config));path.chmod(0o600)
            proc=subprocess.Popen([sys.executable,str(Path(__file__).with_name('supervise.py')),'--config',str(path)],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
            def state_until(predicate):
                deadline=time.monotonic()+15
                while time.monotonic()<deadline:
                    try:
                        data=json.loads((root/'supervisor-status.json').read_text())
                        if predicate(data):return data
                    except (FileNotFoundError,json.JSONDecodeError):pass
                    time.sleep(.1)
                self.fail('supervisor state timed out')
            try:
                start=state_until(lambda s:all(v['running'] for v in s['children'].values()))
                old=start['children']['bridge']['pid'];browser=start['children']['browser']['pid']
                os.kill(old,signal.SIGKILL)
                new=state_until(lambda s:s['children']['bridge']['running'] and s['children']['bridge']['pid']!=old)
                self.assertEqual(new['children']['browser']['pid'],browser)
                proc.terminate();self.assertEqual(proc.wait(timeout=10),0)
                self.assertTrue(json.loads((root/'supervisor-status.json').read_text())['stopped'])
                for pid in (browser,new['children']['bridge']['pid']):
                    with self.assertRaises(ProcessLookupError):os.kill(pid,0)
            finally:
                if proc.poll() is None:proc.terminate();proc.wait(timeout=25)
                proc.stderr.close()

    def test_supervisor_crash_reclaims_only_its_recorded_children(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);config={name:{'argv':[sys.executable,'-c','import time;time.sleep(60)'],'cwd':d} for name in ('bridge','browser')}
            path=root/'services.json';path.write_text(json.dumps(config));path.chmod(0o600)
            argv=[sys.executable,str(Path(__file__).with_name('supervise.py')),'--config',str(path)]
            first=subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            def read_state():
                try:return json.loads((root/'supervisor-status.json').read_text())
                except (FileNotFoundError,json.JSONDecodeError):return {}
            try:
                deadline=time.monotonic()+10
                while time.monotonic()<deadline and len(read_state().get('children',{}))!=2:time.sleep(.1)
                old=read_state();self.assertEqual(len(old.get('children',{})),2)
                first.kill();first.wait(timeout=5)
                second=subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                try:
                    deadline=time.monotonic()+10
                    while time.monotonic()<deadline and read_state().get('pid')!=second.pid:time.sleep(.1)
                    state=read_state();self.assertEqual(state['pid'],second.pid)
                    for name in ('bridge','browser'):
                        self.assertNotEqual(state['children'][name]['pid'],old['children'][name]['pid'])
                        self.assertIsNone(process_identity(old['children'][name]['pid']))
                finally:second.terminate();second.wait(timeout=25)
            finally:
                if first.poll() is None:first.terminate();first.wait(timeout=25)

    def test_browser_pause_survives_restart_while_bridge_runs(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            config={name:{'argv':[sys.executable,'-c','import time;time.sleep(60)'],'cwd':d} for name in ('bridge','browser')}
            config['browser']['paused']=True
            config['browser']['argv']=[sys.executable,'-c',"from pathlib import Path;Path('browser-started').touch()"]
            path=root/'services.json';path.write_text(json.dumps(config));path.chmod(0o600)
            argv=[sys.executable,str(Path(__file__).with_name('supervise.py')),'--config',str(path)]
            for _ in range(2):
                proc=subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                try:
                    deadline=time.monotonic()+10;state={}
                    while time.monotonic()<deadline:
                        try:state=json.loads((root/'supervisor-status.json').read_text())
                        except (FileNotFoundError,json.JSONDecodeError):pass
                        if state.get('pid')==proc.pid and state.get('children',{}).get('bridge',{}).get('running'):break
                        time.sleep(.1)
                    self.assertEqual(state.get('pid'),proc.pid)
                    self.assertTrue(state['children']['bridge']['running'])
                    self.assertFalse(state['children']['bridge']['paused'])
                    self.assertTrue(state['children']['browser']['paused'])
                    self.assertFalse(state['children']['browser']['running'])
                    self.assertIsNone(state['children']['browser']['pid'])
                    self.assertFalse((root/'browser-started').exists())
                finally:proc.terminate();proc.wait(timeout=25)

if __name__=='__main__':unittest.main()
