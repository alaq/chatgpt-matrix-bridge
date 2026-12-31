"""Exercise the installed entry point with two disposable child processes."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from supervise import process_identity


class PublisherControlTests(unittest.TestCase):
    def test_publisher_transitions_and_browser_continuity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            control = root / 'publisher.json'
            web = root / 'web.json'

            def replace(path, value):
                temp = path.with_suffix('.tmp')
                with temp.open('xb') as out:
                    temp.chmod(0o600)
                    out.write(json.dumps(value).encode())
                temp.replace(path)

            off = {'version': 1, 'publisher_enabled': False}
            on = {'version': 1, 'publisher_enabled': True}
            replace(control, off)
            replace(web, {'version': 1, 'enabled': True})
            config = {name: {'argv': [sys.executable, '-c', 'import time; time.sleep(90)'],
                             'cwd': directory} for name in ('browser', 'bridge')}
            config.update(publisher_control_path=str(control), web_control_path=str(web))
            path = root / 'services.json'
            replace(path, config)
            argv = [sys.executable, str(Path(__file__).with_name('supervise.py')), '--config', str(path)]

            def wait(proc, running, invalid=False):
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    self.assertIsNone(proc.poll())
                    try:
                        state = json.loads((root / 'supervisor-status.json').read_text())
                    except FileNotFoundError:
                        state = {}
                    if state.get('pid') == proc.pid and 'children' in state:
                        browser = state['children']['browser']
                        bridge = state['children']['bridge']
                        if (browser['running'] and bridge['running'] == running
                                and bridge['paused'] != running and not bridge['stopping']
                                and bool(state.get('publisher_control_error')) == invalid):
                            return browser['pid'], bridge['pid']
                    time.sleep(.1)
                self.fail('publisher did not converge')

            for cycle in range(2):
                proc = subprocess.Popen(argv, cwd=directory)
                try:
                    browser, publisher = wait(proc, False)
                    self.assertIsNone(publisher)
                    if cycle:
                        break
                    identity = process_identity(browser)
                    self.assertIsNotNone(identity)
                    replace(control, on)
                    same, publisher = wait(proc, True)
                    self.assertEqual(same, browser)
                    self.assertIsNotNone(publisher)
                    replace(control, off)
                    self.assertEqual(wait(proc, False), (browser, None))
                    self.assertIsNone(process_identity(publisher))
                    replace(control, on)
                    self.assertEqual(wait(proc, True)[0], browser)
                    replace(control, {'version': 1, 'enabled': True})
                    self.assertEqual(wait(proc, False, invalid=True), (browser, None))
                    replace(control, off)
                    self.assertEqual(wait(proc, False), (browser, None))
                    self.assertEqual(process_identity(browser), identity)
                finally:
                    proc.terminate()
                    self.assertEqual(proc.wait(timeout=25), 0)


if __name__ == "__main__":
    unittest.main()
