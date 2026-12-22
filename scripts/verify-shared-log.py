#!/usr/bin/env python3
"""A shared log whose store and access can fail at every call, with both merges, and its example."""
import json
import re
import subprocess

FEATURES = ['--locked', '--no-default-features', '--features', 'yrs']
run = subprocess.run(['cargo', 'test', *FEATURES, '--test', 'shared_log', '--', '--test-threads', '4'], check=True, capture_output=True, text=True)
passed = int(re.search(r'test result: ok\. (\d+) passed; 0 failed; 0 ignored', run.stdout)[1])
example = subprocess.run(['cargo', 'run', *FEATURES, '--quiet', '--example', 'share_one_document'], check=True, capture_output=True, text=True)
result = json.loads(example.stdout)
assert result == {
    'stranger_kept_out': True, 'titles_added': 1, 'unsure': True, 'shown_unsaved': False,
    'versions_owed': ['# Plan\none'], 'text': '# Plan\nonezero ', 'changes': 3, 'all_agree': True,
}, result
print(json.dumps({'tests_passed': passed, 'example': result}, separators=(',', ':')))
