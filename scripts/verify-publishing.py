#!/usr/bin/env python3
"""The publisher against a shelf that can fail at every call, and its example."""
import json
import re
import subprocess

FEATURES = ['--locked', '--no-default-features', '--features', 'publishing']
run = subprocess.run(['cargo', 'test', *FEATURES, '--test', 'publishing', '--', '--test-threads', '4'], check=True, capture_output=True, text=True)
passed = int(re.search(r'test result: ok\. (\d+) passed; 0 failed; 0 ignored', run.stdout)[1])
example = subprocess.run(['cargo', 'run', *FEATURES, '--quiet', '--example', 'publish_to_shelf'], check=True, capture_output=True, text=True)
result = json.loads(example.stdout)
assert result == {
    'came_back': 1, 'published': 2, 'plan_says': 2, 'draft_is_there': False,
    'key_version': 2, 'laptop_reads': 'second', 'stopped': True, 'left_on_shelf': 0,
}, result
print(json.dumps({'tests_passed': passed, 'example': result}, separators=(',', ':')))
