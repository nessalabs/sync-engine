#!/usr/bin/env python3
"""A shared log whose store and access can fail at every call, with both merges, carrying it to a room, and their examples."""
import json
import re
import subprocess

FEATURES = ['--locked', '--no-default-features', '--features', 'yrs']
run = subprocess.run(['cargo', 'test', *FEATURES, '--lib', '--test', 'shared_log', '--', '--test-threads', '4'], check=True, capture_output=True, text=True)
lib, scenarios = map(int, re.findall(r'test result: ok\. (\d+) passed; 0 failed; 0 ignored', run.stdout))


def example(name):
    run = subprocess.run(['cargo', 'run', *FEATURES, '--quiet', '--example', name], check=True, capture_output=True, text=True)
    return json.loads(run.stdout)


result = example('share_one_document')
assert result == {
    'stranger_kept_out': True, 'titles_added': 1, 'unsure': True, 'shown_unsaved': False,
    'versions_owed': ['# Plan\none'], 'text': '# Plan\nonezero ', 'changes': 3, 'all_agree': True,
}, result
carried = example('carry_to_a_room')
assert carried == {
    'answer_lost': True, 'same': True, 'requests': ['carry-0', 'friend-1', 'carry-2'],
    'text': 'Buy tea, milk', 'friend_agrees': True,
}, carried
print(json.dumps({'lib_tests_passed': lib, 'tests_passed': scenarios, 'example': result, 'carried': carried}, separators=(',', ':')))
