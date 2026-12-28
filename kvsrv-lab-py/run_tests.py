"""
在任何目录下都能运行的测试入口。

用法：
    python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py kvsrv Reliable   # 任务 1
    python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py lock Reliable    # 任务 2
    python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py kvsrv            # 任务 3
    python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py lock             # 任务 4
    python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py                  # 全部
"""

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
os.chdir(ROOT)
sys.path.insert(0, ROOT)   # 让本项目的 tests 包优先于 site-packages 里的同名包

suites = {"kvsrv": "tests.test_kvsrv", "lock": "tests.test_lock"}
which = sys.argv[1] if len(sys.argv) > 1 else None
pattern = sys.argv[2] if len(sys.argv) > 2 else None

loader = unittest.TestLoader()
if pattern:
    loader.testNamePatterns = [f"*{pattern}*"]
names = [suites[which]] if which else list(suites.values())
suite = loader.loadTestsFromNames(names)
result = unittest.TextTestRunner(verbosity=2).run(suite)
sys.exit(0 if result.wasSuccessful() else 1)
