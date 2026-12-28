"""
在任何目录下都能运行的测试入口。

用法：
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3A               # 3A 全部测试
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3B
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3C
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3D
    python3 /Users/haofu/code/raft-lab-py/run_tests.py ReElection       # 名字里含有该字符串的测试
    python3 /Users/haofu/code/raft-lab-py/run_tests.py                  # 全部
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3A -n 10         # 重复跑 10 次（抓偶发 bug！）
"""

import argparse
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
os.chdir(ROOT)
sys.path.insert(0, ROOT)

parser = argparse.ArgumentParser()
parser.add_argument("pattern", nargs="?", default=None)
parser.add_argument("-n", type=int, default=1, help="重复运行次数")
opts = parser.parse_args()

failed_runs = 0
for run in range(opts.n):
    if opts.n > 1:
        print(f"\n========== run {run + 1}/{opts.n} ==========")
    loader = unittest.TestLoader()
    if opts.pattern:
        loader.testNamePatterns = [f"*{opts.pattern}*"]
    suite = loader.loadTestsFromName("rafttest.test_raft")
    if suite.countTestCases() == 0:
        print(f"no tests match {opts.pattern!r}")
        sys.exit(2)
    result = unittest.TextTestRunner(verbosity=2, failfast=opts.n > 1).run(suite)
    if not result.wasSuccessful():
        failed_runs += 1
        break

if opts.n > 1:
    print(f"\n{'ALL PASSED' if failed_runs == 0 else 'FAILED'} ({opts.n} runs requested)")
sys.exit(0 if failed_runs == 0 else 1)
