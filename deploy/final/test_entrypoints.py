"""Deployment contract tests; no services are started."""
import importlib.util
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('final_local_stack',HERE/'local_stack.py')
stack_module=importlib.util.module_from_spec(spec);spec.loader.exec_module(stack_module)
build_spec=importlib.util.spec_from_file_location('final_build',HERE/'build.py')
build_module=importlib.util.module_from_spec(build_spec);build_spec.loader.exec_module(build_module)


class Process:
    pid=12345
    returncode=None
    def poll(self):return self.returncode
    def wait(self,timeout):self.returncode=0
    def kill(self):raise AssertionError('Expected cooperative exit')


class EntryContracts(unittest.TestCase):
    def test_build_overrides_cross_target_and_go_env_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)/'build'
            environments=[]
            def compile_stub(command,**kwargs):
                environments.append(kwargs['env'])
                Path(command[command.index('-o')+1]).write_bytes(b'fake-test-output')
                return subprocess.CompletedProcess(command,0)
            with patch.dict(os.environ,{'GOOS':'plan9','GOARCH':'arm64','GOENV':'foreign-env','GOFLAGS':'-overlay=foreign'}), \
                 patch.object(sys,'argv',['build.py','--output',str(output)]), \
                 patch.object(build_module,'source_identity',return_value={}), \
                 patch.object(build_module.subprocess,'check_output',return_value='go version go1.27.4 windows/amd64'), \
                 patch.object(build_module.subprocess,'run',side_effect=compile_stub):
                build_module.main()
            for env in environments:
                self.assertEqual(env['GOARCH'],'amd64')
                self.assertEqual(env['GOOS'],'windows' if os.name=='nt' else 'linux')
                self.assertEqual(env['GOENV'],'off')
                self.assertEqual(env['GOFLAGS'],'')
            receipt=json.loads((output/'build-receipt.json').read_text())
            self.assertEqual(receipt['environment']['GOENV'],'off')

    def test_build_rejects_unsafe_or_unknown_go_before_compiling(self):
        versions=('go version go1.27.1 windows/amd64','go version go1.27.3 linux/amd64',
                  'go version go1.26.9 windows/amd64','go version go1.28.0 linux/amd64',
                  'go version go1.27.4rc1 windows/amd64','go version devel go1.27-abcdef linux/amd64',
                  'go version go1.27.04 linux/amd64','go version go1.27.4 darwin/amd64',
                  'go version go1.27.4 linux/arm64','unknown')
        for version in versions:
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                with patch.object(sys,'argv',['build.py','--output',str(Path(directory)/'build')]), \
                     patch.object(build_module,'source_identity',return_value={}), \
                     patch.object(build_module.subprocess,'check_output',return_value=version), \
                     patch.object(build_module.subprocess,'run') as compile:
                    with self.assertRaisesRegex(SystemExit,'>= 1.27.4'):
                        build_module.main()
                    compile.assert_not_called()

    def test_build_accepts_later_go_127_patch(self):
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)/'build'
            def compile_stub(command,**kwargs):
                Path(command[command.index('-o')+1]).write_bytes(b'fake-test-output')
                return subprocess.CompletedProcess(command,0)
            with patch.object(sys,'argv',['build.py','--output',str(output)]), \
                 patch.object(build_module,'source_identity',return_value={}), \
                 patch.object(build_module.subprocess,'check_output',return_value='go version go1.27.15 linux/amd64'), \
                 patch.object(build_module.subprocess,'run',side_effect=compile_stub):
                build_module.main()
            receipt=json.loads((output/'build-receipt.json').read_text())
            self.assertEqual(receipt['status'],'PASS')
            self.assertEqual(receipt['go'],'go version go1.27.15 linux/amd64')
            self.assertEqual(receipt['candidate'],'l3-semantic-reuse-20261112')
            self.assertEqual(receipt['version'],'l3-semantic-reuse-20261112')
            self.assertIn('-buildvcs=false',receipt['commands'][0]['flags'])
            self.assertIn('-ldflags=-X main.version='+build_module.VERSION,receipt['commands'][0]['flags'])
            self.assertFalse(receipt['historical_performance_transfer'])

    def test_close_sends_interrupt_once_and_retains_first_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            stack=stack_module.Stack.__new__(stack_module.Stack)
            stack.closed=False;stack.output=Path(directory);stack.logs=[]
            stack.processes=[('gateway',Process())]
            with patch.object(stack_module,'interrupt_owned_console',return_value=0) as interrupt:
                stack.close()
                original=(stack.output/'closed.json').read_bytes()
                stack.close()
                self.assertEqual(interrupt.call_count,1)
            self.assertEqual((stack.output/'closed.json').read_bytes(),original)
            receipt=json.loads(original)[0]
            self.assertFalse(receipt['forced'])
            self.assertEqual(receipt['semantic_drained'],'unverified')
            self.assertEqual(receipt['exit_code'],0)

    def test_source_drift_explicitly_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);build=root/'build';build.mkdir()
            (build/'build-receipt.json').write_text(json.dumps({'status':'PASS','source_sha256':{'go.mod':'bad'},'binaries_sha256':{}}))
            (root/'go.mod').write_text('module example')
            stack=stack_module.Stack.__new__(stack_module.Stack)
            stack.direct=True;stack.build=build
            with patch.object(stack_module,'ROOT',root):
                with self.assertRaisesRegex(RuntimeError,'Source/config drift'):
                    stack.verify()

    def test_plan_keeps_fixed_backend_curve_and_real_l3(self):
        stack=stack_module.Stack(HERE,HERE,HERE/'unused-output')
        commands=stack.commands()
        self.assertEqual(commands['embedding'][commands['embedding'].index('-ngl')+1],'0')
        for role,prefill,tpot in [('mock-a','120','8'),('mock-b','240','16')]:
            command=commands[role]
            self.assertEqual(command[command.index('-base-latency-ms')+1],prefill)
            self.assertEqual(command[command.index('-tpot-ms')+1],tpot)
            self.assertEqual(command[command.index('-rng-seed')+1],'2026110101')


if __name__=='__main__':unittest.main()
