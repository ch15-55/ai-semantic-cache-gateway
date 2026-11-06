"""Synthetic, zero-load tests for the repaired reporting consumers."""
from pathlib import Path
import copy
import gzip
import hashlib
import json
import tempfile
import unittest

import report
import hit_provenance
import display_native


class ReportingTests(unittest.TestCase):
    def test_magic_all_consumers_and_corrupt_stream(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for name,payload in [('plain.jsonl',b'{"v":1}\n'),('magic.jsonl',gzip.compress(b'{"v":1}\n')),('normal.jsonl.gz',gzip.compress(b'{"v":1}\n'))]:
                path=root/name;path.write_bytes(payload)
                self.assertEqual(list(report.lines(path)),[{'v':1}])
                self.assertEqual(list(hit_provenance.lines(path)),[{'v':1}])
                self.assertEqual(display_native.read(path),{'v':1})
            alias=root/'archive.jsonl';(root/'archive.jsonl.gz').write_bytes(gzip.compress(b'{"v":2}\n'))
            self.assertEqual(list(report.lines(alias)),[{'v':2}])
            self.assertEqual(hit_provenance.read(alias),{'v':2})
            self.assertEqual(display_native.read(alias),{'v':2})
            alias.write_bytes(b'{"v":2}\n')
            for reader in (lambda:list(report.lines(alias)),lambda:list(hit_provenance.lines(alias)),lambda:display_native.read(alias)):
                with self.assertRaises(ValueError):reader()
            corrupt=root/'corrupt.jsonl';corrupt.write_bytes(b'\x1f\x8bbroken')
            for reader in (lambda:list(report.lines(corrupt)),lambda:list(hit_provenance.lines(corrupt)),lambda:display_native.read(corrupt)):
                with self.assertRaises((OSError,EOFError)):reader()

    def fixture(self,root):
        ends=root/'artifacts/native-record-end-v1';ends.mkdir(parents=True)
        services=root/'artifacts/native-service-identity-v1';services.mkdir(parents=True)
        source=root/'observer.py';source.write_text('# synthetic identity\n')
        caps={'records_per_PID':48000,'bytes_per_PID':48000*1024,'line_bytes':1024,'writers':2}
        binding={'module_path':str(source),'module_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),'configuration_sha256':'synthetic-bound-config','caps':caps,'timing_scope':'post native SSE-reader-loop marker, before response/session context exit; not OS EOF/connector release'}
        identities=[]
        for i in range(4):identities.append({'service_id':f'worker{i}','service_type':'worker','pid':100+i,'create_time':1,'observer_identity':copy.deepcopy(binding)})
        for i in range(2):identities.append({'service_id':f'rp{i}','service_type':'record_processor','pid':200+i,'create_time':1,'observer_identity':copy.deepcopy(binding)})
        identities.append({'service_id':'manager','service_type':'server_metrics_manager','pid':300,'create_time':1,'observer_identity':copy.deepcopy(binding)})
        for identity in identities:(services/(identity['service_id']+'.json')).write_text(json.dumps(identity))
        raw={}
        for i in range(4):raw[f'uuid{i}']={'label':f'session{i}','start_perf_ns':100+i,'worker_id':f'worker{i}','record_processor_id':f'rp{int(i==3)}'}
        for processor in range(2):
            rows=[]
            for uid,record in raw.items():
                if record['record_processor_id']!=f'rp{processor}':continue
                rows.append({'client_uuid':uid,'request_client_uuid':uid,'session_id':record['label'],'start_perf_ns':record['start_perf_ns'],'last_content_perf_ns':200,'last_message_perf_ns':201,'consumer_sse_loop_finished_perf_ns':202,'status':200,'error_present':False,'cancelled':False,'reasons':[],'complete_native_SSE_marker':True})
            payload=''.join(json.dumps(row,separators=(',',':'))+'\n' for row in rows).encode()
            (ends/f'native-end-{200+processor}.jsonl').write_bytes(payload)
            status={'pid':200+processor,'create_time':1,'service_id':f'rp{processor}','closed':True,'accepted':True,'errors':[],'records_seen':len(rows),'records_written':len(rows),'bytes_written':len(payload),'caps':caps,'observer_identity':binding}
            (ends/f'native-end-{200+processor}.status.json').write_text(json.dumps(status))
        (ends/'registry.json').write_text(json.dumps({'valid':True,'writers':[{'pid':200+i,'create_time':1} for i in range(2)]}))
        return raw,ends,services

    def test_full_uneven_uuid_and_all_statuses_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);raw,ends,services=self.fixture(root);issues=[]
            result=report.strict_layout(root,raw,issues)
            self.assertEqual(issues,[]);self.assertEqual(result['actual_peak'],4)
            self.assertTrue(result['all_statuses_closed_accepted'])
            self.assertEqual([x['records_written'] for x in result['observer_statuses']],[3,1])
            path=ends/'native-end-200.jsonl';compressed=path.with_suffix(path.suffix+'.gz');compressed.write_bytes(gzip.compress(path.read_bytes()));path.unlink()
            self.assertEqual(report.strict_layout(root,raw,[])['actual_peak'],4)
            status=ends/'native-end-201.status.json';value=json.loads(status.read_text());value['accepted']=False;status.write_text(json.dumps(value))
            issues=[];result=report.strict_layout(root,raw,issues)
            self.assertIsNone(result['actual_peak']);self.assertTrue(any('closed/accepted' in x for x in issues))

    def test_missing_uuid_and_nonworker_child_identity_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);raw,ends,services=self.fixture(root)
            witness=services/'manager.json';value=json.loads(witness.read_text());value.pop('observer_identity');witness.write_text(json.dumps(value))
            issues=[];report.strict_layout(root,raw,issues)
            self.assertTrue(any('every actual native service' in x for x in issues))
            target=ends/'native-end-200.jsonl';target.write_bytes(target.read_bytes().splitlines(keepends=True)[0])
            issues=[];report.strict_layout(root,raw,issues)
            self.assertTrue(any('exact full UUID coverage' in x for x in issues))

    def test_native_export_preserves_every_scalar(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);native={'metric':{'unit':'ms','avg':1.25,'max':33.0},'is_complete':True,'error_summary':None}
            display_native.export_native_tables([({'role':'D','arm':1},native,{})],root)
            self.assertEqual(display_native.read(root/'all-native-metrics.json'),{'D1':native})
            text=(root/'all-native-metrics.csv').read_text()
            self.assertIn('metric,avg,1.25',text);self.assertIn('metric,max,33.0',text)
            self.assertIn('is_complete,,true',text)


if __name__=='__main__':unittest.main()
