import copy
import dataclasses
import json
import os
import ssl
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import yaml

from fake_cluster import FakeCluster
from helpers import ROOT, config
from papa.actuators.dry_run import DryRunActuator
from papa.actuators.kubernetes import KubernetesActuator
from papa.cli import predictor_for
from papa.controller.engine import ControllerEngine
from papa.controller.ownership import TargetLease
from papa.controller.scheduler import Tick
from papa.errors import ActuationError, ConflictError, ObservationError
from papa.domain.telemetry import PodSignals
from papa.telemetry.base import ClusterTelemetry
from papa.telemetry.http import HttpError, JsonTransport
from papa.telemetry.kubernetes import KubernetesClient
from papa.telemetry.prometheus import PrometheusTelemetry


class RestIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fake=FakeCluster().start()

    @classmethod
    def tearDownClass(cls): cls.fake.close()

    def setUp(self):
        f=self.fake
        f.desired=2;f.rv=42;f.cpu=.27;f.psi=.4;f.throttle=.3;f.ready=None
        f.hpa=False;f.extra_pods=[];f.missing_metric=False;f.duplicate_metric=False
        f.prom_warning=False;f.prom_status=200;f.scale_conflict=False;f.leases={};f.requests=[];f.scale_writes=[];f.allowed=True;f.api_status=200;f.pages=False
        c=config("cpu_matched",dry_run=False)
        self.c=dataclasses.replace(c,telemetry=dataclasses.replace(c.telemetry,prometheus_url=f.url))
        self.client=KubernetesClient(JsonTransport(f.url))
        self.prom=PrometheusTelemetry(self.c.telemetry,self.c.target)
        self.telemetry=ClusterTelemetry(self.client,self.prom,self.c.target,self.c.required_signals)

    def test_ownership_filters_foreign_pods_and_sidecar(self):
        foreign=self.fake.pod(10)
        foreign['metadata']['ownerReferences'][0]['uid']='foreign-rs'
        self.fake.extra_pods=[foreign]
        inv=self.client.inventory(self.c.target)
        self.assertEqual(len(inv.pods),2)
        self.assertEqual(inv.pods[0].cpu_request_cores,.3)
        self.assertTrue(inv.pods[0].container_id.startswith('containerd://app'))
        self.assertTrue(inv.population_settled)
        self.assertTrue(any('version=v1' in r[2].get('labelSelector',[''])[0] for r in self.fake.requests))

    def test_pagination_preserves_population(self):
        self.fake.pages=True
        inv=self.client.inventory(self.c.target)
        self.assertEqual(len(inv.pods),2)
        self.assertTrue(any('continue' in r[2] for r in self.fake.requests))

    def test_pending_and_terminating_population_blocks_actuation(self):
        extra=self.fake.pod(4);extra['status']['phase']='Pending';self.fake.extra_pods=[extra]
        self.assertFalse(self.client.inventory(self.c.target).population_settled)
        extra['metadata']['deletionTimestamp']='2026-09-05T00:00:00Z'
        self.assertFalse(self.client.inventory(self.c.target).population_settled)

    def test_zero_running_fails(self):
        self.fake.desired=0
        with self.assertRaises(ObservationError): self.client.inventory(self.c.target)

    def test_live_hpa_conflict_blocks_observation(self):
        self.fake.hpa=True
        with self.assertRaisesRegex(ObservationError,'HPA'): self.telemetry.observe(time.time())
    
    def test_explicit_observer_mode_allows_existing_hpa(self):
        self.fake.hpa = True

        observer = ClusterTelemetry(
            self.client,
            self.prom,
            self.c.target,
            self.c.required_signals,
            allow_hpa_observer=True,
        )

        observation = observer.observe(time.time())

        self.assertEqual(len(observation.inventory.pods), 2)
        self.assertFalse(self.fake.scale_writes)

    def test_promql_uses_counter_freshness_and_unique_series(self):
        inv=self.client.inventory(self.c.target)
        query=self.prom.queries(inv.pods,frozenset({'cpu','psi','throttle'}))
        for q in query.values():
            self.assertIn('timestamp(container_',q)
            self.assertIn('count by (pod)',q)
            self.assertIn('container="target-service"',q)
            self.assertNotIn('test-sidecar',q)
            self.assertNotIn('timestamp(rate(',q)
        self.assertIn('rate(container_pressure_cpu_waiting_seconds_total',query['psi'])

    def test_same_evaluation_time_for_all_signals(self):
        inv=self.client.inventory(self.c.target)
        values=self.prom.sample(inv,{'cpu','psi','throttle'},123456.5)
        self.assertEqual(len(values),2)
        epochs={r[2]['time'][0] for r in self.fake.requests if r[1]=='/api/v1/query'}
        self.assertEqual(epochs,{'123456.500000'})

    def test_partial_telemetry_retries_same_epoch_and_records_recovery(self):
        inv = self.client.inventory(self.c.target)
        calls = []
        sleeps = []

        class SequencedPrometheus:
            def sample_with_diagnostics(_, inventory, signals, epoch):
                calls.append(epoch)
                complete = len(calls) > 1
                values = {
                    pod.name: PodSignals(.1, .2, .0) if complete or index == 0 else PodSignals()
                    for index, pod in enumerate(inventory.pods)
                }
                reasons = {} if complete else {
                    inventory.pods[1].name: {"cpu": {"reason": "stale_raw_metric"}}
                }
                return values, reasons

        telemetry = ClusterTelemetry(
            self.client,
            SequencedPrometheus(),
            self.c.target,
            frozenset({"cpu", "psi", "throttle"}),
            retry_attempts=3,
            retry_delay_seconds=1,
            sleeper=sleeps.append,
        )
        observation = telemetry.observe(123456.5)
        self.assertEqual(calls, [123456.5, 123456.5])
        self.assertEqual(sleeps, [1])
        self.assertEqual(observation.telemetry_attempts, 2)
        self.assertTrue(observation.telemetry_retry_used)
        self.assertEqual(observation.telemetry_failure_reasons, {})
        self.assertEqual(
            observation.telemetry_attempt_history[0]["missing_metric_pods"],
            (inv.pods[1].name,),
        )

    def test_partial_telemetry_exhausts_retry_budget_without_hiding_loss(self):
        calls = []

        class MissingPrometheus:
            def sample_with_diagnostics(_, inventory, signals, epoch):
                calls.append(epoch)
                values = {pod.name: PodSignals() for pod in inventory.pods}
                reasons = {
                    pod.name: {"cpu": {"reason": "insufficient_rate_samples"}}
                    for pod in inventory.pods
                }
                return values, reasons

        telemetry = ClusterTelemetry(
            self.client,
            MissingPrometheus(),
            self.c.target,
            frozenset({"cpu"}),
            retry_attempts=3,
            retry_delay_seconds=1,
            sleeper=lambda _: None,
        )
        observation = telemetry.observe(123456.5)
        self.assertEqual(calls, [123456.5] * 3)
        self.assertEqual(observation.telemetry_attempts, 3)
        self.assertTrue(observation.telemetry_retry_used)
        self.assertEqual(len(observation.telemetry_attempt_history), 3)
        self.assertEqual(
            observation.telemetry_failure_reasons["target-service-v1-p0"]["cpu"]["reason"],
            "insufficient_rate_samples",
        )

    def test_missing_signal_diagnostic_identifies_absent_raw_metric(self):
        inv = self.client.inventory(self.c.target)
        self.fake.missing_metric = True
        _, reasons = self.prom.sample_with_diagnostics(inv, {"cpu"}, 123456.5)
        self.assertEqual(
            reasons[inv.pods[0].name]["cpu"]["reason"],
            "raw_metric_missing",
        )

    def test_nonfinite_duplicate_warning_and_http_error_fail_closed(self):
        inv=self.client.inventory(self.c.target)
        for key,value in [('cpu',float('nan')),('duplicate_metric',True),('prom_warning',True),('prom_status',503)]:
            with self.subTest(key=key):
                old=getattr(self.fake,key);setattr(self.fake,key,value)
                with self.assertRaises(ObservationError): self.prom.sample(inv,{'cpu'},time.time())
                setattr(self.fake,key,old)

    def test_scale_resourceversion_conflict_never_retries(self):
        inv=self.client.inventory(self.c.target)
        act=KubernetesActuator(self.client,self.c.target)
        self.fake.scale_conflict=True
        with self.assertRaises(ConflictError): act.scale(inv.deployment,3)
        writes=[r for r in self.fake.requests if r[0]=='PUT' and r[1].endswith('/scale')]
        self.assertEqual(len(writes),1)
        self.assertEqual(self.fake.desired,2)

    def test_scale_changed_since_observation_never_writes(self):
        inv=self.client.inventory(self.c.target)
        self.fake.rv+=1
        with self.assertRaises(ConflictError): KubernetesActuator(self.client,self.c.target).scale(inv.deployment,3)
        self.assertFalse(any(r[0]=='PUT' for r in self.fake.requests))

    def test_lease_exclusivity_takeover_and_release(self):
        a=TargetLease(self.client,self.c.target)
        b=TargetLease(self.client,self.c.target)
        a.renew(1000)
        with self.assertRaises(ObservationError): b.renew(1010)
        b.renew(1100)
        with self.assertRaises(ObservationError): a.renew(1110)
        a.release()
        self.assertEqual(self.fake.leases[a.name]['spec']['holderIdentity'],b.holder)
        b.release()
        a.renew(1111)

    def test_engine_live_scale_up_then_stabilized_down_via_rest(self):
        now=[0.]
        lease=TargetLease(self.client,self.c.target)
        e=ControllerEngine(self.c,self.telemetry,KubernetesActuator(self.client,self.c.target),lease=lease,
                           clock=lambda:now[0],wall_clock=lambda:1000+now[0])
        r=e.tick(Tick(0,0,1000,0,0))
        self.assertTrue(r['actuation'].applied)
        self.assertEqual(self.fake.desired,3)
        self.fake.cpu=.03
        for n in range(1,17):
            now[0]=n*20
            r=e.tick(Tick(n,now[0],1000+now[0],0,0))
        self.assertEqual(r['decision'].action,'scale_down')
        self.assertEqual(self.fake.desired,2)
        self.assertEqual([x['spec']['replicas'] for x in self.fake.scale_writes],[3,2])

    def test_engine_papa_warmup_and_scale_via_actual_json_model(self):
        c=dataclasses.replace(self.c,policy=config().policy)
        t=ClusterTelemetry(self.client,self.prom,c.target,c.required_signals)
        now=[0.]
        e=ControllerEngine(c,t,KubernetesActuator(self.client,c.target),predictor_for(c),clock=lambda:now[0])
        for n in range(30):
            now[0]=n*20
            r=e.tick(Tick(n,now[0],1000+now[0],0,0))
            if n<29: self.assertEqual(r['decision'].action,'hold')
        self.assertEqual(r['decision'].action,'scale_up')
        self.assertTrue(r['actuation'].applied)
        self.assertEqual(self.fake.desired,3)

    def test_dry_run_rest_has_no_writes(self):
        c=dataclasses.replace(self.c,runtime=dataclasses.replace(self.c.runtime,dry_run=True))
        e=ControllerEngine(c,self.telemetry,DryRunActuator())
        now=time.monotonic()
        r=e.tick(Tick(0,now,time.time(),0,0))
        self.assertEqual(r['decision'].action,'scale_up')
        self.assertEqual(self.fake.desired,2)
        self.assertTrue(all(r[0]=='GET' for r in self.fake.requests))

    def test_metrics_or_kubernetes_failure_never_writes(self):
        for attr,value in [('missing_metric',True),('api_status',503)]:
            with self.subTest(attr=attr):
                setattr(self.fake,attr,value)
                now=time.monotonic()
                e=ControllerEngine(self.c,self.telemetry,KubernetesActuator(self.client,self.c.target))
                r=e.tick(Tick(0,now,time.time(),0,0))
                self.assertEqual(r['health'],'degraded')
                self.assertFalse(self.fake.scale_writes)
                setattr(self.fake,attr,False if attr=='missing_metric' else 200)


class HttpsCliTests(unittest.TestCase):
    """Real CLI subprocess + TLS kubeconfig + HTTP Prometheus + Lease/Scale."""

    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        cls.root=Path(cls.tmp.name)
        key,cert=cls.root/'key.pem',cls.root/'cert.pem'
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout',str(key),'-out',str(cert),
                        '-days','1','-subj','/CN=localhost','-addext','subjectAltName=DNS:localhost,IP:127.0.0.1'],
                        capture_output=True,check=True)
        cls.kube=FakeCluster()
        context=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);context.load_cert_chain(cert,key)
        cls.kube.server.socket=context.wrap_socket(cls.kube.server.socket,server_side=True)
        cls.kube.start();cls.prom=FakeCluster().start()
        cls.token=cls.root/'token';cls.token.write_text('test-token')
        kc={'apiVersion':'v1','kind':'Config','current-context':'test','contexts':[{'name':'test','context':{'cluster':'test','user':'test'}}],
            'clusters':[{'name':'test','cluster':{'server':f'https://localhost:{cls.kube.server.server_port}','certificate-authority':str(cert)}}],
            'users':[{'name':'test','user':{'tokenFile':str(cls.token)}}]}
        cls.kubeconfig=cls.root/'kubeconfig.yaml';cls.kubeconfig.write_text(yaml.safe_dump(kc))

    @classmethod
    def tearDownClass(cls): cls.kube.close();cls.prom.close();cls.tmp.cleanup()

    def setUp(self):
        self.kube.desired=2;self.kube.rv=42;self.kube.leases={};self.kube.requests=[];self.kube.scale_writes=[];self.kube.allowed=True
        self.prom.desired=2;self.token.write_text('test-token')
        c=dataclasses.asdict(config('cpu_matched',dry_run=False,health_port=0))
        c['schema_version']=1
        c['kubernetes'].update(auth='kubeconfig',kubeconfig=str(self.kubeconfig))
        c['telemetry']['prometheus_url']=self.prom.url;c['prediction']={}
        c['runtime']['status_file']=str(self.root/'status.json')
        self.path=self.root/'config.yaml';self.path.write_text(yaml.safe_dump(c))

    def call(self,*args):
        env={**os.environ,'PYTHONPATH':str(ROOT/'src')}
        return subprocess.run([sys.executable,'-m','papa',*args,'--config',str(self.path)],capture_output=True,text=True,cwd=ROOT,timeout=15,env=env)

    def test_cli_validate_and_doctor_permissions(self):
        for cmd in ('validate-config','doctor'):
            r=self.call(cmd);self.assertEqual(r.returncode,0,r.stderr)
        self.assertFalse(self.kube.scale_writes)
        self.assertTrue(any(x[0]=='POST' and x[1].endswith('selfsubjectaccessreviews') for x in self.kube.requests))
        self.kube.allowed=False
        r=self.call('doctor');self.assertEqual(r.returncode,2)

    def test_cli_dry_run_then_active_scale(self):
        r=self.call('dry-run','--max-ticks','1')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertFalse(self.kube.scale_writes)
        self.assertFalse(self.kube.leases)
        r=self.call('run','--max-ticks','1')
        self.assertEqual(r.returncode,0,r.stderr)
        records=[json.loads(x) for x in r.stdout.splitlines()]
        tick=next(x for x in records if x['event']=='tick')
        self.assertTrue(tick['actuation']['applied'],r.stdout)
        self.assertEqual(self.kube.desired,3)
        self.assertEqual(json.loads((self.root/'status.json').read_text())['health'],'stopped')
        self.assertTrue(all(x[4]=='Bearer test-token' for x in self.kube.requests))

    def test_rotating_token_read_each_request(self):
        c=dataclasses.replace(config().kubernetes,auth='kubeconfig',kubeconfig=str(self.kubeconfig))
        client=KubernetesClient.from_config(c)
        try:
            client.assert_no_hpa(config().target)
            self.token.write_text('rotated-token')
            client.assert_no_hpa(config().target)
            self.assertEqual(self.kube.requests[-1][4],'Bearer rotated-token')
        finally: client.close()

    def test_sigterm_flushes_status_and_releases_lease(self):
        log=self.root/'sigterm.jsonl'
        with log.open('w') as stream:
            proc=subprocess.Popen([sys.executable,'-m','papa','run','--config',str(self.path)],
                                  stdout=stream,stderr=subprocess.PIPE,text=True,cwd=ROOT,
                                  env={**os.environ,'PYTHONPATH':str(ROOT/'src')})
            try:
                deadline=time.monotonic()+8
                while time.monotonic()<deadline and proc.poll() is None:
                    if '"event":"tick"' in log.read_text(): break
                    time.sleep(.02)
                self.assertIsNone(proc.poll())
                self.assertIn('"event":"tick"',log.read_text())
                proc.terminate()
                _,stderr=proc.communicate(timeout=5)
                self.assertEqual(proc.returncode,0,stderr)
            finally:
                if proc.poll() is None:
                    proc.kill();proc.communicate()
        self.assertEqual(json.loads((self.root/'status.json').read_text())['health'],'stopped')
        self.assertTrue(all(x['spec']['holderIdentity']=='' for x in self.kube.leases.values()))


if __name__=='__main__': unittest.main()
