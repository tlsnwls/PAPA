import copy
import dataclasses
import json
import math
import tempfile
import unittest
from pathlib import Path

import yaml

from helpers import ROOT, config
from papa.cli import predictor_for
from papa.config import ConfigError, load_config
from papa.history.buffer import FeatureHistory
from papa.manifests import render_manifests
from papa.observability.health import HealthState, HealthServer
from papa.observability.logging import atomic_status
from papa.predictor.artifact import load_artifact, validate_model_config
from papa.telemetry.kubernetes import KubernetesClient, cpu_quantity, selector_string


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.data=dataclasses.asdict(config());self.data['schema_version']=1

    def write(self,data):
        p=self.root/'config.yaml';p.write_text(yaml.safe_dump(data));return p

    def test_all_shipped_configurations_and_models_validate(self):
        for path in (ROOT/'configs').glob('*.yaml'):
            with self.subTest(path=path.name): predictor_for(load_config(path))

    def test_unknown_duplicate_and_invalid_types_rejected(self):
        changes=[('schema_version',True),('unknown',1),('policy.type','pappa'),('runtime.dry_run','false'),
                 ('runtime.cadence_seconds',0),('runtime.health_port',65536),('scaling.min_replicas',True),
                 ('runtime.new_pod_settling_seconds',19),
                 ('telemetry.observation_retry_attempts',0),
                 ('telemetry.observation_retry_delay_seconds',-1),
                 ('scaling.max_replicas',0),('runtime.max_held_history_steps',-1),
                 ('telemetry.timeout_seconds',float('nan')),('policy.pressure_threshold',float('inf')),
                 ('telemetry.metric_labels',{'container':'test-sidecar'}),('kubernetes.context',3),
                 ('telemetry.prometheus_url','http://user:pass@host/'),('target.deployment','../x')]
        for key,val in changes:
            with self.subTest(key=key):
                d=copy.deepcopy(self.data)
                if '.' in key:
                    section,field=key.split('.');d[section][field]=val
                else: d[key]=val
                with self.assertRaises(ConfigError): load_config(self.write(d))
        p=self.write(self.data);p.write_text(p.read_text()+'schema_version: 1\n')
        with self.assertRaises(ConfigError): load_config(p)

    def test_retry_configuration_must_fit_observation_budget(self):
        self.data['telemetry']['observation_retry_attempts'] = 3
        self.data['telemetry']['observation_retry_delay_seconds'] = 0
        with self.assertRaisesRegex(ConfigError, 'must be positive'):
            load_config(self.write(self.data))
        self.data['telemetry']['observation_retry_delay_seconds'] = 8
        with self.assertRaisesRegex(ConfigError, 'must fit'):
            load_config(self.write(self.data))

    def test_retry_defaults_preserve_pre_v3_controller_behavior(self):
        c = config()
        self.assertEqual(c.telemetry.max_sample_age_seconds, 30)
        self.assertEqual(c.telemetry.observation_retry_attempts, 1)
        self.assertEqual(c.telemetry.observation_retry_delay_seconds, 0)

    def test_relative_paths_are_config_relative(self):
        self.data['runtime']['status_file']='logs/status.json'
        c=load_config(self.write(self.data))
        self.assertEqual(c.runtime.status_file,str(self.root/'logs/status.json'))

    def test_reactive_policies_do_not_load_model(self):
        for policy in ('psi_reactive','cpu_matched'):
            c=dataclasses.replace(config(policy),prediction=dataclasses.replace(config().prediction,model_path='/not/a/file'))
            self.assertIsNone(predictor_for(c))

    def test_unsupported_kubeconfig_auth_fails_with_actionable_diagnostic(self):
        kc={'current-context':'x','contexts':[{'name':'x','context':{'cluster':'x','user':'x'}}],
            'clusters':[{'name':'x','cluster':{'server':'https://localhost'}}],
            'users':[{'name':'x','user':{'exec':{'command':'do-not-execute'}}}]}
        p=self.root/'kubeconfig';p.write_text(yaml.safe_dump(kc))
        c=dataclasses.replace(config().kubernetes,auth='kubeconfig',kubeconfig=str(p))
        with self.assertRaisesRegex(ConfigError,'exec/auth-provider'):
            KubernetesClient.from_config(c)


class ArtifactTests(unittest.TestCase):
    def test_dimensions_and_nonfinite_values_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            original=json.loads((ROOT/'models/papa-ridge-h20.json').read_text())
            for key,value in [('coefficients',[0]),('normalization_std',[0,.1]),('intercept',float('nan')),
                              ('features',['throttle_mean','psi_ema_max_hl40']),('flatten_order','feature-major'),
                              ('history_steps',True),('ema_half_life_seconds',80)]:
                with self.subTest(key=key):
                    d=copy.deepcopy(original);d[key]=value;p=Path(td)/'model.json';p.write_text(json.dumps(d))
                    with self.assertRaises(ConfigError): load_artifact(p)

    def test_temporal_contract_mismatch_fails(self):
        c=config();a=predictor_for(c).artifact
        for altered in [dataclasses.replace(c,runtime=dataclasses.replace(c.runtime,cadence_seconds=10)),
                        dataclasses.replace(c,telemetry=dataclasses.replace(c.telemetry,window_seconds=30))]:
            with self.assertRaises(ConfigError): validate_model_config(a,altered)

    def test_prediction_is_not_clipped(self):
        p=predictor_for(config())
        high=[[10,10]]*30;low=[[-10,-10]]*30
        self.assertGreater(p.predict(high).value,1)
        self.assertLess(p.predict(low).value,0)

    def test_long_incomplete_period_restarts_history(self):
        h=FeatureHistory(4,max_held_steps=2)
        h.append([1,2],True);h.append([9,9],False);h.append([8,8],False)
        self.assertEqual(h.append([7,7],False),'incomplete_history_expired')
        self.assertFalse(h.ready);self.assertEqual(len(h.rows),0)
        self.assertEqual(h.append([6,6],False),'waiting_first_complete')
        h.append([3,4],True);self.assertEqual(list(h.rows),[(3,4)])


class ManifestAndHealthTests(unittest.TestCase):
    def test_manifests_self_contained_and_target_scoped(self):
        with tempfile.TemporaryDirectory() as td:
            for dry in (True,False):
                with self.subTest(dry=dry):
                    p=Path(td)/'install.yaml';render_manifests(config(dry_run=dry),'papa-controller:0.1.0',p)
                    docs=list(yaml.safe_load_all(p.read_text()))
                    role=next(d for d in docs if d['kind']=='Role')
                    scale=[r for r in role['rules'] if 'deployments/scale' in r['resources']]
                    self.assertEqual(bool(scale),not dry)
                    if scale: self.assertEqual(scale[0]['resourceNames'],['target-service-v1'])
                    cm=next(d for d in docs if d['kind']=='ConfigMap')
                    embedded=yaml.safe_load(cm['data']['config.yaml'])
                    self.assertEqual(embedded['runtime']['dry_run'],dry)
                    self.assertEqual(embedded['kubernetes']['auth'],'incluster')
                    self.assertIn('model.json',cm['data'])
                    dep=next(d for d in docs if d['kind']=='Deployment')
                    self.assertEqual(dep['spec']['replicas'],1)
                    self.assertEqual(dep['spec']['strategy']['type'],'Recreate')

    def test_health_liveness_independent_of_prediction_warmup(self):
        now=[0.];h=HealthState(60,lambda:now[0]);h.update('warming_up','history_not_ready')
        self.assertTrue(h.snapshot()['live']);self.assertFalse(h.snapshot()['ready'])
        h.update('ready','at_replica_bound');self.assertTrue(h.snapshot()['ready'])
        now[0]=61;self.assertFalse(h.snapshot()['live'])

    def test_health_http_and_atomic_status(self):
        import urllib.request
        import urllib.error
        h=HealthState(60);s=HealthServer('127.0.0.1',0,h);s.start()
        try:
            base=f'http://127.0.0.1:{s.server.server_port}'
            with urllib.request.urlopen(base+'/healthz') as r: self.assertEqual(r.status,200)
            with self.assertRaises(urllib.error.HTTPError) as cm: urllib.request.urlopen(base+'/readyz')
            cm.exception.close()
            h.update('ready','ready')
            with urllib.request.urlopen(base+'/readyz') as r: self.assertEqual(r.status,200)
        finally: s.close()
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'status.json';atomic_status(p,{'state':'ready'});atomic_status(p,{'state':'stopped'})
            self.assertEqual(json.loads(p.read_text()),{'state':'stopped'})
            self.assertEqual(len(list(Path(td).iterdir())),1)

    def test_cpu_quantity_and_selector_expressions(self):
        for text,expected in [('300m',.3),('100000000n',.1),('100000u',.1),('2',2),('3e-1',.3)]:
            self.assertEqual(cpu_quantity(text),expected)
        for text in ('NaN','-3m','garbage','1e400'):
            with self.assertRaises(Exception): cpu_quantity(text)
        s=selector_string({'matchLabels':{'app':'reviews'},'matchExpressions':[{'key':'version','operator':'In','values':['v1','v2']},{'key':'skip','operator':'DoesNotExist'}]})
        self.assertEqual(s,'app=reviews,version in (v1,v2),!skip')


if __name__=='__main__': unittest.main()
