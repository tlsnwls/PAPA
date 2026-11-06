"""Replay measured aggregate states, not unavailable raw per-Pod metric histories."""

import csv
import dataclasses
import math
import unittest
from pathlib import Path

from helpers import ROOT, config, inventory
from papa.actuators.dry_run import DryRunActuator
from papa.cli import predictor_for
from papa.controller.engine import ControllerEngine
from papa.domain.pressure import PressureState


def replay(policy):
    c=config(policy)
    # The legacy shell calculated predictions even for reactive policies; replay it explicitly.
    predictor=predictor_for(config("papa"))
    e=ControllerEngine(c,None,DryRunActuator(),predictor,clock=lambda:0)
    with (ROOT/f"tests/fixtures/{policy}.csv").open() as stream:
        rows=list(csv.DictReader(stream))
    mismatches=[]; errors=[]; actions=0; predictions=0
    for row in rows:
        names=tuple(filter(None,row["observable_pods"].split(";")))
        state=PressureState(float(row["psi_ema_max_hl40"]),float(row["throttle_mean"]),float(row["cpu_mean"]),
                            names,tuple(filter(None,row["missing_metric_pods"].split(";"))),bool(int(row["telemetry_complete"])),float(row["telemetry_coverage"]))
        inv=inventory(int(row["desired"]),current=int(row["current"]),ready=int(row["ready"]),available=int(row["available"]))
        r=e.process_state(inv,state,float(row["epoch"]),bool(int(row["actuation_enabled"])))
        action="" if r["decision"].action=="hold" else r["decision"].action
        target="" if action=="" else str(r["decision"].target_replicas)
        checks={"action":(action,row["action"]),"target":(target,row["action_target"]),
                "up_signal":(int(r["signal"].up),int(row["up_signal"])),
                "down_signal":(int(r["signal"].down),int(row["down_signal"])),
                "history_source":(r["history_input_source"],row["history_input_source"]),
                "history_steps":(r["history_steps_available"],int(row["history_steps_available"]))}
        for key,(actual,expected) in checks.items():
            if actual!=expected: mismatches.append({"tick":int(row["tick"]),"field":key,"actual":actual,"expected":expected})
        if row["predicted_future_psi_h20"]:
            errors.append(abs(r["prediction"].value-float(row["predicted_future_psi_h20"])))
            predictions+=1
        actions+=bool(action)
    # CSV features AND outputs were rounded to nine fractional digits.
    a=predictor.artifact
    tolerance=5e-10*(1+sum(abs(w)/a.normalization_std[i%2] for i,w in enumerate(a.coefficients)))+1e-12
    return {"policy":policy,"rows":len(rows),"predictions":predictions,"actions":actions,
            "max_prediction_absolute_error":max(errors),"csv_rounding_error_bound":tolerance,
            "mismatches":mismatches}


class GoldenReplayTests(unittest.TestCase):
    def test_three_recorded_traces(self):
        for policy in ("papa","psi_reactive","cpu_matched"):
            with self.subTest(policy=policy):
                r=replay(policy)
                self.assertEqual(r["rows"],212)
                self.assertEqual(r["mismatches"],[])
                self.assertLessEqual(r["max_prediction_absolute_error"],r["csv_rounding_error_bound"])

    def test_artifact_random_windows_independent_dense_formula(self):
        import random
        p=predictor_for(config())
        a=p.artifact
        rng=random.Random(20260905)
        for _ in range(1000):
            rows=[[rng.uniform(0,2),rng.uniform(0,1)] for _ in range(a.history_steps)]
            # Algebraically fold normalization into coefficients, unlike serving code.
            weights=[w/a.normalization_std[i%2] for i,w in enumerate(a.coefficients)]
            bias=a.intercept-sum(w*a.normalization_mean[i%2] for i,w in enumerate(weights))
            reference=sum(w*v for w,v in zip(weights,[v for row in rows for v in row]))+bias
            self.assertAlmostEqual(p.predict(rows).value,reference,places=12)


if __name__=='__main__': unittest.main()
