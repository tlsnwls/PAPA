import dataclasses
import math
import unittest

from helpers import config, inventory, observation, pressure
from papa.actuators.dry_run import DryRunActuator
from papa.controller.dwell import DownscaleDwell
from papa.controller.engine import ControllerEngine
from papa.controller.guards import DecisionGuards
from papa.controller.scheduler import FixedCadenceScheduler, Tick
from papa.domain.decision import ActuationResult, PolicySignal
from papa.domain.prediction import Prediction
from papa.domain.telemetry import PodSignals
from papa.errors import ActuationError, ObservationError
from papa.history.buffer import FeatureHistory
from papa.policies.cpu_matched import CpuMatchedPolicy
from papa.policies.papa import PapaPolicy
from papa.policies.psi_reactive import PsiReactivePolicy
from papa.pressure.ema import PodEMA
from papa.pressure.estimator import PressureEstimator
from papa.telemetry.continuity import TelemetryContinuity


class PressureTests(unittest.TestCase):
    def test_half_life_and_initialization(self):
        e = PodEMA(20, 40)
        self.assertEqual(e.update("pod", 1), 1)
        e.update("pod", 0)
        self.assertAlmostEqual(e.update("pod", 0), .5)

    def test_population_max_and_unweighted_throttle(self):
        obs = observation()
        obs.signals[obs.inventory.pods[0].name] = PodSignals(.15, .2, .1)
        obs.signals[obs.inventory.pods[1].name] = PodSignals(.3, .8, .9)
        state = PressureEstimator().update(obs)
        self.assertEqual(state.psi_ema_max_hl40, .8)
        self.assertEqual(state.throttle_mean, .5)

    def test_notready_container_remains_observable(self):
        state = PressureEstimator().update(observation(inventory(ready=0)))
        self.assertTrue(state.telemetry_complete)
        self.assertEqual(len(state.observable_pods), 2)

    def test_restart_identity_does_not_inherit_old_ema(self):
        e = PressureEstimator()
        inv = inventory(1)
        e.update(observation(inv, psi=1))
        inv = dataclasses.replace(inv, pods=(dataclasses.replace(inv.pods[0], container_id="container2"),))
        self.assertEqual(e.update(observation(inv, psi=0)).psi_ema_max_hl40, 0)
        self.assertEqual(len(e.ema.values), 1)

    def test_removed_pods_pruned(self):
        e = PressureEstimator()
        e.update(observation(inventory(2)))
        e.update(observation(inventory(1)))
        self.assertEqual(len(e.ema.values), 1)

    def test_required_signals_are_policy_specific(self):
        obs = observation(required=frozenset({"cpu"}), psi=None, throttle=None)
        s = PressureEstimator().update(obs)
        self.assertAlmostEqual(s.cpu_utilization_mean, .5)
        self.assertIsNone(s.psi_ema_max_hl40)

    def test_cpu_denominator_uses_each_pod_request(self):
        inv = inventory()
        inv = dataclasses.replace(inv, pods=(inv.pods[0], dataclasses.replace(inv.pods[1], cpu_request_cores=.6)))
        s = PressureEstimator().update(observation(inv, cpu=.3, required=frozenset({"cpu"})))
        self.assertAlmostEqual(s.cpu_utilization_mean, .75)

    def test_missing_cpu_request_fails_cpu_only(self):
        inv = inventory(1)
        inv = dataclasses.replace(inv, pods=(dataclasses.replace(inv.pods[0], cpu_request_cores=None),))
        with self.assertRaises(ObservationError):
            PressureEstimator().update(observation(inv, required=frozenset({"cpu"})))
        self.assertTrue(PressureEstimator().update(observation(inv)).telemetry_complete)

    def test_partial_population_is_identified(self):
        obs = observation()
        obs.signals.pop(obs.inventory.pods[1].name)
        state = PressureEstimator().update(obs)
        self.assertFalse(state.telemetry_complete)
        self.assertEqual(state.coverage, .5)

    def test_invalid_or_absent_metrics_fail(self):
        for psi in (math.nan, math.inf, -1, None):
            with self.subTest(psi=psi), self.assertRaises(ObservationError):
                PressureEstimator().update(observation(psi=psi))
        with self.assertRaises(ObservationError):
            PressureEstimator().update(observation(throttle=1.1))


class TelemetryContinuityTests(unittest.TestCase):
    def test_new_pod_settling_is_bounded_and_requires_an_observable_peer(self):
        continuity = TelemetryContinuity(60)
        base = observation(inventory(1))
        self.assertEqual(continuity.classify(base, 0).status, "complete")

        expanded = observation(inventory(2))
        expanded.signals.pop(expanded.inventory.pods[1].name)
        state = continuity.classify(expanded, 20)
        self.assertEqual(state.status, "new_pod_settling")
        self.assertFalse(state.hard_failure)
        self.assertEqual(state.new_pod_settling_pods, ("target-service-v1-p1",))
        self.assertEqual(continuity.classify(expanded, 79).status, "new_pod_settling")
        self.assertEqual(continuity.classify(expanded, 80).status, "new_pod_metric_timeout")

    def test_established_pod_loss_is_hard(self):
        continuity = TelemetryContinuity(60)
        complete = observation(inventory(2))
        continuity.classify(complete, 0)
        complete.signals.pop(complete.inventory.pods[1].name)
        state = continuity.classify(complete, 20)
        self.assertEqual(state.status, "established_pod_metric_loss")
        self.assertTrue(state.hard_failure)
        self.assertEqual(state.established_pod_metric_loss_pods, ("target-service-v1-p1",))

    def test_no_observable_new_population_is_hard(self):
        continuity = TelemetryContinuity(60)
        missing = observation(inventory(1))
        missing.signals.clear()
        state = continuity.classify(missing, 0)
        self.assertEqual(state.status, "no_observable_running_target")
        self.assertTrue(state.hard_failure)


class HistoryAndPolicyTests(unittest.TestCase):
    def test_partial_bootstrap_never_starts_history(self):
        h = FeatureHistory(2)
        self.assertEqual(h.append([.1,.2], False), "waiting_first_complete")
        self.assertEqual(len(h.rows), 0)

    def test_hold_last_complete_and_time_major_order(self):
        h = FeatureHistory(3)
        h.append([1, 2], True)
        h.append([9, 9], False)
        h.append([3, 4], True)
        self.assertEqual(list(h.rows), [(1,2),(1,2),(3,4)])
        self.assertTrue(h.ready)
        h.clear()
        self.assertIsNone(h.last_complete)

    def test_threshold_equality_is_up(self):
        for p, s in [(PapaPolicy(.2), pressure(psi=.1)), (PsiReactivePolicy(.2), pressure(psi=.2)),
                     (CpuMatchedPolicy(.8), pressure(cpu=.8))]:
            with self.subTest(policy=type(p).__name__):
                self.assertTrue(p.evaluate(s, Prediction(.2, 20)).up)

    def test_papa_downscale_uses_current_psi(self):
        p = PapaPolicy(.2)
        self.assertTrue(p.evaluate(pressure(psi=.1), Prediction(.9, 20)).down)
        self.assertFalse(p.evaluate(pressure(psi=.3), Prediction(0, 20)).down)
        self.assertFalse(p.evaluate(pressure()).up)


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.g = DecisionGuards(config().scaling)
        self.low = PolicySignal(False, True, .2)
        self.high = PolicySignal(True, False, .2)

    def decide(self, now, inv=None, state=None, signal=None, **kw):
        return self.g.decide(inv or inventory(), state or pressure(), signal or self.low, now, **kw)

    def test_exact_300_seconds_required(self):
        self.assertEqual(self.decide(0).action, "hold")
        self.assertEqual(self.decide(299.999).action, "hold")
        self.assertEqual(self.decide(300).action, "scale_down")
        self.assertIsNone(self.g.dwell.since)

    def test_notready_blocks_downscale_but_allows_up(self):
        self.assertEqual(self.decide(0, inventory(ready=0)).reason, "readiness_degraded")
        self.assertEqual(self.decide(20, inventory(ready=0), signal=self.high).action, "scale_up")

    def test_incomplete_or_transition_resets_dwell(self):
        for inv, state in [(inventory(), pressure(complete=False)), (inventory(3,current=2), pressure()),
                           (inventory(updated=1),pressure()), (inventory(generation=2),pressure()),
                           (inventory(settled=False),pressure())]:
            with self.subTest(inv=inv):
                self.decide(0)
                self.decide(280, inv, state)
                self.assertIsNone(self.g.dwell.since)
                self.assertEqual(self.decide(300).action, "hold")

    def test_bounds_and_steps(self):
        self.assertEqual(self.decide(0, inventory(1), signal=self.high).target_replicas, 2)
        self.assertEqual(self.decide(20, inventory(4), signal=self.high).action, "hold")
        self.assertEqual(self.decide(30, inventory(5), signal=self.high).reason, "replicas_outside_configured_bounds")
        self.decide(40,inventory(1)); self.assertEqual(self.decide(400,inventory(1)).action,"hold")

    def test_history_unavailable_blocks_all_papa_actuation(self):
        self.assertEqual(self.decide(0, signal=self.high, history_ready=False).reason, "history_not_ready")

    def test_disable_resets_dwell(self):
        self.decide(0)
        self.decide(300, enabled=False)
        self.assertIsNone(self.g.dwell.since)

    def test_at_max_preserves_legacy_current_psi_downscale(self):
        both = PolicySignal(True,True,.2)
        self.decide(0,inventory(4),signal=both)
        self.assertEqual(self.decide(300,inventory(4),signal=both).action,"scale_down")


class MutableTelemetry:
    def __init__(self, value): self.value = value
    def observe(self, epoch):
        if isinstance(self.value, Exception): raise self.value
        return self.value


class EngineTests(unittest.TestCase):
    def make(self, policy="psi_reactive"):
        self.now=0
        t=MutableTelemetry(observation(required=config(policy).required_signals))
        e=ControllerEngine(config(policy),t,DryRunActuator(),clock=lambda:self.now,wall_clock=lambda:1000+self.now)
        return e,t

    def tick(self,e,now):
        self.now=now
        return e.tick(Tick(int(now/20),now,1000+now,0,0))

    def test_observation_failure_breaks_dwell(self):
        e,t=self.make()
        for now in range(0,281,20): self.tick(e,now)
        t.value=ObservationError("injected failure")
        r=self.tick(e,300)
        self.assertEqual(r["reason"],"observation_error")
        self.assertIsNone(e.guards.dwell.since)
        t.value=observation(required=frozenset({"psi"}))
        self.assertEqual(self.tick(e,320)["decision"].action,"hold")

    def test_gap_resets_dwell(self):
        e,t=self.make()
        self.tick(e,0)
        r=self.tick(e,400)
        self.assertIn("history_reset",r)
        self.assertEqual(r["decision"].action,"hold")

    def test_actuation_failure_resets_dwell(self):
        e,t=self.make()
        class Fail:
            def scale(self,*a): raise ActuationError("injected")
        e.actuator=Fail()
        for now in range(0,301,20): r=self.tick(e,now)
        self.assertEqual(r["reason"],"actuation_error")
        self.assertIsNone(e.guards.dwell.since)

    def test_dry_run_does_not_mark_write_as_applied(self):
        e,t=self.make()
        t.value=observation(psi=.4,required=frozenset({"psi"}))
        r=self.tick(e,0)
        self.assertEqual(r["decision"].action,"scale_up")
        self.assertFalse(r["actuation"].applied)
        self.assertIsNone(e.pending_target)

    def test_stale_post_write_snapshot_does_not_trigger_second_write(self):
        e,t=self.make()
        t.value=observation(psi=.4,required=frozenset({"psi"}))
        class Applied:
            def scale(self,s,n): return ActuationResult(True,n,"applied")
        e.actuator=Applied()
        self.assertTrue(self.tick(e,0)["actuation"].applied)
        self.assertEqual(self.tick(e,20)["decision"].reason,"awaiting_previous_scale_visibility")

    def test_wall_clock_jump_resets_dwell(self):
        e,t=self.make()
        self.tick(e,0)
        self.now=20
        r=e.tick(Tick(1,20,8000,0,0))
        self.assertIn("history_reset",r)

    def test_external_replica_override_does_not_deadlock_pending_target(self):
        e,t=self.make()
        t.value=observation(psi=.4,required=frozenset({"psi"}))
        class Applied:
            def scale(self,s,n): return ActuationResult(True,n,"applied")
        e.actuator=Applied()
        self.tick(e,0)
        inv=dataclasses.replace(t.value.inventory,deployment=dataclasses.replace(t.value.inventory.deployment,resource_version='44'))
        t.value=dataclasses.replace(t.value,inventory=inv)
        self.assertEqual(self.tick(e,20)['decision'].reason,'external_replica_change')
        self.assertIsNone(e.pending_target)
        self.assertTrue(self.tick(e,40)['actuation'].applied)

    def test_slow_observation_holds(self):
        e,t=self.make()
        class Slow:
            def observe(inner,epoch):
                self.now=16
                return observation()
        e.telemetry=Slow()
        r=self.tick(e,0)
        self.assertFalse(r["sample_valid"])

    def test_tick_preserves_telemetry_retry_audit(self):
        e,t=self.make()
        t.value=dataclasses.replace(
            t.value,
            telemetry_attempts=2,
            telemetry_retry_used=True,
            telemetry_attempt_history=(
                {"attempt":1,"missing_metric_pods":("target-service-v1-p1",),
                 "failure_reasons":{"target-service-v1-p1":{"psi":{"reason":"stale_raw_metric"}}}},
                {"attempt":2,"missing_metric_pods":(),"failure_reasons":{}},
            ),
        )
        r=self.tick(e,0)
        self.assertTrue(r["sample_valid"])
        self.assertEqual(r["telemetry_attempts"],2)
        self.assertTrue(r["telemetry_retry_used"])
        self.assertEqual(r["telemetry_attempt_history"][0]["failure_reasons"]
                         ["target-service-v1-p1"]["psi"]["reason"],"stale_raw_metric")

    def test_new_pod_settling_holds_without_invalidating_sample(self):
        e,t=self.make()
        t.value=observation(inventory(1),required=config("psi_reactive").required_signals)
        self.tick(e,0)
        t.value=observation(inventory(2),required=config("psi_reactive").required_signals)
        t.value.signals.pop(t.value.inventory.pods[1].name)
        r=self.tick(e,20)
        self.assertTrue(r["sample_valid"])
        self.assertEqual(r["telemetry_continuity"].status,"new_pod_settling")
        self.assertEqual(r["decision"].reason,"telemetry_incomplete")

    def test_established_pod_loss_is_an_observation_error(self):
        e,t=self.make()
        self.tick(e,0)
        t.value.signals.pop(t.value.inventory.pods[1].name)
        r=self.tick(e,20)
        self.assertFalse(r["sample_valid"])
        self.assertEqual(r["telemetry_continuity"].status,"established_pod_metric_loss")
        self.assertEqual(r["reason"],"observation_error")


class SchedulerTests(unittest.TestCase):
    def test_overrun_skips_catchup_and_stop_interrupts(self):
        now=[0.0]
        class Stop:
            stopped=False
            def is_set(self): return self.stopped
            def wait(self,seconds): now[0]+=seconds; return self.stopped
        stop=Stop()
        ticks=FixedCadenceScheduler(20,lambda:now[0],lambda:1000+now[0]).ticks(stop)
        self.assertEqual(next(ticks).index,0)
        now[0]=75
        t=next(ticks)
        self.assertEqual((t.index,t.monotonic_time),(4,80))
        stop.stopped=True
        with self.assertRaises(StopIteration): next(ticks)


if __name__ == "__main__": unittest.main()
