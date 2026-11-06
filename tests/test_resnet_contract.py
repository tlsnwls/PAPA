import dataclasses
from pathlib import Path
import unittest

from papa.cli import doctor_warnings, predictor_for
from papa.config import load_config
from papa.domain.deployment import PodIdentity

ROOT = Path(__file__).resolve().parents[1]


class ResNetModelContractTests(unittest.TestCase):
    def test_h60_artifact_matches_runtime_contract(self):
        config = load_config(ROOT / "configs/resnet-papa-local.yaml")
        artifact = predictor_for(config).artifact
        self.assertEqual(artifact.history_steps, 3)
        self.assertEqual(artifact.cadence_seconds, 20)
        self.assertEqual(artifact.horizon_seconds, 60)
        self.assertEqual(artifact.ema_half_life_seconds, 40)
        self.assertEqual(artifact.metric_window_seconds, 60)
        self.assertEqual(len(artifact.coefficients), 6)

    def test_three_policy_configs_share_target_and_experiment_contract(self):
        config_files = {
            "papa": "resnet-papa-local.yaml",
            "psi_reactive": "resnet-psi_reactive-local.yaml",
            "cpu_matched": "resnet-cpu-reactive-local.yaml",
        }
        configs = {
            name: load_config(ROOT / "configs" / filename)
            for name, filename in config_files.items()
        }
        for config in configs.values():
            self.assertEqual(
                (config.target.namespace, config.target.deployment, config.target.container),
                ("resnet-app", "resnet-inference", "inference"),
            )
            self.assertEqual(config.telemetry.mode, "matched-experiment")
            self.assertEqual(config.required_signals, frozenset({"cpu", "psi", "throttle"}))
            self.assertEqual(config.runtime.warmup_seconds, 120)
        self.assertEqual(configs["papa"].policy.pressure_threshold, 0.24)
        self.assertEqual(configs["psi_reactive"].policy.pressure_threshold, 0.24)
        self.assertEqual(configs["cpu_matched"].policy.cpu_target_utilization, 0.80)
        self.assertIsNotNone(predictor_for(configs["papa"]))
        self.assertIsNone(predictor_for(configs["psi_reactive"]))
        self.assertIsNone(predictor_for(configs["cpu_matched"]))

    def test_resnet_model_does_not_emit_transfer_warning(self):
        config = load_config(ROOT / "configs/resnet-papa-local.yaml")
        pod = PodIdentity("resnet-inference-pod", "uid-1", "container-1", True, 0.3, 0.3)
        self.assertFalse(any("another target" in warning
                             for warning in doctor_warnings(config, (pod,))))

    def test_pressure_model_keeps_transfer_warning_for_other_target(self):
        config = load_config(ROOT / "configs/pressure-service-papa.yaml")
        config = dataclasses.replace(
            config, target=dataclasses.replace(config.target, deployment="other-service")
        )
        pod = PodIdentity("other-service-pod", "uid-1", "container-1", True, 0.3, 0.3)
        self.assertTrue(any("another target" in warning
                            for warning in doctor_warnings(config, (pod,))))

    def test_model_output_crosses_configured_pressure_threshold(self):
        config = load_config(ROOT / "configs/resnet-papa-local.yaml")
        predictor = predictor_for(config)
        low = predictor.predict([[0.1, 0.3]] * 3)
        high = predictor.predict([[0.4, 0.6]] * 3)
        self.assertEqual(low.horizon_seconds, 60)
        self.assertLess(low.value, config.policy.pressure_threshold)
        self.assertGreaterEqual(high.value, config.policy.pressure_threshold)


if __name__ == "__main__":
    unittest.main()
