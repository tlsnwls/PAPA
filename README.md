# PAPA: Pressure-Aware Pod Autoscaling

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25741655.svg)](https://doi.org/10.5281/zenodo.25741655)

PAPA uses Linux Pressure Stall Information (PSI) to decide when to scale a Kubernetes service. CPU PSI measures the fraction of time that tasks spend waiting for CPU time. The controller smooths each replica's pressure measurements separately and uses the highest smoothed value as the service pressure.

PAPA-Reactive adds a replica when observed pressure reaches the threshold and the scaling rules permit an increase. PAPA-Proactive applies the same threshold to a forecast, so it can request a replica before the observed pressure reaches that level. Both strategies use observed pressure for scale-in. CPU throttling is an additional input to the forecast.

## Try the controller

From the repository root, install the controller with Python 3.11 or later. The controller loads the fitted models from JSON files. Training dependencies are separate.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install .
config=configs/resnet-papa-local.yaml
papa-controller validate-config --config "$config"
```

The validation step checks the configuration and model locally. For a live dry run, deploy [ResNet-app](https://github.com/tlsnwls/PAPA-Benchmarks) and configure the following fields in the YAML file.

| Field | What to check |
|---|---|
| `target.namespace`, `target.deployment`, `target.container` | Select the inference container in the intended Deployment. |
| `kubernetes.kubeconfig` | Use a kubeconfig for the intended cluster when running outside Kubernetes. |
| `telemetry.prometheus_url` | Supply a reachable Prometheus endpoint with CPU pressure and throttling metrics for the target containers. |
| `runtime.dry_run` | Set to `true` while checking the setup. |

Run the following commands in the same shell. The first checks the cluster and telemetry. The second logs decisions for twelve controller cycles without changing the replica count.

```bash
papa-controller doctor --config "$config"
papa-controller dry-run --config "$config" --max-ticks 12
```

To enable scaling, first ensure that no other autoscaler controls the target. Set `runtime.dry_run` to `false`, repeat the permission checks, and start the controller. **This command sequence can change the replica count.**

```bash
papa-controller doctor --config "$config" && papa-controller run --config "$config"
```

## Policies in the study

| Paper name | Identifier | Signal for adding replicas |
|---|---|---|
| PAPA-Reactive | `psi_reactive` | Observed CPU pressure |
| PAPA-Proactive | `papa` | Predicted CPU pressure |
| CPU-Reactive | `cpu_matched` in the controller | Mean CPU utilization relative to CPU requests |
| CPU-HPA | `cpu_hpa` in the data | CPU utilization evaluated by the Kubernetes Horizontal Pod Autoscaler |

CPU-Reactive is a comparison policy that shares the controller's scaling rules with the two PAPA strategies. CPU-HPA runs independently. Both CPU baselines used an 80% utilization target.

## Prediction and scaling settings

The controller evaluated measurements every 20 seconds. It used a 60-second measurement window and an exponential moving average with a 40-second half-life for CPU pressure. The Ridge regression models used histories of pressure and throttling sampled at 20-second intervals.

| Application | Model in [models/](models/) | History | Forecast horizon | Main pressure threshold |
|---|---|---:|---:|---:|
| Pressure-service | `papa-ridge-h20.json` | 30 samples | 20 s | 0.20 |
| ResNet-app | `resnet-ridge-multireplica-h60.json` | 3 samples | 60 s | 0.24 |

The controller adjusted the target between one and four replicas, one replica per action, with a 300-second stabilization period for scale-in. The Pressure-service sensitivity analysis also used thresholds of 0.15 and 0.25.

## Reproducing the study

The [configuration examples](configs/) run the refactored controller. The Pressure-service example uses the 20-second model for compatibility. The original Pressure-service experiments selected policies through a separate experiment runner.

- [PAPA-Benchmarks](https://github.com/tlsnwls/PAPA-Benchmarks) provides the applications and Kubernetes manifests.
- [PAPA-datasets](https://github.com/tlsnwls/PAPA-datasets) provides measurements, offline prediction checks, workload schedules and recorded scaling decisions. The offline checks run without a cluster.

## License

The [MIT License](LICENSE) covers the original PAPA controller code, configuration examples, documentation and PAPA Ridge predictor files in this repository. Third-party components retain their own terms.