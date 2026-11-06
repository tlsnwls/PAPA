# PAPA Controller

PAPA is a Kubernetes autoscaling controller that forecasts CPU Pressure Stall
Information (PSI) with a Ridge predictor. It also supports PSI-Reactive and
CPU-Reactive policies for the same bounded scaling controller.

## Installation

Requires Python 3.11 or later.

```bash
python -m pip install .
```

## ResNet-app

| Policy | Configuration | Predictor |
| --- | --- | --- |
| PAPA | `configs/resnet-papa-local.yaml` | `models/resnet-ridge-multireplica-h60.json` |
| PSI-Reactive | `configs/resnet-psi_reactive-local.yaml` | None |
| CPU-Reactive | `configs/resnet-cpu-reactive-local.yaml` | None |

The PAPA configuration uses a 60-second prediction horizon. CPU-Reactive uses
the configuration identifier `cpu_matched`.

The examples assume that ResNet-app is already deployed. Set
`telemetry.prometheus_url` to a reachable Prometheus endpoint. For Kubernetes
authentication, set `kubernetes.kubeconfig` or use `KUBECONFIG`. If neither is
set, the controller uses `~/.kube/config`.

```bash
papa-controller validate-config --config configs/resnet-papa-local.yaml
papa-controller doctor --config configs/resnet-papa-local.yaml
papa-controller dry-run --config configs/resnet-papa-local.yaml --max-ticks 6
```

The examples default to `runtime.dry_run: true`. To enable scaling, set it to
`false`, rerun `doctor` to check permissions, and start the controller with
`papa-controller run --config configs/resnet-papa-local.yaml`.

## Pressure-service

`configs/pressure-service-papa.yaml` configures the refactored controller for
pressure-service with the 20-second predictor `models/papa-ridge-h20.json`.
It is a compatibility example and defaults to dry-run mode.

In the original pressure-service evaluation, a shared experiment controller
selected PAPA, PSI-Reactive, or CPU-Reactive through a command-line option.
CPU-HPA ran separately as a native Kubernetes HPA. This repository contains
the refactored controller and example configurations; the benchmark
applications and original experiment runner are separate.

## Related repositories

- [PAPA-Benchmarks](https://github.com/tlsnwls/PAPA-Benchmarks) (private):
  Source code and Kubernetes deployment manifests for ResNet-app and
  pressure-service, the two applications used to evaluate PAPA.
- [PAPA-datasets](https://github.com/tlsnwls/PAPA-datasets) (public):
  CPU PSI, resource usage, and service performance measurements from the
  single-node contention, fixed-replica, and closed-loop experiments.
  Each dataset includes documentation for its files and columns.