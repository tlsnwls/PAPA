"""Exact target-container PromQL with raw-counter freshness and uniqueness gates."""

import json
import math
import re
import ssl
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode

from papa.domain.telemetry import PodSignals
from papa.errors import ObservationError
from papa.telemetry.http import JsonTransport


COUNTERS = {
    "cpu": ("container_cpu_usage_seconds_total",),
    "psi": ("container_pressure_cpu_waiting_seconds_total",),
    "throttle": ("container_cpu_cfs_throttled_periods_total", "container_cpu_cfs_periods_total"),
}


class PrometheusTelemetry:
    def __init__(self, config, target):
        self.config, self.target = config, target

    def _selector(self, pods):
        if not pods:
            raise ObservationError("cannot query an empty Pod population")
        # Kubernetes Pod names have no regex characters except dots and hyphens.
        regex = "(" + "|".join(re.escape(p.name) for p in pods) + ")"
        labels = {"namespace": self.target.namespace, "container": self.target.container,
                  **self.config.metric_labels}
        selector = ",".join(f"{k}={json.dumps(v)}" for k, v in sorted(labels.items()))
        selector += f",pod=~{json.dumps(regex)}"
        return selector

    def queries(self, pods, signals):
        selector = self._selector(pods)
        queries = {}
        for signal in sorted(signals):
            metrics = [name + "{" + selector + "}" for name in COUNTERS[signal]]
            rates = [f"rate({metric}[{self.config.window_seconds}s])" for metric in metrics]
            if signal == "psi":
                expr = f"avg by (pod) ({rates[0]})"
            elif signal == "cpu":
                expr = f"sum by (pod) ({rates[0]})"
            else:
                expr = f"sum by (pod) ({rates[0]}) / sum by (pod) ({rates[1]})"
            for metric in metrics:
                # timestamp(rate(...)) would be evaluation time, not raw sample freshness.
                expr = f"({expr}) and on (pod) ((time() - min by (pod) (timestamp({metric}))) <= {self.config.max_sample_age_seconds:g})"
                # Duplicate scrapes/container IDs must not silently double CPU or rates.
                expr = f"({expr}) and on (pod) (count by (pod) ({metric}) == 1)"
            queries[signal] = expr
        return queries

    def diagnostic_queries(self, pods, signals):
        """Describe raw-counter gates only after a signal query returns no Pod row."""
        selector = self._selector(pods)
        queries = {}
        metrics = sorted({metric for signal in signals for metric in COUNTERS[signal]})
        for name in metrics:
            metric = f"{name}{{{selector}}}"
            queries[(name, "series_count")] = f"count by (pod) ({metric})"
            queries[(name, "sample_age_seconds")] = (
                f"time() - min by (pod) (timestamp({metric}))"
            )
            queries[(name, "window_sample_count")] = (
                f"min by (pod) (count_over_time({metric}[{self.config.window_seconds}s]))"
            )
        return queries

    def _query(self, query, epoch):
        context = ssl.create_default_context(cafile=self.config.ca_file)
        reader = Path(self.config.bearer_token_file).read_text if self.config.bearer_token_file else None
        transport = JsonTransport(self.config.prometheus_url, self.config.timeout_seconds, context, reader)
        params = urlencode({"query": query, "time": f"{epoch:.6f}", "timeout": f"{self.config.timeout_seconds:g}s"})
        payload = transport.request("GET", "/api/v1/query?" + params)
        if payload.get("status") != "success" or payload.get("warnings") or payload.get("infos"):
            raise ObservationError("Prometheus did not return a clean successful response")
        data = payload.get("data", {})
        if data.get("resultType") != "vector" or not isinstance(data.get("result"), list):
            raise ObservationError("Prometheus instant vector expected")
        result = {}
        for item in data["result"]:
            try:
                pod = item["metric"]["pod"]
                stamp, text = item["value"]
                value = float(text)
                stamp = float(stamp)
            except (KeyError, ValueError, TypeError):
                raise ObservationError("malformed Prometheus series") from None
            if pod in result:
                raise ObservationError(f"duplicate Prometheus series for {pod}")
            if not isinstance(pod, str) or not math.isfinite(stamp) or abs(stamp - epoch) > 1:
                raise ObservationError("Prometheus evaluation timestamp mismatch")
            if not math.isfinite(value) or value < 0:
                raise ObservationError(f"non-finite or negative metric for {pod}")
            result[pod] = value
        return result

    def _values(self, inventory, signals, epoch):
        queries = self.queries(inventory.pods, signals)
        with ThreadPoolExecutor(max_workers=len(queries)) as pool:
            futures = {s: pool.submit(self._query, q, epoch) for s, q in queries.items()}
            values = {s: f.result() for s, f in futures.items()}
        expected = {p.name for p in inventory.pods}
        if any(set(rows) - expected for rows in values.values()):
            raise ObservationError("Prometheus returned Pods outside the exact target population")
        return values

    def sample(self, inventory, signals, epoch):
        values = self._values(inventory, signals, epoch)
        return {p.name: PodSignals(values.get("cpu", {}).get(p.name), values.get("psi", {}).get(p.name),
                                  values.get("throttle", {}).get(p.name)) for p in inventory.pods}

    def _diagnose(self, inventory, signals, epoch, missing_by_pod):
        queries = self.diagnostic_queries(inventory.pods, signals)
        with ThreadPoolExecutor(max_workers=len(queries)) as pool:
            futures = {key: pool.submit(self._query, query, epoch) for key, query in queries.items()}
            diagnostics = {key: future.result() for key, future in futures.items()}

        result = {}
        for pod, missing_signals in missing_by_pod.items():
            pod_result = {}
            for signal in sorted(missing_signals):
                counters = {}
                reason = None
                for metric in COUNTERS[signal]:
                    count = diagnostics[(metric, "series_count")].get(pod)
                    age = diagnostics[(metric, "sample_age_seconds")].get(pod)
                    samples = diagnostics[(metric, "window_sample_count")].get(pod)
                    counters[metric] = {
                        "series_count": count,
                        "sample_age_seconds": age,
                        "window_sample_count": samples,
                    }
                    if reason is None:
                        if count is None or count == 0:
                            reason = "raw_metric_missing"
                        elif count != 1:
                            reason = "duplicate_raw_series"
                        elif age is None or age > self.config.max_sample_age_seconds:
                            reason = "stale_raw_metric"
                        elif samples is None or samples < 2:
                            reason = "insufficient_rate_samples"
                pod_result[signal] = {
                    "reason": reason or "rate_result_missing",
                    "counters": counters,
                }
            result[pod] = pod_result
        return result

    def sample_with_diagnostics(self, inventory, signals, epoch):
        sampled = self.sample(inventory, signals, epoch)
        fields = {"cpu": "cpu_cores", "psi": "cpu_psi", "throttle": "throttle_ratio"}
        missing_by_pod = {
            pod.name: tuple(
                signal for signal in signals
                if getattr(sampled[pod.name], fields[signal]) is None
            )
            for pod in inventory.pods
        }
        missing_by_pod = {pod: missing for pod, missing in missing_by_pod.items() if missing}
        reasons = self._diagnose(inventory, signals, epoch, missing_by_pod) if missing_by_pod else {}
        return sampled, reasons
