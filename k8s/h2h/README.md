# Head-to-head manifests

`llmd.yaml` is rendered from the released `llm-d-router-standalone` Helm chart;
it is checked in so `kubectl apply -k k8s/h2h` needs neither Helm nor the
upstream source checkouts. To regenerate it with the same chart and values:

```bash
helm template llmd \
  oci://ghcr.io/llm-d/charts/llm-d-router-standalone \
  --version v1.0.0 \
  --namespace h2h \
  -f k8s/h2h/llmd-values.yaml \
  > k8s/h2h/llmd.yaml
```

The standalone chart watches the sim Pods directly
(`router.inferencePool.create=false`). It deploys one EPP with an Envoy sidecar
and does not require Gateway API, Istio, an InferencePool CRD, or a Gateway
implementation. Envoy fails closed so a benchmark cannot silently bypass EPP.

Run the complete harness with `REPEATS=3 ./scripts/h2h.sh`. See
`docs/notes/benchmark-log.md` for the method and measured results.
