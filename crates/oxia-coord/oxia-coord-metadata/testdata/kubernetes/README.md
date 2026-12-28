# The provider beside a Go coordinator, in a real cluster

The unit tests run the provider against a fake API server. What it can't show is that a Go coordinator and
the provider take the same Lease in turn, and read each other's documents. This does, in a cluster of
[kind](https://kind.sigs.k8s.io) with the name `oxia`, and with the image that `just docker` builds, which has
both `oxia` and a shell:

```bash
just docker && kind load docker-image oxia:latest --name oxia
k="kubectl --context kind-oxia -n oxia-coordinator"
$k create namespace oxia-coordinator
$k apply -f coordinators.yaml   # the pods `go`, `rust` and `server`, which only sleep, but for the server

# Go's coordinator, in the pod `go`
$k exec go -- oxia coordinator --metadata=configmap --k8s-namespace=oxia-coordinator

# The provider, in the pod `rust`: it leads, adds the namespace `from-rust` to the configuration, and
# stores the status every second. The image has no glibc, so copy that of the build along with the binary
cargo build -p oxia-coord-metadata --example kubernetes_provider
$k exec rust -- /work/kubernetes_provider rust oxia-coordinator
```

Then stop the one that leads, and see the other take over, with the documents that it left:

| The one that leads | The other leads after |
|---|---|
| gets a SIGTERM, and gives the Lease up | 4.4 s at most |
| gets a SIGKILL, or a SIGSTOP | 15 s to 24 s: the Lease lasts 15 s from when the other saw it renewed, and it looks every 2 s to 4.4 s |
| may no longer update the Lease, by the Role | the same, and it says itself that it lost after 12 s |
