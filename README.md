# Remote NATS agent

## Getting Started

```bash
# Prepare the cluster
make create-cluster
make install-infra
kubectl apply -f infra/nats-route.yaml
kubectl get svc -n traefik # PORT 4222:30422/TCP is the one used to connect to NATS through Traefik
make test-nats # Wait 30s to stabilize NATS and Traefik before running this command

# Run the operator
cd operator
make install
make run

# Create a new Machine CR in the cluster
kubectl apply -f config/samples/operators_v1alpha1_machine.yaml

# Run the remote service
make machinelet

# Update/Delete/Recreate the Machine CR to see how the operator and the machinelet react to those changes

# Spawn multiple machines
./scripts/spawn-machines.sh 100 default
```

### NATS UI

1. Access the UI via http://localhost:30311
2. Create a new connection with the host `nats:4222`

### Install infra manually (alternative to `make install-infra`)

```bash
# Install NATS and Traefik
helm repo add traefik https://traefik.github.io/charts
helm repo add nats https://nats-io.github.io/k8s/helm/charts/
helm repo update

helm install nats nats/nats -n poc --create-namespace -f infra/nats-values.yaml
kubectl apply -f infra/nats-ui.yaml # http://localhost:30311 -> Add connection using the host "nats:4222"
helm install traefik traefik/traefik -n traefik --create-namespace -f infra/traefik-values.yaml

kubectl apply -f infra/nats-route.yaml

# Test NATS through Traefik
brew install nats-io/nats-tools/nats
nats sub test --server nats://localhost:30422
nats pub test --server nats://localhost:30422 "hello jetstream"
```

## Pending work

- [ ] Avoid the processment of specs in the machinelet if the hash of the spec is the same as the previous one (we can store the last hash in memory in the machinelet, and update it every time we process a new spec)
- [ ] Create a `MachineReady` condition in the Machine CR to reflect the state of the machinelet (e.g., if the machinelet sends a heartbeat every 30s, we can set the condition to True if we receive a heartbeat in the last 60s, and False otherwise, starting with False in the first reconciliation loop)
- [ ] Implement mTLS authentication between the machinelet and the NATS server to improve the security of the communication (e.g., using cert-manager to generate and manage the certificates)
- [ ] Tests
- [ ] Observability

## Notes

All relevant code is tagged with `//! IMPORTANT`, so you can easily find it and understand the interesting parts of the implementation

Screenshot:
![Working Machinelet Transceiver](./assets/screenshot.png)
