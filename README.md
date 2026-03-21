# Remote NATS agent

## Getting Started

```bash
# Prepare the cluster
make create-cluster
make install-infra
kubectl apply -f infra/nats-route.yaml
make test-nats

# Run the operator
cd operator
make install
make run

# Create a new Machine CR in the cluster
kubectl apply -f config/samples/operators_v1alpha1_machine.yaml

# Run the remote service
cd ../machinelet
make run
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
