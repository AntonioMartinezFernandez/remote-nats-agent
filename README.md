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

# Spawn multiple machines
./scripts/spawn-machines.sh 100 default

# Run the remote agents (machinelets)
make machinelet NUM_MACHINES=100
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

### Adding mTLS authentication to the NATS server and the machinelets

1. Install cert-manager

```bash
helm repo add jetstack https://charts.jetstack.io
helm repo update

helm install cert-manager jetstack/cert-manager \
  --namespace cert-manager \
  --create-namespace \
  --set crds.enabled=true

kubectl get pods -n cert-manager
```

2. Build the PKI (CA + Issuer)

```bash
kubectl apply -f infra/nats-pki.yaml
```

3. Create NATS server certificate

```bash
kubectl apply -f infra/nats-server-cert.yaml

kubectl get secret nats-server-tls -n poc
kubectl get secret nats-ca-secret -n poc
```

4. Update the NATS server configuration to use TLS and require client authentication

```bash
helm upgrade nats nats/nats -n poc -f infra/nats-with-tls-values.yaml
```

5. Update Traefik configuration to route TLS traffic to the NATS server

Why passthrough?
With passthrough: true, Traefik never decrypts the connection. The full TLS handshake — including client certificate exchange — happens end-to-end between the Go client and NATS. Without this, Traefik would terminate TLS and NATS would never see the client cert.

```bash
kubectl apply -f infra/nats-with-tls-route.yaml
```

6. Create a client certificate for the machinelet

```bash
kubectl apply -f infra/machinelet-tls-certificate.yaml

# EXTRACT CERTS AND KEY FROM THE GENERATED SECRET TO USE THEM IN THE MACHINELET CONFIGURATION

cd operator

# Client cert + key
kubectl get secret nats-client-b8ed5b99-63a7-44a1-a3b4-90b8e1655db6-0001-tls -n poc \
  -o jsonpath='{.data.tls\.crt}' | base64 -d > ./certs/client.crt

kubectl get secret nats-client-b8ed5b99-63a7-44a1-a3b4-90b8e1655db6-0001-tls -n poc \
  -o jsonpath='{.data.tls\.key}' | base64 -d > ./certs/client.key

# CA cert (to verify the server)
kubectl get secret nats-ca-secret -n poc \
  -o jsonpath='{.data.tls\.crt}' | base64 -d > ./certs/ca.crt
```

7. Verification

Confirm mTLS is being enforced by trying to connect without a client cert

```bash
# This should fail with a certificate required error
nats pub test "hello" --server nats://localhost:30422 --tlsca ./certs/ca.crt

# And succeed with the cert:
nats pub test "hello" \
  --server nats://localhost:30422 \
  --tlscert ./certs/client.crt \
  --tlskey ./certs/client.key \
  --tlsca ./certs/ca.crt

# Check NATS logs to confirm it's seeing and validating client certificates:
kubectl logs -n poc -l app.kubernetes.io/name=nats -f
```

8. Run the machinelet with TLS

```bash
go run cmd/tls-machinelet/main.go \
  --nats-url nats://localhost:30422 \
  --machine-name b8ed5b99-63a7-44a1-a3b4-90b8e1655db6-0001 \
  --client-cert ./certs/client.crt \
  --client-key ./certs/client.key \
  --ca-cert ./certs/ca.crt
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

```

```
