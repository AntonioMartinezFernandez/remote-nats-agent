.PHONY: create-cluster destroy-cluster
create-cluster:
	@echo "Creating cluster..."
	kind create cluster --config ./kind-cluster.yaml

destroy-cluster:
	@echo "Destroying cluster..."
	kind delete cluster --name remote-agents

.PHONY: install-infra test-nats
install-infra:
	@echo "Adding Helm repos..."
	helm repo add traefik https://traefik.github.io/charts || true
	helm repo add nats https://nats-io.github.io/k8s/helm/charts/ || true
	helm repo update

	@echo "Installing NATS..."
	helm upgrade --install nats nats/nats -n poc --create-namespace -f infra/nats-values.yaml

	@echo "Deploying NATS UI..."
	kubectl apply -f infra/nats-ui.yaml

	@echo "Installing Traefik..."
	helm upgrade --install traefik traefik/traefik -n traefik --create-namespace -f infra/traefik-values.yaml

	@echo "Done."
	@echo "NATS UI: http://localhost:30311"
	@echo "NATS via Traefik: nats://localhost:30422"

test-nats:
	@echo "Installing NATS CLI if needed..."
	brew list nats-io/nats-tools/nats >/dev/null 2>&1 || brew install nats-io/nats-tools/nats

	@echo "Subscribing (Ctrl+C to exit)..."
	nats sub test --server nats://localhost:30422 &

	sleep 2

	@echo "Publishing test message..."
	nats pub test --server nats://localhost:30422 "hello jetstream"