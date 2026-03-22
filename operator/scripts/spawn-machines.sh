#!/usr/bin/env bash

# Use: ./spawn-machines.sh [COUNT] [NAMESPACE]

set -euo pipefail

# -----------------------------
# Config
# -----------------------------
COUNT="${1:-1}"   # número de objetos (default: 1)
NAMESPACE="${2:-default}"

BASE_NAME="b8ed5b99-63a7-44a1-a3b4-90b8e1655db6"

# -----------------------------
# Create CRs
# -----------------------------
for i in $(seq 1 "$COUNT"); do
  # formato 4 cifras (0001, 0002, ...)
  SUFFIX=$(printf "%04d" "$i")

  NAME="${BASE_NAME}-${SUFFIX}"
  TAG="test-machine-${SUFFIX}"

  echo "Creating Machine: $NAME"

  cat <<EOF | kubectl apply -n "$NAMESPACE" -f -
apiVersion: operators.operator.antonio.cloud/v1alpha1
kind: Machine
metadata:
  labels:
    app.kubernetes.io/name: operator
  name: ${NAME}
spec:
  enabled: true
  powerLevel: 15
  tag: "${TAG}"
EOF

done

echo "Created $COUNT Machine resources."