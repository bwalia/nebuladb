# The hosted demo

This runs the demo at <https://policy-demo.nebuladb.net> for customers. It is separate from the
showcase and production: its own namespace, its own small NebulaDB, only the sample policies.

Differences from the Docker Compose version: answers come from a larger model on the RustLLM server on the LAN, the
page asks for a username and password, and nginx limits how much all visitors can use at once.

**Set or change the password** (user `demo`). The password is kept only in the cluster:

```bash
PASS=$(openssl rand -hex 8)
kubectl create namespace policy-demo --dry-run=client -o yaml | kubectl apply -f -
kubectl -n policy-demo create secret generic demo-login --dry-run=client -o yaml \
  --from-literal=password="$PASS" \
  --from-literal=htpasswd="demo:$(openssl passwd -apr1 "$PASS")" | kubectl apply -f -
kubectl -n policy-demo rollout restart deploy/policy-demo   # only if it is already running
```

**Read it back**

```bash
kubectl -n policy-demo get secret demo-login -o jsonpath='{.data.password}' | base64 -d; echo
```

**Deploy or update**, from the folder above this one:

```bash
kubectl apply -k .
kubectl -n policy-demo rollout status deploy/policy-demo
```

A new policy file must also be listed in `kustomization.yaml`.

**Public address:** run the `Register edge vhost` workflow with `policydemo`.

**Take it offline**

```bash
kubectl -n policy-demo scale deploy/policy-demo --replicas=0
```
