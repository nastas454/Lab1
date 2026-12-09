kubectl scale deployment/web --replicas=5
kubectl rollout status deployment/web
kubectl get pods -l app=web -o wide

kubectl apply -f extras-d4/web-pdb.yaml

kubectl drain kind-worker2 --ignore-daemonsets --delete-emptydir-data

kubectl uncordon kind-worker2
kubectl wait --for=condition=available deployment/web --timeout=120s
kubectl get pods -l app=web

kubectl delete -f extras-d4/web-pdb.yaml
kubectl drain kind-worker2 --ignore-daemonsets --delete-emptydir-data
kubectl uncordon kind-worker2
