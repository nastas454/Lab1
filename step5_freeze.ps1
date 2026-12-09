[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
function Q($sql)  { kubectl exec db-0 -- psql -U postgres dispensary_db -c $sql }
function Qv($sql) { kubectl exec db-0 -- psql -U postgres dispensary_db -t -A -c $sql }

$L = 15

$pods = @(kubectl get pods -l app=worker -o name | ForEach-Object { $_ -replace 'pod/','' })
if ($pods.Count -ne 2) { Write-Host "Need exactly 2 worker pods, found: $($pods.Count)"; exit 1 }
$pod   = $pods[0]
$other = $pods[1]

$node = (kubectl get pod $pod -o jsonpath='{.spec.nodeName}').Trim()
$cid  = ("$(docker exec $node crictl ps --label io.kubernetes.pod.name=$pod --name worker -q)" -split "\s+")[0]
$hpid = ("$(docker exec $node crictl inspect --output go-template --template '{{.info.pid}}' $cid)").Trim()
if (-not $hpid) { Write-Host "Could not find the host PID of the worker (node=$node, container=$cid)"; exit 1 }
Write-Host "Freezing: $pod | node: $node | container: $cid | host PID: $hpid"
Write-Host "Keeps working: $other"

Q "TRUNCATE tasks, task_results RESTART IDENTITY CASCADE;"
python load_test.py --tasks --rate 100 --count 100

$id = $null
for ($try = 1; $try -le 10 -and -not $id; $try++) {
    docker exec $node kill -STOP $hpid
    Start-Sleep -Milliseconds 500
    $id = Qv "SELECT id FROM tasks WHERE worker_id='$pod' AND status='running' LIMIT 1"
    if ($id) { $id = ("$id").Trim() }
    if (-not $id) {
        docker exec $node kill -CONT $hpid
        Start-Sleep -Milliseconds 300
    }
}
if (-not $id) {
    Write-Host "Could not freeze the worker while it processed a task (queue is probably already empty)."
    exit 1
}
$t0 = Get-Date

Write-Host "=== State of the worker process (expected: T = stopped) ==="
docker exec $node sh -c "grep State /proc/$hpid/status"

Write-Host "=== BEFORE: task $($id) at the moment of the freeze ==="
Q "SELECT id, status, worker_id, attempts, token, lease_until, now() FROM tasks WHERE id=$id;"

Start-Sleep -Seconds (2 * $L)

Write-Host "=== DURING the freeze (after 2*L s), worker not resumed yet ==="
Q "SELECT id, status, worker_id, attempts, token, lease_until, now() FROM tasks WHERE id=$id;"

docker exec $node kill -CONT $hpid
Write-Host "Worker resumed at $(Get-Date) (freeze lasted $([int]((Get-Date) - $t0).TotalSeconds) s)"

$deadline = (Get-Date).AddSeconds(120)
while ([int](Qv "SELECT count(*) FROM tasks WHERE status NOT IN ('done','failed')") -gt 0 -and (Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 1
}

Write-Host "=== AFTER: task $($id) ==="
Q "SELECT id, status, worker_id, attempts, token FROM tasks WHERE id=$id;"
Q "SELECT count(*) AS rows_in_task_results FROM task_results WHERE task_id=$id;"
Q "SELECT status, count(*) FROM tasks GROUP BY status;"

Write-Host "=== Log of the frozen worker ($pod): zero updated rows ==="
kubectl logs $pod | Select-String "task=$id .*rows=0"
Write-Host "=== Log of worker $other : task returned to the queue ==="
kubectl logs $other | Select-String "task=$id .*-> (queued|failed)"