import subprocess
import time
import urllib.request
import json

print("Starting loadgen: python tools/loadgen.py --rps 100 --duration 15")
proc = subprocess.Popen(
    ["python", "tools/loadgen.py", "--rps", "100", "--duration", "15"],
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)

samples = []
for i in range(5):
    time.sleep(3)
    try:
        raw = urllib.request.urlopen("http://localhost:9000/api/metrics/summary", timeout=2).read().decode()
        data = json.loads(raw)
        samples.append(data)
        rps = data.get("rps")
        p95 = data.get("p95")
        err = data.get("error_rate")
        cpu = data.get("cpu_percent")
        nodes = data.get("healthy_nodes")
        print(f"Sample {i+1} at t={(i+1)*3}s -> rps={rps}, p95={p95}ms, error_rate={err}, cpu={cpu}%, healthy={nodes}")
    except Exception as e:
        print(f"Sample {i+1} error: {e}")

stdout, stderr = proc.communicate()
print("\nLoadgen output:")
print(stdout)
if stderr:
    print("Loadgen stderr:", stderr)
