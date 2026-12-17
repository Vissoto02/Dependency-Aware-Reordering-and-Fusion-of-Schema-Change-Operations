from pathlib import Path
from tempfile import TemporaryDirectory
from bson import BSON
from benchmarks import workload_generator as g
with TemporaryDirectory(dir=Path(__file__).resolve().parent) as temp:
    workload=g.generate_benchmark_workload(g.build_smoke_workload_specs()[1])
    path,_=g.save_workload_bson_bundle(workload,temp)
    raw=BSON(path.read_bytes()).decode()
    key="dependency_density_definition"
    original=raw["actual_metrics"][key]
    raw["actual_metrics"][key]="edges divided by document count"
    path.write_bytes(BSON.encode(raw))
    try:
        loaded=g.load_workload_bson_bundle(path)
    except ValueError as exc:
        print("rejected changed denominator label",exc)
    else:
        print("loaded changed denominator label",original,"=>",loaded.actual_metrics.dependency_density_definition,"same fingerprint",loaded.workload_fingerprint==workload.workload_fingerprint)
