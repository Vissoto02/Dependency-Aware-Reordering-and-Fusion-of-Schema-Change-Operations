from pathlib import Path
import json
import sys
from collections import Counter

out = Path(__file__).resolve().parent
project = out.parent.parent / 'mongodb-optimizer'
sys.path.insert(0, str(project))
from benchmarks.workload_generator import verify_workload_bundle_consistency

with (out / 'bundles.jsonl').open('w') as stream:
    for path in sorted((project / 'results/phase_4_3_formal').rglob('*.bson')):
        workload = verify_workload_bundle_consistency(path)
        result = dict(id=workload.spec.workload_id, allocation=Counter(op.collection for op in workload.operations),
                      docs={k:len(v) for k,v in workload.copy_initial_docs_by_coll().items()},
                      script=workload.script_fingerprint, dataset=workload.dataset_fingerprint,
                      workload=workload.workload_fingerprint)
        print(json.dumps(result), file=stream, flush=True)

