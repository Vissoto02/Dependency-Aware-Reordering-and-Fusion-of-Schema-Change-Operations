"""Check the public CLI with an audit-owned output root and database."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4
from pymongo import MongoClient
from scripts import run_benchmarks as cli
from benchmarks import workload_generator as g, runner as r

root=Path(__file__).resolve().parent
with MongoClient() as client, TemporaryDirectory(dir=root) as temp:
    db=client["a34_"+uuid4().hex]
    assert db.name not in client.list_database_names()
    out=Path(temp)/"results"/"phase_3_4b_runs"/"repeat"
    out.mkdir(parents=True)
    (out/"raw_observations.json").write_text("owned sentinel")
    empty=g.build_smoke_boundary_specs()[0]
    original=r.BenchmarkRunner._execute_single_boundary_run
    def inject(self,db,config,ops,schema,rep):
        return original(self,db,config,[],schema,rep)
    try:
        with patch.object(cli,"ROOT",Path(temp)),patch.object(cli,"build_smoke_workload_specs",return_value=g.build_smoke_workload_specs()[:1]),patch.object(cli,"build_smoke_boundary_specs",return_value=(empty,)),patch.object(r.BenchmarkRunner,"_execute_single_boundary_run",inject),redirect_stdout(StringIO()) as log:
            code=cli.main(["--database",db.name,"--experiment-id","repeat","--warmups","0","--repetitions","1","--skip-explain"])
        boundary=json.loads((out/"boundary_observations.json").read_text())
        assert code==0 and all(row["status"]=="succeeded" for row in boundary)
        assert len(json.loads((out/"raw_observations.json").read_text()))==7
        print("implicit output overwritten; two expected preflight failures reported success; CLI",code,log.getvalue().splitlines()[-1])
    finally:
        client.drop_database(db.name)
        assert db.name not in client.list_database_names()
