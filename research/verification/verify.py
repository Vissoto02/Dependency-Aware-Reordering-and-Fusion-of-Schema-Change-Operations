"""Offline Phase 4.3 audit. Run with the project interpreter and -B."""
import csv, json, re, hashlib
from collections import Counter, defaultdict
from datetime import datetime
from itertools import combinations
from pathlib import Path
from statistics import median, mean, stdev, quantiles

out=Path(__file__).resolve().parent
proj=out.parent.parent/'mongodb-optimizer'
root=proj/'results/phase_4_3_formal'
def read(p): return json.loads(p.read_text(encoding='utf-8-sig'))
def lines(p): return [json.loads(x) for x in p.read_text(encoding='utf8').splitlines()]
def save(n,obj): (out/(n+'.json')).write_text(json.dumps(obj,indent=2),encoding='utf8')
def table(n,rows):
    with (out/(n+'.csv')).open('w',newline='',encoding='utf8') as f:
        wr=csv.DictWriter(f,fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
def stats(vals):
    q1,_,q3=quantiles(vals,method='inclusive')
    return dict(n=len(vals),median=median(vals),iqr=q3-q1,q25=q1,q75=q3,mean=mean(vals),stdev=stdev(vals),min=min(vals),max=max(vals))
def paired(a,b):
    delta=[x-y for x,y in zip(a,b,strict=True)]
    return dict(ratio_of_medians=median(a)/median(b),median_paired_speedup=median(x/y for x,y in zip(a,b)),
                diff_ms=median(delta),relative=median(d/x for d,x in zip(delta,a)))
def verify_exports(directory,stem,journal,key):
    rows=read(directory/(stem+'.json'))
    with (directory/(stem+'.csv')).open(newline='',encoding='utf-8-sig') as f:
        for r,c in zip(rows,csv.DictReader(f),strict=True):
            assert set(c)==set(r)
            for k,v in r.items():
                if isinstance(v,(list,dict)): assert json.loads(c[k])==v
                else: assert c[k]==('' if v is None else str(v)),(stem,k,c[k],v)
    events=lines(directory/(journal+'.jsonl'))
    latest={e['record'][key]:e['record'] for e in events}
    assert latest=={r[key]:r for r in rows} and len(latest)==len(rows)
    assert len([e for e in events if e['event'].endswith('recorded')])==len(rows)
    return rows

cfg='B1 B2 C1 C2 C3 C4 P1'.split()
metrics='planning_time_ms preflight_read_time_ms execution_time_ms end_to_end_time_ms'.split()
structkeys='logical_sco_count planned_client_call_count actual_client_api_call_count actual_wire_update_entry_count wire_update_command_attempts native_modifier_entry_count pipeline_update_entry_count aggregation_stage_count'.split()
spec=read(root/'formal_experiment_spec.json')
idx=read(root/'campaign_index.json')
pre=read(root/'formal_preliminary_analysis.json')
freeze=read(proj/'results/phase_4_1_pilots/phase3_freeze_provenance.json')
recon=read(root/'reconciliation_report.json')
log=lines(root/'campaign_execution_log.jsonl')
assert len(spec['workloads'])==len(idx)==41
frozen={**freeze['src_py_sha256'],**freeze['benchmarks_py_sha256']}
assert len(frozen)==20 and all(hashlib.sha256((proj/k).read_bytes()).hexdigest()==v.lower() for k,v in frozen.items())
ids=set()
pids=set()
desc=[]; structures=[]; seeds=[]; planners=[]; chronology=[]; matrix=[]; agg=[]; planagg=[]
counts=Counter(); checks=Counter(); differences=[]; envs=set()
groups=defaultdict(list)
maxerr=0
def compare(key,a,b,tol=0.000051):
    if abs(a-b)>tol: differences.append([key,a,b])
for w,ix in zip(spec['workloads'],idx,strict=True):
    wid=w['workload_id']; d=root/w['relative_output_dir']; s=w['spec']
    assert wid==ix['workload_id']==d.name.upper()
    m=read(next(d.glob('datasets/*.json'))); act=m['actual_metrics']; fp=m['fingerprints']
    assert s==m['spec'] and w['expected_actual_metrics']==act and all(w['expected_'+k]==v for k,v in fp.items())
    rm=read(d/'workload_manifests.json')[0]
    assert all(rm[k]==m[k] for k in ('spec','actual_metrics','fingerprints'))
    ctrl=wid.startswith('SF')
    seed=(4 if 'K1' in wid else 5) if ctrl else int(wid[-1])
    docs=10000 if wid.startswith('SB_10K') else 1000 if wid.startswith('SB_1K') else 3000
    colls=1 if ctrl or wid.startswith('SD_C1') else 5 if wid.startswith('SD_C5') else 3
    sco=(4 if 'K1' in wid else 6) if ctrl else 10 if 'SCO10' in wid else 50 if 'SCO50' in wid else 25
    assert (s['dataset_seed'],s['workload_seed'])==(5100+seed,(5100 if ctrl else 5200)+seed)
    assert (docs,colls,sco)==(s['requested_doc_count'],s['requested_collection_count'],s['requested_sco_count'])
    assert (s['requested_extra_payload_fields'],s['requested_payload_string_bytes'])==((8,256) if wid.startswith('SE') else (2,16 if ctrl else 24))
    assert act['actual_target_collection_count']==colls and act['actual_sco_count']==sco
    target=sum(n for k,n in act['actual_doc_counts_by_coll'].items() if k.startswith('coll_'))
    assert target==docs
    matrix.append(dict(id=wid,studies=[w['study'],*w['shared_with_studies']],target_documents=target,spec=s,actual=act,fingerprints=fp))
    group=wid if ctrl else wid.rsplit('_',1)[0]
    groups[group].append(wid)
    meta=read(d/'formal_run_meta.json'); env=read(d/'environment_metadata.json'); summary=read(d/'summary_report.json')
    assert meta['experiment_status']==ix['experiment_status']==summary['experiment_status']=='completed'
    assert w['ordering_seed']==env['runner_config']['ordering_seed']==meta['ordering_seed']
    assert env['experiment_id']==meta['experiment_id']=='p43_'+wid.lower()
    for name in ('src','benchmarks'):
        for k,v in env[name+'_sha256'].items(): assert frozen[name+'/'+k].lower()==v.lower()
    envs.add(tuple(env[k] for k in ('python_version','pymongo_version','mongodb_version','os_platform')))
    events=[e for e in log if e['workload_id']==wid and e['event']!='skipped_already_completed']
    assert len(events)==2 and events[0]['event']=='workload_started' and events[1]['event'].startswith('workload_finished')
    assert ix['runner_wall_s']==meta['runner_wall_s']==events[1]['runner_wall_s']
    chronology.append(dict(id=wid,log_start=events[0]['timestamp_utc'],log_finish=events[1]['timestamp_utc'],meta_start=meta['started_utc'],meta_finish=meta['finished_utc'],runner_s=ix['runner_wall_s'],recovered=meta.get('wall_time_derived_from_log_and_mtime',False)))
    rows=verify_exports(d,'raw_observations','observations_journal','run_id')
    pp=verify_exports(d,'p1_planner_observations','p1_journal','observation_id')
    explains=read(d/'explain_diagnostics.json')
    assert len(explains)==7 and {x['actual_config'] for x in explains}==set(cfg) and all(x['requested_config']==x['actual_config'] and x['workload_id']==wid and x['explain_available'] for x in explains)
    counts['explain_reports']+=len(explains)
    assert read(d/'boundary_observations.json')==[]
    cells={}
    for r in rows:
        c=r['actual_config']; warm=r['is_warmup']; rep=r['repetition_index']
        assert r['run_id'] not in ids and (warm,rep,c) not in cells
        ids.add(r['run_id']); cells[warm,rep,c]=r
        assert c==r['requested_config'] and r['experiment_id']==env['experiment_id'] and r['workload_id']==wid
        assert all(r[k]==v for k,v in fp.items())
        assert all(r[k]==s[k] for k in ('requested_doc_count','doc_count_mode','requested_sco_count','dataset_seed','workload_seed'))
        assert all(r[k]==act[k] for k in ('actual_doc_count_total','actual_collection_count','actual_sco_count','actual_dependency_density','intra_collection_dependency_density'))
        assert all(r[k] for k in ('initial_reset_verified','correctness_verified','independent_oracle_verified','b1_differential_verified','matched_comparison_eligible','write_concern_acknowledged'))
        assert r['status']=='succeeded' and not any(r[k] for k in ('fallback_used','unexpected_failure','error_type','failure_phase','wire_update_command_with_errors','wire_update_command_failed','wire_update_command_incomplete'))
        assert r['wire_update_command_attempts']==r['wire_update_command_clean_write_success']
        counts['warmup_observations' if warm else 'measured_observations']+=1
        if not warm: checks[r['verification_method']]+=1
        err=abs(r[metrics[-1]]-sum(r[k] for k in metrics[:3]))
        maxerr=max(maxerr,err)
        assert err<=0.000201
    for warm,n in ((True,2),(False,7)):
        for i in range(n): assert sorted(cells[warm,i,c]['execution_order_position'] for c in cfg)==list(range(7))
    assert len(cells)==63
    for c in cfg:
        assert sorted(cells[False,i,c]['execution_order_position'] for i in range(7))==list(range(7))
        measured=[cells[False,i,c] for i in range(7)]
        for k in metrics:
            result=stats([r[k] for r in measured])
            desc.append(dict(id=wid,config=c,metric=k,**result))
            for f,v in result.items(): compare((wid,c,k,f),v,pre['workloads'][wid]['configs'][c][k][f])
        st={}
        for k in structkeys:
            vals={r[k] for r in measured}
            assert len(vals)==1
            st[k]=vals.pop()
        structures.append(dict(id=wid,config=c,**st))
    for a,b in combinations(cfg,2):
        for k in metrics[-2:]:
            seeds.append(dict(id=wid,condition=group,baseline=a,optimized=b,metric=k,
                              **paired([cells[False,i,a][k] for i in range(7)],[cells[False,i,b][k] for i in range(7)])))
    assert len(pp)==9 and len({(p['is_warmup'],p['repetition_index']) for p in pp})==9
    for p in pp:
        assert p['observation_id'] not in pids
        pids.add(p['observation_id'])
        r=cells[p['is_warmup'],p['repetition_index'],'P1']
        assert p['experiment_id']==r['experiment_id'] and p['workload_fingerprint']==fp['workload_fingerprint']
        assert p['representations_equivalent'] and r['p1_equivalence_verified'] and p['executed_representation']==r['actual_scheduler_representation']=='prefix_ready'
        assert p['prefix_ready_planning_time_ms']==r['planning_time_ms'] and p['explicit_dag_planning_time_ms']==r['p1_alt_planning_time_ms']
        assert (p['explicit_dag_node_count'],p['explicit_dag_edge_count'])==(sco,act['actual_dag_edge_count']) and (p['prefix_ready_dag_node_count'],p['prefix_ready_dag_edge_count'])==(0,0)
    pm=[p for p in pp if not p['is_warmup']]
    aa=[p['explicit_dag_planning_time_ms'] for p in pm]; bb=[p['prefix_ready_planning_time_ms'] for p in pm]
    planners.append(dict(id=wid,condition=group,n=len(pm),nodes=sco,edges=act['actual_dag_edge_count'],explicit_ms=median(aa),prefix_ms=median(bb),**paired(aa,bb)))
    counts['p1_measured_comparisons']+=len(pm)
bundle={b['id']:b for b in lines(out/'bundles.jsonl')}
assert len(bundle)==len(matrix)==len(list(root.glob('study_*/*/raw_observations.json')))==41
assert len({m['fingerprints']['workload_fingerprint'] for m in matrix})==41
protocol=next(root.glob('*.mdown')).read_text(encoding='utf8')
for m in matrix:
    b=bundle[m['id']]; act=m['actual']; s=m['spec']
    assert all(b[k]==m['fingerprints'][k+'_fingerprint'] for k in ('script','dataset','workload'))
    assert b['docs']==act['actual_doc_counts_by_coll']
    m['sco_allocation']=b['allocation']; m['untouched_documents']=sum(n for k,n in b['docs'].items() if k not in b['allocation'])
    line=next((v for v in protocol.splitlines() if v.startswith('|') and ('`'+m['id']+'`') in v),None)
    if line:
        assert b['script'][:12] in line
        mix='/'.join(str(act['actual_op_family_counts'].get(k,0)) for k in ('ADD','DELETE','RENAME','CAST'))
        assert mix in line and f"{act['actual_dependency_density']:.4f}" in line and f"{act['intra_collection_dependency_density']:.4f}" in line
    else:
        assert m['id'].startswith(('SB_','SE_'))
        assert b['script']==bundle['SA_C_MIXED_S'+m['id'][-1]]['script']
assert sum(len(m['studies']) for m in matrix)==53
assert all(chronology[i]['log_finish']<chronology[i+1]['log_start'] for i in range(40))
duration=sum(x['runner_s'] for x in chronology)
elapsed=(datetime.fromisoformat(chronology[-1]['log_finish'])-datetime.fromisoformat(chronology[0]['log_start'])).total_seconds()
struct={(r['id'],r['config']):r for r in structures}
des={(r['id'],r['config'],r['metric']):r for r in desc}
structcomp=[]
for wid in bundle:
    for a,b in combinations(cfg,2):
        row=dict(id=wid,baseline=a,optimized=b)
        for k in structkeys:
            av,bv=struct[wid,a][k],struct[wid,b][k]
            row[k+'_reduction']=None if av==0 or (k=='aggregation_stage_count' and a in ('B1','B2')) else (av-bv)/av
        structcomp.append(row)
seedindex={(r['id'],r['baseline'],r['optimized'],r['metric']):r for r in seeds}
for group,ws in groups.items():
    ps=[p for p in planners if p['id'] in ws]
    planagg.append(dict(condition=group,seeds=len(ws),**{k:median(p[k] for p in ps) for k in ('explicit_ms','prefix_ms','diff_ms','relative')},
                        diff_range=[min(p['diff_ms'] for p in ps),max(p['diff_ms'] for p in ps)],relative_range=[min(p['relative'] for p in ps),max(p['relative'] for p in ps)]))
    if len(ws)==1: continue
    cell=next(x for x in pre['study_cells'].values() if x['workload_ids']==ws)
    for a,b in combinations(cfg,2):
        for k,suffix in zip(metrics[-2:],('exec','e2e')):
            rr=[seedindex[w,a,b,k] for w in ws]
            rel=[r['relative'] for r in rr]; diff=[r['diff_ms'] for r in rr]
            R,D=median(rel),median(diff)
            pos=sum(v>0 for v in rel); neg=sum(v<0 for v in rel)
            gate=abs(R)>=.15 and abs(D)>=25 and max(pos,neg)==3
            agg.append(dict(condition=group,baseline=a,optimized=b,metric=k,relative=R,relative_min=min(rel),relative_max=max(rel),diff_ms=D,diff_min=min(diff),diff_max=max(diff),positive=pos,negative=neg,practical=gate))
            label=f'{b}_vs_{a}_{suffix}'
            if label in cell['comparisons']:
                pc=cell['comparisons'][label]
                for key,value in [('aggregate_relative_improvement',R),('aggregate_paired_diff_ms',D),('median_of_paired_speedups',median(r['median_paired_speedup'] for r in rr)),('median_of_ratio_of_medians',median(r['ratio_of_medians'] for r in rr)),('practically_meaningful',gate),('directional_3_of_3',max(pos,neg)==3)]:
                    compare((group,label,key),value,pc[key])
                for i,wid in enumerate(ws):
                    compare((group,label,i,'rel'),rel[i],pc['seed_median_rel_improvements'][i])
                    compare((group,label,i,'diff'),diff[i],pc['seed_median_paired_diff_ms'][i])
                    for kk,pk in [('actual_client_api_call_count','call_reduction_pct_across_seeds'),('aggregation_stage_count','stage_reduction_pct_across_seeds')]:
                        av=struct[wid,a][kk]; bv=struct[wid,b][kk]
                        if av and (kk!='aggregation_stage_count' or a not in ('B1','B2')):
                            compare((group,label,i,pk),100*(av-bv)/av,pc[pk][i],.00501)
    for c in cfg:
        for metric,f in zip([metrics[2],metrics[3],metrics[0]],['exec_med_across_seeds','e2e_med_across_seeds','plan_med_across_seeds']):
            compare((group,c,f),median(des[w,c,metric]['median'] for w in ws),cell['configs'][c][f])
for p in planners:
    orig=pre['workloads'][p['id']]['p1_representation']
    for k,pk in [('diff_ms','paired_diff_ms_med'),('relative','paired_rel_reduction_med')]:
        compare((p['id'],pk),p[k],orig[pk])
counts.update(total_raw_observations=len(ids),p1_comparisons_total=len(pids),measured_correctness_verified=sum(checks.values()),measured_matched_eligible=sum(checks.values()),fallbacks=0,unexpected_failures=0,completed_workloads=len(matrix),p1_equivalences_verified=len(pids))
assert all(recon['counts'][k]==v for k,v in counts.items())
for name,rows in [('descriptive',desc),('structure',structures),('structural_comparisons',structcomp),('seed_comparisons',seeds),('condition_comparisons',agg),('planner_seeds',planners),('planner_conditions',planagg),('chronology',chronology)]:
    table(name,rows)
save('workload_matrix',matrix)
save('preliminary_numeric_differences',differences)
save('verification',dict(counts=counts,verification_methods=checks,environment=list(envs),slots=53,verified_bundles=41,frozen_hashes=frozen,max_timing_residual_ms=maxerr,runner_seconds=duration,elapsed_seconds=elapsed,events=Counter(e['event'] for e in log),numeric_differences=len(differences),shared_references=spec['shared_reference_mappings']))
print(counts,duration,elapsed,len(differences),differences[:3])
# Cross-check auxiliary preliminary fields against full-resolution observations.
assert pre['reconciliation_summary']==recon
for w,m in zip(spec['workloads'],matrix,strict=True):
    wid=m['id']; orig=pre['workloads'][wid]; d=root/w['relative_output_dir']
    assert all(orig[k]==m[k] for k in ('spec','fingerprints')) and orig['actual_metrics']==m['actual']
    rows=read(d/'raw_observations.json')
    with (d/'boundary_observations.csv').open() as f: assert list(csv.DictReader(f))==[]
    for c in cfg:
        cr=sorted((r for r in rows if r['actual_config']==c and not r['is_warmup']),key=lambda r:r['repetition_index'])
        oc=orig['configs'][c]
        assert oc['n_measured']==oc['n_correct']==oc['n_matched']==len(cr)
        for k,v in oc['structural'].items():
            compare((wid,c,k),median(r[k] for r in cr),v)
        for metric in metrics:
            ss=des[wid,c,metric]
            compare((wid,c,metric,'cv'),100*ss['stdev']/ss['mean'],oc[metric]['cv_pct'],.00501)
            compare((wid,c,metric,'relative_iqr'),100*ss['iqr']/ss['median'],oc[metric]['iqr_pct_of_median'],.00501)
        for k,metric in [('per_rep_exec_ms',metrics[2]),('per_rep_e2e_ms',metrics[3])]:
            assert oc[k]=={str(r['repetition_index']):r[metric] for r in cr}
        if wid.startswith('SF'):
            ctl=pre['study_f_single_instance_controls'][wid]['configs'][c]
            for k,v in [('calls',cr[0]['actual_client_api_call_count']),('stages',cr[0]['aggregation_stage_count']),('exec_ms_med',des[wid,c,metrics[2]]['median']),('exec_ms_iqr',des[wid,c,metrics[2]]['iqr']),('plan_ms_med',des[wid,c,metrics[0]]['median']),('e2e_ms_med',des[wid,c,metrics[3]]['median'])]: compare((wid,c,k),v,ctl[k])
    assert len({r['run_id'] for r in rows})==63
    meta=read(d/'formal_run_meta.json')
    assert meta['pre_existing_collections_preserved'] and meta['post_database_collections']==['env_check'] and not meta['stray_runner_collections']
for cell in pre['study_cells'].values():
    ws=cell['workload_ids']
    for c,v in cell['configs'].items():
        for k,ss in [('exec_med_range',[des[w,c,metrics[2]]['median'] for w in ws]),('calls_range',[struct[w,c]['actual_client_api_call_count'] for w in ws]),('wire_cmds_range',[struct[w,c]['wire_update_command_attempts'] for w in ws]),('stages_range',[struct[w,c]['aggregation_stage_count'] for w in ws])]:
            assert v[k]==[min(ss),max(ss)]
save('preliminary_numeric_differences',differences)
summary=read(out/'verification.json')
summary['numeric_differences']=len(differences)
save('verification',summary)
print('Final comparison discrepancies:',len(differences),differences[:4])
