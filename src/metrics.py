"""Local reference implementation. JSON syntax is a valid subset of YAML 1.2."""
import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = json.loads((ROOT / 'metrics/payment_success_rate.yaml').read_text())
CONTRACT = json.loads((ROOT / 'contracts/payment_attempts.yaml').read_text())

def instant(s):
    d = datetime.fromisoformat(s.replace('Z', '+00:00'))
    if d.utcoffset() != timezone.utc.utcoffset(d):
        raise ValueError('UTC timestamp required')
    return d

def validate(e):
    if not isinstance(e, dict) or any(not isinstance(e.get(k), str) or not e[k].strip() for k in CONTRACT['required_fields']):
        raise ValueError('missing or invalid required field')
    if e['status'] not in CONTRACT['status_values']:
        raise ValueError('unknown status')
    if instant(e['created_at']) > instant(e['observed_at']):
        raise ValueError('observation predates creation')
    return {k: e[k] for k in CONTRACT['required_fields']}

def identity(e):
    return (instant(e['created_at']), *(e[k] for k in SPEC['grain']))

def canonical(events, cutoff):
    """Reject conflicting observations, dedup and select latest known revision."""
    latest, seen, identities = {}, {}, {}
    for raw in events:
        e = validate(raw)
        t = instant(e['observed_at'])
        if t > instant(cutoff):
            continue
        a = e['attempt_id']
        if a in identities and identities[a] != identity(e):
            raise ValueError('attempt identity changed')
        identities[a] = identity(e)
        k = (a,t)
        if k in seen and seen[k] != e:
            raise ValueError('conflicting observation')
        seen[k] = e
        if a not in latest or t > instant(latest[a]['observed_at']):
            latest[a] = e
    return list(latest.values())

def bucket(e):
    return (instant(e['created_at']).replace(minute=0, second=0, microsecond=0).isoformat(), *(e[k] for k in SPEC['grain']))

def calculate(events, version, cutoff, path):
    spec = SPEC['versions'][version]
    counts = defaultdict(lambda: [0,0])
    for e in canonical(events, cutoff):
        c = counts[bucket(e)]
        if e['status'] in spec['eligible_statuses']:
            c[1] += 1
            c[0] += int(e['status'] == spec['success_status'])
    return [dict(metric_id=SPEC['metric_id'], version=version, window_start=k[0], **dict(zip(SPEC['grain'], k[1:])), numerator=n, denominator=d,
                 value=str((Decimal(100)*n/d).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)) if d else None,
                 as_of=cutoff, computation_path=path, publication_status='provisional' if path=='streaming' else 'batch_candidate', completeness='unknown')
            for k,(n,d) in sorted(counts.items())]

def key(r):
    return (r['metric_id'], r['version'], r['window_start'], *(r[k] for k in SPEC['grain']))

def reconcile(left, right):
    a,b = {key(r):r for r in left}, {key(r):r for r in right}
    out=[]
    for k in sorted(a.keys() | b.keys()):
        l,r=a.get(k),b.get(k)
        state='missing_bucket' if l is None or r is None else ('different_cutoff' if instant(l['as_of'])!=instant(r['as_of']) else ('match' if (l['numerator'],l['denominator'])==(r['numerator'],r['denominator']) else 'drift'))
        out.append(dict(key=list(k),status=state))
    return out

def compile_sql(version, engine):
    """Render a restricted ratio metric; upstream canonical view is a prerequisite."""
    s=SPEC['versions'][version]
    allowed=CONTRACT['status_values']
    assert set(s['eligible_statuses']) <= set(allowed) and s['success_status'] in s['eligible_statuses']
    eligible=', '.join("'"+x+"'" for x in s['eligible_statuses'])
    success=s['success_status']
    cols=', '.join(['window_start',*SPEC['grain']])
    # Shared numerator/denominator expression, dialect-specific view setup is external.
    return f"-- {engine}; UTC window_start supplied by canonical source\n-- metric {SPEC['metric_id']} version {version}\nWITH components AS (\n SELECT {cols},\n SUM(CASE WHEN status = '{success}' THEN 1 ELSE 0 END) AS numerator,\n SUM(CASE WHEN status IN ({eligible}) THEN 1 ELSE 0 END) AS denominator\n FROM payment_attempts_canonical\n GROUP BY {cols}\n)\nSELECT {cols}, numerator, denominator,\n CASE WHEN denominator = 0 THEN NULL ELSE ROUND(CAST(numerator AS DECIMAL(30,8))*100 / denominator, 2) END AS metric_value\nFROM components;\n"

def main():
    p=argparse.ArgumentParser(); p.add_argument('--output',type=Path,default=ROOT/'examples/output.json'); args=p.parse_args()
    events=[json.loads(l) for l in (ROOT/'examples/payment_events.jsonl').read_text().splitlines()]
    early='2026-01-15T10:30:00Z'; late='2026-01-15T11:30:00Z'
    result={}
    for v in SPEC['versions']:
        stream=calculate(events,v,early,'streaming'); batch=calculate(events,v,late,'batch'); caught=calculate(events,v,late,'streaming')
        result[v]={'streaming_early':stream,'batch_later':batch,'streaming_caught_up':caught,'early_comparison':reconcile(stream,batch),'aligned_comparison':reconcile(caught,batch)}
        for engine in ('spark','flink'):
            (ROOT/'sql'/f'{engine}_{v}.sql').write_text(compile_sql(v,engine))
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print('Generated SQL and synthetic reconciliation results.')
if __name__=='__main__': main()
