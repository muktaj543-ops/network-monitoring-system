"""Streaming KPI pipeline for NOC-1473 assignment.
Run from project root: python backend/pipeline.py --workers 4
Uses SQLite staging so the CSV is never loaded fully into memory.
"""
import argparse, csv, json, os, sqlite3, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

HANDOVER = "NOC-1473"
UTC = timezone.utc

def parse_ts(s):
    return datetime.fromisoformat(s.replace('Z', '+00:00')).astimezone(UTC)

def open_db(path):
    con = sqlite3.connect(path, timeout=60)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA synchronous=NORMAL')
    return con

def stage_csv(csv_path, db_path):
    if os.path.exists(db_path): os.remove(db_path)
    con = open_db(db_path)
    con.execute('''CREATE TABLE readings (
        cell_id TEXT NOT NULL, ts TEXT NOT NULL, ingest_seq INTEGER NOT NULL,
        dl_bytes_total INTEGER NOT NULL, prb_util REAL, avail_sec REAL,
        PRIMARY KEY(cell_id, ts))''')
    sql = '''INSERT INTO readings VALUES(?,?,?,?,?,?)
      ON CONFLICT(cell_id,ts) DO UPDATE SET
      ingest_seq=excluded.ingest_seq, dl_bytes_total=excluded.dl_bytes_total,
      prb_util=excluded.prb_util, avail_sec=excluded.avail_sec
      WHERE excluded.ingest_seq > readings.ingest_seq'''
    n=0
    with open(csv_path, newline='', encoding='utf-8-sig') as f:
        reader=csv.DictReader(f)
        required={'ingest_seq','ts','cell_id','dl_bytes_total','prb_util','avail_sec'}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f'Missing KPI columns: {required-set(reader.fieldnames or [])}')
        batch=[]
        for r in reader:
            batch.append((r['cell_id'],r['ts'],int(r['ingest_seq']),int(r['dl_bytes_total']),
                          None if r['prb_util']=='' else float(r['prb_util']),
                          None if r['avail_sec']=='' else float(r['avail_sec'])))
            n+=1
            if len(batch)>=5000:
                con.executemany(sql,batch); con.commit(); batch.clear()
        if batch: con.executemany(sql,batch); con.commit()
    clean=con.execute('SELECT COUNT(*) FROM readings').fetchone()[0]
    con.close()
    return n,clean

def read_metadata(path):
    cells={}
    with open(path,newline='',encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            cells[r['cell_id']]={**r}
    return cells

def read_maintenance(path):
    rows=[]
    with open(path,newline='',encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            # Maintenance timestamps are India time (UTC+05:30).
            start=datetime.fromisoformat(r['start_ist']).replace(tzinfo=timezone(timedelta(hours=5,minutes=30))).astimezone(UTC)
            end=datetime.fromisoformat(r['end_ist']).replace(tzinfo=timezone(timedelta(hours=5,minutes=30))).astimezone(UTC)
            rows.append((r['site_id'],start,end))
    return rows

def worker(args):
    db_path, cell_ids, metadata = args
    con=sqlite3.connect(db_path)
    out={'traffic':0,'prb_sum':0.0,'prb_n':0,'cell_events':[],'sleeping':[]}
    for cell in cell_ids:
        meta=metadata.get(cell,{})
        vendor=meta.get('vendor','')
        decomm=meta.get('decommissioned_at','')
        decomm_dt=parse_ts(decomm) if decomm else None
        rows=con.execute('SELECT ts,dl_bytes_total,prb_util,avail_sec FROM readings WHERE cell_id=? ORDER BY ts',(cell,)).fetchall()
        prev=None; parsed=[]
        for ts_s,counter,prb,avail in rows:
            ts=parse_ts(ts_s)
            if decomm_dt and ts>=decomm_dt: continue
            volume=0 if prev is None else (counter if counter<prev else counter-prev)
            out['traffic']+=volume; prev=counter
            if prb is not None:
                # Actual data proves CHARLIE is the 0..1 vendor; normalize to percent.
                value=prb*100 if vendor=='CHARLIE' else prb
                out['prb_sum']+=value; out['prb_n']+=1
            parsed.append((ts,counter,avail,volume))
        # Per-cell incidents: at least two consecutive 5-minute DOWN intervals.
        run=[]
        for row in parsed:
            ts,counter,avail,volume=row
            if avail==0:
                if run and ts-run[-1][0] != timedelta(minutes=5):
                    if len(run)>=2: out['cell_events'].append((cell,meta.get('site_id',''),run[0][0],run[-1][0]+timedelta(minutes=5)))
                    run=[]
                run.append((ts,))
            else:
                if len(run)>=2: out['cell_events'].append((cell,meta.get('site_id',''),run[0][0],run[-1][0]+timedelta(minutes=5)))
                run=[]
        if len(run)>=2: out['cell_events'].append((cell,meta.get('site_id',''),run[0][0],run[-1][0]+timedelta(minutes=5)))
        # Sleeping-cell candidate: Day 2 has >= 6 consecutive zero-traffic,
        # available slots at corresponding times where Day 1 had traffic.
        byslot={}
        for ts,counter,avail,vol in parsed:
            slot=ts.hour*12+ts.minute//5
            byslot[(ts.date().isoformat(),slot)]=(vol,avail)
        dates=sorted({d for d,s in byslot})
        if len(dates)>=2:
            d1,d2=dates[0],dates[1]; run=0; maxrun=0; evidence=0
            for slot in range(576):
                a=byslot.get((d1,slot)); b=byslot.get((d2,slot))
                suspicious=bool(a and b and a[0]>0 and b[0]==0 and b[1] is not None and b[1]>0)
                if suspicious:
                    run+=1; evidence+=1; maxrun=max(maxrun,run)
                else: run=0
            if maxrun>=6 and evidence>=6: out['sleeping'].append(cell)
    con.close()
    return out

def merge_site_incidents(events, maintenance):
    bysite=defaultdict(list)
    for cell,site,start,end in events: bysite[site].append((start,end,cell))
    merged=[]
    for site,items in bysite.items():
        items.sort(); cur=None
        for start,end,cell in items:
            if cur is None or start>=cur['end']:
                if cur: merged.append(cur)
                cur={'site':site,'start':start,'end':end,'cells':{cell}}
            else:
                cur['end']=max(cur['end'],end); cur['cells'].add(cell)
        if cur: merged.append(cur)
    for e in merged:
        e['planned']=any(s==e['site'] and a<=e['start'] and e['end']<=b for s,a,b in maintenance)
    return merged

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--data',default='data'); p.add_argument('--workers',type=int,default=4)
    a=p.parse_args(); start=time.perf_counter()
    kp=os.path.join(a.data,'kpi_5min.csv'); cp=os.path.join(a.data,'cells.csv'); mp=os.path.join(a.data,'maintenance.csv')
    for path in (kp,cp,mp):
        if not os.path.exists(path): raise FileNotFoundError(f'Cannot find {path}. Put the three CSV files in data/.')
    db=os.path.join(a.data,'staged.sqlite')
    raw,clean=stage_csv(kp,db); metadata=read_metadata(cp); maintenance=read_maintenance(mp)
    cell_ids=sorted(metadata)
    # Stable partitioning: each cell is processed by exactly one worker.
    partitions=[cell_ids[i::a.workers] for i in range(a.workers)]
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        results=list(pool.map(worker,[(db,part,metadata) for part in partitions]))
    traffic=sum(r['traffic'] for r in results)/1_000_000_000
    prb_sum=sum(r['prb_sum'] for r in results); prb_n=sum(r['prb_n'] for r in results)
    events=[e for r in results for e in r['cell_events']]
    incidents=merge_site_incidents(events,maintenance)
    unplanned=sum(not e['planned'] for e in incidents)
    sleeping=sorted(set(c for r in results for c in r['sleeping']))
    elapsed=time.perf_counter()-start
    result={'handover_ref':HANDOVER,'raw_rows':raw,'clean_readings':clean,
      'total_traffic_gb':round(traffic,2),'unplanned_incidents':unplanned,
      'mean_prb_percent':round(prb_sum/prb_n,2) if prb_n else None,
      'sleeping_cells':sleeping,'workers':a.workers,'elapsed_seconds':round(elapsed,3),
      'rows_per_second':round(raw/elapsed,2) if elapsed else None,
      'incident_details':[{'site_id':e['site'],'start_utc':e['start'].isoformat(),'end_utc':e['end'].isoformat(),'cells':sorted(e['cells']),'planned':e['planned']} for e in incidents]}
    os.makedirs('output',exist_ok=True)
    with open('output/results.json','w',encoding='utf-8') as f: json.dump(result,f,indent=2)
    print(json.dumps(result,indent=2))

if __name__=='__main__': main()
