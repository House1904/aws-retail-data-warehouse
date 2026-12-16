"""WS10 offline producer and acceptance tests. Python 3.10+, standard library."""
import argparse,csv,hashlib,json,re
from datetime import date
from decimal import Decimal
from pathlib import Path

C=json.loads(Path(__file__).with_name('contract.json').read_text())
T=C['tables']
PLAN=[
 ('initial','2019-01-01','2022-12-31'),
 ('incremental','2023-01-01','2023-12-31'),
 ('incremental','2024-01-01','2024-12-31'),
 ('scd','2025-01-01','2025-01-01'),
 ('incremental','2025-01-02','2025-01-02')]
def require(ok,msg):
    if not ok: raise ValueError(msg)
def digest(data):return hashlib.sha256(data).hexdigest()
def encoded(x):return (json.dumps(x,sort_keys=True,indent=2)+'\n').encode()
def header(t):return [c['source'] for c in T[t]['columns']]
def read(f,t):
    with f.open(encoding='utf-8-sig',newline='') as src:
        r=csv.DictReader(src,strict=True)
        require(r.fieldnames==header(t),f'{t}: header mismatch')
        rows=list(r)
        require(rows and all(None not in x and None not in x.values() for x in rows),f'{t}: malformed or empty')
        return rows
def info(f,n):
    b=f.read_bytes()
    return dict(key=f.parent.name+'/'+f.name,rows=n,bytes=len(b),sha256=digest(b))
def metadata(i,files):
    profile,start,end=PLAN[i-1]
    return dict(batch_id=f'B{i:03}',sequence_no=i,profile=profile,contract_version=C['version'],
        effective_date=start,period_end=end,simulated=i>3,source_rows=sum(x['rows'] for x in files),files=files)
def write(root,i,tables):
    folder=root/'raw'/f'B{i:03}'
    folder.mkdir(parents=True)
    files=[]
    for t,rows in sorted(tables.items()):
        f=folder/(t+'.csv')
        with f.open('w',encoding='utf-8',newline='') as out:
            w=csv.DictWriter(out,fieldnames=header(t),lineterminator='\n')
            w.writeheader();w.writerows(rows)
        files.append(info(f,len(rows)))
    (folder/'manifest.json').write_bytes(encoded(metadata(i,files)))
def build(src,root):
    require(not root.exists(),'Output already exists. Choose a new directory.')
    data={}
    for t in T:
        fs=list(src.rglob(t+'.csv'))
        require(len(fs)==1,f'Need exactly one {t}.csv')
        data[t]=read(fs[0],t)
    visits={r['visit_id']:r['date'] for r in data['customer_visit']}
    sales={r['sales_id']:visits[r['visit_id']] for r in data['sales']}
    groups=[{t:[] for t in C['profiles'][profile]} for profile,_,_ in PLAN[:3]]
    for t,rows in data.items():
        for r in rows:
            d=visits[r['visit_id']] if t=='sales' else sales[r['sales_id']] if t=='sales_detail' else r.get('date',r.get('start_date','2019-01-01'))
            idx=next(i for i,(_,a,b) in enumerate(PLAN[:3]) if a<=d<=b)
            groups[idx][t].append(r)
    for i,g in enumerate(groups,1):write(root,i,g)
    def one(t):return next(r.copy() for r in data[t] if r[header(t)[0]]=='1')
    c,e,p=map(one,['customer','employee','product'])
    c['customer_membership']='Platinum'
    e['schedule_id']='1' if e['schedule_id']!='1' else '2'
    p['price']=str(Decimal(p['price'])+Decimal('1.00'))
    write(root,4,dict(customer=[c],employee=[e],product=[p]))
    bad={
      'customer_visit':['900001,1,1,2025-01-02,12:00,11:30'],
      'sales':['900001,900001,1,1'],
      'sales_detail':['900001,1,0','900001,999999,2','900001,1,1'],
      'event':['900001,1,Demo,2025-01-02,2025-01-01'],
      'weather_store':['900001,1,Windy,2025-01-02']}
    write(root,5,{t:[dict(zip(header(t),x.split(','),strict=True)) for x in lines] for t,lines in bad.items()})
def valid(x,typ):
    if not x.strip():return False
    if typ=='INTEGER':return bool(re.fullmatch('[1-9][0-9]{0,9}',x)) and int(x)<2**31
    if typ=='DATE':
        try:return date.fromisoformat(x).isoformat()==x
        except ValueError:return False
    if typ=='VARCHAR(5)':return bool(re.fullmatch('(?:[01][0-9]|2[0-3]):[0-5][0-9]',x))
    if typ.startswith('DECIMAL'):return bool(re.fullmatch('[0-9]{1,10}(?:[.][0-9]{1,2})?',x)) and Decimal(x)>0
    return len(x.encode())<=256
def inspect(root,i):
    folder=root/'raw'/f'B{i:03}'
    names=sorted(C['profiles'][PLAN[i-1][0]])
    require({f.name for f in folder.iterdir()}=={'manifest.json'}|{t+'.csv' for t in names},'File set mismatch')
    rows={t:read(folder/(t+'.csv'),t) for t in names}
    expected=metadata(i,[info(folder/(t+'.csv'),len(rows[t])) for t in names])
    blob=(folder/'manifest.json').read_bytes()
    require(blob==encoded(expected),f'B{i:03}: manifest or payload mismatch')
    return rows,digest(blob)
def dq(data,i,master):
    _,start,end=PLAN[i-1]
    refs={t:set(rows) for t,rows in master.items()}
    refs.update({t:{r[header(t)[0]] for r in rows} for t,rows in data.items() if t!='sales_detail'})
    errors=[]
    for t,rows in data.items():
        seen=set();unique=set()
        for n,r in enumerate(rows,2):
            def fail(code):errors.append([t,n,code])
            for col in T[t]['columns']:
                k=col['source']
                if not valid(r[k],col['type']):fail('invalid_'+k)
            key=tuple(r[k] for k in T[t]['key'])
            if key in seen:fail('duplicate_key')
            seen.add(key)
            if 'unique' in T[t]:
                u=tuple(r[k] for k in T[t]['unique'])
                if u in unique:fail('duplicate_store_day')
                unique.add(u)
            for k,ref in T[t]['references'].items():
                if r[k] not in refs[ref]:fail('orphan_'+k)
            if t=='event' and r['finish_date']<r['start_date']:fail('event_range')
            if t=='customer_visit' and r['exit_timestamp']<r['entry_timestamp']:fail('visit_range')
            if not start<=r.get('date',r.get('start_date',start))<=end:fail('outside_period')
    return errors
def gate(i,h,audit):
    if i in audit:return 'REPLAY' if audit[i]==h else 'CONFLICT'
    return 'READY' if i==len(audit)+1 else 'WAIT'
def verify(root):
    master={};audit={};totals=[];report=[]
    require(gate(2,'test',audit)=='WAIT','Order test')
    for i in range(1,6):
        data,h=inspect(root,i)
        require(gate(i,h,audit)=='READY','Order')
        errors=dq(data,i,master)
        count=sum(map(len,data.values()))
        item=dict(batch=f'B{i:03}',rows=count,manifest_sha256=h,errors=errors)
        if i==5:
            require(sorted(x[2] for x in errors)==sorted(['invalid_quantity','orphan_product_id','duplicate_key','event_range','visit_range']),str(errors[:10]))
            item['expected']='QUARANTINE'
        else:
            require(not errors,str(errors[:10]))
            if i==1:
                for t in set(T)-set(C['profiles']['incremental']):
                    master[t]={r[header(t)[0]]:r for r in data[t]}
            if i<=3:
                lines=data['sales_detail']
                qty=sum(int(r['quantity']) for r in lines)
                money=sum(int(r['quantity'])*Decimal(master['product'][r['product_id']]['price']) for r in lines)
                totals.append((count,qty,str(money)))
                item.update(quantity=qty,revenue=str(money))
            else:
                for t,rows in data.items():
                    require(len(rows)==1 and rows[0]!=master[t]['1'],'SCD fixture '+t)
            audit[i]=h
            item['expected']='ACCEPT'
        report.append(item)
        print(item['batch'],count,item['expected'],len(errors),'DQ errors')
    require(totals==[(176124,86786,'5375027.24'),(41773,20972,'1311851.56'),(42248,21512,'1341827.50')],str(totals))
    _,h=inspect(root,3)
    require(gate(3,h,audit)=='REPLAY' and gate(3,'changed',audit)=='CONFLICT' and len(audit)==4,'Replay')
    print('PASS: replay, conflict, sequence and baseline totals')
    return dict(batches=report,replay='Reuse raw/B003/manifest.json unchanged',committed_simulation=list(audit))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('action',choices=['build','verify'])
    ap.add_argument('--source',type=Path)
    ap.add_argument('--root',type=Path,default=Path('demo'))
    args=ap.parse_args()
    if args.action=='build':
        require(args.source is not None,'Please specify --source')
        build(args.source,args.root)
    report=verify(args.root)
    path=args.root/'expected.json'
    if args.action=='build':path.write_bytes(encoded(report))
    else:require(path.read_bytes()==encoded(report),'Reference mismatch')
