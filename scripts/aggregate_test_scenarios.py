"""Reusable aggregate HTTP/worker smoke in the existing isolated Compose profiles."""

import json
import secrets
from datetime import UTC, datetime, timedelta
from uuid import uuid4


def aggregate_runtime_smoke(compose, env, production, command, browser=None, lifecycle=None, prepare_only=False,
                            saved_window=False):
    """Retained preparation for the TASK-41 browser fixture, without calculation."""
    if not prepare_only:
        raise ValueError("Use event_time_test_scenarios.aggregate_event_time_smoke")
    username, password = "aggregate-" + uuid4().hex, secrets.token_urlsafe(24)
    setup = """
import json,os
from datetime import UTC,datetime
from uuid import UUID,uuid4
from app.config import settings
from app.db import Database
from app.core.security import hash_password
from app.models import User,Source,KafkaConnection,ReplicationProgress,Normalizer
from sqlalchemy.engine import make_url
assert make_url(settings.database_url).database=='diploma_test'
db=Database(settings.database_url)
with db.session_factory.begin() as s:
 s.add(User(username=os.environ['SMOKE_USER'],password_hash=hash_password(os.environ['SMOKE_PASSWORD']),display_name='Aggregate smoke',role_id=UUID('00000000-0000-4000-8000-000000000001')))
 connection=KafkaConnection(id=uuid4(),name=str(uuid4()),bootstrap_servers=['kafka:9092'],cluster_identity='aggregate-smoke')
 s.add(connection);s.flush()
 sources=[]
 names=['authentication','web']
 if os.environ.get('SMOKE_SAVED_WINDOW')=='1':
  names+=['saved window authentication','saved window web']
 for name in names:
  source=Source(id=uuid4(),name=name+' '+str(uuid4()),connection_id=connection.id,topic_name=str(uuid4()),is_enabled=False)
  s.add(source);sources.append(str(source.id))
 empty_source=None
 normalizer_id=None
 if os.environ.get('SMOKE_CATALOG')=='1':
  from app.normalization.compiler import compile_rule
  rule={'format_version':1,'variants':[{'key':'auth','priority':1,'when':{'kind':'contains','value':'synthetic'},'blocks':[{'key':'user','kind':'map_ecs','target':'user.name','source':{'literal':'Andrew'},'required':False},{'key':'action','kind':'map_ecs','target':'event.action','source':{'literal':'logon'},'required':False}]}]}
  from app.ecs import PackagedEcsCatalog
  compile_rule(rule,PackagedEcsCatalog.load())
  normalizer=Normalizer(id=uuid4(),name='Aggregate browser normalizer',rule=rule)
  s.add(normalizer);s.flush()
  normalizer_id=str(normalizer.id)
  for index,identity in enumerate(sources):
   own=normalizer if index==0 else Normalizer(id=uuid4(),name='Aggregate browser normalizer '+str(index),rule=rule)
   if index:s.add(own);s.flush()
   s.get(Source,UUID(identity)).normalizer_id=own.id
  empty_normalizer=Normalizer(id=uuid4(),name='Aggregate browser empty normalizer',rule=rule)
  s.add(empty_normalizer);s.flush()
  empty=Source(id=uuid4(),name='No events '+str(uuid4()),connection_id=connection.id,topic_name=str(uuid4()),is_enabled=False,normalizer_id=empty_normalizer.id)
  s.add(empty);empty_source=str(empty.id)
 large_source=None
 if os.environ.get('SMOKE_SAVED_WINDOW')=='1':
  from app.models import ParsedLog,ProcessedKafkaRecord
  from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
  targets=['user.name','user.id','user.domain','user.full_name','event.action','event.code','event.dataset']
  rule={'format_version':1,'variants':[
   {'key':f'v{i}','priority':i,'when':{'kind':'contains','value':str(i)},
    'blocks':[{'key':f'b{n}','kind':'map_ecs','target':field,'source':{'literal':''},'required':False}
              for n,field in enumerate(targets)]} for i in range(16)]}
  remaining=200000-len(json.dumps(rule).encode())
  for variant in rule['variants']:
   for block in variant['blocks']:
    block['source']['literal']='x'*min(remaining,2000)
    remaining-=len(block['source']['literal'])
  assert not remaining
  compile_rule(rule,PackagedEcsCatalog.load())
  large=Normalizer(id=uuid4(),name='Large catalog',rule=rule)
  s.add(large);s.flush()
  source=Source(id=uuid4(),name='Large history',connection_id=connection.id,topic_name=str(uuid4()),is_enabled=False,normalizer_id=large.id)
  s.add(source);s.flush()
  large_source=str(source.id)
  writer=SqlAlchemyProcessingRepository(s)
  for offset in range(1029):
   now=datetime.now(UTC)
   row=dict(connection_id=connection.id,source_id=source.id,kafka_topic=source.topic_name,
            kafka_partition=0,kafka_offset=offset,backend_received_at=now,backend_processed_at=now)
   record=ProcessedKafkaRecord(id=uuid4(),connection_identity=connection.id,kafka_topic_identity=large_source,result_status='complete',**row)
   document={'host':{'name':'rare'}} if offset==1028 else {'message':'a'*65400}
   event=ParsedLog(normalizer_version=1,normalizer_name=large.name,source_name=source.name,
                   connection_name=connection.name,deduplication_key=str(record.id),
                   fluent_bit_collected_at=now,raw='synthetic',ecs_data=document,**row)
   assert writer.store_event(record,event)
 progress=s.get(ReplicationProgress,1)
 print(json.dumps({'sources':sources[:2],'saved_window_sources':sources[2:],'empty_source':empty_source,'large_source':large_source,'normalizer':normalizer_id,'connection':str(connection.id),'verified_from':progress.availability_verified_from_at.isoformat()}))
db.dispose()
"""
    # argv contains only synthetic credentials for this disposable profile.
    output = command([*compose, "exec", "-T", "-e", f"SMOKE_USER={username}", "-e", f"SMOKE_CATALOG={int(prepare_only or browser is not None)}",
        "-e", f"SMOKE_PASSWORD={password}", "-e", f"SMOKE_SAVED_WINDOW={int(saved_window)}", "api", "python", "-c", setup], env=env, capture=True)
    data = json.loads(output.strip().splitlines()[-1])
    verified = datetime.fromisoformat(data["verified_from"])
    # The event was created in 2000 and loaded by this run. Its event-time
    # window must stay in 2000 regardless of the WAL commit date below.
    anchor = datetime(2000, 1, 1, tzinfo=UTC)
    committed = seed_events(compose, env, command, data["sources"], anchor)
    assert committed >= verified, "Seed commit precedes verified capture history"
    fixture = {"username": username, "password": password, "sources": data["sources"],
               "empty_source": data["empty_source"], "anchor": anchor.isoformat()}
    if saved_window:
        fixture["saved_window_sources"] = data["saved_window_sources"]
        fixture["large_source"] = data["large_source"]
    return fixture


def prepare_saved_window_fixture(compose, env, command, path):
    fixture = json.loads(path.read_text(encoding="utf-8"))
    sources = fixture.pop("saved_window_sources")
    # A one-second grid with a fresh archive stays within the 512-index
    # reserve throughout the 120-second test, including on cold containers.
    anchor = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=10)
    seed_events(compose, env, command, sources, anchor)
    fixture["saved_window"] = {"sources": sources, "anchor": anchor.isoformat()}
    path.write_text(json.dumps(fixture), encoding="utf-8")


def seed_events(compose, env, command, sources, anchor):
    seed = """
import json,os
from datetime import UTC,datetime
from uuid import UUID,uuid4
from sqlalchemy import select
from app.config import settings
from app.db import Database
from app.models import Source,ParsedLog,ProcessedKafkaRecord
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.normalization.convert import convert_value
from app.ecs import PackagedEcsCatalog
db=Database(settings.database_url)
catalog=PackagedEcsCatalog.load()
created=convert_value(catalog.get('event.created'),'2000-01-01T05:21:10+05:21:10')
import time
if os.environ.get('SMOKE_START'):
 start=datetime.fromisoformat(os.environ['SMOKE_START'])
 while datetime.now(UTC)<start:
  time.sleep(.01)
offset=int(os.environ.get('SMOKE_OFFSET','1'))
with db.session_factory.begin() as s:
 for index,source_id in enumerate(json.loads(os.environ['SMOKE_SOURCES'])):
  source=s.scalar(select(Source).where(Source.id==UUID(source_id)).with_for_update(read=True))
  now=datetime.now(UTC);rid=uuid4()
  record=ProcessedKafkaRecord(id=rid,connection_id=source.connection_id,connection_identity=source.connection_id,kafka_topic_identity=source_id,source_id=source.id,kafka_topic=source.topic_name,kafka_partition=0,kafka_offset=offset,result_status='complete',backend_received_at=now,backend_processed_at=now)
  ecs={'@timestamp':os.environ['SMOKE_EVENT_AT'],'source':{'ip':'192.0.2.1','bytes':120},'destination':{'bytes':60},'cloud':{'entity':{'attributes':{'managed':True}}}}
  ecs.update({'event':{'category':['authentication'],'outcome':'failure'},'user':{'id':'synthetic-user'}} if index==0 else {'event':{'category':['web']},'http':{'request':{'method':'GET'}},'network':{'bytes':100}})
  ecs['event'].update({'created':created,'dataset':'synthetic_'+str(index),'action':'logon' if index==0 else 'request'})
  ecs.setdefault('user',{})['name']='Andrew'
  ecs['event']['start']=convert_value(catalog.get('event.start'),'0001-01-01T00:00:00Z' if index==0 else '9999-12-31T23:59:59.999999Z')
  ecs['event']['end']=convert_value(catalog.get('event.end'),'0001-01-01T00:00:00+01:00' if index==0 else '9999-12-31T23:59:59-01:00')
  event=ParsedLog(source_id=source.id,connection_id=source.connection_id,normalizer_version=1,normalizer_name='synthetic',source_name=source.name,connection_name='synthetic',kafka_topic=source.topic_name,kafka_partition=0,kafka_offset=offset,deduplication_key=str(rid),fluent_bit_collected_at=now,backend_received_at=now,backend_processed_at=now,raw='synthetic',ecs_data=ecs)
  assert SqlAlchemyProcessingRepository(s).store_event(record,event)
db.dispose()
"""
    command([*compose, "exec", "-T", "-e", "SMOKE_SOURCES=" + json.dumps(sources),
             "-e", "SMOKE_EVENT_AT=" + anchor.isoformat(), "-e", "SMOKE_OFFSET=0",
             "api", "python", "-c", seed], env=env)
    # Keep the real WAL materialization gate. Commit proves delivery of this
    # fixture; it does not choose the event-time anchor or preview interval.
    materialized = """
import json,os,time
from uuid import UUID
from sqlalchemy import select
from app.config import settings
from app.db import Database
from app.models import AvailabilityMarker
sources=[UUID(value) for value in json.loads(os.environ['SMOKE_SOURCES'])]
db=Database(settings.database_url);deadline=time.monotonic()+20
while True:
 with db.session_factory() as s:
  values=s.scalars(select(AvailabilityMarker.availability_at).where(AvailabilityMarker.kind=='event',AvailabilityMarker.source_identity.in_(sources))).all()
 if len(values)==len(sources) and all(value is not None for value in values):
  assert len(set(values))==1, 'Synthetic sources did not share one commit'
  print(values[0].isoformat());break
 assert time.monotonic()<deadline, 'Seed event WAL markers were not materialized'
 time.sleep(.05)
db.dispose()
"""
    committed = command([*compose, "exec", "-T", "-e", "SMOKE_SOURCES=" + json.dumps(sources),
                         "api", "python", "-c", materialized], env=env, capture=True)
    commit_time = datetime.fromisoformat(committed.strip().splitlines()[-1])
    print(f"Synthetic seed: requested_start={anchor.isoformat()}, materialized_commit={commit_time.isoformat()}", flush=True)
    assert anchor + timedelta(seconds=1) < commit_time
    return commit_time
