"""Unprivileged pre-publication client for the separated Knowledge broker."""
import hashlib,json,os,pathlib,re,secrets,urllib.request
POLICY=pathlib.Path('/etc/hermes/knowledge-bootstrap-local.json')

def policy():
 if not POLICY.exists():return None
 if POLICY.is_symlink():raise ValueError('Knowledge policy must not be a symlink')
 s=POLICY.stat()
 if s.st_uid!=0 or s.st_mode&0o022:raise ValueError('Knowledge policy is not protected')
 p=json.loads(POLICY.read_text())
 if p.get('enabled') is not True or p.get('version')!=1:raise ValueError('Knowledge bootstrap policy invalid')
 if p.get('broker')!='http://hermes-knowledge-bootstrap:8770':raise ValueError('Knowledge broker route invalid')
 return p

def deny_alternate_ingress():
 if policy() is not None:
  raise ValueError('Knowledge bootstrap requires profile create/clone; import or distribution install is not supported while this policy is enabled')

class _NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self, req, fp, code, msg, headers, newurl):
  return None

def _open_provision(req):
 # The nonce is identity-scoped; never send it through environment proxies or redirects.
 opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())
 return opener.open(req,timeout=180)

class _NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self, req, fp, code, msg, headers, newurl):
  return None

def _open_provision(req):
 # The nonce is identity-scoped; never send it through environment proxies or redirects.
 opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),_NoRedirect())
 return opener.open(req,timeout=180)

def prepare(name,stage):
 p=policy()
 if p is None:return
 if not re.fullmatch(r'[a-z][a-z0-9_-]{0,63}',name):raise ValueError('Knowledge profile invalid')
 stage=pathlib.Path(stage)
 for path in [stage,stage/'config.yaml',stage/'.env',stage/'skills',stage/'skills/knowledge-write',stage/'skills/knowledge-write/SKILL.md']:
  if path.is_symlink():raise ValueError('Knowledge stage contains unsafe symlink')
 skill=pathlib.Path(p['skill_file']);data=skill.read_bytes()
 if hashlib.sha256(data).hexdigest()!=p['skill_sha256']:raise ValueError('Knowledge skill integrity failed')
 nonce=secrets.token_hex(32);request=stage/'.knowledge-provision-request.json'
 if request.exists():raise ValueError('Knowledge stage already has a request')
 fd=os.open(request,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600)
 with os.fdopen(fd,'w') as f:json.dump({'profile':name,'nonce':nonce},f)
 try:
  payload=json.dumps({'profile':name,'stage':stage.name,'nonce':nonce}).encode()
  req=urllib.request.Request(p['broker']+'/provision',data=payload,headers={'Content-Type':'application/json'})
  with _open_provision(req) as response:r=json.load(response)
  expected=p['broker']+'/mcp/'+name
  if r.get('profile')!=name or r.get('ready') is not True or r.get('endpoint')!=expected:raise ValueError('Knowledge provisioning readiness failed')
  cap=r.get('capability','')
  if not re.fullmatch(r'[A-Za-z0-9_-]{43}',cap):raise ValueError('Knowledge capability invalid')
  import hermes_yaml as yaml
  path=stage/'config.yaml';cfg=yaml.safe_load(path.read_text()) or {}
  cfg.setdefault('mcp_servers',{})['knowledge']={'url':expected,'headers':{'Authorization':'Bearer ${env:HK_KNOWLEDGE_CAP}'},'tools':{'include':['knowledge_search','knowledge_status','knowledge_write']}}
  skills=cfg.setdefault('skills',{});skills['disabled']=[v for v in skills.get('disabled',[]) if v!='knowledge-write']
  # Capability is newly derived per identity; no existing bearer is copied.
  fd=os.open(stage/'.env',os.O_WRONLY|os.O_CREAT|os.O_APPEND|os.O_NOFOLLOW,0o600)
  with os.fdopen(fd,'a') as f:f.write('\nHK_KNOWLEDGE_CAP='+cap+'\n');os.fchmod(f.fileno(),0o600)
  target=stage/'skills/knowledge-write';target.mkdir(parents=True,exist_ok=True);(target/'SKILL.md').write_bytes(data)
  path.write_text(yaml.safe_dump(cfg,allow_unicode=True,sort_keys=False));os.chmod(path,0o600)
  (stage/'.knowledge-bootstrap.json').write_text(json.dumps({'version':1,'profile':name,'ready':True,'broker':p['broker'],'skill_sha256':p['skill_sha256']}))
 except Exception:
  raise ValueError('Knowledge bootstrap failed before publication; retry creation when broker is ready') from None
 finally:request.unlink(missing_ok=True)
