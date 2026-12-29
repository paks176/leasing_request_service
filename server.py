"""Private outbox for FAST Leasing requests. Python 3.10+ standard library."""
import argparse, datetime as dt, json, os, re, secrets, sqlite3, ssl, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from collections import defaultdict, deque
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo
ROOT = Path(__file__).resolve().parent
PUBLIC_DIR = Path("/var/www/fastleasing/origin/master/frontend/src")
CATALOGUE = json.loads(re.search(r'<script type="application/json" id="catalogue">(.*?)</script>', (PUBLIC_DIR / "index.html").read_text(encoding="utf-8"), re.S)[1])["programs"]
SOURCES = {"header":"Заказать звонок — шапка","mobile":"Заказать звонок — мобильное меню","hero":"Первый экран","purpose":"Выбор имущества","scenario":"Что входит в расчёт","schedule":"График платежей","faq":"Вопросы и ответы","end":"Форма в контактах"}
GRAPHS = {"even":"Равномерный","less":"Убывающий","season":"Сезонный"}
UTM_KEYS = ("utm_source","utm_medium","utm_campaign","utm_content","utm_term","yclid")
MAX_API = "https://platform-api2.max.ru"
def validate(p):
    if not isinstance(p,dict): raise ValueError("JSON object required")
    try:
        uid = str(uuid.UUID(p["id"]))
        if uid != p["id"]: raise ValueError("id")
        phone,name,inn = (p[k] for k in ("phone","name","inn"))
        if not isinstance(phone,str) or not re.fullmatch(r"\+7[0-9]{10}",phone): raise ValueError("phone")
        if not isinstance(name,str): raise ValueError("name")
        name=name.strip()
        if not 1<=len(name)<=64 or not any(c.isalpha() for c in name) or not all(c.isalpha() or c in " .’'-" for c in name): raise ValueError("name")
        if not isinstance(inn,str) or not re.fullmatch(r"[0-9]{10}(?:[0-9]{2})?",inn): raise ValueError("inn")
        product, detail, graph, source, kind = (p.get(k) for k in ("product","detail","graph","source","requestType"))
        if product not in CATALOGUE or source not in SOURCES or graph not in (None,*GRAPHS): raise ValueError("selection")
        if detail is not None and detail not in {x[0] for x in CATALOGUE[product]["choices"]}: raise ValueError("detail")
        if kind != ("callback" if source in ("header","mobile","faq") else "quote") or p.get("consent") is not True: raise ValueError("consent/type")
        raw=p.get("utm",{})
        if not isinstance(raw,dict): raise ValueError("utm")
        utm={k:re.sub(r"[\x00-\x1f\x7f<>]","",raw[k])[:140] for k in UTM_KEYS if isinstance(raw.get(k),str) and raw[k]}
    except (KeyError,TypeError,AttributeError) as e: raise ValueError("invalid fields") from e
    return dict(id=uid,phone=phone,name=name,inn=inn,product=product,detail=detail,graph=graph,source=source,requestType=kind,utm=utm,consent=True)
def message(p, created):
    prog=CATALOGUE[p["product"]]
    detail=next((x[1] for x in prog["choices"] if x[0]==p["detail"]), "Не уточнён")
    date=dt.datetime.fromtimestamp(created, ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y %H:%M МСК")
    lines=["🟢 Новая заявка FAST Лизинг", "", "Дата: "+date, "Тип: "+("Обратный звонок" if p["requestType"]=="callback" else "Расчёт лизинга"), "Имя: "+p["name"], "Телефон: "+p["phone"], "ИНН: "+p["inn"], "", "Направление: "+prog["name"], "Предмет: "+detail, "График: "+GRAPHS.get(p["graph"],"Не выбран"), "Источник: "+SOURCES[p["source"]], "Согласие на обработку данных: Да"]
    if p["utm"]: lines += ["", "Рекламные метки:", *[f"{k}: {v}" for k,v in p["utm"].items()]]
    lines += ["", "ID заявки: "+p["id"]]
    return "\n".join(lines)
class Outbox:
    def __init__(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        with self.connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("""CREATE TABLE IF NOT EXISTS requests(id TEXT PRIMARY KEY,payload TEXT NOT NULL,created REAL NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,next_try REAL NOT NULL,delivered REAL,last_error TEXT)""")
        os.chmod(self.path,0o600)
    def connect(self): return sqlite3.connect(self.path,timeout=10)
    def put(self,p):
        data=json.dumps(p,ensure_ascii=False,sort_keys=True,separators=(",",":"));now=time.time()
        with self.connect() as c:
            inserted=c.execute("INSERT OR IGNORE INTO requests(id,payload,created,next_try) VALUES(?,?,?,?)",(p["id"],data,now,now)).rowcount
            if not inserted:
                old=c.execute("SELECT payload FROM requests WHERE id=?",(p["id"],)).fetchone()
                if old[0] not in (data,"{}"): raise ValueError("duplicate id")
            return bool(inserted)
    def due(self):
        with self.connect() as c:
            return c.execute("SELECT id,payload,created,attempts FROM requests WHERE delivered IS NULL AND next_try<=? ORDER BY created LIMIT 1",(time.time(),)).fetchone()
    def finish(self,uid):
        with self.connect() as c: c.execute("UPDATE requests SET delivered=?,payload='{}',last_error=NULL WHERE id=?",(time.time(),uid))
    def fail(self,uid,n,reason):
        delay=min(3600,2**min(n+1,12)*5)
        with self.connect() as c: c.execute("UPDATE requests SET attempts=?,next_try=?,last_error=? WHERE id=?",(n+1,time.time()+delay,reason,uid))
    def cleanup(self):
        with self.connect() as c: c.execute("DELETE FROM requests WHERE delivered IS NOT NULL AND delivered<?",(time.time()-30*86400,))
    def summary(self):
        with self.connect() as c: return dict(c.execute("SELECT CASE WHEN delivered IS NULL THEN 'pending' ELSE 'delivered' END,COUNT(*) FROM requests GROUP BY 1").fetchall())
class MaxClient:
    def __init__(self, token, user_id, ca_file=None):
        self.token=token;self.user_id=user_id
        self.context=ssl.create_default_context()
        if ca_file:self.context.load_verify_locations(cafile=ca_file)
    def send(self,text):
        url=MAX_API+"/messages?"+urllib.parse.urlencode({"user_id":self.user_id,"disable_link_preview":"true"})
        req=urllib.request.Request(url,data=json.dumps({"text":text},ensure_ascii=False).encode(),headers={"Authorization":self.token,"Content-Type":"application/json"},method="POST")
        try:
            with urllib.request.urlopen(req,timeout=12,context=self.context) as r:
                body=json.loads(r.read(1024*1024))
                if not isinstance(body,dict) or not isinstance(body.get("message"),dict): raise RuntimeError("unexpected_response")
        except urllib.error.HTTPError as e: raise RuntimeError("http_"+str(e.code)) from None
        except (urllib.error.URLError,TimeoutError,ValueError) as e: raise RuntimeError("transport_error") from None
def process_one(outbox, client):
    row=outbox.due()
    if not row:return False
    uid,payload,created,n=row
    try: client.send(message(json.loads(payload),created))
    except Exception as e:
        reason=str(e) if re.fullmatch(r"(?:http_\d{3}|transport_error|unexpected_response)",str(e)) else "delivery_error"
        outbox.fail(uid,n,reason)
        print(f"MAX delivery retry: {reason}, attempt {n+1}",flush=True)
    else: outbox.finish(uid)
    return True
def worker(outbox,client,stop):
    last=0
    while not stop.is_set():
        try:
            if time.monotonic()-last>3600:outbox.cleanup();last=time.monotonic()
            busy=process_one(outbox,client)
        except Exception:
            print("Outbox temporary error; will retry",flush=True);busy=False
        stop.wait(.65 if busy else 2)
class Rate:
    def __init__(self):
        self.lock=threading.Lock();self.hits=defaultdict(deque)
    def allow(self,key):
        now=time.monotonic()
        with self.lock:
            for k in list(self.hits):
                q=self.hits[k]
                while q and now-q[0]>600:q.popleft()
                if not q:del self.hits[k]
            if key not in self.hits and len(self.hits)>=20000:return False
            q=self.hits[key]
            if len(q)>=10:return False
            q.append(now);return True
class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kw):
        super().__init__(*args, directory=str(PUBLIC_DIR), **kw)
    def log_message(self,*args):pass
    def end_headers(self):
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Referrer-Policy","same-origin")
        super().end_headers()
    def reply(self,status,data):
        b=json.dumps(data).encode();self.send_response(status);self.send_header("Content-Type","application/json");self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(b)));self.end_headers();self.wfile.write(b)
    def list_directory(self,path):self.send_error(404);return None
    def do_GET(self):
        if urllib.parse.urlsplit(self.path).path.startswith("/api/"):self.reply(404,{"ok":False});return
        super().do_GET()
    def do_POST(self):
        if self.path!="/api/requests":self.reply(404,{"ok":False});return
        if self.headers.get("Origin") not in self.server.origins: self.reply(403,{"ok":False});return
        if self.headers.get("Content-Type","").split(";")[0].strip().lower()!="application/json":self.reply(415,{"ok":False});return
        peer=self.client_address[0]
        if self.server.trust_proxy and peer in ("127.0.0.1","::1"):peer=self.headers.get("X-Real-IP",peer)[:64]
        if not self.server.rate.allow(peer):self.reply(429,{"ok":False});return
        try:
            size=int(self.headers.get("Content-Length","0"))
            if not 0<size<=8192:self.reply(413,{"ok":False});return
            self.connection.settimeout(8)
            p=validate(json.loads(self.rfile.read(size)))
            self.server.outbox.put(p)
        except (ValueError,TypeError,UnicodeDecodeError,TimeoutError):self.reply(400,{"ok":False});return
        except Exception:self.reply(503,{"ok":False});return
        self.reply(202,{"ok":True,"id":p["id"]})
def make_server(addr,outbox,origins,trust_proxy=False):
    server=ThreadingHTTPServer(addr,Handler);server.outbox=outbox;server.origins=set(origins);server.trust_proxy=trust_proxy;server.rate=Rate();return server
def config():
    token=os.environ.get("MAX_BOT_TOKEN","").strip();user=os.environ.get("MAX_USER_ID","").strip()
    if not token or not re.fullmatch(r"[1-9][0-9]{0,18}",user):raise SystemExit("Set MAX_BOT_TOKEN and MAX_USER_ID in protected environment")
    return MaxClient(token,user,os.environ.get("MAX_CA_FILE") or None)
def main():
    parser=argparse.ArgumentParser();parser.add_argument("command",choices=["serve","status","test-message"]);args=parser.parse_args()
    os.umask(0o077)
    if args.command=="test-message":
        config().send("Проверка подключения FAST Лизинг. Тестовое сообщение, данных клиента нет.");print("Test message delivered.");return
    outbox=Outbox(os.environ.get("FAST_DATA_DIR",str(ROOT/"private"))+"/requests.sqlite3")
    if args.command=="status":print(outbox.summary());return
    client=config()
    origins=[s.strip().rstrip("/") for s in os.environ.get("FAST_ORIGINS","https://fastleasing.ru,https://www.fastleasing.ru").split(",") if s.strip()]
    addr=("127.0.0.1",int(os.environ.get("FAST_PORT","8088")))
    server=make_server(addr,outbox,origins,trust_proxy=os.environ.get("FAST_TRUST_PROXY")=="1")
    stop=threading.Event();threading.Thread(target=worker,args=(outbox,client,stop),daemon=True).start()
    print("FAST website listening on "+str(addr),flush=True)
    try:server.serve_forever()
    finally:stop.set();server.server_close()
if __name__=="__main__":main()
