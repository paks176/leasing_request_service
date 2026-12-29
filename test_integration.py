import json, tempfile, threading, time, unittest, urllib.request, urllib.error, uuid
from pathlib import Path
from unittest.mock import patch
from server import Outbox, MaxClient, make_server, process_one, message
class MockMax:
    def __init__(self):self.messages=[];self.fail=True
    def send(self,text):
        if self.fail:raise RuntimeError("http_503")
        self.messages.append(text)
class Integration(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.db=Outbox(Path(self.temp.name)/"queue.db")
        self.origin="http://localhost:9000";self.s=make_server(("127.0.0.1",0),self.db,[self.origin])
        self.thread=threading.Thread(target=self.s.serve_forever,daemon=True);self.thread.start()
        self.url=f"http://127.0.0.1:{self.s.server_port}"
        self.payload=dict(id=str(uuid.uuid4()),phone="+79000000000",name="Тест",inn="0000000000",product="heavy",detail="construction",graph="season",source="schedule",requestType="quote",utm={"utm_source":"yandex","utm_campaign":"test"},consent=True)
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.temp.cleanup()
    def post(self,p,origin=None):
        req=urllib.request.Request(self.url+"/api/requests",data=json.dumps(p).encode(),headers={"Content-Type":"application/json","Origin":origin or self.origin})
        try:
            with urllib.request.urlopen(req) as r:return r.status,json.load(r)
        except urllib.error.HTTPError as e:return e.code,json.load(e)
    def test_delivery_retry_and_idempotency(self):
        self.assertEqual(self.post(self.payload)[0],202)
        self.assertEqual(self.post(self.payload)[0],202)
        self.assertEqual(self.db.summary(),{"pending":1})
        mock=MockMax();self.assertTrue(process_one(self.db,mock))
        self.assertEqual(self.db.summary(),{"pending":1})
        with self.db.connect() as c:c.execute("UPDATE requests SET next_try=?",(time.time()-1,))
        # simulate process restart
        db=Outbox(self.db.path);mock.fail=False;self.assertTrue(process_one(db,mock))
        self.assertEqual(db.summary(),{"delivered":1})
        self.assertEqual(len(mock.messages),1)
        for word in ("Тест","+79000000000","0000000000","Спецтехника","Строительная","Сезонный","yandex",self.payload["id"]):self.assertIn(word,mock.messages[0])
        self.assertFalse(process_one(db,mock))
        self.assertEqual(self.post(self.payload)[0],202);self.assertEqual(db.summary(),{"delivered":1})
        with db.connect() as c:self.assertEqual(c.execute("SELECT payload FROM requests").fetchone()[0],"{}")
    def test_invalid_and_cross_origin(self):
        self.assertEqual(self.post({**self.payload,"consent":False})[0],400)
        self.assertEqual(self.post({**self.payload,"phone":"123"})[0],400)
        self.assertEqual(self.post(self.payload,"https://other.invalid")[0],403)
        self.assertEqual(self.db.summary(),{})
    def test_static_and_private(self):
        with urllib.request.urlopen(self.url+"/") as r:self.assertIn("FAST",r.read().decode())
        for path in ("/api/requests","/server.py","/private/requests.sqlite3"):
            with self.assertRaises(urllib.error.HTTPError) as e:urllib.request.urlopen(self.url+path)
            self.assertEqual(e.exception.code,404)
    def test_actual_http_parameters(self):
        import io
        response=io.BytesIO(b'{"message":{"body":{"mid":"test"}}}')
        with patch("urllib.request.urlopen",return_value=response) as f:
            MaxClient("not-a-real-token","12345").send("TEST")
            req=f.call_args.args[0]
            self.assertIn("platform-api2.max.ru/messages?user_id=12345",req.full_url)
            self.assertEqual(req.get_header("Authorization"),"not-a-real-token")
            self.assertEqual(json.loads(req.data),{"text":"TEST"})
if __name__=="__main__":unittest.main(verbosity=2)
