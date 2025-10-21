import json, random, uuid, time
from datetime import datetime, timedelta
from kafka import KafkaProducer

NS="<<ns.servicebus.windows.net>>"
HUB="auth-events"
CONN="<<EH_CONNECTION_STRING>>"

producer = KafkaProducer(
  bootstrap_servers=[f"{NS}:9093"],
  security_protocol="SASL_SSL",
  sasl_mechanism="PLAIN",
  sasl_plain_username="$ConnectionString",
  sasl_plain_password=CONN,
  value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

mccs=["5411","5311","5812","5999","4829"]
channels=["POS","ECOM","ATM"]
cities=["Lima","Arequipa","Trujillo"]
merchants=["M12345","M77777","M55555"]

def one_event():
  now = datetime.utcnow() - timedelta(seconds=random.randint(0,60))
  amount = round(abs(random.gauss(120, 80)), 2)  # valores dispersos
  ev = {
    "event_id": str(uuid.uuid4()),
    "auth_ts": now.isoformat()+"Z",
    "card_id": "4111********"+str(random.randint(1000,9999)),
    "pan_hash": uuid.uuid4().hex,
    "account_id": f"ACC{random.randint(100000,999999)}",
    "customer_id": f"CUST{random.randint(10000,99999)}",
    "amount": amount,
    "currency": "PEN",
    "mcc": random.choice(mccs),
    "merchant_id": random.choice(merchants),
    "channel": random.choice(channels),
    "country": "PE",
    "city": random.choice(cities),
    "resp_code": random.choices(["APPROVED","DECLINED"], weights=[92,8])[0],
    "latency_ms": max(50, int(random.gauss(350,120))),
    "device_id": f"d-{random.randint(100,999)}",
    "entry_mode": random.choice(["CHIP","CONTACTLESS","MANUAL"])
  }
  # suciedad
  if random.random()<0.03: ev["auth_ts"]=(datetime.utcnow()+timedelta(minutes=5)).isoformat()+"Z"
  if random.random()<0.02: ev["amount"]=-1*abs(ev["amount"])
  return ev

if __name__=="__main__":
  while True:
    for _ in range(random.randint(3,8)):
      e = one_event()
      producer.send(HUB, e)
      print("sent:", e["event_id"], e["amount"], e["resp_code"])
    time.sleep(1)
