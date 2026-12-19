import os,time,requests
URL=os.getenv("CONNECT_URL","http://localhost:8083")
NAME="bank-cdc"
TOPIC="bank.public.transactions"
def configure():
    config={
      "connector.class":"io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname":os.getenv("POSTGRES_HOST","postgres"),"database.port":"5432",
      "database.user":os.getenv("BANK_DB_USER","fraud"),"database.password":os.getenv("POSTGRES_PASSWORD","fraud_demo_admin"),
      "database.dbname":"bank","topic.prefix":"bank","plugin.name":"pgoutput",
      "slot.name":"bank_fraud_slot","publication.name":"bank_fraud_publication",
      "publication.autocreate.mode":"filtered","table.include.list":"public.transactions",
      "snapshot.mode":"initial","tombstones.on.delete":"false",
      "key.converter":"org.apache.kafka.connect.json.JsonConverter","key.converter.schemas.enable":"false",
      "value.converter":"org.apache.kafka.connect.json.JsonConverter","value.converter.schemas.enable":"false"}
    for i in range(90):
        try:
            r=requests.put(f"{URL}/connectors/{NAME}/config",json=config,timeout=10)
            r.raise_for_status(); break
        except requests.RequestException:
            if i==89: raise
            time.sleep(3)
    for i in range(90):
        status=requests.get(f"{URL}/connectors/{NAME}/status",timeout=10).json()
        if status.get("connector",{}).get("state")=="RUNNING" and any(t["state"]=="RUNNING" for t in status.get("tasks",[])):
            print(status); return
        if any(t["state"]=="FAILED" for t in status.get("tasks",[])): raise RuntimeError(str(status))
        time.sleep(3)
    raise TimeoutError("Debezium task did not start")
if __name__=="__main__": configure()
