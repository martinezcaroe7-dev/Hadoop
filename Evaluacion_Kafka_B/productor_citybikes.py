import json, time, requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_martinezcaroe7-dev"

productor = KafkaProducer(
    bootstrap_servers="kafka:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"))

for ciclo in range(3):
    estaciones = requests.get(URL, timeout=20).json()["data"]["stations"]
    captura = int(time.time())
    for e in estaciones:
        registro = {
            "station_id": str(e["station_id"]),
            "num_bikes_available": e["num_bikes_available"],
            "num_docks_available": e["num_docks_available"],
            "last_reported": e["last_reported"],
            "fecha_captura": captura}
        conf = productor.send(TOPICO, key=registro["station_id"], value=registro).get(timeout=20)
        print(registro["station_id"], "particion", conf.partition, "offset", conf.offset)
    print("Consulta", ciclo + 1, "publicadas:", len(estaciones))
    if ciclo < 3 - 1:
        time.sleep(60)
productor.flush()
