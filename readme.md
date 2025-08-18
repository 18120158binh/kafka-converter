# Usage 
```
  curl -i http://localhost:8083/connectors -H "Content-Type: application/json" -X POST -d '{
    "name":"starrocks-kafka-connector",
    "config":{
    "connector.class":"com.starrocks.connector.kafka.StarRocksSinkConnector",
    "topics":"snowplow.good.events.1000",
    "key.converter":"org.apache.kafka.connect.storage.StringConverter",
    "value.converter":"com.vn.fpt.cads.kafka.converter.ThriftConverter",
    "key.converter.schemas.enable":"true",
    "value.converter.schemas.enable":"false",
    "starrocks.http.url":"starrocks-fe:8030",
    "starrocks.topic2table.map":"snowplow.good.events.1000:snowplow_events",
    "starrocks.username":"root",
    "starrocks.password":"",
    "starrocks.database.name":"test_db",
    "sink.properties.strip_outer_array":"true"
    }
  }'
```
