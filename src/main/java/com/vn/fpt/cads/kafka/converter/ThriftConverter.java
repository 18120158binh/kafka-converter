package com.vn.fpt.cads.kafka.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;
import org.apache.thrift.TException;
import org.apache.thrift.TDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * A Kafka Connect Converter to deserialize a Snowplow CollectorPayload,
 * which is a Thrift binary object containing a complex, nested JSON body.
 * This implementation mirrors the logic of the provided Python Flink UDTF.
 */
public class ThriftConverter implements Converter {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final Schema COMMON_SCHEMA = SchemaBuilder.struct().name("common_schema").optional()
            .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
            .field("data", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA).optional().build())
            .build();

    private static final Schema CO_TYPE = SchemaBuilder.struct().name("co_type").optional()
            .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
            .field("data", SchemaBuilder.array(COMMON_SCHEMA).optional().build())
            .build();

    private static final Schema UE_PR_TYPE = SchemaBuilder.struct().name("ue_pr_type").optional()
            .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
            .field("data", COMMON_SCHEMA).optional()
            .build();

    private static final Schema DATA_ROW_TYPE = SchemaBuilder.struct().name("data_row")
            .field("aid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("cd", Schema.OPTIONAL_STRING_SCHEMA)
            .field("cs", Schema.OPTIONAL_STRING_SCHEMA)
            .field("cx", CO_TYPE) // Nested Base64 JSON
            .field("ds", Schema.OPTIONAL_STRING_SCHEMA)
            .field("uid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("dtm", Schema.OPTIONAL_STRING_SCHEMA)
            .field("duid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("e", Schema.OPTIONAL_STRING_SCHEMA)
            .field("eid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("lang", Schema.OPTIONAL_STRING_SCHEMA)
            .field("p", Schema.OPTIONAL_STRING_SCHEMA)
            .field("ue_px", UE_PR_TYPE)
            .field("page", Schema.OPTIONAL_STRING_SCHEMA)
            .field("refr", Schema.OPTIONAL_STRING_SCHEMA)
            .field("res", Schema.OPTIONAL_STRING_SCHEMA)
            .field("sid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("stm", Schema.OPTIONAL_STRING_SCHEMA)
            .field("tna", Schema.OPTIONAL_STRING_SCHEMA)
            .field("tv", Schema.OPTIONAL_STRING_SCHEMA)
            .field("tz", Schema.OPTIONAL_STRING_SCHEMA)
            .field("url", Schema.OPTIONAL_STRING_SCHEMA)
            .field("vid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("vp", Schema.OPTIONAL_STRING_SCHEMA)
            .field("ue_pr", UE_PR_TYPE)
            .field("co", CO_TYPE)
            .build();

    private static final Schema BODY_TYPE = SchemaBuilder.struct().name("body_type")
            .field("data", SchemaBuilder.array(DATA_ROW_TYPE).optional().build())
            .build();

    public static final Schema RESULT_SCHEMA = SchemaBuilder.struct().name("collector_payload")
            .field("schema_str", Schema.OPTIONAL_STRING_SCHEMA)
            .field("ipAddress", Schema.OPTIONAL_STRING_SCHEMA)
            .field("timestamp", Schema.OPTIONAL_INT64_SCHEMA)
            .field("encoding", Schema.OPTIONAL_STRING_SCHEMA)
            .field("collector", Schema.OPTIONAL_STRING_SCHEMA)
            .field("userAgent", Schema.OPTIONAL_STRING_SCHEMA)
            .field("refererUri", Schema.OPTIONAL_STRING_SCHEMA)
            .field("path", Schema.OPTIONAL_STRING_SCHEMA)
            .field("querystring", Schema.OPTIONAL_STRING_SCHEMA)
            .field("body", BODY_TYPE).optional()
            .field("headers", SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().build())
            .field("contentType", Schema.OPTIONAL_STRING_SCHEMA)
            .field("hostname", Schema.OPTIONAL_STRING_SCHEMA)
            .field("networkUserId", Schema.OPTIONAL_STRING_SCHEMA)
            .build();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No configuration needed for this converter.
    }

    @Override
    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        throw new DataException("Serialization from Connect format to Thrift binary is not supported.");
    }

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        if (value == null) {
            return SchemaAndValue.NULL;
        }

        try {
            TDeserializer deserializer = new TDeserializer();
            CollectorPayload payload = new CollectorPayload();
            deserializer.deserialize(payload, value);

            Struct resultStruct = new Struct(RESULT_SCHEMA)
                    .put("schema_str", payload.getSchema())
                    .put("ipAddress", payload.getIpAddress())
                    .put("timestamp", payload.getTimestamp())
                    .put("encoding", payload.getEncoding())
                    .put("collector", payload.getCollector())
                    .put("userAgent", payload.getUserAgent())
                    .put("refererUri", payload.getRefererUri())
                    .put("path", payload.getPath())
                    .put("querystring", payload.getQuerystring())
                    .put("headers", payload.getHeaders())
                    .put("contentType", payload.getContentType())
                    .put("hostname", payload.getHostname())
                    .put("networkUserId", payload.getNetworkUserId());

            Struct bodyStruct = parseBody(payload.getBody());
            resultStruct.put("body", bodyStruct);

            return new SchemaAndValue(RESULT_SCHEMA, resultStruct);

        } catch (TException | IOException e) {
            throw new DataException("Failed to deserialize Thrift CollectorPayload from topic " + topic, e);
        }
    }

    private Struct parseBody(String bodyJson) throws IOException {
        Struct bodyStruct = new Struct(BODY_TYPE);
        if (bodyJson == null || bodyJson.isEmpty()) {
            return null;
        }

        JsonNode rootNode = OBJECT_MAPPER.readTree(bodyJson);
        JsonNode dataNode = rootNode.get("data");

        if (dataNode != null && dataNode.isArray()) {
            List<Struct> dataList = new ArrayList<>();
            for (JsonNode itemNode : (ArrayNode) dataNode) {
                Struct dataRowStruct = new Struct(DATA_ROW_TYPE);

                putField(dataRowStruct, "aid", itemNode); putField(dataRowStruct, "cd", itemNode);
                putField(dataRowStruct, "cs", itemNode); putField(dataRowStruct, "ds", itemNode);
                putField(dataRowStruct, "uid", itemNode); putField(dataRowStruct, "dtm", itemNode);
                putField(dataRowStruct, "duid", itemNode); putField(dataRowStruct, "e", itemNode);
                putField(dataRowStruct, "eid", itemNode); putField(dataRowStruct, "lang", itemNode);
                putField(dataRowStruct, "p", itemNode); putField(dataRowStruct, "page", itemNode);
                putField(dataRowStruct, "refr", itemNode); putField(dataRowStruct, "res", itemNode);
                putField(dataRowStruct, "sid", itemNode); putField(dataRowStruct, "stm", itemNode);
                putField(dataRowStruct, "tna", itemNode); putField(dataRowStruct, "tv", itemNode);
                putField(dataRowStruct, "tz", itemNode); putField(dataRowStruct, "url", itemNode);
                putField(dataRowStruct, "vid", itemNode); putField(dataRowStruct, "vp", itemNode);

                if (itemNode.has("cx")) {
                    String cxJson = new String(Base64.getDecoder().decode(itemNode.get("cx").asText()), StandardCharsets.UTF_8);
                    dataRowStruct.put("cx", parseCo(cxJson));
                }
                if (itemNode.has("ue_px")) {
                    String uePxJson = new String(Base64.getDecoder().decode(itemNode.get("ue_px").asText()), StandardCharsets.UTF_8);
                    dataRowStruct.put("ue_px", parseUePr(uePxJson));
                }
                if (itemNode.has("ue_pr")) {
                    dataRowStruct.put("ue_pr", parseUePr(itemNode.get("ue_pr").toString()));
                }
                if (itemNode.has("co")) {
                    dataRowStruct.put("co", parseCo(itemNode.get("co").toString()));
                }

                dataList.add(dataRowStruct);
            }
            bodyStruct.put("data", dataList);
        }
        return bodyStruct;
    }

    private Struct parseCo(String jsonStr) throws IOException {
        if (jsonStr == null || jsonStr.isEmpty()) return null;
        Struct coStruct = new Struct(CO_TYPE);
        JsonNode rootNode = OBJECT_MAPPER.readTree(jsonStr);
        coStruct.put("schema", rootNode.has("schema") ? rootNode.get("schema").asText() : null);

        JsonNode dataNode = rootNode.get("data");
        if (dataNode != null && dataNode.isArray()) {
            List<Struct> commonList = new ArrayList<>();
            for (JsonNode itemNode : (ArrayNode) dataNode) {
                commonList.add(buildCommonStruct(itemNode));
            }
            coStruct.put("data", commonList);
        }
        return coStruct;
    }

    private Struct parseUePr(String jsonStr) throws IOException {
        if (jsonStr == null || jsonStr.isEmpty()) return null;
        Struct uePrStruct = new Struct(UE_PR_TYPE);
        JsonNode rootNode = OBJECT_MAPPER.readTree(jsonStr);
        uePrStruct.put("schema", rootNode.has("schema") ? rootNode.get("schema").asText() : null);

        if (rootNode.has("data")) {
            uePrStruct.put("data", buildCommonStruct(rootNode.get("data")));
        }
        return uePrStruct;
    }

    private Struct buildCommonStruct(JsonNode dataNode) {
        Struct commonStruct = new Struct(COMMON_SCHEMA);
        commonStruct.put("schema", dataNode.has("schema") ? dataNode.get("schema").asText() : null);

        if (dataNode.has("data") && dataNode.get("data").isObject()) {
            Map<String, String> dataMap = new HashMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = dataNode.get("data").fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                dataMap.put(field.getKey(), field.getValue().asText());
            }
            commonStruct.put("data", dataMap);
        }
        return commonStruct;
    }

    private void putField(Struct struct, String fieldName, JsonNode node) {
        if (node.has(fieldName) && !node.get(fieldName).isNull()) {
            struct.put(fieldName, node.get(fieldName).asText());
        }
    }
}