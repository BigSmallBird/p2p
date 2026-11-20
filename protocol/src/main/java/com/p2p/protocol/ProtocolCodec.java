package com.p2p.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * 信封编解码：{ "type": ..., "reqId"?: ..., "payload": { ... } }
 * reqId 只属于信封，payload 里不再重复。
 */
public final class ProtocolCodec {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ProtocolCodec() {
    }

    public static String encode(String type, String reqId, Object payload) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("type", type);
        if (reqId != null) {
            root.put("reqId", reqId);
        }
        root.set("payload", payload == null ? MAPPER.createObjectNode() : MAPPER.valueToTree(payload));
        return root.toString();
    }

    public static JsonNode read(String json) throws JsonProcessingException {
        return MAPPER.readTree(json);
    }

    public static ObjectMapper mapper() {
        return MAPPER;
    }
}
