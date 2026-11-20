package com.p2p.protocol;

/** 信令消息类型常量（信封中的 type 字段）。 */
public final class MsgType {
    public static final String REGISTER = "REGISTER";
    public static final String REGISTER_OK = "REGISTER_OK";
    public static final String HEARTBEAT = "HEARTBEAT";
    public static final String FILE_UPDATE = "FILE_UPDATE";
    public static final String SEARCH = "SEARCH";
    public static final String SEARCH_RESULT = "SEARCH_RESULT";
    public static final String FILE_META = "FILE_META";
    public static final String FILE_META_RESULT = "FILE_META_RESULT";
    public static final String CONNECT_REQUEST = "CONNECT_REQUEST";
    public static final String CANDIDATES = "CANDIDATES";
    public static final String CONNECT_RESULT = "CONNECT_RESULT";
    public static final String CREDIT_REPORT = "CREDIT_REPORT";
    public static final String ERROR = "ERROR";

    private MsgType() {
    }
}
