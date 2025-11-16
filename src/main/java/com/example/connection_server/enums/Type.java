package com.example.connection_server.enums;

public enum Type {
    REGISTER("REGISTER"), CALL("CALL"), ANSWER("ANSWER"), HANGUP("HANGUP"), ICE_CANDIDATE("ICE_CANDIDATE"), REJECT("REJECT");
    final String value;
    Type(String value) {
        this.value = value;
    }
    public String getValue() {
        return value;
    }
}
