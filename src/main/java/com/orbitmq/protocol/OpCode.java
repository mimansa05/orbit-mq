package com.orbitmq.protocol;

public enum OpCode {
    PRODUCE((byte) 0),
    FETCH((byte) 1),
    CREATE_TOPIC((byte) 2),
    ACK((byte) 3),
    FETCH_FOR_GROUP((byte) 4),
    COMMIT_OFFSET((byte) 5);

    public final byte code;
    OpCode(byte code) { this.code = code; }

    public static OpCode fromByte(byte b) {
        for (OpCode op : values()) if (op.code == b) return op;
        throw new IllegalArgumentException("Unknown opcode: " + b);
    }
}