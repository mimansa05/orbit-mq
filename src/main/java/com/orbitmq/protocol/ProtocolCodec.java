package com.orbitmq.protocol;

import java.io.*;
import java.nio.charset.StandardCharsets;

public class ProtocolCodec {

    // ---------- REQUEST ENCODING (client side) ----------

    public static byte[] encodeRequest(Request req) throws IOException {
        ByteArrayOutputStream payloadOut = new ByteArrayOutputStream();
        DataOutputStream payload = new DataOutputStream(payloadOut);
        OpCode opCode;

        if (req instanceof Request.Produce p) {
            opCode = OpCode.PRODUCE;
            writeString(payload, p.topic());
            payload.writeInt(p.partition());
            writeBytes(payload, p.key());
            writeBytes(payload, p.value());

        } else if (req instanceof Request.Fetch f) {
            opCode = OpCode.FETCH;
            writeString(payload, f.topic());
            payload.writeInt(f.partition());
            payload.writeLong(f.offset());
            payload.writeInt(f.maxBytes());

        } else if (req instanceof Request.CreateTopic c) {
            opCode = OpCode.CREATE_TOPIC;
            writeString(payload, c.topic());
            payload.writeInt(c.numPartitions());
        }
        else if (req instanceof Request.FetchForGroup fg) {
            opCode = OpCode.FETCH_FOR_GROUP;
            writeString(payload, fg.groupId());
            writeString(payload, fg.topic());
            payload.writeInt(fg.partition());
            payload.writeInt(fg.maxBytes());

        } else if (req instanceof Request.CommitOffset co) {
            opCode = OpCode.COMMIT_OFFSET;
            writeString(payload, co.groupId());
            writeString(payload, co.topic());
            payload.writeInt(co.partition());
            payload.writeLong(co.offset());

        }

        else {
            throw new IllegalArgumentException("Unknown request type: " + req);
        }

        byte[] payloadBytes = payloadOut.toByteArray();

        ByteArrayOutputStream frameOut = new ByteArrayOutputStream();
        DataOutputStream frame = new DataOutputStream(frameOut);
        int length = 1 + payloadBytes.length; // opcode byte + payload
        frame.writeInt(length);
        frame.writeByte(opCode.code);
        frame.write(payloadBytes);

        return frameOut.toByteArray();
    }

    // ---------- REQUEST DECODING (server side) ----------
    // Call this AFTER you've already read the 4-byte length and the
    // exact number of remaining bytes off the socket into `frameBody`
    // (opcode byte + payload). Framing/socket reads happen in Broker,
    // not here — this class only knows about bytes already in hand.

    public static Request decodeRequest(byte[] frameBody) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(frameBody));
        OpCode opCode = OpCode.fromByte(in.readByte());

        return switch (opCode) {
            case PRODUCE -> {
                String topic = readString(in);
                int partition = in.readInt();
                byte[] key = readBytes(in);
                byte[] value = readBytes(in);
                yield new Request.Produce(topic, partition, key, value);
            }
            case FETCH -> {
                String topic = readString(in);
                int partition = in.readInt();
                long offset = in.readLong();
                int maxBytes = in.readInt();
                yield new Request.Fetch(topic, partition, offset, maxBytes);
            }
            case CREATE_TOPIC -> {
                String topic = readString(in);
                int numPartitions = in.readInt();
                yield new Request.CreateTopic(topic, numPartitions);
            }
            case FETCH_FOR_GROUP -> {
                String groupId = readString(in);
                String topic = readString(in);
                int partition = in.readInt();
                int maxBytes = in.readInt();
                yield new Request.FetchForGroup(groupId, topic, partition, maxBytes);
            }
            case COMMIT_OFFSET -> {
                String groupId = readString(in);
                String topic = readString(in);
                int partition = in.readInt();
                long offset = in.readLong();
                yield new Request.CommitOffset(groupId, topic, partition, offset);
            }
            case ACK -> throw new IOException("ACK is not a client request opcode");
        };
    }

    // ---------- Primitive helpers ----------

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeBytes(DataOutputStream out, byte[] data) throws IOException {
        out.writeInt(data.length);
        out.write(data);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int len = in.readInt();
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return bytes;
    }
}
