package com.orbitmq.client;

import com.orbitmq.protocol.ProtocolCodec;
import com.orbitmq.protocol.Request;

import java.io.*;
import java.net.Socket;

public class ConsumerClient {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public ConsumerClient(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    public void fetch(String topic, int partition, long offset, int maxBytes) throws IOException {
        Request request = new Request.Fetch(topic, partition, offset, maxBytes);
        byte[] frame = ProtocolCodec.encodeRequest(request);
        out.write(frame);
        out.flush();

        byte tag = in.readByte();
        if (tag == 2) { // fetch result
            int count = in.readInt();
            System.out.println("Fetched " + count + " records:");
            for (int i = 0; i < count; i++) {
                long recOffset = in.readLong();
                int keyLen = in.readInt();
                byte[] key = new byte[keyLen];
                in.readFully(key);
                int valLen = in.readInt();
                byte[] value = new byte[valLen];
                in.readFully(value);
                System.out.println("  offset=" + recOffset
                        + " key=" + new String(key)
                        + " value=" + new String(value));
            }
        } else if (tag == 1) { // error
            int len = in.readInt();
            byte[] msg = new byte[len];
            in.readFully(msg);
            throw new IOException("Broker error: " + new String(msg));
        } else {
            throw new IOException("Unexpected response tag: " + tag);
        }
    }
    public void fetchForGroup(String groupId, String topic, int partition, int maxBytes) throws IOException {
        Request request = new Request.FetchForGroup(groupId, topic, partition, maxBytes);
        byte[] frame = ProtocolCodec.encodeRequest(request);
        out.write(frame);
        out.flush();

        byte tag = in.readByte();
        if (tag == 2) {
            int count = in.readInt();
            System.out.println("Fetched " + count + " records for group '" + groupId + "':");
            for (int i = 0; i < count; i++) {
                long recOffset = in.readLong();
                int keyLen = in.readInt();
                byte[] key = new byte[keyLen];
                in.readFully(key);
                int valLen = in.readInt();
                byte[] value = new byte[valLen];
                in.readFully(value);
                System.out.println("  offset=" + recOffset + " key=" + new String(key) + " value=" + new String(value));
            }
        } else if (tag == 1) {
            int len = in.readInt();
            byte[] msg = new byte[len];
            in.readFully(msg);
            throw new IOException("Broker error: " + new String(msg));
        }
    }

    public void close() throws IOException {
        socket.close();
    }

    public static void main(String[] args) throws IOException {
        ConsumerClient client = new ConsumerClient("localhost", 9092);

        // first call: no offset committed yet, reads from 0
        client.fetchForGroup("order-processors", "orders", 0, 4096);

        // second call: should return 0 records, since offset auto-advanced past what we already read
        client.fetchForGroup("order-processors", "orders", 0, 4096);

        client.close();
    }
}