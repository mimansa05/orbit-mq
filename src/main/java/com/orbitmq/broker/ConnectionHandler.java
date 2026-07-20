package com.orbitmq.broker;

import com.orbitmq.log.Partition;
import com.orbitmq.log.Record;
import com.orbitmq.log.Topic;
import com.orbitmq.protocol.ProtocolCodec;
import com.orbitmq.protocol.Request;

import java.io.*;
import java.net.Socket;
import java.util.List;

public class ConnectionHandler implements Runnable {

    private final Socket socket;
    private final Broker broker;

    public ConnectionHandler(Socket socket, Broker broker) {
        this.socket = socket;
        this.broker = broker;
    }

    @Override
    public void run() {
        try (
                DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))
        ) {
            while (true) {
                int length = in.readInt();          // throws EOFException when client disconnects
                byte[] frameBody = new byte[length];
                in.readFully(frameBody);             // loops until fully read — required, not optional

                Request request = ProtocolCodec.decodeRequest(frameBody);
                handleRequest(request, out);
                out.flush();
            }
        } catch (EOFException e) {
            // client disconnected normally
        } catch (IOException e) {
            System.err.println("Connection error: " + e.getMessage());
        } finally {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private void handleRequest(Request request, DataOutputStream out) throws IOException {
        if (request instanceof Request.Produce p) {
            Topic topic = broker.getOrCreateTopic(p.topic(), 1); // default 1 partition if not explicitly created
            Partition partition = topic.partition(p.partition());
            long offset = partition.append(p.key(), p.value());
            writeAck(out, offset);

        } else if (request instanceof Request.Fetch f) {
            Topic topic = broker.getTopic(f.topic());
            if (topic == null) {
                writeError(out, "Unknown topic: " + f.topic());
                return;
            }
            Partition partition = topic.partition(f.partition());
            List<Record> records = partition.readFrom(f.offset(), f.maxBytes());
            writeFetchResult(out, records);

        } else if (request instanceof Request.CreateTopic c) {
            broker.getOrCreateTopic(c.topic(), c.numPartitions());
            writeAck(out, 0);
        }
        else if (request instanceof Request.FetchForGroup fg) {
            Topic topic = broker.getTopic(fg.topic());
            if (topic == null) {
                writeError(out, "Unknown topic: " + fg.topic());
                return;
            }
            long offset = broker.getOffsetTracker().getOffset(fg.groupId(), fg.topic(), fg.partition());
            Partition partition = topic.partition(fg.partition());
            List<Record> records = partition.readFrom(offset, fg.maxBytes());
            writeFetchResult(out, records);

            // auto-advance the committed offset past what was just read
            if (!records.isEmpty()) {
                long newOffset = records.get(records.size() - 1).offset() + 1;
                broker.getOffsetTracker().commitOffset(fg.groupId(), fg.topic(), fg.partition(), newOffset);
            }

        } else if (request instanceof Request.CommitOffset co) {
            broker.getOffsetTracker().commitOffset(co.groupId(), co.topic(), co.partition(), co.offset());
            writeAck(out, co.offset());
        }
    }

    // Minimal response encoding for now — 1 byte tag + payload.
    // Worth moving into ProtocolCodec.encodeResponse() as a cleanup pass.
    private void writeAck(DataOutputStream out, long offset) throws IOException {
        out.writeByte(0); // 0 = ack
        out.writeLong(offset);
    }

    private void writeError(DataOutputStream out, String message) throws IOException {
        out.writeByte(1); // 1 = error
        byte[] msgBytes = message.getBytes();
        out.writeInt(msgBytes.length);
        out.write(msgBytes);
    }

    private void writeFetchResult(DataOutputStream out, List<Record> records) throws IOException {
        out.writeByte(2); // 2 = fetch result
        out.writeInt(records.size());
        for (Record r : records) {
            out.writeLong(r.offset());
            out.writeInt(r.key().length);
            out.write(r.key());
            out.writeInt(r.value().length);
            out.write(r.value());
        }
    }
}