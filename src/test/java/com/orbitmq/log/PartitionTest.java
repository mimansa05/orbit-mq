package com.orbitmq.log;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class PartitionTest {
    @Test
    void appendAndReadBack() {
        Partition p = new Partition();
        long offset0 = p.append("k1".getBytes(), "v1".getBytes());
        long offset1 = p.append("k2".getBytes(), "v2".getBytes());

        assertEquals(0, offset0);
        assertEquals(1, offset1);

        List<Record> records = p.readFrom(0, 10);
        assertEquals(2, records.size());
        assertEquals("v1", new String(records.get(0).value()));
        assertEquals("v2", new String(records.get(1).value()));
    }

    @Test
    void readFromMiddleOffset() {
        Partition p = new Partition();
        p.append("a".getBytes(), "1".getBytes());
        p.append("b".getBytes(), "2".getBytes());
        p.append("c".getBytes(), "3".getBytes());

        List<Record> records = p.readFrom(1, 10);
        assertEquals(2, records.size());
        assertEquals("2", new String(records.get(0).value()));
    }

    @Test
    void readPastEndReturnsEmpty() {
        Partition p = new Partition();
        p.append("a".getBytes(), "1".getBytes());
        assertTrue(p.readFrom(5, 10).isEmpty());
    }
}