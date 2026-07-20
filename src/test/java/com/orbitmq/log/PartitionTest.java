package com.orbitmq.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PartitionTest {

    @Test
    void appendAndReadBack(@TempDir Path tempDir) throws IOException {
        File file = tempDir.resolve("p1.log").toFile();
        Partition p = new Partition(file);
        try {
            long offset0 = p.append("k1".getBytes(), "v1".getBytes());
            long offset1 = p.append("k2".getBytes(), "v2".getBytes());

            assertEquals(0, offset0);
            assertEquals(1, offset1);

            List<Record> records = p.readFrom(0, 10);
            assertEquals(2, records.size());
            assertEquals("v1", new String(records.get(0).value()));
            assertEquals("v2", new String(records.get(1).value()));
        } finally {
            p.close();
        }
    }

    @Test
    void readFromMiddleOffset(@TempDir Path tempDir) throws IOException {
        File file = tempDir.resolve("p2.log").toFile();
        Partition p = new Partition(file);
        try {
            p.append("a".getBytes(), "1".getBytes());
            p.append("b".getBytes(), "2".getBytes());
            p.append("c".getBytes(), "3".getBytes());

            List<Record> records = p.readFrom(1, 10);
            assertEquals(2, records.size());
            assertEquals("2", new String(records.get(0).value()));
        } finally {
            p.close();
        }
    }

    @Test
    void readPastEndReturnsEmpty(@TempDir Path tempDir) throws IOException {
        File file = tempDir.resolve("p3.log").toFile();
        Partition p = new Partition(file);
        try {
            p.append("a".getBytes(), "1".getBytes());
            assertTrue(p.readFrom(5, 10).isEmpty());
        } finally {
            p.close();
        }
    }

    @Test
    void survivesRestart(@TempDir Path tempDir) throws IOException {
        File file = tempDir.resolve("p4.log").toFile();

        Partition p1 = new Partition(file);
        p1.append("a".getBytes(), "1".getBytes());
        p1.append("b".getBytes(), "2".getBytes());
        p1.close();

        Partition p2 = new Partition(file);
        try {
            List<Record> records = p2.readFrom(0, 10);
            assertEquals(2, records.size());
            assertEquals("1", new String(records.get(0).value()));
            assertEquals("2", new String(records.get(1).value()));
            assertEquals(2, p2.currentOffset());
        } finally {
            p2.close();
        }
    }
}