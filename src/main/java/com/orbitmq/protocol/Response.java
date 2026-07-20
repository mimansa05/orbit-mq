package com.orbitmq.protocol;

import com.orbitmq.log.Record;
import java.util.List;

public sealed interface Response permits Response.ProduceAck, Response.FetchResult, Response.Error {

    record ProduceAck(long offset) implements Response {}

    record FetchResult(List<Record> records) implements Response {}

    record Error(String message) implements Response {}
}