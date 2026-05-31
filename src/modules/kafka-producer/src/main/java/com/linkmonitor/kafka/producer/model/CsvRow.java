package com.linkmonitor.kafka.producer.model;

import java.util.Map;

public record CsvRow(
        int lineNo,
        Map<String, String> data
) {
}