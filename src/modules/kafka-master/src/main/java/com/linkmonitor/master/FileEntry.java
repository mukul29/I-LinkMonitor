package com.linkmonitor.master;

import java.util.Map;

public record FileEntry(String fileName, Map<Integer, String> columns) {}
