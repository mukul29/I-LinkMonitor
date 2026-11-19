package com.linkmonitor.workload;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.csv.QuoteMode;

import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Turns a plain CSV dataset into a CDC workload: the same rows, each prefixed with
 * an operation column ("i" insert / "d" delete), with deletes interleaved back into
 * the stream at a random row distance after the insert they undo.
 *
 * <p>The output is a self-contained, replayable artifact — a delete carries the full
 * row it removes, so the replaying producer needs no state at all beyond the current
 * batch. Distances are measured in <em>rows</em>, never batches: how the producer
 * chunks the stream is its own business, and the workload means the same thing under
 * any batch size.
 *
 * <p>Deterministic for a given seed. Two invariants hold by construction:
 * <ul>
 *   <li>a delete is always emitted strictly after the insert it undoes (gap &ge; 1);</li>
 *   <li>every scheduled delete lands inside the file — the gap is clamped to the rows
 *       remaining, so nothing clumps at EOF.</li>
 * </ul>
 */
public class WorkloadGenerator {

    // Settings come from the command line; see WorkloadCommand.

    static final String OP_COLUMN = "op";
    static final String OP_INSERT = "i";
    static final String OP_DELETE = "d";

    private static final char DELIMITER = ';';

    // No setTrim here: the workload should be a faithful copy of the source. The
    // producer already trims on its side, so values reach Kafka exactly as before.
    private static final CSVFormat READ_FORMAT = CSVFormat.DEFAULT.builder()
            .setDelimiter(DELIMITER)
            .setHeader()
            .setSkipHeaderRecord(true)
            .setQuote('"')
            .build();

    // For files without a header line: every record is data.
    private static final CSVFormat READ_FORMAT_NO_HEADER = CSVFormat.DEFAULT.builder()
            .setDelimiter(DELIMITER)
            .setQuote('"')
            .build();

    /** Name of the {@code index}-th (0-based) column of a file without a header, as ddm-akka names it. */
    private static String generatedColumnName(int index) {
        return "Attr_" + (index + 1);
    }

    private static final CSVFormat WRITE_FORMAT = CSVFormat.DEFAULT.builder()
            .setDelimiter(DELIMITER)
            .setQuote('"')
            .setQuoteMode(QuoteMode.ALL)   // quote everything so padded values round-trip verbatim
            .build();

    /** What one CSV turned into. */
    private record FileStats(long rows, long inserts, long deletes, int maxGap) {
        long ops() { return inserts + deletes; }
    }

    // ---------------------------------------------------------------------------
    // Generation
    // ---------------------------------------------------------------------------

    /**
     * Rewrites one CSV as an operation log.
     *
     * <p>Single streaming pass, with deletes held in a bounded buffer keyed by the
     * input line they are due after — at most {@code deleteRate * maxGap} rows are
     * pending at any moment.
     */
    private static FileStats generate(Path in, Path out, int fileIndex, WorkloadCommand command)
            throws IOException {
        // A record count is needed up front to clamp gaps against the rows remaining.
        // Parsing (rather than counting newlines) keeps this correct for quoted
        // fields that span lines; the extra pass is cheap next to writing the output.
        CSVFormat readFormat = command.hasHeader ? READ_FORMAT : READ_FORMAT_NO_HEADER;
        long rowCount = countRecords(in, readFormat);

        Random rng = new Random(command.seed + fileIndex);
        Map<Long, List<String[]>> pending = new HashMap<>();
        long inserts = 0, deletes = 0;
        int widestGap = 0;

        try (CSVParser parser = CSVParser.parse(in, StandardCharsets.UTF_8, readFormat);
             Writer writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8);
             CSVPrinter printer = new CSVPrinter(writer, WRITE_FORMAT)) {

            Iterator<CSVRecord> records = parser.iterator();
            // Without a header line, the first record is data; it is read here only to learn
            // how many columns to name, and handled first in the loop below.
            CSVRecord first = null;
            List<String> headers;
            if (command.hasHeader) {
                headers = parser.getHeaderNames();
                for (String h : headers) {
                    if (OP_COLUMN.equalsIgnoreCase(h)) {
                        throw new IllegalStateException(
                                in + " already has an '" + OP_COLUMN + "' column — it looks like a "
                                + "generated workload, not a source dataset.");
                    }
                }
            } else {
                first = records.hasNext() ? records.next() : null;
                headers = new ArrayList<>();
                for (int i = 0; first != null && i < first.size(); i++) {
                    headers.add(generatedColumnName(i));
                }
            }

            List<String> outHeader = new ArrayList<>(headers.size() + 1);
            outHeader.add(OP_COLUMN);
            outHeader.addAll(headers);
            printer.printRecord(outHeader);

            long lineNo = 0;
            while (first != null || records.hasNext()) {
                CSVRecord rec = first != null ? first : records.next();
                first = null;
                lineNo++;
                String[] values = rec.values();

                printRow(printer, OP_INSERT, values);
                inserts++;

                // Schedule this row's delete somewhere in the rows still to come.
                long room = rowCount - lineNo;
                if (room > 0 && rng.nextDouble() < command.deleteRate) {
                    int gap = 1 + rng.nextInt((int) Math.min(command.maxGap, room));
                    widestGap = Math.max(widestGap, gap);
                    pending.computeIfAbsent(lineNo + gap, k -> new ArrayList<>()).add(values);
                }

                // Deletes that come due right after this row.
                List<String[]> due = pending.remove(lineNo);
                if (due != null) {
                    for (String[] v : due) {
                        printRow(printer, OP_DELETE, v);
                        deletes++;
                    }
                }
            }

            if (!pending.isEmpty()) {   // clamping above makes this unreachable
                throw new IllegalStateException(
                        pending.size() + " delete(s) scheduled past the end of " + in);
            }
        }

        return new FileStats(rowCount, inserts, deletes, widestGap);
    }

    private static void printRow(CSVPrinter printer, String op, String[] values) throws IOException {
        printer.print(op);
        for (String v : values) printer.print(v);
        printer.println();
    }

    private static long countRecords(Path csv, CSVFormat format) throws IOException {
        try (CSVParser parser = CSVParser.parse(csv, StandardCharsets.UTF_8, format)) {
            long n = 0;
            for (CSVRecord ignored : parser) n++;
            return n;
        }
    }

    // ---------------------------------------------------------------------------
    // Main
    // ---------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        WorkloadCommand command = WorkloadCommand.parse(args);
        Path input = Paths.get(command.inputDir).toAbsolutePath().normalize();
        if (!Files.isDirectory(input)) {
            System.out.printf("Input directory not found: %s%n", input);
            return;
        }

        Path output = command.outputDir.isEmpty()
                ? input.resolveSibling(input.getFileName() + "-workload")
                : Paths.get(command.outputDir).toAbsolutePath().normalize();

        if (output.equals(input)) {
            System.out.println("Output directory must differ from the input directory.");
            return;
        }

        List<Path> csvFiles;
        try (var stream = Files.walk(input)) {
            csvFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().toLowerCase().endsWith(".csv"))
                    .sorted()
                    .toList();
        }

        if (csvFiles.isEmpty()) {
            System.out.printf("No CSV files found under %s%n", input);
            return;
        }

        Files.createDirectories(output);
        System.out.printf("%n%s -> %s%n", input, output);
        System.out.printf("hasHeader=%b  deleteRate=%.3f  maxGap=%d rows  seed=%d%n%n",
                command.hasHeader, command.deleteRate, command.maxGap, command.seed);

        long totalRows = 0, totalInserts = 0, totalDeletes = 0;
        long start = System.nanoTime();

        for (int fileIndex = 0; fileIndex < csvFiles.size(); fileIndex++) {
            Path in = csvFiles.get(fileIndex);
            Path out = output.resolve(input.relativize(in));
            Files.createDirectories(out.getParent());

            FileStats stats = generate(in, out, fileIndex, command);
            totalRows    += stats.rows();
            totalInserts += stats.inserts();
            totalDeletes += stats.deletes();

            System.out.printf("  %-24s %,12d rows -> %,12d ops (%,d i | %,d d), widest gap %,d%n",
                    in.getFileName(), stats.rows(), stats.ops(),
                    stats.inserts(), stats.deletes(), stats.maxGap());
        }

        double seconds = (System.nanoTime() - start) / 1e9;
        System.out.printf("%n=== workload written ===%n");
        System.out.printf("  files        : %d%n", csvFiles.size());
        System.out.printf("  source rows  : %,d%n", totalRows);
        System.out.printf("  operations   : %,d  (%,d inserts | %,d deletes)%n",
                totalInserts + totalDeletes, totalInserts, totalDeletes);
        System.out.printf("  elapsed      : %.1f s%n", seconds);
        System.out.printf("%nReplay it with: mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer -DdataDir=%s%n", output);
    }
}
