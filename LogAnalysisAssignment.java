import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LogAnalysisAssignment {
    public record LogEntry(String method, String path, int status,
                           long responseBytes, long durationMillis) {}

    public record LogFile(Path path) {}

    public record PathStatistics(long requests, long successful, long errors,
                                 long responseBytes, long totalDurationMillis,
                                 long maxDurationMillis) {}

    public record Report(long totalRequests, long successfulRequests,
                         long errorRequests, long responseBytes,
                         long maxDurationMillis) {}

    public static final class LogFileLines {
        private LogFileLines() {}

        public interface LineIterator extends Iterator<String>, AutoCloseable {
            void close();
        }

        public static LineIterator iterator(Path path) {
            try {
                BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
                return new LineIterator() {
                    private String nextLine;
                    private boolean closed;

                    public boolean hasNext() {
                        if (closed) return false;
                        try {
                            if (nextLine == null) nextLine = reader.readLine();
                            if (nextLine == null) close();
                            return nextLine != null;
                        } catch (IOException e) {
                            throw new UncheckedIOException("Cannot read " + path, e);
                        }
                    }

                    public String next() {
                        if (!hasNext()) throw new NoSuchElementException();
                        String line = nextLine;
                        nextLine = null; // Следующее чтение будет в hasNext().
                        return line;
                    }

                    public void close() {
                        if (closed) return;
                        closed = true;
                        nextLine = null;
                        try {
                            reader.close();
                        } catch (IOException e) {
                            throw new UncheckedIOException("Cannot close " + path, e);
                        }
                    }
                };
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot open " + path, e);
            }
        }
    }

    public static final class GenerateLogs {
        private static final String[] METHODS = {"GET", "POST", "PUT", "DELETE"};
        private static final String[] PATHS = {"/", "/index.html", "/login",
                "/api/users", "/api/orders", "/api/products", "/search", "/health"};
        private static final int[] STATUSES = {200, 200, 200, 201, 204,
                301, 400, 401, 404, 500};

        private GenerateLogs() {}

        public static void generate(Path dir, int files, int lines) throws IOException {
            if (files < 0 || lines < 0)
                throw new IllegalArgumentException("Counts must be non-negative");
            Files.createDirectories(dir);
            Random random = new Random(42);
            for (int fileId = 0; fileId < files; fileId++) {
                Path file = dir.resolve("access-%03d.log".formatted(fileId));
                try (BufferedWriter writer = Files.newBufferedWriter(
                        file, StandardCharsets.UTF_8)) {
                    for (int line = 0; line < lines; line++) {
                        String method = METHODS[random.nextInt(METHODS.length)];
                        String path = PATHS[random.nextInt(PATHS.length)];
                        int status = STATUSES[random.nextInt(STATUSES.length)];
                        long bytes = 100L + random.nextInt(100_000);
                        long duration = 1L + random.nextInt(500);
                        writer.write("%s %s %d %d %d%n".formatted(
                                method, path, status, bytes, duration));
                    }
                }
            }
        }
    }

    public static final class MalformedLogLineException
            extends IllegalArgumentException {
        public MalformedLogLineException(String message) {
            super(message);
        }
    }

    public static LogEntry parseLine(String line) {
        if (line == null) throw new MalformedLogLineException("Line is null");
        String[] fields = line.trim().split("\\s+");
        if (fields.length != 5)
            throw new MalformedLogLineException("Expected 5 fields: " + line);
        try {
            int status = Integer.parseInt(fields[2]);
            long bytes = Long.parseLong(fields[3]);
            long duration = Long.parseLong(fields[4]);
            if (status < 200 || status > 599 || bytes < 0 || duration < 0)
                throw new MalformedLogLineException("Invalid value: " + line);
            return new LogEntry(fields[0], fields[1], status, bytes, duration);
        } catch (NumberFormatException e) {
            throw new MalformedLogLineException("Invalid number: " + line);
        }
    }

    private static final class MutablePathStatistics {
        private long requests;
        private long successful;
        private long errors;
        private long responseBytes;
        private long totalDurationMillis;
        private long maxDurationMillis;

        synchronized void add(LogEntry entry) {
            requests++;
            if (entry.status() < 400) successful++;
            else errors++;
            responseBytes += entry.responseBytes();
            totalDurationMillis += entry.durationMillis();
            if (entry.durationMillis() > maxDurationMillis)
                maxDurationMillis = entry.durationMillis();
        }

        synchronized PathStatistics snapshot() {
            return new PathStatistics(requests, successful, errors,
                    responseBytes, totalDurationMillis, maxDurationMillis);
        }
    }

    public interface StatisticsAccumulator {
        void add(LogEntry entry);

        Map<String, PathStatistics> snapshot();
    }

    public static final class GlobalStatisticsAccumulator
            implements StatisticsAccumulator {
        private final Map<String, MutablePathStatistics> byPath = new HashMap<>();

        public synchronized void add(LogEntry entry) {
            byPath.computeIfAbsent(entry.path(), key -> new MutablePathStatistics()).add(entry);
        }

        public synchronized Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            for (Map.Entry<String, MutablePathStatistics> entry : byPath.entrySet())
                result.put(entry.getKey(), entry.getValue().snapshot());
            return Collections.unmodifiableMap(result);
        }
    }

    public static final class PerPathStatisticsAccumulator
            implements StatisticsAccumulator {
        private final ConcurrentHashMap<String, MutablePathStatistics> byPath =
                new ConcurrentHashMap<>();

        public void add(LogEntry entry) {
            byPath.computeIfAbsent(entry.path(), key -> new MutablePathStatistics()).add(entry);
        }

        public Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            for (Map.Entry<String, MutablePathStatistics> entry : byPath.entrySet())
                result.put(entry.getKey(), entry.getValue().snapshot());
            return Collections.unmodifiableMap(result);
        }
    }

    private static final class Counters {
        final AtomicLong filesProcessed = new AtomicLong();
        final AtomicLong filesFailed = new AtomicLong();
        final AtomicLong filesIncomplete = new AtomicLong();
        final AtomicLong linesRead = new AtomicLong();
        final AtomicLong validRecords = new AtomicLong();
        final AtomicLong malformedRecords = new AtomicLong();
        final AtomicLong readErrors = new AtomicLong();
        final AtomicInteger activeFiles = new AtomicInteger();
        final AtomicInteger maxActiveFiles = new AtomicInteger();
        final List<String> failedFiles =
                Collections.synchronizedList(new ArrayList<String>());

        void beginFile() {
            int active = activeFiles.incrementAndGet();
            maxActiveFiles.accumulateAndGet(active, Math::max);
        }

        void endFile() {
            activeFiles.decrementAndGet();
        }
    }

    public static final class StopFlag {
        private volatile boolean stopped;

        public void requestStop() {
            stopped = true;
        }

        public boolean isStopRequested() {
            return stopped;
        }
    }

    public record CountersSnapshot(long filesDiscovered, long filesProcessed,
                                   long filesFailed, long filesIncomplete,
                                   long linesRead, long validRecords,
                                   long malformedRecords, long readErrors,
                                   int maxActiveFiles, int activeAfterFinish) {}

    public record AnalysisReport(Report totals,
                                 Map<String, PathStatistics> perPath,
                                 CountersSnapshot counters,
                                 boolean stoppedEarly,
                                 List<String> failedFiles) {}

    public static List<LogFile> discoverLogFiles(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) throw new IOException("Not a directory: " + dir);
        List<LogFile> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*.log")) {
            for (Path path : stream)
                if (Files.isRegularFile(path)) files.add(new LogFile(path));
        }
        Collections.sort(files, (a, b) ->
                a.path().toString().compareTo(b.path().toString()));
        return files;
    }

    // Один и тот же разбор файла используется в обоих режимах.
    private static void processFile(Path file, StatisticsAccumulator stats,
                                    Counters counters, StopFlag stopFlag) {
        if (stopFlag.isStopRequested()) {
            counters.filesIncomplete.incrementAndGet();
            return;
        }
        counters.beginFile();
        boolean completed = false;
        boolean failed = false;
        try (LogFileLines.LineIterator lines = LogFileLines.iterator(file)) {
            while (!stopFlag.isStopRequested()) {
                if (!lines.hasNext()) {
                    completed = true;
                    break;
                }
                String line = lines.next();
                counters.linesRead.incrementAndGet();
                try {
                    stats.add(parseLine(line));
                    counters.validRecords.incrementAndGet();
                } catch (MalformedLogLineException e) {
                    counters.malformedRecords.incrementAndGet();
                }
            }
        } catch (UncheckedIOException e) {
            failed = true;
            counters.readErrors.incrementAndGet();
            counters.failedFiles.add(file + ": " + e.getMessage());
        } finally {
            counters.endFile();
            if (failed) counters.filesFailed.incrementAndGet();
            else if (completed) counters.filesProcessed.incrementAndGet();
            else counters.filesIncomplete.incrementAndGet();
        }
    }

    public static AnalysisReport analyzeSequentially(Path dir) throws IOException {
        List<LogFile> files = discoverLogFiles(dir);
        Counters counters = new Counters();
        StatisticsAccumulator stats = new PerPathStatisticsAccumulator();
        StopFlag stopFlag = new StopFlag();
        for (LogFile file : files) processFile(file.path(), stats, counters, stopFlag);
        return buildReport(files.size(), counters, stats);
    }

    public static AnalysisReport analyzeInParallel(Path dir, int workers,
                                                   int permits, boolean perPathLocks)
            throws IOException {
        return analyzeInParallel(dir, workers, permits, perPathLocks, new StopFlag());
    }

    public static AnalysisReport analyzeInParallel(Path dir, int workers,
                                                   int permits, boolean perPathLocks,
                                                   StopFlag stopFlag) throws IOException {
        if (workers < 1 || permits < 1 || stopFlag == null)
            throw new IllegalArgumentException("Bad parallel parameters");
        List<LogFile> files = discoverLogFiles(dir);
        Counters counters = new Counters();
        StatisticsAccumulator stats = perPathLocks
                ? new PerPathStatisticsAccumulator() : new GlobalStatisticsAccumulator();
        Semaphore semaphore = new Semaphore(permits);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            for (LogFile file : files) {
                pool.execute(() -> {
                    boolean acquired = false;
                    try {
                        if (stopFlag.isStopRequested()) {
                            counters.filesIncomplete.incrementAndGet();
                            return;
                        }
                        semaphore.acquire();
                        acquired = true;
                        processFile(file.path(), stats, counters, stopFlag);
                    } catch (InterruptedException e) {
                        stopFlag.requestStop();
                        counters.filesIncomplete.incrementAndGet();
                        Thread.currentThread().interrupt();
                    } finally {
                        if (acquired) semaphore.release();
                    }
                });
            }
        } finally {
            pool.shutdown();
            // Сначала завершаются все задачи, только потом строится отчёт.
            boolean interrupted = false;
            while (!pool.isTerminated()) {
                try {
                    pool.awaitTermination(1, TimeUnit.DAYS);
                } catch (InterruptedException e) {
                    stopFlag.requestStop();
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
        return buildReport(files.size(), counters, stats);
    }

    private static AnalysisReport buildReport(int fileCount, Counters counters,
                                              StatisticsAccumulator accumulator) {
        Map<String, PathStatistics> perPath = accumulator.snapshot();
        long requests = 0;
        long successful = 0;
        long errors = 0;
        long bytes = 0;
        long maxDuration = 0;
        for (PathStatistics stats : perPath.values()) {
            requests += stats.requests();
            successful += stats.successful();
            errors += stats.errors();
            bytes += stats.responseBytes();
            if (stats.maxDurationMillis() > maxDuration)
                maxDuration = stats.maxDurationMillis();
        }
        CountersSnapshot snapshot = new CountersSnapshot(
                fileCount,
                counters.filesProcessed.get(),
                counters.filesFailed.get(),
                counters.filesIncomplete.get(),
                counters.linesRead.get(),
                counters.validRecords.get(),
                counters.malformedRecords.get(),
                counters.readErrors.get(),
                counters.maxActiveFiles.get(),
                counters.activeFiles.get());
        return new AnalysisReport(
                new Report(requests, successful, errors, bytes, maxDuration),
                perPath, snapshot, snapshot.filesIncomplete() > 0,
                Collections.unmodifiableList(
                        new ArrayList<String>(counters.failedFiles)));
    }

    public static void printReport(AnalysisReport report) {
        Report totals = report.totals();
        CountersSnapshot c = report.counters();
        System.out.println("=== LOG ANALYSIS REPORT ===");
        if (report.stoppedEarly()) System.out.println("PARTIAL REPORT");
        System.out.println("Files: discovered=" + c.filesDiscovered()
                + ", processed=" + c.filesProcessed()
                + ", failed=" + c.filesFailed()
                + ", incomplete=" + c.filesIncomplete());
        System.out.println("Lines: read=" + c.linesRead()
                + ", valid=" + c.validRecords()
                + ", malformed=" + c.malformedRecords()
                + ", readErrors=" + c.readErrors());
        System.out.println("Requests: total=" + totals.totalRequests()
                + ", successful=" + totals.successfulRequests()
                + ", errors=" + totals.errorRequests());
        System.out.println("Bytes=" + totals.responseBytes()
                + ", maxDuration=" + totals.maxDurationMillis()
                + ", maxActive=" + c.maxActiveFiles()
                + ", activeAfterFinish=" + c.activeAfterFinish());
        System.out.println("Per URL:");
        List<Map.Entry<String, PathStatistics>> entries =
                new ArrayList<>(report.perPath().entrySet());
        entries.sort((a, b) -> {
            int result = Long.compare(b.getValue().requests(), a.getValue().requests());
            return result != 0 ? result : a.getKey().compareTo(b.getKey());
        });
        for (Map.Entry<String, PathStatistics> entry : entries) {
            PathStatistics s = entry.getValue();
            System.out.println("  " + entry.getKey()
                    + " requests=" + s.requests()
                    + " successful=" + s.successful()
                    + " errors=" + s.errors()
                    + " bytes=" + s.responseBytes()
                    + " totalMs=" + s.totalDurationMillis()
                    + " maxMs=" + s.maxDurationMillis());
        }
        if (!report.failedFiles().isEmpty()) {
            System.out.println("Failed files:");
            for (String failed : report.failedFiles())
                System.out.println("  " + failed);
        }
    }

    private static void selfCheck() throws Exception {
        Path dir = Files.createTempDirectory("log-check-");
        try {
            GenerateLogs.generate(dir, 3, 100);
            Files.writeString(dir.resolve("access-000.log"), "BROKEN LINE\n",
                    StandardOpenOption.APPEND);
            AnalysisReport sequential = analyzeSequentially(dir);
            for (boolean perPath : new boolean[]{false, true}) {
                AnalysisReport parallel = analyzeInParallel(dir, 4, 2, perPath);
                if (!sequential.totals().equals(parallel.totals())
                        || !sequential.perPath().equals(parallel.perPath())
                        || parallel.counters().malformedRecords() != 1
                        || parallel.counters().validRecords() != 300
                        || parallel.counters().maxActiveFiles() > 2
                        || parallel.counters().activeAfterFinish() != 0)
                    throw new AssertionError("Sequential and parallel reports differ");
            }
            StopFlag stopped = new StopFlag();
            stopped.requestStop();
            AnalysisReport partial = analyzeInParallel(dir, 4, 2, true, stopped);
            if (!partial.stoppedEarly() || partial.counters().filesIncomplete() != 3
                    || partial.counters().linesRead() != 0)
                throw new AssertionError("Bad stop report");
            System.out.println("OK: checks passed");
        } finally {
            try (var paths = Files.list(dir)) {
                for (Path file : paths.toList()) Files.delete(file);
            }
            Files.delete(dir);
        }
    }

    private static void analyzeCommand(String[] args) throws Exception {
        Path dir = Path.of(args.length > 1 ? args[1] : "logs");
        int workers = args.length > 2 ? Integer.parseInt(args[2]) : 4;
        int permits = args.length > 3 ? Integer.parseInt(args[3]) : workers;
        boolean perPath = args.length <= 4 || !args[4].equalsIgnoreCase("global");
        long stopAfter = args.length > 5 ? Long.parseLong(args[5]) : -1;
        StopFlag stopFlag = new StopFlag();
        Thread stopper = null;
        if (stopAfter > 0) {
            stopper = new Thread(() -> {
                try {
                    Thread.sleep(stopAfter);
                } catch (InterruptedException e) {
                    return;
                }
                stopFlag.requestStop();
            });
            stopper.setDaemon(true);
            stopper.start();
        }
        try {
            long start = System.nanoTime();
            AnalysisReport report = analyzeInParallel(
                    dir, workers, permits, perPath, stopFlag);
            long elapsed = (System.nanoTime() - start) / 1_000_000;
            printReport(report);
            System.out.println("Elapsed: " + elapsed + " ms");
        } finally {
            if (stopper != null) stopper.interrupt();
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.out.println("Usage: java LogAnalysisAssignment "
                    + "generate <dir> <files> <lines> | check | "
                    + "analyze <dir> [workers] [permits] [per-path|global] [stopMs]");
            return;
        }
        if (args[0].equals("generate")) {
            Path dir = Path.of(args.length > 1 ? args[1] : "logs");
            int files = args.length > 2 ? Integer.parseInt(args[2]) : 20;
            int lines = args.length > 3 ? Integer.parseInt(args[3]) : 1_000;
            GenerateLogs.generate(dir, files, lines);
            System.out.println("Generated " + files + " files in " + dir);
            return;
        }
        if (args[0].equals("check")) {
            selfCheck();
            return;
        }
        if (args[0].equals("analyze")) {
            analyzeCommand(args);
            return;
        }
        System.out.println("Usage: java LogAnalysisAssignment "
                + "generate <dir> <files> <lines> | check | "
                + "analyze <dir> [workers] [permits] [per-path|global] [stopMs]");
    }
}
