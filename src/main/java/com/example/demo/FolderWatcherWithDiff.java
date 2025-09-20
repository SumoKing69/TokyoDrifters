package com.example.demo;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import com.github.difflib.DiffUtils;
import com.github.difflib.patch.Patch;
import com.github.difflib.patch.AbstractDelta;
import com.github.difflib.patch.DeltaType;
import com.github.difflib.UnifiedDiffUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.springframework.web.reactive.function.client.WebClientResponseException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Component
public class FolderWatcherWithDiff {
    private final Path folder;
    private final Path versionsDir;
    private final Path failedDiffsDir;
    private final WebClient webClient;
    private final WatchService watchService;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private final Map<Path, Object> fileLocks = new ConcurrentHashMap<>();
    private final ObjectMapper mapper = new ObjectMapper();
    private volatile boolean running = true;

    public FolderWatcherWithDiff(
            @Value("${watch.folder}") String folderPath,
            @Value("${watch.versions.folder:#{null}}") String versionsFolder,
            @Value("${watch.target.url}") String targetUrl,
            @Value("${watch.app.id:}") String appId,
            WebClient.Builder webClientBuilder) throws IOException {

        this.folder = Paths.get(folderPath);
        if (versionsFolder != null && !versionsFolder.isBlank()) {
            this.versionsDir = Paths.get(versionsFolder);
        } else {
            this.versionsDir = folder.resolve(".versions");
        }
        Files.createDirectories(this.versionsDir);

        // directory to persist failed diffs for inspection/replay
        this.failedDiffsDir = this.versionsDir.resolve("failed_diffs");
        Files.createDirectories(this.failedDiffsDir);

        WebClient.Builder b = webClientBuilder.baseUrl(targetUrl);
        if (appId != null && !appId.isBlank()) {
            b.defaultHeader("X-App-ID", appId);
        }
        this.webClient = b.build();
        this.watchService = FileSystems.getDefault().newWatchService();
    }

    @PostConstruct
    public void start() throws IOException {
        initVersionsFromExistingFiles();
        folder.register(watchService, StandardWatchEventKinds.ENTRY_CREATE, StandardWatchEventKinds.ENTRY_MODIFY);
        executor.submit(this::processLoop);
    }

    @PreDestroy
    public void stop() throws IOException {
        running = false;
        executor.shutdownNow();
        watchService.close();
    }

    private void processLoop() {
        while (running) {
            WatchKey key;
            try {
                key = watchService.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (ClosedWatchServiceException e) {
                break;
            }

            for (WatchEvent<?> ev : key.pollEvents()) {
                WatchEvent.Kind<?> kind = ev.kind();
                if (kind == StandardWatchEventKinds.OVERFLOW) continue;

                Path filename = (Path) ev.context();
                Path fullPath = folder.resolve(filename);
                // ignore .versions itself
                if (fullPath.startsWith(versionsDir)) continue;

                executor.submit(() -> {
                    Object lock = fileLocks.computeIfAbsent(fullPath, p -> new Object());
                    synchronized (lock) {
                        try {
                            handleFileEvent(fullPath, kind);
                        } catch (Exception ex) {
                            System.err.println("Unhandled error handling file event for " + fullPath + ": " + ex.getMessage());
                            ex.printStackTrace();
                        }
                    }
                });
            }
            boolean valid = key.reset();
            if (!valid) break;
        }
    }

    private void handleFileEvent(Path path, WatchEvent.Kind<?> kind) throws Exception {
        if (Files.isDirectory(path)) return;
        if (!waitForStableSize(path, 5, 300L)) {
            System.out.println("File not stable or missing: " + path);
            return;
        }

        List<String> currentLines = Files.exists(path)
                ? Files.readAllLines(path, StandardCharsets.UTF_8)
                : Collections.emptyList();

        Path rel = folder.relativize(path);
        String safeName = rel.toString().replace(FileSystems.getDefault().getSeparator(), "_");

        Optional<Path> latestVersion = findLatestVersionFile(safeName);

        if (latestVersion.isEmpty()) {
            System.out.println("No previous version for " + rel + " — saving initial copy");
            Path newVersion = versionsDir.resolve(makeVersionFilename(safeName));
            atomicWriteLines(newVersion, currentLines);
            return;
        }

        List<String> lastLines = Files.readAllLines(latestVersion.get(), StandardCharsets.UTF_8);

        Patch<String> patch = DiffUtils.diff(lastLines, currentLines);
        if (patch.getDeltas().isEmpty()) {
            System.out.println("No meaningful changes for " + rel);
            return;
        }

        List<String> unified = UnifiedDiffUtils.generateUnifiedDiff(
                latestVersion.get().getFileName().toString(),
                path.getFileName().toString(),
                lastLines,
                patch,
                3
        );

        Map<String, String> headers = new HashMap<>();
        headers.put("X-Event", kind.name());
        headers.put("X-Path", rel.toString());
        headers.put("X-Timestamp", Instant.now().toString());

        // Build JSON payload (LLM-friendly)
        String jsonPayload = buildJsonPayload(rel, lastLines, currentLines, patch, unified);

        // Log payload summary (avoid huge console spam — print a compact preview and sizes)
        System.out.println("=== Sending payload for " + rel + " ===");
        System.out.println("payload.size_bytes=" + jsonPayload.getBytes(StandardCharsets.UTF_8).length
                + " lastLines=" + lastLines.size() + " currentLines=" + currentLines.size());
        System.out.println("payload.preview: " + compactPreview(jsonPayload, 1000));

        // Send and handle failures — do not block progression of versioning
        sendJsonPayload(jsonPayload, headers)
                .whenComplete((respTuple, throwable) -> {
                    if (throwable != null) {
                        System.err.println("Send exception for " + rel + ": " + throwable.getMessage());
                        writeFailedDiff(jsonPayload, -1, throwable.getMessage());
                    } else {
                        int status = respTuple.status;
                        String body = respTuple.body;
                        if (status >= 200 && status < 300) {
                            System.out.println("Send OK for " + rel + " status=" + status + " bodyPreview=" + compactPreview(body, 500));
                        } else {
                            System.err.println("Send failed for " + rel + " status=" + status + " bodyPreview=" + compactPreview(body, 500));
                            writeFailedDiff(jsonPayload, status, body);
                        }
                    }
                });

        // Always save new version regardless of send result
        Path newVersion = versionsDir.resolve(makeVersionFilename(safeName));
        atomicWriteLines(newVersion, currentLines);
        System.out.println("Updated stored version for " + rel + " -> " + newVersion.getFileName());
    }

    // Build the JSON payload string
    private String buildJsonPayload(Path relPath,
                                    List<String> lastLines,
                                    List<String> currentLines,
                                    Patch<String> patch,
                                    List<String> unifiedDiffLines) throws Exception {

        // annotated
        List<String> annotated = new ArrayList<>();
        TreeMap<Integer, List<String>> removalsByInsertPos = new TreeMap<>();

        for (AbstractDelta<String> d : patch.getDeltas()) {
            List<String> removed = d.getSource().getLines();
            int revPos = d.getTarget().getPosition();
            int insertPos = Math.min(revPos, currentLines.size());
            if (!removed.isEmpty()) {
                removalsByInsertPos.computeIfAbsent(insertPos, k -> new ArrayList<>()).addAll(removed);
            }
        }

        for (int i = 0; i <= currentLines.size(); i++) {
            if (removalsByInsertPos.containsKey(i)) {
                for (String rem : removalsByInsertPos.get(i)) {
                    annotated.add("[[REMOVED]] " + rem);
                }
            }
            if (i < currentLines.size()) {
                String line = currentLines.get(i);
                boolean isAdded = false;
                for (AbstractDelta<String> d : patch.getDeltas()) {
                    if (d.getType() == DeltaType.INSERT || d.getType() == DeltaType.CHANGE) {
                        int revPos = d.getTarget().getPosition();
                        int revLen = d.getTarget().size();
                        if (i >= revPos && i < revPos + revLen) {
                            isAdded = true; break;
                        }
                    }
                }
                if (isAdded) annotated.add("[[ADDED]] " + line);
                else annotated.add(" " + line);
            }
        }

        String fullText = String.join(System.lineSeparator(), currentLines);
        String unifiedText = String.join(System.lineSeparator(), unifiedDiffLines);

        ObjectNode root = mapper.createObjectNode();
        root.put("path", relPath.toString());
        root.put("timestamp", Instant.now().toString());
        root.put("full_text", fullText);
        root.put("annotated_text", String.join(System.lineSeparator(), annotated));
        root.put("unified_diff", unifiedText);

        ArrayNode adds = mapper.createArrayNode();
        ArrayNode rems = mapper.createArrayNode();
        for (AbstractDelta<String> d : patch.getDeltas()) {
            if (d.getType() == DeltaType.INSERT || d.getType() == DeltaType.CHANGE) {
                d.getTarget().getLines().forEach(adds::add);
            }
            if (d.getType() == DeltaType.DELETE || d.getType() == DeltaType.CHANGE) {
                d.getSource().getLines().forEach(rems::add);
            }
        }
        root.set("added_lines", adds);
        root.set("removed_lines", rems);

        return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);
    }

    // Send JSON payload and return CompletableFuture of (status, body)
    private CompletableFuture<ResponseTuple> sendJsonPayload(String jsonPayload, Map<String, String> headers) {
        CompletableFuture<ResponseTuple> cf = new CompletableFuture<>();
        webClient.post()
                .uri("/")
                .headers(h -> headers.forEach(h::add))
                .header("Content-Type", "application/json")
                .bodyValue(jsonPayload)
                .exchangeToMono((ClientResponse resp) ->
                        resp.bodyToMono(String.class)
                                .defaultIfEmpty("") // ensure body present
                                .map(body -> new ResponseTuple(resp.rawStatusCode(), body))
                )
                .doOnError(err -> cf.completeExceptionally(err))
                .subscribe(tuple -> cf.complete(tuple), err -> cf.completeExceptionally(err));
        return cf;
    }

    // Persist failed diff payload for inspection/replay
    private void writeFailedDiff(String jsonPayload, int status, String responseBody) {
        try {
            String ts = DateTimeFormatter.ISO_INSTANT.format(Instant.now()).replace(":", "-");
            String fname = "failed_" + ts + (status >= 0 ? ("_status" + status) : "_exc") + ".json";
            Path target = failedDiffsDir.resolve(fname);

            ObjectNode record = mapper.createObjectNode();
            record.put("saved_at", Instant.now().toString());
            record.put("http_status", status);
            record.put("http_body", responseBody == null ? "" : responseBody);
            record.set("payload", mapper.readTree(jsonPayload)); // embed original payload as structured JSON

            // write atomically
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            Files.write(tmp, mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(record));
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            System.err.println("Wrote failed diff to " + target.toAbsolutePath());
        } catch (Exception e) {
            System.err.println("Unable to persist failed diff: " + e.getMessage());
        }
    }

    private String compactPreview(String s, int maxLen) {
        if (s == null) return "";
        if (s.length() <= maxLen) return s.replaceAll("\\s+", " ");
        return s.substring(0, maxLen).replaceAll("\\s+", " ") + "...[truncated]";
    }

    private static class ResponseTuple {
        final int status;
        final String body;
        ResponseTuple(int s, String b) { this.status = s; this.body = b; }
    }

    private String makeVersionFilename(String safeName) {
        long ts = Instant.now().toEpochMilli();
        return safeName + ".v" + ts + ".last";
    }

    private Optional<Path> findLatestVersionFile(String safeName) {
        try {
            List<Path> matches = Files.list(versionsDir)
                    .filter(p -> {
                        String fn = p.getFileName().toString();
                        return fn.startsWith(safeName + ".v") && fn.endsWith(".last");
                    })
                    .collect(Collectors.toList());
            return matches.stream()
                    .max(Comparator.comparingLong(p -> {
                        try { return Files.getLastModifiedTime(p).toMillis(); }
                        catch (IOException e) { return 0L; }
                    }));
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    private void initVersionsFromExistingFiles() {
        try {
            Files.walk(folder)
                    .filter(Files::isRegularFile)
                    .filter(path -> !path.startsWith(versionsDir))
                    .forEach(path -> {
                        try {
                            Path rel = folder.relativize(path);
                            String safeName = rel.toString().replace(FileSystems.getDefault().getSeparator(), "_");
                            if (findLatestVersionFile(safeName).isEmpty()) {
                                List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
                                Path versionFile = versionsDir.resolve(makeVersionFilename(safeName));
                                atomicWriteLines(versionFile, lines);
                                System.out.println("Initialized version for " + rel + " (" + lines.size() + " lines)");
                            }
                        } catch (Exception e) {
                            System.err.println("Failed to init version for " + path + ": " + e.getMessage());
                        }
                    });
        } catch (IOException e) {
            System.err.println("Failed to walk watch folder: " + e.getMessage());
        }
    }

    private boolean waitForStableSize(Path path, int attempts, long waitMillis) throws InterruptedException {
        try {
            long previous = -1;
            for (int i = 0; i < attempts; i++) {
                if (!Files.exists(path)) return false;
                long size = Files.size(path);
                if (size == previous) return true;
                previous = size;
                Thread.sleep(waitMillis);
            }
        } catch (IOException e) {
            return false;
        }
        return false;
    }

    private void atomicWriteLines(Path target, List<String> lines) throws IOException {
        Files.createDirectories(target.getParent());
        Path tmp = target.resolveSibling(target.getFileName().toString() + ".tmp");
        Files.write(tmp, lines, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}