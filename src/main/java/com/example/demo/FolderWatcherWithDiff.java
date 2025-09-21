package com.example.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
/**
 * Folder watcher that:
 *  - stores versioned copies under .versions (timestamped)
 *  - computes LCS-based diffs between last version and current file
 *  - builds LLM-friendly JSON payloads including annotated_text and structured diffs for properties/yaml
 *  - sends payloads to a configured HTTP endpoint via WebClient
 *  - always advances stored version (writes new version) even if send fails
 *  - persists failed payloads in versions/failed_diffs
 *
 * Requirements:
 *  - Spring WebFlux (WebClient)
 *  - Jackson (databind) and jackson-dataformat-yaml for YAML parsing
 *
 * Notes:
 *  - adjust package name as needed.
 *  - configure properties (watch.folder, watch.versions.folder, watch.target.url, watch.app.id)
 */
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
    private final YAMLMapper yamlMapper = new YAMLMapper();
    private volatile boolean running = true;

    private static final Pattern VERSION_FILENAME_TS = Pattern.compile("\\.v(\\d+)\\.last$");
    private static final Set<String> SUPPORTED_EXT = Set.of("sh", "properties", "config", "yaml", "yml", "txt", "md", "json", "env", "ini");

    public FolderWatcherWithDiff (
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

        String ext = getExtension(path.getFileName().toString());
        // Optionally, skip unsupported extensions:
        if (!SUPPORTED_EXT.contains(ext)) {
            System.out.println("Skipping unsupported extension for file: " + path.getFileName() + " (ext=" + ext + ")");
            return;
        }

        if (!waitForStableSize(path, 5, 300L)) {
            System.out.println("File not stable or missing: " + path);
            return;
        }

        List<String> currentLines = readNormalizedLines(path);

        Path rel = folder.relativize(path);
        String safeName = rel.toString().replace(FileSystems.getDefault().getSeparator(), "_");

        Optional<Path> latestVersion = findLatestVersionFile(safeName);

        if (latestVersion.isEmpty()) {
            System.out.println("No previous version for " + rel + " — saving initial copy");
            Path newVersion = versionsDir.resolve(makeVersionFilename(safeName));
            atomicWriteText(newVersion, currentLines);
            // preserve exec if .sh
            if ("sh".equals(ext)) preservePosixExecutableBit(path, newVersion);
            return;
        }

        List<String> lastLines = readNormalizedLines(latestVersion.get());

        System.out.println("DEBUG preview last (size=" + lastLines.size() + "): " + previewLines(lastLines, 6));
        System.out.println("DEBUG preview curr (size=" + currentLines.size() + "): " + previewLines(currentLines, 6));

        // compute LCS atoms
        List<ChangeAtomic> atoms = computeLcsAtoms(lastLines, currentLines);
        boolean hasChange = atoms.stream().anyMatch(a -> a.type != ChangeType.CONTEXT);
        if (!hasChange) {
            System.out.println("No meaningful changes for " + rel);
            return;
        }

        List<DiffHunk> hunks = atomsToHunks(atoms);
        List<String> unifiedLines = buildUnifiedFromHunks(latestVersion.get().getFileName().toString(), path.getFileName().toString(), hunks);

        List<String> addedLines = atoms.stream().filter(a -> a.type == ChangeType.ADDED).map(a -> a.line).collect(Collectors.toList());
        List<String> removedLines = atoms.stream().filter(a -> a.type == ChangeType.REMOVED).map(a -> a.line).collect(Collectors.toList());

        String annotatedText = buildAnnotatedFromAtoms(currentLines, atoms);
        String fullText = String.join("\n", currentLines);
        String unifiedText = String.join("\n", unifiedLines);

        System.out.println("Unified diff: \n" + unifiedText);

        // build JSON payload
        ObjectNode root = mapper.createObjectNode();
        root.put("path", rel.toString());
        root.put("timestamp", Instant.now().toString());
        root.put("full_text", fullText);
        root.put("annotated_text", annotatedText);
        root.put("unified_diff", unifiedText);

        ArrayNode addsNode = mapper.createArrayNode();
        ArrayNode remsNode = mapper.createArrayNode();
        addedLines.forEach(addsNode::add);
        removedLines.forEach(remsNode::add);
        root.set("added_lines", addsNode);
        root.set("removed_lines", remsNode);

        // structured diffs for properties/config
        if ("properties".equals(ext) || "config".equals(ext)) {
            try {
                Map<String, Object> propDiff = computePropertiesDiff(lastLines, currentLines);
                root.set("properties_diff", mapper.valueToTree(propDiff));
            } catch (Exception e) {
                root.put("properties_diff_error", e.getMessage());
            }
        }

        // structured diffs for yaml
        if ("yaml".equals(ext) || "yml".equals(ext)) {
            try {
                Map<String, Object> yamlDiff = computeYamlDiff(lastLines, currentLines);
                root.set("yaml_diff", mapper.valueToTree(yamlDiff));
            } catch (Exception e) {
                root.put("yaml_diff_error", e.getMessage());
            }
        }

        String jsonPayload = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);

        Map<String, String> headers = new HashMap<>();
        headers.put("X-Event", kind.name());
        headers.put("X-Path", rel.toString());
        headers.put("X-Timestamp", Instant.now().toString());

        System.out.println("=== Sending payload for " + rel + " ===");
        System.out.println("payload.size_bytes=" + jsonPayload.getBytes(StandardCharsets.UTF_8).length
                + " lastLines=" + lastLines.size() + " currentLines=" + currentLines.size());
        System.out.println("payload.preview: " + compactPreview(jsonPayload, 1000));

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

        // Always persist new version
        Path newVersion = versionsDir.resolve(makeVersionFilename(safeName));
        atomicWriteText(newVersion, currentLines);
        if ("sh".equals(ext)) preservePosixExecutableBit(path, newVersion);
        System.out.println("Updated stored version for " + rel + " -> " + newVersion.getFileName());
    }

    // ------------------- LCS diff algorithm (atoms -> hunks -> unified) -------------------
    private enum ChangeType { CONTEXT, ADDED, REMOVED }
    private static class ChangeAtomic { final ChangeType type; final String line; ChangeAtomic(ChangeType t, String l){type=t;line=l;} }

    private List<ChangeAtomic> computeLcsAtoms(List<String> oldLines, List<String> newLines) {
        int n = oldLines.size(), m = newLines.size();
        int[][] lcs = new int[n + 1][m + 1];
        for (int i = n - 1; i >= 0; i--) {
            for (int j = m - 1; j >= 0; j--) {
                if (oldLines.get(i).equals(newLines.get(j))) lcs[i][j] = 1 + lcs[i + 1][j + 1];
                else lcs[i][j] = Math.max(lcs[i + 1][j], lcs[i][j + 1]);
            }
        }

        int i = 0, j = 0;
        List<ChangeAtomic> atoms = new ArrayList<>();
        while (i < n && j < m) {
            if (oldLines.get(i).equals(newLines.get(j))) {
                atoms.add(new ChangeAtomic(ChangeType.CONTEXT, oldLines.get(i)));
                i++; j++;
            } else if (lcs[i + 1][j] >= lcs[i][j + 1]) {
                atoms.add(new ChangeAtomic(ChangeType.REMOVED, oldLines.get(i)));
                i++;
            } else {
                atoms.add(new ChangeAtomic(ChangeType.ADDED, newLines.get(j)));
                j++;
            }
        }
        while (i < n) { atoms.add(new ChangeAtomic(ChangeType.REMOVED, oldLines.get(i))); i++; }
        while (j < m) { atoms.add(new ChangeAtomic(ChangeType.ADDED, newLines.get(j))); j++; }
        return atoms;
    }

    private static class LineChange {
        enum Type { CONTEXT, ADDED, REMOVED }
        final Type type; final String line;
        LineChange(Type t, String l){ type=t; line=l; }
    }
    private static class DiffHunk {
        final int oldStart, oldCount, newStart, newCount;
        final List<LineChange> changes;
        DiffHunk(int os,int oc,int ns,int nc,List<LineChange> c){ oldStart=os;oldCount=oc;newStart=ns;newCount=nc;changes=c; }
    }

    private List<DiffHunk> atomsToHunks(List<ChangeAtomic> atoms) {
        List<DiffHunk> hunks = new ArrayList<>();
        int idx = 0;
        while (idx < atoms.size()) {
            // skip leading context
            while (idx < atoms.size() && atoms.get(idx).type == ChangeType.CONTEXT) idx++;
            if (idx >= atoms.size()) break;
            int startIdx = Math.max(0, idx - 3);
            int endIdx = startIdx;
            int lastChangeIdx = -1;
            for (int k = startIdx; k < atoms.size(); k++) {
                if (atoms.get(k).type != ChangeType.CONTEXT) lastChangeIdx = k;
                else {
                    if (lastChangeIdx != -1 && k - lastChangeIdx >= 6) {
                        endIdx = k;
                        break;
                    }
                }
                endIdx = k + 1;
            }
            // compute old/new starts
            int tmpOld = 1, tmpNew = 1;
            for (int t = 0; t < startIdx; t++) {
                if (atoms.get(t).type == ChangeType.ADDED) tmpNew++;
                else if (atoms.get(t).type == ChangeType.REMOVED) tmpOld++;
                else { tmpOld++; tmpNew++; }
            }
            int oldStart = tmpOld;
            int newStart = tmpNew;
            int oldCount = 0, newCount = 0;
            List<LineChange> changes = new ArrayList<>();
            for (int t = startIdx; t < endIdx; t++) {
                ChangeAtomic ca = atoms.get(t);
                switch (ca.type) {
                    case CONTEXT: changes.add(new LineChange(LineChange.Type.CONTEXT, ca.line)); oldCount++; newCount++; break;
                    case ADDED: changes.add(new LineChange(LineChange.Type.ADDED, ca.line)); newCount++; break;
                    case REMOVED: changes.add(new LineChange(LineChange.Type.REMOVED, ca.line)); oldCount++; break;
                }
            }
            hunks.add(new DiffHunk(oldStart, Math.max(1, oldCount), newStart, Math.max(1, newCount), changes));
            idx = endIdx;
        }
        return hunks;
    }

    private List<String> buildUnifiedFromHunks(String oldLabel, String newLabel, List<DiffHunk> hunks) {
        List<String> out = new ArrayList<>();
        out.add("--- " + oldLabel);
        out.add("+++ " + newLabel);
        for (DiffHunk h : hunks) {
            out.add(String.format("@@ -%d,%d +%d,%d @@", h.oldStart, h.oldCount, h.newStart, h.newCount));
            for (LineChange lc : h.changes) {
                switch (lc.type) {
                    case CONTEXT: out.add(" " + lc.line); break;
                    case ADDED: out.add("+" + lc.line); break;
                    case REMOVED: out.add("-" + lc.line); break;
                }
            }
        }
        return out;
    }

    private String buildAnnotatedFromAtoms(List<String> newLines, List<ChangeAtomic> atoms) {
        TreeMap<Integer, List<String>> removalsByPos = new TreeMap<>();
        int oldI = 0, newI = 0;
        for (ChangeAtomic a : atoms) {
            if (a.type == ChangeType.CONTEXT) { oldI++; newI++; }
            else if (a.type == ChangeType.REMOVED) {
                removalsByPos.computeIfAbsent(newI, k -> new ArrayList<>()).add(a.line);
                oldI++;
            } else if (a.type == ChangeType.ADDED) {
                newI++;
            }
        }
        boolean[] isAdded = new boolean[newLines.size()];
        oldI = 0; newI = 0;
        for (ChangeAtomic a : atoms) {
            if (a.type == ChangeType.CONTEXT) { oldI++; newI++; }
            else if (a.type == ChangeType.REMOVED) { oldI++; }
            else if (a.type == ChangeType.ADDED) {
                if (newI < isAdded.length) isAdded[newI] = true;
                newI++;
            }
        }

        List<String> annotated = new ArrayList<>();
        for (int i = 0; i <= newLines.size(); i++) {
            if (removalsByPos.containsKey(i)) {
                for (String rem : removalsByPos.get(i)) {
                    annotated.add("[[REMOVED]] " + rem);
                }
            }
            if (i < newLines.size()) {
                String line = newLines.get(i);
                if (isAdded[i]) annotated.add("[[ADDED]] " + line);
                else annotated.add(" " + line);
            }
        }
        return String.join("\n", annotated);
    }

    // ---------------- structured diffs ----------------
    private Map<String, Object> computePropertiesDiff(List<String> oldLines, List<String> newLines) {
        Properties oldP = new Properties();
        Properties newP = new Properties();
        try {
            oldP.load(new StringReader(String.join("\n", oldLines)));
        } catch (Exception ignored) {}
        try {
            newP.load(new StringReader(String.join("\n", newLines)));
        } catch (Exception ignored) {}

        List<String> added = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<Map<String, String>> changed = new ArrayList<>();

        Set<String> allKeys = new TreeSet<>();
        for (Object k : oldP.keySet()) allKeys.add(k.toString());
        for (Object k : newP.keySet()) allKeys.add(k.toString());

        for (String k : allKeys) {
            String ov = oldP.getProperty(k);
            String nv = newP.getProperty(k);
            if (ov == null && nv != null) added.add(k);
            else if (ov != null && nv == null) removed.add(k);
            else if (ov != null && nv != null && !Objects.equals(ov, nv)) {
                Map<String, String> m = new HashMap<>();
                m.put("key", k);
                m.put("old", ov);
                m.put("new", nv);
                changed.add(m);
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("added_keys", added);
        out.put("removed_keys", removed);
        out.put("changed_keys", changed);
        return out;
    }

    private Map<String, Object> computeYamlDiff(List<String> oldLines, List<String> newLines) {
        try {
            String oldText = String.join("\n", oldLines).trim();
            String newText = String.join("\n", newLines).trim();
            Map<String, Object> oldMap = oldText.isEmpty() ? Collections.emptyMap() : yamlMapper.readValue(oldText, Map.class);
            Map<String, Object> newMap = newText.isEmpty() ? Collections.emptyMap() : yamlMapper.readValue(newText, Map.class);
            Map<String, Object> diff = new LinkedHashMap<>();
            List<Map<String,Object>> added = new ArrayList<>();
            List<Map<String,Object>> removed = new ArrayList<>();
            List<Map<String,Object>> changed = new ArrayList<>();
            computeMapDiffRecursive("", oldMap, newMap, added, removed, changed);
            if (!added.isEmpty()) diff.put("added", added);
            if (!removed.isEmpty()) diff.put("removed", removed);
            if (!changed.isEmpty()) diff.put("changed", changed);
            return diff;
        } catch (Exception e) {
            return Map.of("error", "yaml-parse-failed", "message", e.getMessage());
        }
    }

    private void computeMapDiffRecursive(String prefix, Map<String,Object> a, Map<String,Object> b,
                                         List<Map<String,Object>> added, List<Map<String,Object>> removed, List<Map<String,Object>> changed) {
        Set<String> keys = new TreeSet<>();
        if (a != null) keys.addAll(a.keySet());
        if (b != null) keys.addAll(b.keySet());
        for (String k : keys) {
            Object av = a == null ? null : a.get(k);
            Object bv = b == null ? null : b.get(k);
            String full = prefix.isEmpty() ? k : (prefix + "." + k);
            if (av == null && bv != null) {
                added.add(Map.of("path", full, "value", bv));
            } else if (av != null && bv == null) {
                removed.add(Map.of("path", full, "value", av));
            } else if (av != null && bv != null) {
                if (av instanceof Map && bv instanceof Map) {
                    computeMapDiffRecursive(full, (Map)av, (Map)bv, added, removed, changed);
                } else if (!Objects.equals(av, bv)) {
                    changed.add(Map.of("path", full, "old", av, "new", bv));
                }
            }
        }
    }

    // ----------------- Networking / persistence / utils -----------------
    private CompletableFuture<ResponseTuple> sendJsonPayload(String jsonPayload, Map<String,String> headers) {
        CompletableFuture<ResponseTuple> cf = new CompletableFuture<>();
        webClient.post()
                .uri("/")
                .headers(h -> headers.forEach(h::add))
                .header("Content-Type", "application/json")
                .bodyValue(jsonPayload)
                .exchangeToMono((ClientResponse resp) ->
                        resp.bodyToMono(String.class).defaultIfEmpty("")
                                .map(body -> new ResponseTuple(resp.rawStatusCode(), body))
                )
                .doOnError(err -> cf.completeExceptionally(err))
                .subscribe(tuple -> cf.complete(tuple), err -> cf.completeExceptionally(err));
        return cf;
    }

    private void writeFailedDiff(String jsonPayload, int status, String responseBody) {
        try {
            String ts = DateTimeFormatter.ISO_INSTANT.format(Instant.now()).replace(":", "-");
            String fname = "failed_" + ts + (status >= 0 ? ("_status" + status) : "_exc") + ".json";
            Path target = failedDiffsDir.resolve(fname);

            ObjectNode rec = mapper.createObjectNode();
            rec.put("saved_at", Instant.now().toString());
            rec.put("http_status", status);
            rec.put("http_body", responseBody == null ? "" : responseBody);
            rec.set("payload", mapper.readTree(jsonPayload));

            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            Files.write(tmp, mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(rec));
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            System.err.println("Wrote failed diff to " + target.toAbsolutePath());
        } catch (Exception e) {
            System.err.println("Unable to persist failed diff: " + e.getMessage());
        }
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

            long maxTs = -1;
            Path best = null;
            for (Path p : matches) {
                Matcher m = VERSION_FILENAME_TS.matcher(p.getFileName().toString());
                if (m.find()) {
                    try {
                        long ts = Long.parseLong(m.group(1));
                        if (ts > maxTs) { maxTs = ts; best = p; }
                    } catch (NumberFormatException ignored) {}
                }
            }
            return Optional.ofNullable(best);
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
                                List<String> lines = readNormalizedLines(path);
                                Path versionFile = versionsDir.resolve(makeVersionFilename(safeName));
                                atomicWriteText(versionFile, lines);
                                // preserve exec for .sh
                                if ("sh".equals(getExtension(path.getFileName().toString()))) preservePosixExecutableBit(path, versionFile);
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

    // read bytes, normalize CRLF -> LF, preserve trailing empties
    private List<String> readNormalizedLines(Path p) throws IOException {
        if (!Files.exists(p)) return Collections.emptyList();
        byte[] bytes = Files.readAllBytes(p);
        String s = new String(bytes, StandardCharsets.UTF_8);
        s = s.replace("\r\n", "\n").replace("\r", "\n");
        String[] arr = s.split("\n", -1);
        return Arrays.asList(arr);
    }

    // write text with LF endings and trailing newline
    private void atomicWriteText(Path target, List<String> lines) throws IOException {
        Files.createDirectories(target.getParent());
        Path tmp = target.resolveSibling(target.getFileName().toString() + ".tmp");
        String joined = String.join("\n", lines);
        if (!joined.endsWith("\n")) joined = joined + "\n";
        Files.write(tmp, joined.getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private void preservePosixExecutableBit(Path source, Path target) {
        try {
            FileStore fs = Files.getFileStore(target);
            if (fs.supportsFileAttributeView("posix")) {
                Set<PosixFilePermission> perms = Files.getPosixFilePermissions(source);
                Files.setPosixFilePermissions(target, perms);
            } else {
                // best-effort on non-POSIX systems
                boolean exec = source.toFile().canExecute();
                target.toFile().setExecutable(exec);
            }
        } catch (Exception e) {
            System.err.println("Could not preserve exec bit: " + e.getMessage());
        }
    }

    private String getExtension(String filename) {
        int i = filename.lastIndexOf('.');
        if (i < 0) return "";
        return filename.substring(i+1).toLowerCase(Locale.ROOT);
    }

    private String previewLines(List<String> lines, int max) {
        if (lines == null || lines.isEmpty()) return "<empty>";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Math.min(lines.size(), max); i++) {
            if (i > 0) sb.append(" | ");
            sb.append(lines.get(i).replaceAll("\\s+", " "));
        }
        if (lines.size() > max) sb.append(" ...");
        return sb.toString();
    }

    private String compactPreview(String s, int maxLen) {
        if (s == null) return "";
        if (s.length() <= maxLen) return s.replaceAll("\\s+", " ");
        return s.substring(0, maxLen).replaceAll("\\s+", " ") + "...[truncated]";
    }

    private static class ResponseTuple { final int status; final String body; ResponseTuple(int s, String b) { this.status = s; this.body = b; } }
}