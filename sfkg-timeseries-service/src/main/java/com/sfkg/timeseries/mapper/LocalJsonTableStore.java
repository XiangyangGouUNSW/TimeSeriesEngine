package com.sfkg.timeseries.mapper;

import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;
import com.sfkg.timeseries.common.BusinessException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

class LocalJsonTableStore<T> {

    private final Object fileLock = new Object();
    private final ObjectMapper objectMapper = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();
    private final Path tableFile;
    private final Class<T> recordType;

    LocalJsonTableStore(String storeDir, String fileName, Class<T> recordType) {
        this(Paths.get(storeDir, fileName), recordType);
    }

    LocalJsonTableStore(Path tableFile, Class<T> recordType) {
        this.tableFile = tableFile.toAbsolutePath().normalize();
        this.recordType = recordType;
    }

    List<T> readAll() {
        synchronized (fileLock) {
            return readAllUnlocked();
        }
    }

    void writeAll(Collection<T> records) {
        synchronized (fileLock) {
            writeAllUnlocked(records == null ? List.of() : new ArrayList<>(records));
        }
    }

    void upsert(Predicate<T> sameBusinessKey, T entity) {
        if (entity == null) {
            return;
        }
        synchronized (fileLock) {
            List<T> records = readAllUnlocked();
            records.removeIf(sameBusinessKey);
            records.add(entity);
            writeAllUnlocked(records);
        }
    }

    void update(Predicate<T> sameBusinessKey, Consumer<T> updater) {
        synchronized (fileLock) {
            List<T> records = readAllUnlocked();
            records.stream()
                    .filter(sameBusinessKey)
                    .findFirst()
                    .ifPresent(updater);
            writeAllUnlocked(records);
        }
    }

    private List<T> readAllUnlocked() {
        if (!Files.exists(tableFile)) {
            return new ArrayList<>();
        }
        try {
            String content = Files.readString(tableFile, StandardCharsets.UTF_8);
            if (content == null || content.isBlank()) {
                return new ArrayList<>();
            }
            JavaType listType = objectMapper.getTypeFactory().constructCollectionType(List.class, recordType);
            return new ArrayList<>(objectMapper.readValue(content, listType));
        } catch (IOException | tools.jackson.core.JacksonException exception) {
            throw new BusinessException("read local json table failed: " + tableFile.getFileName());
        }
    }

    private void writeAllUnlocked(Collection<T> records) {
        try {
            Path parent = tableFile.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Path pending = Files.createTempFile(parent, tableFile.getFileName().toString(), ".tmp");
            try {
                objectMapper.writerWithDefaultPrettyPrinter().writeValue(pending.toFile(), records);
                Files.move(pending, tableFile, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(pending);
            }
        } catch (IOException | tools.jackson.core.JacksonException exception) {
            throw new BusinessException("write local json table failed: " + tableFile.getFileName());
        }
    }
}
