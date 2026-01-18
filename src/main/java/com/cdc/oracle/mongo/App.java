package com.cdc.oracle.mongo;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ReplaceOptions;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.bson.Document;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class App {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Logger LOG = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Properties appProps = loadProperties("application.properties");

        String mongoUri = required(appProps, "mongo.uri");
        String mongoDatabaseName = required(appProps, "mongo.database");
        String mongoCollectionName = appProps.getProperty("mongo.collection");

        LOG.info("Mongo target uri={} db={} collectionOverride={}", mongoUri, mongoDatabaseName, mongoCollectionName);

        MongoClient mongoClient = createMongoClient(mongoUri);
        MongoDatabase mongoDatabase = mongoClient.getDatabase(mongoDatabaseName);

        Properties engineProps = new Properties();
        for (String name : appProps.stringPropertyNames()) {
            if (name.startsWith("debezium.")) {
                engineProps.put(name.substring("debezium.".length()), appProps.getProperty(name));
            }
        }

        LOG.info("Debezium config: database.include.list={} table.include.list={} server.name={}",
                engineProps.getProperty("database.include.list"),
                engineProps.getProperty("table.include.list"),
                engineProps.getProperty("database.server.name"));

        ensureParentDirs(engineProps.getProperty("offset.storage.file.filename"));
        ensureParentDirs(engineProps.getProperty("database.history.file.filename"));

        DebeziumEngine<ChangeEvent<String, String>> engine = DebeziumEngine
                .create(Json.class)
                .using(engineProps)
                .notifying((records, committer) -> {
                    try {
                        handleBatch(records, committer, mongoDatabase, mongoCollectionName);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();

        ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "debezium-engine");
            t.setDaemon(false);
            return t;
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                engine.close();
            } catch (Exception ignored) {
            }
            mongoClient.close();
            executor.shutdown();
        }));

        executor.execute(engine);

        executor.shutdown();
        executor.awaitTermination(Long.MAX_VALUE, TimeUnit.DAYS);
    }

    private static void handleBatch(Iterable<ChangeEvent<String, String>> records,
                                    DebeziumEngine.RecordCommitter<ChangeEvent<String, String>> committer,
                                    MongoDatabase mongoDatabase,
                                    String fixedMongoCollectionName) throws Exception {
        for (ChangeEvent<String, String> event : records) {
            try {
                if (event.value() == null) {
                    LOG.info("Skipping event with null value. key={}", event.key());
                    committer.markProcessed(event);
                    continue;
                }

                JsonNode envelope = MAPPER.readTree(event.value());
                JsonNode payload = envelope.get("payload");
                if (payload == null || payload.isNull()) {
                    payload = envelope;
                }
                if (payload == null || payload.isNull() || !payload.isObject()) {
                    LOG.info("Skipping event with missing payload object. key={} valueSize={}", event.key(), event.value().length());
                    committer.markProcessed(event);
                    continue;
                }

                String op = text(payload.get("op"));
                JsonNode source = payload.get("source");
                String db = source != null ? text(source.get("db")) : null;
                String schema = source != null ? text(source.get("schema")) : null;
                String table = source != null ? text(source.get("table")) : null;

                String namespace = firstNonBlank(db, schema);

                if (namespace == null || table == null) {
                    LOG.info("Skipping event op={} because source namespace/table is missing. db={} schema={} table={} key={} valueSize={}",
                            op,
                            db,
                            schema,
                            table,
                            event.key(),
                            event.value().length());
                    committer.markProcessed(event);
                    continue;
                }

                String collectionName = (fixedMongoCollectionName != null && !fixedMongoCollectionName.trim().isEmpty())
                        ? fixedMongoCollectionName.trim()
                        : (namespace + "_" + table);

                MongoCollection<Document> collection = mongoDatabase.getCollection(collectionName);

                Document keyFilter = buildKeyFilter(event.key());
                boolean hasKey = keyFilter != null;

                if ("d".equals(op)) {
                    if (hasKey) {
                        collection.deleteOne(keyFilter);
                    } else {
                        LOG.warn("Skipping delete for {}_{} because Debezium key is null (table may have no PRIMARY KEY)", namespace, table);
                    }
                } else if ("c".equals(op) || "u".equals(op) || "r".equals(op)) {
                    JsonNode after = payload.get("after");
                    if (after == null || after.isNull()) {
                        committer.markProcessed(event);
                        continue;
                    }
                    Document doc = Document.parse(after.toString());

                    if (hasKey) {
                        collection.replaceOne(keyFilter, doc, new ReplaceOptions().upsert(true));
                    } else {
                        if ("c".equals(op) || "r".equals(op)) {
                            collection.insertOne(doc);
                            LOG.warn("Inserted into {}_{} without key (no PRIMARY KEY). Updates/deletes cannot be matched.", namespace, table);
                        } else {
                            LOG.warn("Skipping update for {}_{} because Debezium key is null (table may have no PRIMARY KEY)", namespace, table);
                        }
                    }
                }

                LOG.info("Processed op={} collection={}_{} keyPresent={} key={} valueSize={}",
                        op,
                        namespace,
                        table,
                        hasKey,
                        hasKey ? keyFilter.toJson() : null,
                        event.value() != null ? event.value().length() : 0);

                if (fixedMongoCollectionName != null && !fixedMongoCollectionName.trim().isEmpty()) {
                    LOG.info("Mongo target collection override: {}", collectionName);
                }

                committer.markProcessed(event);
            } catch (Exception e) {
                LOG.error("Error processing Debezium event. key={} value={}", event.key(), event.value(), e);
                throw e;
            }
        }
        committer.markBatchFinished();
    }

    private static Document buildKeyFilter(String keyJson) {
        if (keyJson == null || keyJson.trim().isEmpty()) {
            return null;
        }

        try {
            JsonNode keyNode = MAPPER.readTree(keyJson);
            JsonNode payload = keyNode.get("payload");
            if (payload != null && payload.isObject()) {
                Map<String, Object> map = MAPPER.convertValue(payload, new TypeReference<Map<String, Object>>() {
                });
                return new Document(map);
            }

            if (keyNode.isObject()) {
                Map<String, Object> map = MAPPER.convertValue(keyNode, new TypeReference<Map<String, Object>>() {
                });
                return new Document(map);
            }

            return null;
        } catch (Exception e) {
            return null;
        }
    }

    private static Properties loadProperties(String resourceName) throws Exception {
        try (InputStream is = App.class.getClassLoader().getResourceAsStream(resourceName)) {
            if (is == null) {
                throw new IllegalStateException("Missing resource: " + resourceName);
            }
            Properties props = new Properties();
            props.load(is);
            return props;
        }
    }

    private static MongoClient createMongoClient(String mongoUri) {
        ConnectionString cs = new ConnectionString(mongoUri);
        MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(cs)
                .build();
        return MongoClients.create(settings);
    }

    private static String required(Properties props, String key) {
        String val = props.getProperty(key);
        if (val == null || val.trim().isEmpty()) {
            throw new IllegalStateException("Missing required property: " + key);
        }
        return val.trim();
    }

    private static String text(JsonNode node) {
        return node == null || node.isNull() ? null : node.asText();
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.trim().isEmpty()) {
            return a;
        }
        if (b != null && !b.trim().isEmpty()) {
            return b;
        }
        return null;
    }

    private static void ensureParentDirs(String filename) {
        if (filename == null || filename.trim().isEmpty()) {
            return;
        }
        try {
            Path p = Paths.get(filename);
            Path parent = p.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
        } catch (Exception ignored) {
        }
    }

    private static String required(Object obj, String name) {
        return Objects.requireNonNull(obj, "Missing required: " + name).toString();
    }
}
