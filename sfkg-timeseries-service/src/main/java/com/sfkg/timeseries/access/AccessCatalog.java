package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import java.io.IOException;
import java.nio.file.*;
import java.sql.*;
import java.util.*;

@Service
class AccessCatalog implements com.sfkg.timeseries.client.TimeseriesCoreGrpcClient.DeviceSamples {
    private final String db;
    private final Path file;
    private final String configuredProject;
    private final String allowed;

    AccessCatalog(@Value("${timeseries.kafka.catalog-db:catalog.local.sqlite3}") String db,
                  @Value("${timeseries.kafka.task-file:}") String file,
                  @Value("${timeseries.kafka.project-id:}") String project,
                  @Value("${timeseries.kafka.allowed-brokers:}") String allowed) {
        this.db = db;
        this.file = file.isBlank() ? null : Path.of(file).toAbsolutePath();
        this.configuredProject = project;
        this.allowed = allowed;
    }

    boolean configured() { return file != null || !configuredProject.isBlank(); }
    String project() {
        if (!configuredProject.isBlank()) return configuredProject;
        return text(legacy().path("projectId").asText(null),"projectId");
    }
    String project(String requested) {
        String project = requested == null ? project() : requested;
        try { return com.sfkg.timeseries.common.ProjectIdValidator.require(project); }
        catch (com.sfkg.timeseries.common.BusinessException e) { throw new Failure(422,e.getMessage()); }
    }
    ObjectNode legacy(String project) {
        var n = legacy();
        conflict(project.equals(n.path("projectId").asText()),"Legacy task belongs to another project");
        return n;
    }
    private ObjectNode legacy() {
        if (file == null) throw new Failure(503,"TIMESERIES_KAFKA_TASK is not configured");
        try {
            var n = (ObjectNode) JSON.readTree(file.toFile());
            if (n == null || (!configuredProject.isBlank() && !configuredProject.equals(n.path("projectId").asText())))
                throw new Failure(503,"Kafka project mismatch");
            AccessModels.normalizeLegacyNode(n);
            return n;
        } catch (IOException | ClassCastException e) { throw new Failure(503,"Invalid Kafka task file"); }
    }
    private void allow(List<String> brokers) {
        List<String> hosts = allowed.isBlank()
                ? new ArrayList<>() : Arrays.stream(allowed.split(",")).map(String::trim).toList();
        if (allowed.isBlank()) legacy().path("brokers").forEach(n -> hosts.add(n.asText()));
        check(hosts.containsAll(brokers), "Broker is outside the deployment allowlist");
    }
    synchronized void updateLegacy(String project,ConnectionSpec connection) {
        allow(connection.brokers());
        var root = legacy(project);
        root.setAll((ObjectNode)JSON.valueToTree(connection));
        try {
            var tmp = Files.createTempFile(file.getParent(),"kafka-", ".tmp");
            try {
                JSON.writeValue(tmp.toFile(),root);
                Files.move(tmp,file,StandardCopyOption.REPLACE_EXISTING,StandardCopyOption.ATOMIC_MOVE);
            } finally { Files.deleteIfExists(tmp); }
        } catch(IOException e) { throw new Failure(503,"Could not save Kafka task configuration"); }
    }

    // Same SQLite schema as the Python catalog. Serialize mutations within this service.
    private Connection open() throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
        try (var st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS catalog (project TEXT NOT NULL, kind TEXT NOT NULL, id TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(project,kind,id))");
            return c;
        } catch (SQLException e) { c.close(); throw e; }
    }
    record TaskKey(String project,String id) {}

    synchronized Set<TaskKey> enabledTasks() {
        var keys = new LinkedHashSet<TaskKey>();
        try (var c = open(); var p = c.prepareStatement("SELECT project,id,body FROM catalog WHERE kind='task'");
             var rs = p.executeQuery()) {
            while (rs.next()) {
                if (JSON.readTree(rs.getString(3)).path("enabled").asBoolean(true))
                    keys.add(new TaskKey(rs.getString(1),rs.getString(2)));
            }
        } catch (SQLException | IOException e) { throw new Failure(503,"Cannot read Kafka tasks"); }
        return keys;
    }
    static final String TEMPLATE = "analysis-template";

    synchronized Set<String> templateProjects() {
        var projects = new LinkedHashSet<String>();
        try (var c = open(); var p = c.prepareStatement("SELECT DISTINCT project FROM catalog WHERE kind=?")) {
            p.setString(1,TEMPLATE);
            try (var rs = p.executeQuery()) {
                while (rs.next()) projects.add(rs.getString(1));
            }
        } catch (SQLException e) { throw new Failure(503,"Cannot read templates"); }
        return projects;
    }

    synchronized void storeTemplate(String project,String id,ObjectNode value) {
        write(project,TEMPLATE,id,value);
    }

    synchronized void storeBinding(String project,String id,ObjectNode value) {
        write(project,DerivedTemplates.BINDING,id,value);
    }

    private boolean hasTemplate(String project,String key) {
        return rows(project,TEMPLATE).stream().anyMatch(t -> key.equals(t.path("productKey").asText()));
    }

    private long revision;
    synchronized List<ObjectNode> rows(String project,String kind) { return select(project,kind,null); }
    private List<ObjectNode> select(String project,String kind,String id) {
        List<ObjectNode> rows = new ArrayList<>();
        try (var c = open(); var p = c.prepareStatement("SELECT id,body FROM catalog WHERE project=? AND kind=?"
                + (id == null ? " ORDER BY id" : " AND id=?"))) {
            p.setString(1,project); p.setString(2,kind);
            if (id != null) p.setString(3,id);
            try (var rs = p.executeQuery()) {
                while (rs.next()) {
                    ObjectNode row = (ObjectNode) JSON.readTree(rs.getString(2));
                    AccessModels.normalizeCatalogNode(kind, row);
                    rows.add(row.put("id", rs.getString(1)));
                }
            }
            return rows;
        } catch (SQLException | IOException e) { throw new Failure(503,"Cannot read catalog"); }
    }
    synchronized ObjectNode get(String project,String kind,String id) {
        return select(project,kind,id).stream().findFirst()
                .orElseThrow(() -> new Failure(404,kind + " not found"));
    }
    static <T> T decode(ObjectNode node, Class<T> type) {
        var copy = node.deepCopy();
        copy.remove("id");
        return parse(copy,type);
    }
    private void write(String project,String kind,String id,ObjectNode value) {
        String sql = value == null ? "DELETE FROM catalog WHERE project=? AND kind=? AND id=?"
                : "INSERT INTO catalog(project,kind,id,body) VALUES(?,?,?,?) ON CONFLICT(project,kind,id) DO UPDATE SET body=excluded.body";
        try (var c = open(); var p = c.prepareStatement(sql)) {
            p.setString(1,project); p.setString(2,kind); p.setString(3,id);
            if (value != null) p.setString(4,value.toString());
            p.executeUpdate();
            if (TASK.equals(kind) || TABLE.equals(kind)) revision++;
        } catch (SQLException e) { throw new Failure(503,"Cannot update catalog"); }
    }
    synchronized ObjectNode save(String project,String kind,String id,Object value,boolean create,boolean published) {
        if (TASK.equals(kind) || DEVICE.equals(kind)) key(id);
        else check(!id.isBlank() && id.length() <= 128, "Invalid product key");
        ObjectNode body = JSON.valueToTree(value);
        var old = select(project,kind,id).stream().findFirst().orElse(null);
        if (old != null && create) {
            if (published && decode(old,Table.class).equals(value)) return old;
            throw new Failure(409,kind + " already exists");
        }
        if (!create && old == null) throw new Failure(404,kind + " not found");
        if (value instanceof Task t) {
            allow(t.brokers());
            t.productKeys().forEach(k -> get(project,TABLE,k));
            for (var n : rows(project,TASK)) {
                Task other = decode(n,Task.class);
                if (id.equals(n.path("id").asText())) {
                    conflict(other.dataSourceId().equals(t.dataSourceId()),"dataSourceId is immutable");
                    continue;
                }
                conflict(!other.dataSourceId().equals(t.dataSourceId()),"Duplicate dataSourceId");
                conflict(!other.groupId().equals(t.groupId()) || !other.topic().equals(t.topic()),"Duplicate group and topic");
            }
            for (var d : rows(project,DEVICE)) if (id.equals(d.path("taskId").asText()))
                conflict(t.productKeys().contains(d.path("productKey").asText()),"Existing devices use the product");
        } else if (value instanceof Device d) {
            if (d.taskId() != null) {
                var task = decode(get(project,TASK,d.taskId()),Task.class);
                check(task.productKeys().contains(d.productKey()),"Product is not assigned to task");
            }
            if (create) conflict(findDevice(project,d.productKey(),d.deviceKey()) == null,"Duplicate deviceKey in product");
            check(d.matches(decode(get(project,TABLE,d.productKey()),Table.class)),"Undeclared or invalid tag");
            if (old != null) {
                var prior = decode(old,Device.class);
                conflict(prior.deviceKey().equals(d.deviceKey()) && Objects.equals(prior.taskId(),d.taskId())
                        && prior.productKey().equals(d.productKey()),"Device identity is immutable");
            }
        } else if (value instanceof Table table && old != null) {
            for (var t : DerivedTemplates.definitions(this,project,id))
                conflict(!table.attributes().containsKey(t.path("key").asText()),"Derived attribute already exists");
            if (referenced(project,id) || hasTemplate(project,id)) decode(old,Table.class).attributes().forEach((k,a) -> {
                var b = table.attributes().get(k);
                conflict(b != null && Objects.equals(a.categoryId(),b.categoryId()) && a.dataType().equals(b.dataType())
                        && a.seriesKind().equals(b.seriesKind()),"Existing sequence definitions are in use");
            });
            for (var d : rows(project,DEVICE)) if (id.equals(d.path("productKey").asText()))
                conflict(decode(d,Device.class).matches(table),"Existing device tags are incompatible");
        }
        write(project,kind,id,body);
        return body.put("id",id);
    }
    synchronized boolean referenced(String project,String key) {
        return rows(project,TASK).stream().anyMatch(n -> decode(n,Task.class).productKeys().contains(key));
    }
    synchronized void delete(String project,String kind,String id) {
        get(project,kind,id);
        if (TABLE.equals(kind)) conflict(!hasTemplate(project,id) && !referenced(project,id) && rows(project,DEVICE).stream()
                .noneMatch(d -> id.equals(d.path("productKey").asText())),"Super table is referenced");
        if (TASK.equals(kind)) conflict(rows(project,DEVICE).stream().noneMatch(n -> id.equals(n.path("taskId").asText())),"Task has devices");
        if (DEVICE.equals(kind)) {
            write(project,"sampled",id,null);
            confirmedDevices.remove(new TaskKey(project,id));
        }
        write(project,kind,id,null);
    }
    synchronized RuntimeTask resolve(String project,String id) {
        Task t;
        Map<String,Table> products = new HashMap<>();
        if (id == null) {
            var n = legacy(project);
            var attributes = n.remove("products");
            check(attributes != null && attributes.isObject(),"Missing products");
            attributes.fields().forEachRemaining(e -> products.put(e.getKey(),
                    parse(((ObjectNode)e.getValue()).put("name",e.getKey()),Table.class)));
            n.remove("projectId");
            n.set("productKeys",JSON.valueToTree(products.keySet()));
            t = parse(n,Task.class);
        } else {
            t = decode(get(project,TASK,id),Task.class);
            conflict(t.enabled(),"Kafka task is disabled");
            for (String k : t.productKeys()) products.put(k,decode(get(project,TABLE,k),Table.class));
        }
        allow(t.brokers());
        return new RuntimeTask(project,id,t,products,revision);
    }
    private ObjectNode findDevice(String project,String product,String device) {
        return rows(project,DEVICE).stream().filter(d -> product.equals(d.path("productKey").asText())
                && device.equals(d.path("deviceKey").asText())).findFirst().orElse(null);
    }

    synchronized Set<String> sampled(String project) {
        Set<String> result = new HashSet<>();
        for (var row : rows(project,"sampled")) result.add(row.get("id").asText());
        return result;
    }

    private final Set<TaskKey> confirmedDevices = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @Override public boolean recorded(String project,String id) {
        return confirmedDevices.contains(new TaskKey(project,id));
    }

    @Override public synchronized void confirmed(String project,String id) {
        if (recorded(project,id)) return;
        if (select(project,"sampled",id).isEmpty()) write(project,"sampled",id,JSON.createObjectNode());
        confirmedDevices.add(new TaskKey(project,id));
    }

    private static void mergeBinding(ObjectNode old, Map<String,Object> body, boolean locked, String... fields) {
        for (String field : fields) {
            if (!body.containsKey(field)) {
                if (old != null && old.hasNonNull(field)) body.put(field,old.get(field).asText());
                continue;
            }
            Object next = body.get(field);
            check(next == null || next instanceof String s && !s.isBlank(),"Invalid "+field);
            if (locked && old.hasNonNull(field) && !field.endsWith("Name"))
                conflict(old.get(field).asText().equals(next),"Cannot change "+field+" after ingestion");
        }
    }

    synchronized ObjectNode saveTable(String project,String id,Map<String,Object> body,boolean create,boolean publish) {
        var old = create ? null : get(project,TABLE,id);
        if (create && !body.containsKey("name")) body.put("name",id);
        var sampled = sampled(project);
        boolean locked = !create && rows(project,DEVICE).stream().anyMatch(d ->
                id.equals(d.path("productKey").asText()) && sampled.contains(d.path("id").asText()));
        mergeBinding(old,body,locked,"ontologyVersionId","ontologyObjectId","ontologyObjectName","graphId");
        var table = parse(body,Table.class);
        if (publish) {
            text(table.ontologyVersionId(),"ontologyVersionId");
            text(table.ontologyObjectId(),"ontologyObjectId");
        }
        return save(project,TABLE,id,table,create,publish);
    }

    synchronized ObjectNode createDevice(String project,Map<String,Object> body) {
        if (!body.containsKey("name")) body.put("name",body.get("deviceKey"));
        mergeBinding(null,body,false,"ontologyInstanceId","ontologyInstanceName");
        var d = parse(body,Device.class);
        String source = d.taskId()==null ? "" : get(project,TASK,d.taskId()).path("dataSourceId").asText();
        String id = "kafka-device-" + stableId(project,source,d.productKey(),d.deviceKey());
        return save(project,DEVICE,id,d,true,false);
    }

    synchronized ObjectNode updateDevice(String project,String id,Map<String,Object> body) {
        var old = get(project,DEVICE,id);
        var prior = decode(old,Device.class);
        for (String k : List.of("taskId","productKey","deviceKey")) {
            Object original = old.path(k).asText(null);
            conflict(!body.containsKey(k) || Objects.equals(original,body.get(k)),k+" is immutable");
            body.put(k,original);
        }
        if (!body.containsKey("name")) body.put("name",prior.name());
        boolean clear = body.containsKey("ontologyInstanceId") && body.get("ontologyInstanceId")==null
                || body.containsKey("ontologyInstanceName") && body.get("ontologyInstanceName")==null;
        if (clear) check(body.containsKey("ontologyInstanceId") && body.containsKey("ontologyInstanceName")
                && body.get("ontologyInstanceId")==null && body.get("ontologyInstanceName")==null,"Clear both instance fields together");
        mergeBinding(old,body,!select(project,"sampled",id).isEmpty(),"ontologyInstanceId","ontologyInstanceName");
        var tags = new LinkedHashMap<>(prior.tags());
        if (body.containsKey("tags")) {
            check(body.get("tags") instanceof Map,"Invalid tags");
            var table = decode(get(project,TABLE,prior.productKey()),Table.class);
            ((Map<?,?>)body.get("tags")).forEach((k,v) -> {
                check(table.tags().containsKey(k),"Unknown tag "+k);
                if (v==null) tags.remove(k); else tags.put((String)k,v);
            });
        }
        body.put("tags",tags);
        return save(project,DEVICE,id,parse(body,Device.class),false,false);
    }

    synchronized String register(RuntimeTask runtime,String id,Device device) {
        String project = runtime.project();
        if (runtime.revision() != revision) {
            var current = resolve(project,runtime.id());
            conflict(current.task().equals(runtime.task()) && current.products().equals(runtime.products()),
                    "Task configuration changed");
        }
        var existing = findDevice(project,device.productKey(),device.deviceKey());
        if (existing == null) {
            save(project,DEVICE,id,device,true,false);
            return id;
        }
        String actual = existing.remove("id").asText();
        if (!existing.hasNonNull("taskId")) {
            existing.put("taskId",runtime.id());
            write(project,DEVICE,actual,existing);
        } else conflict(runtime.id().equals(existing.get("taskId").asText()),"Device already bound to another task");
        return actual;
    }
}
