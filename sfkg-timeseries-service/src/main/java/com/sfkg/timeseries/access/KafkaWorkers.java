package com.sfkg.timeseries.access;

import static com.sfkg.timeseries.access.AccessModels.*;
import com.sfkg.timeseries.access.AccessCatalog.TaskKey;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
class KafkaWorkers {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaWorkers.class);
    private final AccessCatalog catalog;
    private final KafkaIngestService ingest;
    private final Map<TaskKey,Worker> workers = new HashMap<>();
    private final ScheduledExecutorService supervisor = Executors.newSingleThreadScheduledExecutor();
    @Value("${timeseries.kafka.consumers-enabled:false}") private boolean enabled;
    @Value("${timeseries.kafka.legacy-enabled:false}") private boolean legacy;

    KafkaWorkers(AccessCatalog catalog, KafkaIngestService ingest) {
        this.catalog = catalog;
        this.ingest = ingest;
    }
    @EventListener(ApplicationReadyEvent.class)
    void start() {
        if (enabled) supervisor.scheduleWithFixedDelay(this::refresh,0,3,TimeUnit.SECONDS);
    }
    private synchronized void refresh() {
        if (supervisor.isShutdown()) return;
        try {
            var desired = catalog.enabledTasks();
            if (legacy) {
                try { desired.add(new TaskKey(catalog.project(),null)); }
                catch (RuntimeException e) { LOG.error("Cannot resolve legacy project",e); }
            }
            workers.values().removeIf(w -> !w.isAlive());
            workers.forEach((id,w) -> { if (!desired.contains(id)) w.cancel(); });
            for (TaskKey id : desired) {
                try {
                    var next = catalog.resolve(catalog.project(id.project()),id.id());
                    var existing = workers.get(id);
                    if (existing == null) {
                        var worker = new Worker(next);
                        workers.put(id,worker);
                        worker.start();
                    } else if (!existing.runtime.task().equals(next.task())
                            || !existing.runtime.products().equals(next.products())
                            || !existing.runtime.project().equals(next.project())) {
                        existing.cancel();
                    } else existing.runtime = next;
                } catch (RuntimeException e) {
                    if (workers.containsKey(id)) workers.get(id).cancel();
                    LOG.error("Cannot resolve Kafka task {}: {}",id,e.getClass().getSimpleName());
                }
            }
        } catch (RuntimeException e) { LOG.error("Kafka catalog refresh failed",e); }
    }

    private Properties properties(RuntimeTask r) throws Exception {
        Task t = r.task();
        String prefix = "TIMESERIES_KAFKA_" + (r.id() == null ? "" : r.id() + "_");
        if (r.id() != null) {
            String scoped = "TIMESERIES_KAFKA_" + r.project() + "__" + r.id() + "_";
            if (System.getenv(scoped+"SECRET_KEY") != null || System.getenv(scoped+"GROUP_SECRET") != null
                    || !catalog.configured() || !catalog.project().equals(r.project())) prefix = scoped;
        }
        String password = System.getenv(prefix + "SECRET_KEY");
        if (password == null || password.isEmpty()) {
            String secret = System.getenv(prefix + "GROUP_SECRET");
            if (secret == null || secret.isEmpty()) throw new IllegalStateException("Missing Kafka credentials");
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));
            password = HexFormat.of().formatHex(mac.doFinal(t.groupId().getBytes(StandardCharsets.UTF_8)));
        }
        Properties p = new Properties();
        p.put("bootstrap.servers",String.join(",",t.brokers()));
        p.put("group.id",t.groupId());
        p.put("security.protocol",t.securityProtocol());
        p.put("sasl.mechanism",t.saslMechanism());
        p.put("sasl.jaas.config","org.apache.kafka.common.security.scram.ScramLoginModule required username="
                + JSON.writeValueAsString(t.groupId()) + " password=" + JSON.writeValueAsString(password) + ";");
        p.put("auto.offset.reset",t.offset() == null ? "earliest" : t.offset().toLowerCase(java.util.Locale.ROOT));
        p.put("enable.auto.commit","false");
        p.put("max.poll.records","1");
        p.put("max.poll.interval.ms","900000");
        return p;
    }

    void deliver(Consumer<byte[],byte[]> consumer, RuntimeTask task, ConsumerRecord<byte[],byte[]> record)
            throws java.io.IOException {
        if (record.value() == null) throw new Failure(422,"Empty Kafka record");
        ingest.ingest(task,JSON.readTree(record.value()));
        consumer.commitSync(Map.of(new TopicPartition(record.topic(),record.partition()),
                new OffsetAndMetadata(record.offset()+1)));
    }

    private final class Worker extends Thread {
        private volatile RuntimeTask runtime;
        private volatile boolean stopped;
        private volatile Consumer<byte[],byte[]> active;
        Worker(RuntimeTask runtime) {
            super("timeseries-kafka-" + runtime.project() + ":" + runtime.id());
            this.runtime = runtime;
            setDaemon(true);
        }
        void cancel() {
            stopped = true;
            var consumer = active;
            if (consumer != null) consumer.wakeup();
        }
        @Override public void run() {
            int delay = 10;
            while (!stopped) {
                try (var consumer = new KafkaConsumer<>(properties(runtime),new ByteArrayDeserializer(),new ByteArrayDeserializer())) {
                    active = consumer;
                    consumer.subscribe(List.of(runtime.task().topic()));
                    LOG.info("Kafka consumer started: {}",getName());
                    while (!stopped) {
                        for (var record : consumer.poll(Duration.ofSeconds(1))) {
                            if (stopped) return;
                            try { deliver(consumer,runtime,record); }
                            catch (Exception e) {
                                LOG.warn("{} failed partition={} offset={}",getName(),record.partition(),record.offset());
                                throw e;
                            }
                            delay = 10;
                        }
                    }
                } catch (Exception e) {
                    active = null;
                    if (stopped) return;
                    LOG.error("{} failed ({}); retry in {}s",getName(),e.getClass().getSimpleName(),delay);
                    for (int i=0; i<delay && !stopped; i++) {
                        try { Thread.sleep(1000); } catch (InterruptedException interrupted) { return; }
                    }
                    delay = Math.min(40,delay*2);
                } finally { active = null; }
            }
        }
    }

    @PreDestroy synchronized void shutdown() {
        supervisor.shutdownNow();
        workers.values().forEach(Worker::cancel);
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        for (Worker w : workers.values()) {
            try { w.join(Math.max(1,TimeUnit.NANOSECONDS.toMillis(until-System.nanoTime()))); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
    }
}
