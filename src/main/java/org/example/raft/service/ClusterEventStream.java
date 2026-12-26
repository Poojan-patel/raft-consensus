package org.example.raft.service;

import jakarta.annotation.PreDestroy;
import org.example.raft.protocol.RaftException;
import org.example.raft.protocol.RaftException.Reason;
import org.example.raft.service.ClusterTelemetry.Health;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Service
public class ClusterEventStream {
    private static final int MAX_CLIENTS = 8;
    private static final long HEALTH_CHECK_MILLIS = 250;
    private static final long KEEPALIVE_NANOS = TimeUnit.SECONDS.toNanos(15);

    private final ClusterService cluster;
    private final ThreadPoolExecutor writers = new ThreadPoolExecutor(
            0, MAX_CLIENTS, 30, TimeUnit.SECONDS, new SynchronousQueue<>(), task -> {
                Thread writer = new Thread(task, "raft-dashboard-stream");
                writer.setDaemon(true);
                return writer;
            });

    public ClusterEventStream(ClusterService cluster) {
        this.cluster = cluster;
    }

    public SseEmitter open(String lastEventId) {
        SseEmitter emitter = new SseEmitter(0L);
        Cursor start = Cursor.parse(lastEventId);
        var writer = new FutureTask<Void>(() -> {
            publish(emitter, start);
            return null;
        });
        emitter.onCompletion(() -> writer.cancel(true));
        emitter.onTimeout(() -> writer.cancel(true));
        emitter.onError(error -> writer.cancel(true));
        try {
            writers.execute(writer);
        } catch (RejectedExecutionException unavailable) {
            throw new RaftException(Reason.UNAVAILABLE, "The dashboard stream is at capacity", unavailable);
        }
        return emitter;
    }

    private void publish(SseEmitter emitter, Cursor cursor) {
        Health previous = null;
        long lastWrite = System.nanoTime();
        try {
            while (!Thread.currentThread().isInterrupted()) {
                var traffic = cluster.readTraffic(cursor.epoch(), cursor.sequence());
                Health health = cluster.getHealth();
                boolean initial = previous == null;
                if (!health.equals(previous)) {
                    emitter.send(SseEmitter.event().name("health").reconnectTime(1000)
                            .data(health, MediaType.APPLICATION_JSON));
                    previous = health;
                    lastWrite = System.nanoTime();
                }

                if (initial || traffic.cursor() != cursor.sequence() || !traffic.epoch().equals(cursor.epoch())) {
                    cursor = new Cursor(traffic.epoch(), traffic.cursor());
                    emitter.send(SseEmitter.event().name("traffic").id(cursor.eventId())
                            .data(traffic, MediaType.APPLICATION_JSON));
                    lastWrite = System.nanoTime();
                } else if (System.nanoTime() - lastWrite >= KEEPALIVE_NANOS) {
                    emitter.send(SseEmitter.event().comment("keepalive"));
                    lastWrite = System.nanoTime();
                }

                cluster.awaitTraffic(cursor.epoch(), cursor.sequence(), HEALTH_CHECK_MILLIS);
            }
        } catch (InterruptedException closed) {
            Thread.currentThread().interrupt();
        } catch (IOException | IllegalStateException disconnected) {
            // A disconnected client can resume from its last traffic event ID.
        } finally {
            emitter.complete();
        }
    }

    @EventListener(ContextClosedEvent.class)
    @PreDestroy
    void close() {
        writers.shutdownNow();
    }

    private record Cursor(String epoch, long sequence) {
        static Cursor parse(String eventId) {
            if (eventId != null) {
                int separator = eventId.lastIndexOf(':');
                if (separator > 0) {
                    try {
                        long sequence = Long.parseLong(eventId.substring(separator + 1));
                        if (sequence >= 0) return new Cursor(eventId.substring(0, separator), sequence);
                    } catch (NumberFormatException invalid) {
                        // Start at the live edge if the browser supplies an invalid cursor.
                    }
                }
            }
            return new Cursor(null, 0);
        }

        String eventId() {
            return epoch + ":" + sequence;
        }
    }
}
