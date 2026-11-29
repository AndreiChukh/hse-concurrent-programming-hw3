package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {
    private final Object registrationLock = new Object();
    private volatile Map<MetricId, Entry> metrics = Map.of();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) throw new IllegalArgumentException("Counter must end in _total");
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            if (name.endsWith(suffix)) throw new IllegalArgumentException("Reserved gauge suffix");
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        // Null checks precede value checks, including those in MetricId.
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(tags, "tags");
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        long[] bounds = upperBoundsNanos.clone();
        if (!name.endsWith("_seconds")) throw new IllegalArgumentException("Timer must end in _seconds");
        if (bounds.length < 1 || bounds.length > 20) throw new IllegalArgumentException("Invalid number of bounds");
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || (i > 0 && bounds[i] <= bounds[i - 1])) {
                throw new IllegalArgumentException("Bounds must be nonnegative and strictly increasing");
            }
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    private Object register(MetricId id, MetricType type, long[] bounds) {
        Entry entry;
        List<Subscription> notify;
        synchronized (registrationLock) {
            if (type == MetricType.TIMER) {
                long[] previous = timerBounds.get(id.name());
                if (previous != null && !Arrays.equals(previous, bounds)) {
                    throw new IllegalArgumentException("Different bounds for timer name");
                }
            }
            Entry existing = metrics.get(id);
            if (existing != null) return existing.metric();
            Object metric = switch (type) {
                case COUNTER -> new CounterImpl();
                case GAUGE -> new GaugeImpl();
                case TIMER -> new TimerImpl(bounds);
            };
            entry = new Entry(id, type, metric, bounds);
            Map<MetricId, Entry> copy = new HashMap<>(metrics);
            copy.put(id, entry);
            Map<MetricId, Entry> published = Map.copyOf(copy);
            if (type == MetricType.TIMER) timerBounds.putIfAbsent(id.name(), bounds);
            metrics = published;
            notify = List.copyOf(subscriptions);
        }
        for (Subscription subscription : notify) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
                // One subscriber must not prevent delivery to the others.
            }
        }
        return entry.metric();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Subscription subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return () -> subscriptions.remove(subscription);
    }

    @Override
    public String scrape() {
        Map<MetricId, Entry> captured = metrics;
        Map<String, List<Entry>> families = new LinkedHashMap<>();
        for (Entry entry : captured.values()) {
            families.computeIfAbsent(entry.id().name(), ignored -> new ArrayList<>()).add(entry);
        }
        StringBuilder out = new StringBuilder();
        for (var family : families.entrySet()) {
            MetricType type = family.getValue().getFirst().type();
            out.append("# TYPE ").append(family.getKey()).append(' ').append(switch (type) {
                case COUNTER -> "counter";
                case GAUGE -> "gauge";
                case TIMER -> "histogram";
            }).append('\n');
            for (Entry entry : family.getValue()) {
                String name = entry.id().name();
                Map<String, String> tags = entry.id().tags();
                switch (type) {
                    case COUNTER -> sample(out, name, tags, null, Long.toString(((Counter) entry.metric()).count()));
                    case GAUGE -> sample(out, name, tags, null, Long.toString(((Gauge) entry.metric()).get()));
                    case TIMER -> {
                        TimerSnapshot snapshot = ((Timer) entry.metric()).snapshot();
                        for (int i = 0; i < entry.bounds().length; i++) {
                            sample(out, name + "_bucket", tags, seconds(entry.bounds()[i]),
                                    Long.toString(snapshot.cumulativeBuckets().get(i)));
                        }
                        sample(out, name + "_bucket", tags, "+Inf", Long.toString(snapshot.count()));
                        sample(out, name + "_count", tags, null, Long.toString(snapshot.count()));
                        sample(out, name + "_sum", tags, null, seconds(snapshot.totalNanos()));
                    }
                }
            }
        }
        return out.toString();
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String escape(String text) {
        return text.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private static void sample(StringBuilder out, String name, Map<String, String> tags,
                               String bound, String value) {
        out.append(name);
        if (!tags.isEmpty() || bound != null) {
            out.append('{');
            boolean comma = false;
            for (var tag : tags.entrySet()) {
                if (comma) out.append(',');
                out.append(tag.getKey()).append("=\"").append(escape(tag.getValue())).append('"');
                comma = true;
            }
            if (bound != null) {
                if (comma) out.append(',');
                out.append("le=\"").append(bound).append('"');
            }
            out.append('}');
        }
        out.append(' ').append(value).append('\n');
    }

    private record Entry(MetricId id, MetricType type, Object metric, long[] bounds) { }

    private static final class Subscription {
        private final RegistrationListener listener;
        private Subscription(RegistrationListener listener) { this.listener = listener; }
    }

    private static final class CounterImpl implements Counter {
        private final LongAdder value = new LongAdder();
        @Override public void increment() { value.increment(); }
        @Override public long count() { return value.sum(); }
    }

    private static final class GaugeImpl implements Gauge {
        private final AtomicLong value = new AtomicLong();
        @Override public void set(long next) { value.set(next); }
        @Override public long get() { return value.get(); }
    }

    private static final class TimerImpl implements Timer {
        private final long[] bounds;
        private final AtomicReference<TimerSnapshot> state;
        private TimerImpl(long[] bounds) {
            this.bounds = bounds;
            List<Long> buckets = new ArrayList<>();
            for (int i = 0; i <= bounds.length; i++) buckets.add(0L);
            state = new AtomicReference<>(new TimerSnapshot(0, 0, 0, buckets));
        }
        @Override public void record(long nanos) {
            if (nanos < 0) throw new IllegalArgumentException("Negative duration");
            TimerSnapshot before;
            TimerSnapshot after;
            do {
                before = state.get();
                List<Long> buckets = new ArrayList<>(before.cumulativeBuckets());
                for (int i = 0; i < bounds.length; i++) {
                    if (nanos <= bounds[i]) buckets.set(i, buckets.get(i) + 1);
                }
                buckets.set(bounds.length, before.count() + 1);
                after = new TimerSnapshot(before.count() + 1, before.totalNanos() + nanos,
                        Math.max(before.maxNanos(), nanos), buckets);
            } while (!state.compareAndSet(before, after));
        }
        @Override public TimerSnapshot snapshot() { return state.get(); }
    }
}
