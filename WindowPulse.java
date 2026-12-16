import java.io.*;
import java.util.*;

/** Single-partition event-time processor. Input and output use epoch seconds. */
public class WindowPulse {
    static final long WIDTH = 60, GRACE = 10;
    record Event(String id, long second, String service, int millis, int status) {
        Event {
            if (!id.matches("[A-Za-z0-9_-]{1,64}") ||
                !service.matches("[A-Za-z0-9_-]{1,64}") ||
                second < 0 || second > 253402300799L || millis < 0 ||
                status < 100 || status > 599) throw new IllegalArgumentException();
        }
        static Event parse(String line) {
            String[] a = line.split(",", -1);
            if (a.length != 5) throw new IllegalArgumentException();
            return new Event(a[0], Long.parseLong(a[1]), a[2],
                             Integer.parseInt(a[3]), Integer.parseInt(a[4]));
        }
    }
    record Report(long start, String service, int count, int errors, int p95) {
        boolean alert() {
            return count >= 20 && (100L * errors >= 5L * count || p95 > 500);
        }
        String csv() {
            return start+","+service+","+count+","+errors+","+p95+","+alert();
        }
    }
    static class Bucket {
        final Set<String> ids = new HashSet<>();
        final TreeMap<Integer,Integer> latency = new TreeMap<>();
        int errors;
        boolean add(Event e) {
            if (!ids.add(e.id())) return false;
            latency.merge(e.millis(), 1, Integer::sum);
            if (e.status() >= 500) errors++;
            return true;
        }
        int percentile95() {
            long rank = (95L * ids.size() + 99) / 100;
            for (var bin : latency.entrySet()) {
                rank -= bin.getValue();
                if (rank <= 0) return bin.getKey();
            }
            throw new IllegalStateException("empty bucket");
        }
    }
    final TreeMap<Long,TreeMap<String,Bucket>> windows = new TreeMap<>();
    long latest = -1, late, duplicate, invalid, accepted;
    final java.util.function.Consumer<Report> output;

    WindowPulse(java.util.function.Consumer<Report> output) { this.output = output; }

    void accept(Event e) {
        latest = Math.max(latest, e.second());
        long watermark = latest - GRACE;
        closeThrough(watermark);
        long start = e.second() / WIDTH * WIDTH;
        if (start + WIDTH <= watermark) { late++; return; }
        var services = windows.computeIfAbsent(start, k -> new TreeMap<>());
        var bucket = services.computeIfAbsent(e.service(), k -> new Bucket());
        if (bucket.add(e)) accepted++; else duplicate++;
    }

    void closeThrough(long watermark) {
        while (!windows.isEmpty() && windows.firstKey() + WIDTH <= watermark) {
            var entry = windows.pollFirstEntry();
            entry.getValue().forEach((service, b) -> output.accept(
                new Report(entry.getKey(), service, b.ids.size(), b.errors, b.percentile95())));
        }
    }

    void read(BufferedReader input) throws IOException {
        String line;
        while ((line = input.readLine()) != null) {
            if (line.isBlank() || line.startsWith("#")) continue;
            Event e;
            try { e = Event.parse(line); }
            catch (IllegalArgumentException badRow) { invalid++; continue; }
            accept(e);
        }
        closeThrough(Long.MAX_VALUE);
    }

    static void check(boolean pass, String label) {
        if (!pass) throw new AssertionError(label);
        System.out.println("PASS " + label);
    }

    static void test() throws IOException {
        List<Report> out = new ArrayList<>();
        var p = new WindowPulse(out::add);
        p.read(new BufferedReader(new StringReader(
            "a,59,cart,100,200\na,59,cart,100,200\nb,69,cart,80,200\n" +
            "c,58,cart,700,503\nd,70,cart,99,200\ne,59,cart,1,200\nbad\n")));
        check(out.equals(List.of(new Report(0,"cart",2,1,700),
                                 new Report(60,"cart",2,0,99))), "watermark and EOF");
        check(p.late==1 && p.duplicate==1 && p.invalid==1 && p.accepted==4, "accounting");
        check(!out.get(0).alert(), "suppress low traffic");
        check(new Report(0,"s",20,1,500).alert() && !new Report(0,"s",20,0,500).alert()
              && new Report(0,"s",20,0,501).alert(), "threshold boundaries");
        var random = new Random(42);
        for (int trial=0; trial<100; trial++) {
            out.clear();
            var stream = new WindowPulse(out::add);
            List<Event> input = new ArrayList<>();
            int n = 1 + random.nextInt(500);
            int[] sorted = new int[n];
            int errors = 0;
            for (int i=0; i<n; i++) {
                sorted[i] = random.nextInt(900);
                int code = random.nextInt(10)==0 ? 503 : 200;
                if (code==503) errors++;
                Event e = new Event("e"+i, random.nextInt(60), "catalog", sorted[i], code);
                input.add(e);
                if (i%3==0) input.add(e);
            }
            Collections.shuffle(input, random);
            input.forEach(stream::accept);
            stream.closeThrough(Long.MAX_VALUE);
            Arrays.sort(sorted);
            if (!out.equals(List.of(new Report(0,"catalog",n,errors,sorted[n-1-n/20]))))
                throw new AssertionError("trial "+trial);
        }
        check(true, "100 shuffled streams vs sorted batch reference");
        var bounded = new WindowPulse(r -> {});
        for (int t=0; t<10000; t++) {
            bounded.accept(new Event("a"+t,t,"s",1,200));
            if (bounded.windows.size()>2) throw new AssertionError("state retained");
        }
        check(bounded.windows.size()==1, "expired state evicted");
    }

    public static void main(String[] args) throws IOException {
        if (args.length==1 && args[0].equals("--test")) { test(); return; }
        System.out.println("start,service,requests,errors,p95_ms,alert");
        var stream = new WindowPulse(r -> System.out.println(r.csv()));
        stream.read(new BufferedReader(new InputStreamReader(System.in)));
        System.err.printf("accepted=%d duplicate=%d late=%d invalid=%d%n",
            stream.accepted, stream.duplicate, stream.late, stream.invalid);
    }
}
