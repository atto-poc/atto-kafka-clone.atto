import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.zip.CRC32C;

/** Deterministic Java-only reference tests. No Atto guest executes here. */
public final class KafkaPartitionReferenceTest {
    private static int checks;
    private static void ok(boolean value, String why) {
        if (!value) throw new AssertionError(why);
        checks++;
    }
    @FunctionalInterface private interface Checked { void run() throws Exception; }
    private static void bad(Checked checked, String why) throws Exception {
        try { checked.run(); }
        catch (KafkaWire.Malformed expected) { checks++; return; }
        throw new AssertionError("expected rejection: " + why);
    }
    static byte[] batch() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI64(out, 0);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI32(out, 0);
        out.write(2);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI16(out, 0);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI64(out, 1000);
        KafkaWire.putI64(out, 1000);
        KafkaWire.putI64(out, -1);
        KafkaWire.putI16(out, -1);
        KafkaWire.putI32(out, -1);
        KafkaWire.putI32(out, 1);
        out.writeBytes(new byte[] {14, 0, 0, 0, 1, 2, 65, 0});
        byte[] bytes = out.toByteArray();
        ByteBuffer view = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        view.putInt(8, bytes.length - 12);
        CRC32C crc = new CRC32C();
        crc.update(bytes, 21, bytes.length - 21);
        view.putInt(17, (int) crc.getValue());
        return bytes;
    }
    // Independent dense payload model. Replay every length-five history
    // rather than cloning internal state or reusing implementation checks.
    private static void boundedRefinement() throws Exception {
        byte[] a = batch();
        byte[] b = a.clone();
        b[b.length - 2] = 66;
        KafkaWireTest.recalcCrc(b);
        byte[] invalid = a.clone(); invalid[invalid.length - 2] ^= 1;
        int histories = 0, transitions = 0;
        for (int history = 0; history < 7*7*7*7*7; history++) {
            KafkaPartitionReference actual = new KafkaPartitionReference();
            java.util.ArrayList<byte[]> expected = new java.util.ArrayList<>();
            int code = history;
            for (int step = 0; step < 5; step++) {
                int op = code % 7; code /= 7;
                if (op == 0 || op == 1) {
                    byte[] submitted = (op == 0 ? a : b).clone();
                    long assigned = actual.append(submitted);
                    if (assigned != expected.size()) throw new AssertionError("offset refinement");
                    expected.add(submitted.clone());
                    submitted[submitted.length - 2] ^= 1; // caller no longer owns log bytes
                } else if (op == 2) {
                    try { actual.append(invalid); throw new AssertionError("bad CRC accepted"); }
                    catch (KafkaWire.Malformed rejected) { /* expected */ }
                } else {
                    int from = op == 3 ? 0 : op == 4 ? 1 : op == 5 ? expected.size() : expected.size() + 1;
                    int budget = op == 3 ? 2*a.length : op == 4 ? a.length-1 : a.length;
                    var snapshot = actual.snapshot(from, budget);
                    int count = Math.min(Math.max(expected.size()-from,0), budget/a.length);
                    if(snapshot.highWatermark()!=expected.size() || snapshot.batches().size()!=count)
                        throw new AssertionError("snapshot length/watermark refinement");
                    for(int i=0;i<count;i++){
                        byte[] want = expected.get(from+i).clone();
                        ByteBuffer.wrap(want).putLong(0,from+i);
                        byte[] got = snapshot.batches().get(i);
                        if(!java.util.Arrays.equals(want,got))throw new AssertionError("snapshot bytes refinement");
                        got[got.length-2]^=1; // detached snapshot
                    }
                }
                if(actual.recordCount()!=expected.size() || actual.highWatermark()!=expected.size()
                        || actual.retainedBytes()!=expected.size()*a.length)
                    throw new AssertionError("accounting refinement");
                var all = actual.snapshot(0, 5*a.length);
                if(all.highWatermark()!=expected.size() || all.batches().size()!=expected.size())
                    throw new AssertionError("complete snapshot refinement");
                for(int i=0;i<expected.size();i++){
                    byte[] want = expected.get(i).clone(); ByteBuffer.wrap(want).putLong(0,i);
                    if(!java.util.Arrays.equals(want,all.batches().get(i)))throw new AssertionError("retained bytes changed");
                }
                transitions++;
            }
            histories++;
        }
        if(histories!=16807 || transitions!=84035)throw new AssertionError("incomplete history inventory");
        System.out.println("KAFKA_PARTITION_REFINEMENT histories="+histories+" transitions="+transitions);
    }
    // A recorded operation interval and result. Real-time precedence is
    // checked independently of which monitor acquisition actually won.
    private record Event(long begin,long end,boolean append,byte[] input,
                         long offset,long from,int budget,KafkaPartitionReference.Snapshot snapshot) {}
    private static boolean linearizable(java.util.List<Event> events,int used,
                                        java.util.List<byte[]> log) {
        if(used==(1<<events.size())-1)return true;
        for(int i=0;i<events.size();i++){
            if((used&(1<<i))!=0)continue;
            Event e=events.get(i);
            boolean blocked=false;
            for(int j=0;j<events.size();j++)
                if((used&(1<<j))==0 && events.get(j).end()<e.begin())blocked=true;
            if(blocked)continue;
            var next=new java.util.ArrayList<byte[]>(log);
            if(e.append()){
                if(e.offset()!=log.size())continue;
                byte[] owned=e.input().clone();
                ByteBuffer.wrap(owned).putLong(0,e.offset());
                next.add(owned);
            }else{
                if(e.snapshot().highWatermark()!=log.size())continue;
                int remaining=e.budget();
                var expected=new java.util.ArrayList<byte[]>();
                for(long k=e.from();k<log.size();k++){
                    byte[] b=log.get((int)k);
                    if(b.length>remaining)break;
                    remaining-=b.length;expected.add(b);
                }
                if(expected.size()!=e.snapshot().batches().size())continue;
                boolean equal=true;
                for(int k=0;k<expected.size();k++)
                    if(!java.util.Arrays.equals(expected.get(k),e.snapshot().batches().get(k)))equal=false;
                if(!equal)continue;
            }
            if(linearizable(events,used|(1<<i),next))return true;
        }
        return false;
    }
    private static void concurrentRefinement() throws Exception {
        var pool=java.util.concurrent.Executors.newFixedThreadPool(3);
        int overlaps=0;
        try{
            for(int round=0;round<128;round++){
                KafkaPartitionReference actual=new KafkaPartitionReference();
                var clock=new java.util.concurrent.atomic.AtomicLong();
                var barrier=new java.util.concurrent.CyclicBarrier(3);
                var events=new java.util.concurrent.ConcurrentLinkedQueue<Event>();
                var futures=new java.util.ArrayList<java.util.concurrent.Future<?>>();
                for(int worker=0;worker<3;worker++){
                    final int id=worker;
                    futures.add(pool.submit(()->{
                        byte[] input=batch();
                        input[input.length-2]=(byte)(65+id);
                        KafkaWireTest.recalcCrc(input);
                        long begin=clock.incrementAndGet();
                        barrier.await(5,java.util.concurrent.TimeUnit.SECONDS);
                        long offset=actual.append(input);
                        events.add(new Event(begin,clock.incrementAndGet(),true,input,offset,0,0,null));
                        long readBegin=clock.incrementAndGet();
                        long from=id==0?0:1;
                        int budget=id==2?input.length-1:2*input.length;
                        var snapshot=actual.snapshot(from,budget);
                        events.add(new Event(readBegin,clock.incrementAndGet(),false,null,0,from,budget,snapshot));
                        return null;
                    }));
                }
                for(var future:futures)future.get(10,java.util.concurrent.TimeUnit.SECONDS);
                var history=new java.util.ArrayList<Event>(events);
                if(history.size()!=6||!linearizable(history,0,List.of()))
                    throw new AssertionError("nonlinearizable concurrent history "+round);
                for(int i=0;i<history.size();i++)for(int j=i+1;j<history.size();j++){
                    Event x=history.get(i),y=history.get(j);
                    if(x.begin()<y.end()&&y.begin()<x.end())overlaps++;
                }
                // An impossible append result must not be accepted by the checker.
                int index=0;
                while(!history.get(index).append())index++;
                Event e=history.get(index);
                history.set(index,new Event(e.begin(),e.end(),true,e.input(),99,0,0,null));
                if(linearizable(history,0,List.of()))throw new AssertionError("checker accepted forged offset");
            }
        }finally{
            pool.shutdownNow();
            if(!pool.awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS))
                throw new AssertionError("executor leaked");
        }
        if(overlaps<128)throw new AssertionError("missing concurrent intervals");
        System.out.println("KAFKA_CONCURRENT_REFINEMENT histories=128 operations=768 forged_offsets_rejected=128 overlaps="+overlaps);
    }
    public static void main(String[] args) throws Exception {
        boundedRefinement();
        concurrentRefinement();
        KafkaPartitionReference ref = new KafkaPartitionReference();
        byte[] original = batch();
        ok(ref.append(original) == 0L, "first offset");
        ok(ref.append(original) == 1L, "second offset");
        ok(ByteBuffer.wrap(original).getLong(0) == 0L, "caller buffer unchanged");
        List<byte[]> fetched = ref.fetch(0, 1_024);
        ok(fetched.size() == 2, "ordered fetch");
        ok(ByteBuffer.wrap(fetched.get(1)).getLong(0) == 1L, "base offset rewrite");
        ok(KafkaWire.parseBatches(fetched.get(1)).size() == 1, "CRC remains valid");
        fetched.get(0)[0] ^= 0x11;
        ok(ByteBuffer.wrap(ref.fetch(0, 1_024).get(0)).getLong(0) == 0L,
                "returned buffer cannot corrupt owner");
        ok(ref.fetch(1, original.length).size() == 1, "single bounded fetch");
        ok(ref.fetch(0, original.length - 1).isEmpty(), "no partial batch");
        ok(ref.fetch(2, 1_024).isEmpty(), "high watermark exclusive");
        ok(ref.highWatermark() == 2L && ref.recordCount() == 2,
                "offset and count consistent");
        bad(() -> ref.fetch(-1, 100), "negative offset");
        bad(() -> ref.fetch(0, KafkaPartitionReference.MAX_LOG_BYTES + 1),
                "unbounded fetch");
        byte[] corrupt = original.clone();
        corrupt[corrupt.length - 1] ^= 1;
        bad(() -> ref.append(corrupt), "bad CRC");
        bad(() -> ref.append(new byte[KafkaPartitionReference.MAX_BATCH_BYTES + 1]),
                "oversized batch");
        // Valid CRC does not authorize unsupported semantic batch types.
        for (int flags : new int[] {1, 0x10, 0x20}) {
            byte[] unsupported = original.clone();
            ByteBuffer mutable = ByteBuffer.wrap(unsupported).order(ByteOrder.BIG_ENDIAN);
            mutable.putShort(21, (short) flags);
            CRC32C recomputed = new CRC32C();
            recomputed.update(unsupported, 21, unsupported.length - 21);
            mutable.putInt(17, (int) recomputed.getValue());
            bad(() -> ref.append(unsupported), "unsupported attributes " + flags);
        }
        ok(ref.recordCount() == 2 && ref.retainedBytes() == 2 * original.length,
                "failed semantic admission does not consume record or byte capacity");
        ok(ref.highWatermark() == 2L, "failed append does not advance offset");
        System.out.println("KAFKA_JAVA_PARTITION_REFERENCE=PASS checks=" + checks
                + " atto_guest=NOT_EXECUTED");
    }
}
