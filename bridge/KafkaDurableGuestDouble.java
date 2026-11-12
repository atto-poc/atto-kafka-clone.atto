import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;

/** HOST-ONLY actor IPC double for durable-bridge regression tests.
 * NEVER use as a production guest or cite as Atto compilation evidence.
 * The Rust disk primitive does all physical storage, and the fake only
 * emulates the actor-issued offset/recovery/commit protocol.
 */
public final class KafkaDurableGuestDouble {
    private KafkaDurableGuestDouble() { }
    public static void main(String[] args) throws Exception {
        String mode = args.length == 1 ? args[0] : "normal";
        BufferedReader input = new BufferedReader(
                new InputStreamReader(System.in, StandardCharsets.US_ASCII));
        PrintWriter output = new PrintWriter(System.out, true, StandardCharsets.US_ASCII);
        long offset = 0;
        boolean sealed = false;
        boolean pending = false;
        long generation = 0;
        output.println("BOOTSTRAP");
        for (String line; (line = input.readLine()) != null;) {
            if (!sealed) {
                if ("EPOCH_BIND".equals(line) && generation == 0) {
                    String epoch = input.readLine();
                    if (epoch == null) return;
                    try { generation = Long.parseLong(epoch); }
                    catch (NumberFormatException invalid) { output.println("ERR"); return; }
                    if (generation <= 0 || generation > Integer.MAX_VALUE) {
                        output.println("ERR"); return;
                    }
                    output.println("EPOCH_BOUND");
                    continue;
                }
                if (generation == 0) { output.println("ERR"); return; }
                long step = switch (line) {
                    case "RESTORE_1000" -> 1000;
                    case "RESTORE_100" -> 100;
                    case "RESTORE_10" -> 10;
                    case "RESTORE_1" -> 1;
                    default -> 0;
                };
                if (step != 0) {
                    offset += step;
                    output.println("RESTORED");
                } else if ("SEAL".equals(line)) {
                    sealed = true;
                    output.println("SEALED");
                    output.println("READY");
                } else {
                    output.println("ERR"); return;
                }
                continue;
            }
            if ("WATERMARK".equals(line)) {
                output.println(offset);
                output.println("WATERMARK");
            } else if ("APPEND".equals(line) && !pending) {
                String hex = input.readLine();
                if (hex == null || hex.isEmpty() || hex.length() > 131072) return;
                pending = true;
                output.println(offset);
                output.println(generation);
                output.println("early-ack".equals(mode) ? "APPENDED" : "PREPARED");
            } else if ("COMMIT".equals(line) && pending) {
                String expectedGeneration = input.readLine();
                if (expectedGeneration == null) return;
                if (!Long.toString(generation).equals(expectedGeneration)) {
                    output.println("ERR"); // leave pending, reject stale COMMIT
                    continue;
                }
                if ("refuse-commit".equals(mode)) {
                    output.println("ERR"); return;
                }
                pending = false;
                offset++;
                output.println("APPENDED");
            } else if ("STOP".equals(line)) {
                return;
            } else {
                output.println("ERR"); return;
            }
        }
    }
}
