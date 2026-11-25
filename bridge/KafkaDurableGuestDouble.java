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
        String activationToken = null;
        output.println("BOOTSTRAP");
        for (String line; (line = input.readLine()) != null;) {
            if (!sealed) {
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
                } else if ("BIND".equals(line) && activationToken == null) {
                    String received = input.readLine();
                    if (received == null || !received.matches("[0-9a-f]{32}:[1-9][0-9]{0,17}")) {
                        output.println("ERR"); return;
                    }
                    activationToken = received;
                    output.println("BOUND");
                } else if ("SEAL".equals(line) && activationToken != null) {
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
                output.println("early-ack".equals(mode) ? "APPENDED" : "PREPARED");
            } else if ("COMMIT".equals(line) && pending) {
                String token = input.readLine();
                if (token == null || !token.equals(activationToken) ||
                        "refuse-commit".equals(mode)) {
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
