package dev.oreslang;

import dev.oreslang.compiler.OresCompiler;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Real Java/GraalVM Atto guest tests. Copy this exact Git blob and the
 * fixture blobs into a COMPILER-BACKED test carrier; never replace with
 * a host Java guest double. No broker or Kafka wire is simulated here.
 */
final class AttoKafkaCompilerGuestCanaryTest {
    private static byte[] resource(String name) throws Exception {
        try (InputStream input = AttoKafkaCompilerGuestCanaryTest.class
                .getResourceAsStream("/atto/kafka/" + name)) {
            assertNotNull(input, "missing exact Atto fixture: " + name);
            return input.readAllBytes();
        }
    }

    private static void execute(String sourceName, String inputName, String expectedName)
            throws Exception {
        String code = new String(resource(sourceName), StandardCharsets.UTF_8);
        OresCompiler.parseAndTypeCheck(code); // compile/typed-source admission, no shortcuts
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        byte[] stdin = inputName == null ? new byte[0] : resource(inputName);
        Source source = Source.newBuilder(OresLanguage.ID, code, sourceName)
                .mimeType(OresLanguage.MIME_TYPE).build();
        try (Context context = Context.newBuilder(OresLanguage.ID)
                .allowAllAccess(false)
                .in(new ByteArrayInputStream(stdin))
                .out(stdout)
                .build()) {
            context.eval(source); // true guest compiler, actor mailboxes, stdin/out
        }
        assertArrayEquals(resource(expectedName), stdout.toByteArray(),
                "real Atto guest stdout transcript differs; no fake fallback");
        System.out.println("ATTO_KAFKA_REAL_JAVA_GUEST=EXECUTED_PASS fixture=" + sourceName);
    }

    @Test
    void typedMapIntegerKeysMustFailClosed() {
        IllegalArgumentException rejected = assertThrows(
                IllegalArgumentException.class, () ->
                        OresCompiler.parseAndTypeCheck(
                                "pub fnc main(): int { let Map<int,string> log "
                                + "= ~map<int,string>(); log.set(0,\"record\"); return 42; }"));
        assertTrue(rejected.getMessage().contains("String/Symbol"),
                "compiler must fail closed on Map<int,string>: " + rejected.getMessage());
    }

    @Test
    void actorArrayMutationRequiresExplicitMutableReferent() throws Exception {
        String source = new String(
                resource("partition_actor_smoke.atto"), StandardCharsets.UTF_8);
        assertTrue(source.contains("let mut Array<string> records;"),
                "mutable actor declaration must be explicit");
        String readOnly = source.replace(
                "let mut Array<string> records;", "let Array<string> records;");
        IllegalArgumentException rejected = assertThrows(
                IllegalArgumentException.class,
                () -> OresCompiler.parseAndTypeCheck(readOnly));
        assertTrue(rejected.getMessage().contains("read-only field"),
                "actor-owned Array without mut must fail closed: " + rejected.getMessage());
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void actualActorCanAppendAndReadArrayRecords() throws Exception {
        execute("partition_actor_smoke.atto", null,
                "partition_actor_smoke.expected");
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void actualActorProcessesStdinAndOrderedMailboxAck() throws Exception {
        execute("kafka_partition_stdio.atto", "kafka_partition_stdio.input",
                "kafka_partition_stdio.expected");
    }
}
