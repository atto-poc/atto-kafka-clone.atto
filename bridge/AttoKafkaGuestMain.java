import dev.oreslang.OresLanguage;
import dev.oreslang.compiler.OresCompiler;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;

/**
 * Trusted local .atto actor smoke launcher. No Kafka parsing or storage exists here.
 * The compiler's host reflection, file/network access and all-access are denied.
 */
public final class AttoKafkaGuestMain {
    private AttoKafkaGuestMain() { }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("one .atto fixture required");
        Path path = Path.of(args[0]).toAbsolutePath().normalize();
        if (!path.toString().endsWith(".atto")
                || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || Files.isSymbolicLink(path)) {
            throw new SecurityException("regular, non-symlinked .atto source required");
        }
        byte[] bytes = Files.readAllBytes(path);
        if (bytes.length < 100 || bytes.length > 16384)
            throw new SecurityException("unexpected actor fixture size");
        String code = new String(bytes, StandardCharsets.UTF_8);
        OresCompiler.parseAndTypeCheck(code);
        try (Context context = Context.newBuilder(OresLanguage.ID)
                .allowAllAccess(false)
                .in(System.in)
                .out(System.out)
                .err(System.err)
                .build()) {
            context.eval(Source.newBuilder(OresLanguage.ID, code,
                    path.getFileName().toString())
                    .mimeType(OresLanguage.MIME_TYPE).build());
        }
    }
}
