// Parâmetros usados pela réplica (os mesmos nomes de propriedades do líder).
// Prioridade: -Dtpf.xxx, depois tpf.properties na pasta de trabalho, depois o valor por omissão.

package tpf;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

public final class Wire {

    private static final Properties FICHEIRO = carregarFicheiro();

    public static final long PERIODO_HB_MS = longo("tpf.periodoHbMs", 2000);
    public static final long BACKOFF_MIN_MS = longo("tpf.backoffMinMs", 1000);
    public static final long BACKOFF_MAX_MS = longo("tpf.backoffMaxMs", 30000);

    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";

    /**
     * Falhas introduzidas de propósito para as experiências (vazio = sem falhas):
     *   hash-errado       -> o ACK leva um hash errado
     *   id-alheio:<outro> -> o ACK leva o id de outra réplica
     *   chave-errada      -> a PROVA é assinada com uma chave diferente
     *   sub-alheio:<outro> -> depois da PROVA tenta subscrever tpf-r-<outro>
     *   pub-alheio:<outro> -> depois da PROVA tenta publicar em tpf-r-<outro>
     *   quota-anunciada:<n> -> anuncia no HB uma quota maior do que a real
     *                          (simula uma vista desatualizada no líder, para provocar QUOTA)
     */
    public static final String FALHA = texto("tpf.falha", "");

    private Wire() {
    }

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }

    public static boolean idValido(String id) {
        return id != null && id.matches("[A-Za-z0-9_-]{1,32}");
    }

    public static boolean chunkIdValido(String chunkId) {
        return chunkId != null && chunkId.matches("[0-9a-f]{64}");
    }

    private static Properties carregarFicheiro() {
        Properties p = new Properties();
        Path f = Path.of("tpf.properties");
        if (Files.isRegularFile(f)) {
            try (InputStream in = Files.newInputStream(f)) {
                p.load(in);
            } catch (IOException e) {
                System.err.println("Aviso: não foi possível ler tpf.properties: " + e.getMessage());
            }
        }
        return p;
    }

    private static String texto(String chave, String omissao) {
        String v = System.getProperty(chave);
        if (v == null) {
            v = FICHEIRO.getProperty(chave);
        }
        return v == null ? omissao : v.trim();
    }

    private static long longo(String chave, long omissao) {
        return Long.parseLong(texto(chave, Long.toString(omissao)));
    }
}
