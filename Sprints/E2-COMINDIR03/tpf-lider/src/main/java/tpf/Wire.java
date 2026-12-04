// Parâmetros do protocolo e do sistema.
//
// Todos os valores são configuráveis. A ordem de prioridade é:
//   1. propriedade de sistema (-Dtpf.porto=9000)
//   2. ficheiro tpf.properties na pasta de trabalho
//   3. valor por omissão definido aqui

package tpf;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

public final class Wire {

    private static final Properties FICHEIRO = carregarFicheiro();

    // --- Rede ---
    public static final int PORTO = inteiro("tpf.porto", 8765);

    // --- Heartbeats ---
    public static final long PERIODO_HB_MS = longo("tpf.periodoHbMs", 2000);
    public static final long SUSPEITA_MS = longo("tpf.suspeitaMs", 6000);   // 3 HB em falta
    public static final long MORTA_MS = longo("tpf.mortaMs", 10000);        // 5 HB em falta

    // --- Registo de réplicas ---
    public static final long TOKEN_VALIDADE_MS = longo("tpf.tokenValidadeMs", 600_000);

    // --- Replicação ---
    // R não é final: o /config r vai alterá-lo no próximo sprint.
    public static volatile int R = inteiro("tpf.r", 3);
    public static final int W_MIN = inteiro("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = longo("tpf.ackTimeoutMs", 4000);
    public static final int MAX_RONDAS = inteiro("tpf.maxRondas", 3);

    // --- Colocação ---
    public static final long MARGEM_BYTES = longo("tpf.margemBytes", 65536);
    public static final double ALFA = decimal("tpf.alfa", 1.0);

    // --- Religação das réplicas ---
    public static final long BACKOFF_MIN_MS = longo("tpf.backoffMinMs", 1000);
    public static final long BACKOFF_MAX_MS = longo("tpf.backoffMaxMs", 30000);

    // --- Chunks (E2-02) ---
    public static final int CHUNK_MAX_BYTES = inteiro("tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES = inteiro("tpf.padBytes", 4096);
    public static final long SELAGEM_MS = longo("tpf.selagemMs", 5000);

    // --- Tópicos ---
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";

    // --- Ficheiros do líder ---
    public static final Path FICH_REPLICAS = Path.of("replicas.txt");
    public static final Path FICH_CATALOGO = Path.of("catalogo.txt");
    public static final Path FICH_EVENTOS = Path.of("eventos-lider.txt");
    public static final Path FICH_REGISTOS = Path.of("registos.log");
    public static final Path FICH_MASTER_KEY = Path.of("master.key");
    public static final Path PASTA_SELADOS = Path.of("selados");

    private Wire() {
    }

    /** Maioria de R: ⌊R/2⌋+1. Calcula-se sempre a partir do R atual. */
    public static int maioria() {
        return R / 2 + 1;
    }

    /** Número de ACK válidos para DURAVEL: max(W_MIN, ⌊R/2⌋+1). */
    public static int acksNecessarios() {
        return Math.max(W_MIN, maioria());
    }

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }

    /** Ids aceites: evita ';', ',', '/' e '..' em tópicos, linhas de ficheiro e caminhos. */
    public static boolean idValido(String id) {
        return id != null && id.matches("[A-Za-z0-9_-]{1,32}");
    }

    /** Um chunkId é o SHA-256 do .bin em hexadecimal minúsculo. */
    public static boolean chunkIdValido(String chunkId) {
        return chunkId != null && chunkId.matches("[0-9a-f]{64}");
    }

    // ------------------------------------------------------------------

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

    private static String valor(String chave) {
        String v = System.getProperty(chave);
        return v != null ? v : FICHEIRO.getProperty(chave);
    }

    private static int inteiro(String chave, int omissao) {
        String v = valor(chave);
        return v == null ? omissao : Integer.parseInt(v.trim());
    }

    private static long longo(String chave, long omissao) {
        String v = valor(chave);
        return v == null ? omissao : Long.parseLong(v.trim());
    }

    private static double decimal(String chave, double omissao) {
        String v = valor(chave);
        return v == null ? omissao : Double.parseDouble(v.trim());
    }
}
