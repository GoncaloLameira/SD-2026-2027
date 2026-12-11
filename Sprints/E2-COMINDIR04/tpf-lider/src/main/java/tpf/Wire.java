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
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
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

    // --- Manutenção e recuperação (E2-04) ---
    public static final long RECONCILIACAO_MS = longo("tpf.reconciliacao", 5000);
    // 30 s: o manifesto já é publicado sempre que o catálogo muda (no máximo uma vez
    // por ronda do reconciliador); a publicação periódica só serve para as réplicas que
    // estavam ausentes ou perderam a anterior. Justificação no README.
    public static final long MANIFESTO_MS = longo("tpf.manifesto", 30000);
    public static final long ESPERA_MANIFESTO_MS = longo("tpf.esperaManifesto", 10000);
    public static final int REPARACOES_POR_RONDA = inteiro("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;     // sem propriedade
    public static final int DESAFIO_BYTES = 1024;       // sem propriedade
    // Escolha do grupo: na recuperação total, chunks das réplicas que o manifesto não conhece
    // são pedidos e, se autenticarem com a master key, entram no catálogo (em vez de apagados).
    public static final boolean ADOTAR_DESCONHECIDOS = Boolean.parseBoolean(texto("tpf.adotar", "true"));

    /**
     * Falhas injetadas de propósito para as experiências (vazio = sem falhas):
     *   sem-reserva         -> Falha 1: reserveAndChoose não reserva espaço
     *   id-claro            -> Falha 2: chunkId calculado sobre o texto em claro
     *   so-vivas            -> Falha 4: o reconciliador só conta cópias em réplicas VIVA
     *   primeiro-manifesto  -> Falha 5: recuperarTudo aceita o primeiro manifesto que autentica
     *   nonce-zero          -> Falha 6: nonce fixo a zero em todos os chunks
     * (A Falha 3, ACK antes de gravar, é ativada na réplica com -Dtpf.falha=ack-antes.)
     */
    public static final String FALHA = texto("tpf.falha", "");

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
    public static final Path FICH_DESAFIOS = Path.of("desafios.txt");
    public static final Path FICH_VERSAO_MANIFESTO = Path.of("manifesto-versao.txt");

    private Wire() {
    }

    public static boolean falha(String nome) {
        return FALHA.equals(nome);
    }

    // ==================================================================
    // Mensagens do E2-04. Texto com campos separados por ';', bytes em Base64.
    // Cada mensagem tem encode() e decode(String). O decode lança
    // IllegalArgumentException se a mensagem estiver mal formada.
    // ==================================================================

    /** FETCH;<pedido>;<chunkId>   (líder → tpf-r-<id>) */
    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String m) {
            String[] p = campos(m, "FETCH", 3);
            return new Fetch(p[1], p[2]);
        }
    }

    /** DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>   (réplica → tpf-lider) */
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String m) {
            String[] p = campos(m, "DATA", 8);
            return new Data(p[1], p[2], p[3], Integer.parseInt(p[4]), deB64(p[5]), deB64(p[6]), deB64(p[7]));
        }
    }

    /** DELETE;<chunkId>   (líder → tpf-r-<id>) */
    public record Delete(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String m) {
            return new Delete(campos(m, "DELETE", 2)[1]);
        }
    }

    /** MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>   (líder ↔ réplica) */
    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Manifesto decode(String m) {
            String[] p = campos(m, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]),
                    deB64(p[4]), deB64(p[5]), deB64(p[6]));
        }
    }

    /** MANIFESTO?;<pedido>   (líder → tpf-ctl) */
    public record PedidoManifesto(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static PedidoManifesto decode(String m) {
            return new PedidoManifesto(campos(m, "MANIFESTO?", 2)[1]);
        }
    }

    /** INVENTARIO?;<pedido>   (líder → tpf-r-<id> ou tpf-ctl) */
    public record PedidoInventario(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static PedidoInventario decode(String m) {
            return new PedidoInventario(campos(m, "INVENTARIO?", 2)[1]);
        }
    }

    /**
     * INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...   (réplica → tpf-lider)
     * O INVENTARIO espontâneo (depois de cada ligação) leva o pedido "0".
     */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public Inventario {
            chunkIds = List.copyOf(chunkIds);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }

        public static Inventario decode(String m) {
            String[] p = campos(m, "INVENTARIO", 5);
            int n = Integer.parseInt(p[3]);
            List<String> ids = p[4].isEmpty() ? List.of() : Arrays.asList(p[4].split(","));
            if (ids.size() != n) {
                throw new IllegalArgumentException("INVENTARIO anuncia " + n + " chunks e traz " + ids.size());
            }
            return new Inventario(p[1], p[2], ids);
        }
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>   (líder → tpf-r-<id>) */
    public record PedidoPosse(String pedido, String chunkId, long inicio, int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + b64(nonce);
        }

        public static PedidoPosse decode(String m) {
            String[] p = campos(m, "POSSE?", 6);
            return new PedidoPosse(p[1], p[2], Long.parseLong(p[3]), Integer.parseInt(p[4]), deB64(p[5]));
        }
    }

    /** POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>   (réplica → tpf-lider) */
    public record Posse(String replica, String pedido, String hash) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + hash;
        }

        public static Posse decode(String m) {
            String[] p = campos(m, "POSSE", 4);
            return new Posse(p[1], p[2], p[3]);
        }
    }

    /** Tipo de uma mensagem (o texto antes do primeiro ';'). */
    public static String tipo(String m) {
        int i = m.indexOf(';');
        return i < 0 ? m : m.substring(0, i);
    }

    private static String[] campos(String m, String tipo, int n) {
        String[] p = m.split(";", -1);
        if (p.length != n || !p[0].equals(tipo)) {
            throw new IllegalArgumentException(tipo + " com " + p.length + " campos (esperados " + n + ")");
        }
        return p;
    }

    private static String b64(byte[] b) {
        return Base64.getEncoder().encodeToString(b);
    }

    private static byte[] deB64(String s) {
        return Base64.getDecoder().decode(s);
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

    private static String texto(String chave, String omissao) {
        String v = valor(chave);
        return v == null ? omissao : v.trim();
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
