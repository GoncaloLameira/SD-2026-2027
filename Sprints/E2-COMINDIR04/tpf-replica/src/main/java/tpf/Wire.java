// Parâmetros usados pela réplica (os mesmos nomes de propriedades do líder).
// Prioridade: -Dtpf.xxx, depois tpf.properties na pasta de trabalho, depois o valor por omissão.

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
     *   ack-antes         -> Falha 3 (E2-04): envia o ACK antes de gravar o chunk e termina
     *                        logo a seguir (o líder conta com uma cópia que não existe)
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
