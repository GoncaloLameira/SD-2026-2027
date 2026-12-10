// Réplica voluntária do arquivo.
//
// Uso: java tpf.ReplicaService <id> <url> <quotaBytes> [token]
//   ex.: java tpf.ReplicaService r1 ws://localhost:8765 8MB  <token>   (1.º registo)
//        java tpf.ReplicaService r1 ws://localhost:8765 8MB            (seguintes)
//
// A réplica guarda apenas bytes cifrados (.bin), o cabeçalho do chunk (.hdr) e o manifesto
// cifrado de versão mais alta (manifesto.bin). Nunca recebe a master key, o catálogo em
// claro ou registos em claro, e nunca decifra nada.
//
// E2-04: responde a FETCH (DATA), DELETE, MANIFESTO, MANIFESTO?, INVENTARIO? e POSSE?.
// O HB passa a levar a versão do manifesto guardado.
//
// Threads: as callbacks do java.net.http.WebSocket só juntam os fragmentos e
// passam cada mensagem completa para uma única thread ('exec'). Essa thread
// trata do protocolo, dos STORE (escrita em disco), dos heartbeats e das
// religações, por isso o estado da réplica não precisa de mais locks.

package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class ReplicaService {

    private static final DateTimeFormatter FORMATO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private final String id;
    private final URI url;
    private final long quota;
    private final String token;

    private final Path pasta;
    private final Path ficheiroEventos;
    private final Path marcaRegisto;
    private final Path ficheiroManifesto;
    private final KeyPair par;

    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "tpf-replica");
        t.setDaemon(false);
        return t;
    });
    private final HttpClient http = HttpClient.newHttpClient();

    // Estado só alterado na thread 'exec'.
    private long usados;
    private long versaoManifesto;          // versão do manifesto.bin guardado (0 = nenhum)
    private long backoff = Wire.BACKOFF_MIN_MS;
    private int geracao = 0;               // incrementa em cada ligação; descarta callbacks antigas
    private boolean autenticada = false;
    private ScheduledFuture<?> tarefaHb;

    // A ligação atual e a cadeia de envios (só pode haver um sendText pendente de cada vez).
    private volatile WebSocket ws;
    private CompletableFuture<?> envios = CompletableFuture.completedFuture(null);

    public ReplicaService(String id, URI url, long quota, String token) throws Exception {
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.token = token;
        this.pasta = Path.of("dados-" + id);
        this.ficheiroEventos = Path.of("eventos-" + id + ".txt");
        this.marcaRegisto = pasta.resolve("registada");
        this.ficheiroManifesto = pasta.resolve("manifesto.bin");

        Files.createDirectories(pasta);
        permissoes(pasta, "rwx------");
        this.par = lerOuCriarChaves();
        this.usados = calcularUsados();
        this.versaoManifesto = lerVersaoManifesto();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: java tpf.ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(2);
        }
        if (!Wire.idValido(args[0])) {
            System.err.println("id inválido: use apenas letras, dígitos, '-' e '_' (máx. 32)");
            System.exit(2);
        }
        ReplicaService r = new ReplicaService(args[0], URI.create(args[1]),
                lerTamanho(args[2]), args.length == 4 ? args[3] : null);
        r.arrancar();
    }

    public void arrancar() {
        evento("ARRANQUE quota=" + quota + " usados=" + usados + " manifesto=v" + versaoManifesto);
        exec.execute(this::ligar);
    }

    // ================================================================
    // Ligação e religação
    // ================================================================

    private void ligar() {
        final int g = ++geracao;
        autenticada = false;
        http.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .buildAsync(url, new Ouvinte(g))
                .whenComplete((w, ex) -> {
                    if (ex != null) {
                        exec.execute(() -> desligado(g, "falha a ligar: " + causa(ex)));
                    }
                });
    }

    private void desligado(int g, String motivo) {
        if (g != geracao) {
            return; // callback de uma ligação antiga
        }
        geracao++;
        if (tarefaHb != null) {
            tarefaHb.cancel(false);
            tarefaHb = null;
        }
        if (autenticada) {
            evento("DESLIGADO " + motivo);
        } else {
            evento("ERRO " + motivo);
        }
        autenticada = false;
        WebSocket w = ws;
        ws = null;
        if (w != null) {
            w.abort();
        }
        long espera = backoff;
        backoff = Math.min(backoff * 2, Wire.BACKOFF_MAX_MS);
        evento("RELIGAR " + espera);
        exec.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
    }

    /** Callbacks do WebSocket: juntam fragmentos e passam tudo para a thread 'exec'. */
    private final class Ouvinte implements WebSocket.Listener {
        private final int g;
        private final StringBuilder buffer = new StringBuilder();

        Ouvinte(int g) {
            this.g = g;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            exec.execute(() -> aberta(g, webSocket));
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String msg = buffer.toString();
                buffer.setLength(0);
                exec.execute(() -> tratar(g, msg));
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            exec.execute(() -> desligado(g, "fechada pelo hub (" + statusCode + ")"));
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            exec.execute(() -> desligado(g, "erro: " + causa(error)));
        }
    }

    private void aberta(int g, WebSocket w) {
        if (g != geracao) {
            w.abort();
            return;
        }
        ws = w;
        synchronized (this) {
            envios = CompletableFuture.completedFuture(null);
        }
        String chaveB64 = Base64.getEncoder().encodeToString(par.getPublic().getEncoded());
        if (token != null && !Files.exists(marcaRegisto)) {
            enviar("OLA;" + id + ";" + chaveB64 + ";" + token);
        } else {
            enviar("OLA;" + id);
        }
    }

    // ================================================================
    // Protocolo
    // ================================================================

    private void tratar(int g, String msg) {
        if (g != geracao) {
            return;
        }
        int i = msg.indexOf(';');
        String tipo = i < 0 ? msg : msg.substring(0, i);
        try {
            switch (tipo) {
                case "DESAFIO" -> responderDesafio(msg.substring(i + 1));
                case "STORE" -> store(msg);
                case "FETCH" -> fetch(Wire.Fetch.decode(msg));
                case "DELETE" -> apagar(Wire.Delete.decode(msg));
                case "MANIFESTO" -> guardarManifesto(msg);
                case "MANIFESTO?" -> enviarManifesto();
                case "INVENTARIO?" -> enviarInventario(Wire.PedidoInventario.decode(msg).pedido());
                case "POSSE?" -> posse(Wire.PedidoPosse.decode(msg));
                default -> evento("ERRO mensagem desconhecida: " + tipo);
            }
        } catch (Exception e) {
            evento("ERRO a tratar " + tipo + ": " + e);
        }
    }

    private void responderDesafio(String nonceB64) throws Exception {
        PrivateKey chave = par.getPrivate();
        if (Wire.FALHA.equals("chave-errada")) {
            chave = KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPrivate();
        }
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(chave);
        s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        String assinatura = Base64.getEncoder().encodeToString(s.sign());

        enviar("PROVA;" + id + ";" + assinatura);
        enviar("SUB;" + Wire.topicoReplica(id));
        enviar("SUB;" + Wire.TOPICO_CTL);
        if (Wire.FALHA.startsWith("sub-alheio:")) {
            enviar("SUB;" + Wire.topicoReplica(Wire.FALHA.substring("sub-alheio:".length())));
        } else if (Wire.FALHA.startsWith("pub-alheio:")) {
            enviar("PUB;" + Wire.topicoReplica(Wire.FALHA.substring("pub-alheio:".length())) + ";ola");
        }

        // Se a PROVA for recusada o hub fecha a ligação e desligado() trata disso.
        autenticada = true;
        evento("LIGADO " + url);
        enviarInventario("0"); // espontâneo, depois de cada ligação autenticada
        enviarHb();
        final int g = geracao;
        tarefaHb = exec.scheduleAtFixedRate(() -> {
            if (g == geracao) {
                enviarHb();
                // Ao fim de um período inteiro ligada, a PROVA foi aceite pelo hub:
                // a ligação conta como bem-sucedida e o backoff volta ao mínimo.
                backoff = Wire.BACKOFF_MIN_MS;
                marcarRegistada();
            }
        }, Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private void enviarHb() {
        long anunciada = quota;
        if (Wire.FALHA.startsWith("quota-anunciada:")) {
            anunciada = lerTamanho(Wire.FALHA.substring("quota-anunciada:".length()));
        }
        enviar("PUB;" + Wire.TOPICO_LIDER + ";HB;" + id + ";" + usados + ";" + anunciada + ";" + versaoManifesto);
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,... ("0" no espontâneo). */
    private void enviarInventario(String pedido) throws IOException {
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Inventario(id, pedido, chunksPresentes()).encode());
    }

    /** chunkId de todos os .bin (o manifesto.bin não é um chunk). */
    private List<String> chunksPresentes() throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> s = Files.list(pasta)) {
            s.map(p -> p.getFileName().toString())
                    .filter(n -> n.endsWith(".bin"))
                    .map(n -> n.substring(0, n.length() - 4))
                    .filter(Wire::chunkIdValido)
                    .sorted()
                    .forEach(ids::add);
        }
        return ids;
    }

    // ================================================================
    // E2-04: FETCH, DELETE, MANIFESTO, POSSE?
    // A réplica nunca decifra nada: só lê, guarda e apaga bytes cifrados.
    // ================================================================

    /** FETCH: responde DATA com o .bin e o .hdr tal como estão. Se não existir, não responde. */
    private void fetch(Wire.Fetch f) throws Exception {
        if (!Wire.chunkIdValido(f.chunkId())) {
            return;
        }
        Path pBin = pasta.resolve(f.chunkId() + ".bin");
        Path pHdr = pasta.resolve(f.chunkId() + ".hdr");
        if (!Files.exists(pBin) || !Files.exists(pHdr)) {
            evento("FETCH " + f.chunkId() + " inexistente (sem resposta)");
            return;
        }
        // Não verifica nem corrige o conteúdo: é o líder quem verifica.
        String[] h = Files.readString(pHdr, StandardCharsets.UTF_8).strip().split(";", -1);
        if (h.length != 3) {
            evento("ERRO FETCH " + f.chunkId() + " com .hdr ilegível (sem resposta)");
            return;
        }
        byte[] bin = Files.readAllBytes(pBin);
        Wire.Data d = new Wire.Data(id, f.pedido(), f.chunkId(), Integer.parseInt(h[0]),
                Base64.getDecoder().decode(h[1]), Base64.getDecoder().decode(h[2]), bin);
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + d.encode());
        evento("FETCH " + f.chunkId() + " " + bin.length + " bytes");
    }

    /** DELETE: apaga .bin e .hdr e atualiza o espaço usado. */
    private void apagar(Wire.Delete d) throws IOException {
        if (!Wire.chunkIdValido(d.chunkId())) {
            return;
        }
        Path pBin = pasta.resolve(d.chunkId() + ".bin");
        long tamanho = Files.exists(pBin) ? Files.size(pBin) : 0;
        // .bin primeiro: sem .bin o chunk deixa de existir para o INVENTARIO.
        boolean existia = Files.deleteIfExists(pBin);
        Files.deleteIfExists(pasta.resolve(d.chunkId() + ".hdr"));
        if (existia) {
            usados = Math.max(0, usados - tamanho);
        }
        evento("REMOVIDO " + d.chunkId() + (existia ? " " + tamanho + " bytes" : " (não existia)")
                + " (usados " + usados + "/" + quota + ")");
    }

    /**
     * MANIFESTO vindo do líder: guarda em manifesto.bin só se a versão for superior à guardada.
     * Escrita atómica (temporário + ATOMIC_MOVE). A réplica só confirma o hash (integridade);
     * a autenticidade (GCM) só o líder a pode verificar.
     */
    private void guardarManifesto(String msg) throws Exception {
        Wire.Manifesto m = Wire.Manifesto.decode(msg);
        if (m.versao() <= versaoManifesto) {
            evento("MANIFESTO v" + m.versao() + " ignorado (guardada v" + versaoManifesto + ")");
            return;
        }
        if (!sha256Hex(m.dados()).equals(m.chunkId())) {
            evento("ERRO MANIFESTO v" + m.versao() + " com hash diferente do id: ignorado");
            return;
        }
        escreverAtomico(ficheiroManifesto, m.encode().getBytes(StandardCharsets.UTF_8));
        versaoManifesto = m.versao();
        evento("MANIFESTO v" + m.versao() + " guardado (" + m.dados().length + " bytes)");
    }

    /** MANIFESTO?: responde com o manifesto guardado, tal como está (se existir). */
    private void enviarManifesto() throws IOException {
        if (!Files.exists(ficheiroManifesto)) {
            evento("MANIFESTO? sem manifesto guardado");
            return;
        }
        String m = Files.readString(ficheiroManifesto, StandardCharsets.UTF_8).strip();
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + m);
        evento("MANIFESTO? respondido com v" + versaoDe(m));
    }

    /** POSSE?: SHA-256(nonce || bin[inicio .. inicio+comprimento)). Sem o chunk, não responde. */
    private void posse(Wire.PedidoPosse p) throws Exception {
        if (!Wire.chunkIdValido(p.chunkId())) {
            return;
        }
        Path pBin = pasta.resolve(p.chunkId() + ".bin");
        if (!Files.exists(pBin) || p.inicio() < 0 || p.comprimento() < 0) {
            evento("POSSE? " + p.chunkId() + " inexistente (sem resposta)");
            return;
        }
        byte[] bytes = new byte[p.comprimento()];
        int lidos = 0;
        try (FileChannel ch = FileChannel.open(pBin, StandardOpenOption.READ)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                int n = ch.read(buf, p.inicio() + buf.position());
                if (n < 0) {
                    break;
                }
                lidos += n;
            }
        }
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        md.update(p.nonce());
        md.update(bytes, 0, lidos);
        String hash = HexFormat.of().formatHex(md.digest());
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Posse(id, p.pedido(), hash).encode());
    }

    private long lerVersaoManifesto() {
        try {
            if (Files.exists(ficheiroManifesto)) {
                return versaoDe(Files.readString(ficheiroManifesto, StandardCharsets.UTF_8).strip());
            }
        } catch (IOException | RuntimeException e) {
            evento("ERRO manifesto.bin ilegível: " + e.getMessage());
        }
        return 0;
    }

    private static long versaoDe(String mensagemManifesto) {
        return Wire.Manifesto.decode(mensagemManifesto).versao();
    }

    private void marcarRegistada() {
        if (token != null && !Files.exists(marcaRegisto)) {
            try {
                Files.writeString(marcaRegisto, "ok\n");
            } catch (IOException e) {
                evento("ERRO a gravar marca de registo: " + e.getMessage());
            }
        }
    }

    // STORE;<chunkId>;<hdrB64>;<binB64>
    private void store(String msg) throws Exception {
        String[] p = msg.split(";", -1);
        if (p.length != 4 || !Wire.chunkIdValido(p[1])) {
            evento("ERRO STORE mal formado");
            return;
        }
        String chunkId = p[1];
        Path pBin = pasta.resolve(chunkId + ".bin");
        Path pHdr = pasta.resolve(chunkId + ".hdr");

        if (Files.exists(pBin)) {
            // Já existe: responde com ACK sem reescrever.
            String sha = sha256Hex(Files.readAllBytes(pBin));
            evento("STORE " + chunkId + " já existia");
            ack(chunkId, sha);
            return;
        }

        byte[] hdr = Base64.getDecoder().decode(p[2]);
        byte[] bin = Base64.getDecoder().decode(p[3]);

        if (usados + bin.length > quota) {
            evento("QUOTA " + chunkId + " (" + usados + " + " + bin.length + " > " + quota + ")");
            return;
        }
        String sha = sha256Hex(bin);
        if (!sha.equals(chunkId)) {
            evento("ERRO STORE " + chunkId + " com SHA-256 diferente (" + sha + ")");
            return;
        }

        if (Wire.FALHA.equals("ack-antes")) {
            // Falha 3: promete a cópia antes de a ter e morre logo a seguir.
            ack(chunkId, sha);
            CompletableFuture<?> pendente;
            synchronized (this) {
                pendente = envios;
            }
            try {
                pendente.get(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                // termina na mesma
            }
            evento("FALHA ack-antes: ACK de " + chunkId + " enviado sem gravar; a terminar");
            Runtime.getRuntime().halt(137);
        }

        // .hdr primeiro: um .bin presente implica um chunk completo.
        escreverAtomico(pHdr, hdr);
        escreverAtomico(pBin, bin);
        usados += bin.length;
        evento("STORE " + chunkId + " " + bin.length + " bytes (usados " + usados + "/" + quota + ")");

        // Só depois de os ficheiros estarem gravados.
        ack(chunkId, sha);
    }

    private void ack(String chunkId, String sha) {
        String idMsg = id;
        String hash = sha;
        if (Wire.FALHA.equals("hash-errado")) {
            hash = "0".repeat(64);
        } else if (Wire.FALHA.startsWith("id-alheio:")) {
            idMsg = Wire.FALHA.substring("id-alheio:".length());
        }
        enviar("PUB;" + Wire.TOPICO_LIDER + ";ACK;" + idMsg + ";" + chunkId + ";" + hash);
    }

    // ================================================================
    // Envio
    // ================================================================

    /** O java.net.http.WebSocket não aceita um sendText enquanto outro está pendente: encadeia-se. */
    private synchronized void enviar(String msg) {
        WebSocket w = ws;
        if (w == null) {
            return;
        }
        envios = envios
                .handle((r, ex) -> null)
                .thenCompose(v -> w.sendText(msg, true))
                .exceptionally(ex -> {
                    System.err.println("Falha a enviar: " + causa(ex));
                    return null;
                });
    }

    // ================================================================
    // Disco e chaves
    // ================================================================

    private KeyPair lerOuCriarChaves() throws Exception {
        Path priv = pasta.resolve("chave.priv");
        Path pub = pasta.resolve("chave.pub");
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        if (Files.exists(priv) && Files.exists(pub)) {
            PrivateKey k = kf.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv)));
            PublicKey p = kf.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub)));
            return new KeyPair(p, k);
        }
        KeyPair kp = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        escreverAtomico(priv, kp.getPrivate().getEncoded()); // PKCS#8
        escreverAtomico(pub, kp.getPublic().getEncoded());   // X.509
        permissoes(priv, "rw-------");
        permissoes(pub, "rw-------");
        evento("CHAVES criadas em " + pasta);
        return kp;
    }

    private long calcularUsados() throws IOException {
        long total = 0;
        try (Stream<Path> s = Files.list(pasta)) {
            for (Path p : s.toList()) {
                String n = p.getFileName().toString();
                if (n.endsWith(".bin") && Wire.chunkIdValido(n.substring(0, n.length() - 4))) {
                    total += Files.size(p);
                } else if (n.endsWith(".tmp")) {
                    Files.deleteIfExists(p); // resto de uma escrita interrompida
                }
            }
        }
        return total;
    }

    private void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path tmp = Files.createTempFile(pasta, destino.getFileName().toString(), ".tmp");
        try {
            Files.write(tmp, dados);
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private static void permissoes(Path p, String perms) {
        try {
            Files.setPosixFilePermissions(p, PosixFilePermissions.fromString(perms));
        } catch (UnsupportedOperationException | IOException e) {
            // Windows: sem permissões POSIX.
        }
    }

    static String sha256Hex(byte[] dados) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
    }

    // ================================================================
    // Auxiliares
    // ================================================================

    private synchronized void evento(String texto) {
        String linha = LocalDateTime.now().format(FORMATO) + " " + texto;
        System.out.println("[" + id + "] " + linha);
        try {
            Files.writeString(ficheiroEventos, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Erro a escrever eventos: " + e.getMessage());
        }
    }

    private static String causa(Throwable t) {
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + (t.getMessage() != null ? ": " + t.getMessage() : "");
    }

    /** Aceita bytes simples ou sufixos K, M, G (ex.: 8MB, 512K). */
    static long lerTamanho(String s) {
        String t = s.trim().toUpperCase().replace("B", "");
        long mult = 1;
        if (t.endsWith("K")) {
            mult = 1024;
        } else if (t.endsWith("M")) {
            mult = 1024L * 1024;
        } else if (t.endsWith("G")) {
            mult = 1024L * 1024 * 1024;
        }
        if (mult > 1) {
            t = t.substring(0, t.length() - 1);
        }
        return Long.parseLong(t) * mult;
    }
}
