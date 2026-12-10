// Hub pub/sub sobre WebSocket, a correr no mesmo processo do LeaderBot.
//
// Estado de cada ligação: NOVA -> DESAFIADA -> AUTENTICADA.
// Qualquer mensagem fora de ordem desliga o cliente e regista ERRO.

package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class PubSubHub extends WebSocketServer {

    /** Quem recebe o que as réplicas publicam em tpf-lider (o líder, em processo). */
    public interface Ouvinte {
        void onPublicacao(String idAutenticado, String mensagem);

        default void onRegisto(String id) {
        }

        default void onLigacao(String id) {
        }
    }

    enum Fase { NOVA, DESAFIADA, AUTENTICADA, FECHADA }

    /** Estado de uma ligação, guardado como attachment do WebSocket. */
    static final class Ligacao {
        volatile Fase fase = Fase.NOVA;
        volatile String id;
        volatile String nonceB64;          // descartado após uma tentativa
        volatile PublicKey chaveAVerificar;
        volatile String chavePendenteB64;  // só no 1.º registo
        volatile String tokenPendente;     // só no 1.º registo
        final Set<String> topicos = ConcurrentHashMap.newKeySet();
    }

    private static final SecureRandom RANDOM = new SecureRandom();

    // topico -> ligações que o subscreveram
    final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();

    // token -> instante em que foi gerado (ms). Um token usado sai deste mapa.
    final Map<String, Long> tokens = new ConcurrentHashMap<>();
    private final Set<String> tokensUsados = ConcurrentHashMap.newKeySet();

    // id -> chave pública (Base64 X.509), espelho de replicas.txt.
    // Protegido por 'this' (registo e remoção têm de ser atómicos com a escrita do ficheiro).
    private final Map<String, String> chaves = new LinkedHashMap<>();

    // id -> ligação autenticada atual
    private final Map<String, WebSocket> ligadas = new ConcurrentHashMap<>();

    private final Path ficheiroReplicas;
    private volatile Ouvinte ouvinte;

    public PubSubHub(int porto, Path ficheiroReplicas) throws IOException {
        super(new InetSocketAddress(porto));
        this.ficheiroReplicas = ficheiroReplicas;
        setReuseAddr(true);
        carregarReplicas();
    }

    public void setOuvinte(Ouvinte ouvinte) {
        this.ouvinte = ouvinte;
    }

    // ================================================================
    // Tokens
    // ================================================================

    /** Gera um token de uso único (32 bytes aleatórios em Base64 URL, sem ';'). */
    public String gerarToken() {
        byte[] b = new byte[32];
        RANDOM.nextBytes(b);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        tokens.put(token, System.currentTimeMillis());
        Eventos.registar("TOKEN gerado");
        return token;
    }

    /** Devolve null se o token for aceitável, ou o motivo da recusa. */
    private String verificarToken(String token, long agora) {
        if (tokensUsados.contains(token)) {
            return "TOKEN-USADO";
        }
        Long criado = tokens.get(token);
        if (criado == null) {
            return "TOKEN-DESCONHECIDO";
        }
        if (agora - criado >= Wire.TOKEN_VALIDADE_MS) {
            return "TOKEN-EXPIRADO";
        }
        return null;
    }

    // ================================================================
    // Callbacks do WebSocketServer
    // ================================================================

    @Override
    public void onStart() {
        Eventos.registar("HUB a escutar no porto " + getPort() + "; réplicas noutros computadores: "
                + enderecosRede());
    }

    /** URLs ws://<ip>:<porto> das interfaces de rede ativas (para a demonstração distribuída). */
    private String enderecosRede() {
        List<String> l = new ArrayList<>();
        try {
            for (java.net.NetworkInterface ni : java.util.Collections.list(java.net.NetworkInterface.getNetworkInterfaces())) {
                // As placas das máquinas virtuais (Hyper-V/WSL, VirtualBox, VMware) não são alcançáveis pelos colegas.
                String nome = String.valueOf(ni.getDisplayName()).toLowerCase();
                if (!ni.isUp() || ni.isLoopback() || ni.isVirtual()
                        || nome.matches(".*(hyper-v|virtualbox|vmware|vethernet|wsl|virtual ethernet).*")) {
                    continue;
                }
                for (java.net.InetAddress a : java.util.Collections.list(ni.getInetAddresses())) {
                    if (a instanceof java.net.Inet4Address) {
                        l.add("ws://" + a.getHostAddress() + ":" + getPort() + " (" + ni.getDisplayName() + ")");
                    }
                }
            }
        } catch (java.net.SocketException e) {
            return "?";
        }
        return l.isEmpty() ? "nenhuma interface de rede" : String.join(", ", l);
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        conn.setAttachment(new Ligacao());
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        Ligacao l = conn.getAttachment();
        if (l == null) {
            return;
        }
        for (String t : l.topicos) {
            Set<WebSocket> s = subscricoes.get(t);
            if (s != null) {
                s.remove(conn);
            }
        }
        // remove(id, conn) só tira a entrada se for esta ligação (não uma mais recente).
        if (l.id != null && ligadas.remove(l.id, conn)) {
            Eventos.registar("HUB desligada " + l.id);
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        Eventos.registar("ERRO hub: " + ex);
        if (conn == null && ex instanceof java.net.BindException) {
            // Sem hub o líder não serve para nada: as réplicas ligar-se-iam a outro processo.
            System.err.println("O porto " + getPort() + " já está ocupado (provavelmente por outro líder ainda a correr). "
                    + "Termine-o (botão vermelho no IntelliJ ou Gestor de Tarefas, java.exe) ou use -Dtpf.porto=<outro>.");
            System.exit(1);
        }
    }

    @Override
    public void onMessage(WebSocket conn, String msg) {
        Ligacao l = conn.getAttachment();
        if (l == null) {
            return;
        }
        // Cada ligação é tratada em série: o synchronized garante que duas
        // mensagens da mesma ligação nunca mudam a fase ao mesmo tempo.
        synchronized (l) {
            if (l.fase == Fase.FECHADA) {
                return; // mensagens que já vinham a caminho de uma ligação recusada
            }
            try {
                tratar(conn, l, msg);
            } catch (RuntimeException e) {
                recusar(conn, l, "mensagem mal formada (" + e.getMessage() + ")");
            }
        }
    }

    private void tratar(WebSocket conn, Ligacao l, String msg) {
        int i = msg.indexOf(';');
        String tipo = i < 0 ? msg : msg.substring(0, i);

        switch (tipo) {
            case "OLA" -> tratarOla(conn, l, msg);
            case "PROVA" -> tratarProva(conn, l, msg);
            case "SUB" -> tratarSub(conn, l, msg);
            case "PUB" -> tratarPub(conn, l, msg);
            default -> recusar(conn, l, "tipo de mensagem desconhecido: " + tipo);
        }
    }

    // ---------------------------------------------------------------- OLA

    private void tratarOla(WebSocket conn, Ligacao l, String msg) {
        if (l.fase != Fase.NOVA) {
            recusar(conn, l, "OLA fora de ordem (fase " + l.fase + ")");
            return;
        }
        String[] p = msg.split(";", -1);
        if (p.length != 2 && p.length != 4) {
            recusar(conn, l, "OLA com número de campos inválido");
            return;
        }
        String id = p[1];
        if (!Wire.idValido(id)) {
            recusar(conn, l, "id inválido");
            return;
        }
        l.id = id;

        String chaveRegistada;
        synchronized (this) {
            chaveRegistada = chaves.get(id);
        }

        if (p.length == 2) {
            // Religação: OLA;<id>
            if (chaveRegistada == null) {
                recusar(conn, l, "OLA de réplica não registada " + id);
                return;
            }
            l.chaveAVerificar = decodificarChave(chaveRegistada);
        } else {
            // 1.º registo: OLA;<id>;<chavePublicaB64>;<token>
            String chaveB64 = p[2];
            String token = p[3];
            if (chaveRegistada != null) {
                if (!chaveRegistada.equals(chaveB64)) {
                    recusar(conn, l, "OLA com id já registado e chave diferente " + id);
                    return;
                }
                // Mesmo id e mesma chave: a réplica já está registada (por exemplo,
                // caiu antes de saber que o registo correu bem). Trata-se como religação
                // e o token não é verificado nem consumido.
                l.chaveAVerificar = decodificarChave(chaveRegistada);
            } else {
                String motivo = verificarToken(token, System.currentTimeMillis());
                if (motivo != null) {
                    recusar(conn, l, motivo + " no registo de " + id);
                    return;
                }
                PublicKey chave = decodificarChave(chaveB64);
                if (chave == null) {
                    recusar(conn, l, "chave pública inválida no registo de " + id);
                    return;
                }
                l.chaveAVerificar = chave;
                l.chavePendenteB64 = chaveB64;
                l.tokenPendente = token;
            }
        }
        if (l.chaveAVerificar == null) {
            recusar(conn, l, "chave registada ilegível para " + id);
            return;
        }

        byte[] nonce = new byte[32];
        RANDOM.nextBytes(nonce);
        l.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        l.fase = Fase.DESAFIADA;
        conn.send("DESAFIO;" + l.nonceB64);
    }

    // -------------------------------------------------------------- PROVA

    private void tratarProva(WebSocket conn, Ligacao l, String msg) {
        if (l.fase != Fase.DESAFIADA || l.nonceB64 == null) {
            recusar(conn, l, "PROVA sem desafio");
            return;
        }
        String[] p = msg.split(";", -1);
        // O nonce é descartado já aqui: só há uma tentativa por ligação.
        String nonceB64 = l.nonceB64;
        l.nonceB64 = null;

        if (p.length != 3) {
            recusar(conn, l, "PROVA com número de campos inválido");
            return;
        }
        String id = p[1];
        if (!id.equals(l.id)) {
            recusar(conn, l, "PROVA com id diferente do OLA (" + id + " != " + l.id + ")");
            return;
        }
        if (!verificarProva(l.chaveAVerificar, id, nonceB64, p[2])) {
            recusar(conn, l, "PROVA inválida de " + id);
            return;
        }

        boolean primeiroRegisto = l.chavePendenteB64 != null;
        if (primeiroRegisto) {
            // Consumir o token e gravar a réplica tem de ser atómico:
            // duas ligações com o mesmo token não podem registar-se ambas.
            synchronized (this) {
                String motivo = verificarToken(l.tokenPendente, System.currentTimeMillis());
                if (motivo != null) {
                    recusar(conn, l, motivo + " no registo de " + id);
                    return;
                }
                if (chaves.containsKey(id)) {
                    recusar(conn, l, "id registado entretanto por outra ligação " + id);
                    return;
                }
                chaves.put(id, l.chavePendenteB64);
                try {
                    gravarReplicas();
                } catch (IOException e) {
                    chaves.remove(id);
                    recusar(conn, l, "falha a gravar replicas.txt: " + e.getMessage());
                    return;
                }
                tokens.remove(l.tokenPendente);
                tokensUsados.add(l.tokenPendente);
            }
            l.chavePendenteB64 = null;
            l.tokenPendente = null;
            Eventos.registar("REGISTO " + id);
            Ouvinte o = ouvinte;
            if (o != null) {
                o.onRegisto(id);
            }
        }

        l.fase = Fase.AUTENTICADA;
        WebSocket anterior = ligadas.put(id, conn);
        if (anterior != null && anterior != conn) {
            // Uma réplica só tem uma ligação ativa; a antiga é fechada.
            anterior.close();
        }
        Eventos.registar("AUTENTICADA " + id + " (" + conn.getRemoteSocketAddress() + ")");
        Ouvinte o = ouvinte;
        if (o != null) {
            o.onLigacao(id);
        }
    }

    /**
     * Verifica a assinatura Ed25519 de "tpf-registo|" + id + "|" + nonceB64 (UTF-8).
     */
    static boolean verificarProva(PublicKey chave, String id, String nonceB64, String assinaturaB64) {
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initVerify(chave);
            s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            return s.verify(Base64.getDecoder().decode(assinaturaB64));
        } catch (Exception e) {
            return false;
        }
    }

    // ---------------------------------------------------------------- SUB

    private void tratarSub(WebSocket conn, Ligacao l, String msg) {
        if (l.fase != Fase.AUTENTICADA) {
            recusar(conn, l, "SUB antes da PROVA");
            return;
        }
        String[] p = msg.split(";", -1);
        if (p.length != 2) {
            recusar(conn, l, "SUB com número de campos inválido");
            return;
        }
        String topico = p[1];
        if (!topico.equals(Wire.topicoReplica(l.id)) && !topico.equals(Wire.TOPICO_CTL)) {
            recusar(conn, l, "SUB não autorizado de " + l.id + " em " + topico);
            return;
        }
        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(conn);
        l.topicos.add(topico);
    }

    // ---------------------------------------------------------------- PUB

    private void tratarPub(WebSocket conn, Ligacao l, String msg) {
        if (l.fase != Fase.AUTENTICADA) {
            recusar(conn, l, "PUB antes da PROVA");
            return;
        }
        String[] p = msg.split(";", 3);
        if (p.length != 3) {
            recusar(conn, l, "PUB com número de campos inválido");
            return;
        }
        if (!p[1].equals(Wire.TOPICO_LIDER)) {
            recusar(conn, l, "PUB não autorizado de " + l.id + " em " + p[1]);
            return;
        }
        Ouvinte o = ouvinte;
        if (o != null) {
            o.onPublicacao(l.id, p[2]);
        }
    }

    // ================================================================
    // Publicação
    // ================================================================

    /** Envia a mensagem apenas às ligações que subscreveram o tópico. */
    public void publish(String topico, String mensagem) {
        Set<WebSocket> s = subscricoes.get(topico);
        if (s == null) {
            return;
        }
        for (WebSocket c : s) {
            if (c.isOpen()) {
                c.send(mensagem);
            }
        }
    }

    // ================================================================
    // Gestão de réplicas
    // ================================================================

    /** Revoga a chave (remove de replicas.txt) e fecha a ligação, se existir. */
    public boolean removerReplica(String id) throws IOException {
        synchronized (this) {
            if (chaves.remove(id) == null) {
                return false;
            }
            gravarReplicas();
        }
        WebSocket c = ligadas.remove(id);
        if (c != null) {
            c.close();
        }
        Eventos.registar("REMOVIDA " + id);
        return true;
    }

    public synchronized List<String> replicasRegistadas() {
        return new ArrayList<>(chaves.keySet());
    }

    public boolean estaLigada(String id) {
        WebSocket c = ligadas.get(id);
        return c != null && c.isOpen();
    }

    // ================================================================
    // Auxiliares
    // ================================================================

    private void recusar(WebSocket conn, Ligacao l, String motivo) {
        l.fase = Fase.FECHADA;
        Eventos.registar("ERRO " + motivo + " (" + conn.getRemoteSocketAddress() + ")");
        conn.close();
    }

    static PublicKey decodificarChave(String b64) {
        try {
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            return kf.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(b64)));
        } catch (Exception e) {
            return null;
        }
    }

    private synchronized void carregarReplicas() throws IOException {
        chaves.clear();
        if (!Files.exists(ficheiroReplicas)) {
            return;
        }
        for (String linha : Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8)) {
            linha = linha.strip();
            if (linha.isEmpty()) {
                continue;
            }
            String[] p = linha.split(";", -1);
            if (p.length == 2 && Wire.idValido(p[0])) {
                chaves.put(p[0], p[1]);
            }
        }
    }

    // Chamado sempre dentro de synchronized(this).
    private void gravarReplicas() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : chaves.entrySet()) {
            sb.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        }
        Ficheiros.escreverAtomico(ficheiroReplicas, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    /** Usado só nos testes. */
    Set<String> topicosSubscritos(WebSocket c) {
        Ligacao l = c.getAttachment();
        return l == null ? Set.of() : new HashSet<>(l.topicos);
    }
}
