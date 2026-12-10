// Caminho de escrita replicada: continua depois de o chunk ser selado em selados/.
//
// 1. O chunk entra no catálogo como SELADO.
// 2. reserveAndChoose(chunkId, tamanho, R, {}); se vierem menos de R, SUBREPLICADO.
// 3. STORE publicado em tpf-r-<id> de cada escolhida.
// 4. ACK válido -> cópia confirmada no catálogo; DURAVEL ao atingir max(W_MIN, maioria).
// 5. Ao fim de ACK_TIMEOUT_MS, se houver menos de R cópias, liberta as reservas
//    pendentes e faz nova ronda excluindo todas as réplicas já tentadas,
//    até R cópias ou MAX_RONDAS (mesmo depois de DURAVEL).

package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Replicador {

    /** Interface mínima para publicar (o PubSubHub em produção, um duplo nos testes). */
    public interface Publicador {
        void publish(String topico, String mensagem);
    }

    /** Estado da escrita de um chunk. Só é acedido com o lock do Replicador. */
    private static final class Escrita {
        final String chunkId;
        final long tamanho;
        String mensagemStore;   // libertado quando a escrita termina
        final Set<String> tentadas = new LinkedHashSet<>();
        final Set<String> pendentes = new HashSet<>();   // receberam STORE, ainda sem ACK válido
        final Set<String> confirmadas = new LinkedHashSet<>();
        int ronda = 0;
        boolean terminada = false;

        Escrita(String chunkId, long tamanho, String mensagemStore) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.mensagemStore = mensagemStore;
        }
    }

    private final ReplicaRegistry registry;
    private final Catalog catalogo;
    private final Publicador publicador;
    private final ScheduledExecutorService temporizador;
    private final Map<String, Escrita> escritas = new HashMap<>();
    private volatile Desafios desafios;

    public Replicador(ReplicaRegistry registry, Catalog catalogo, Publicador publicador,
                      ScheduledExecutorService temporizador) {
        this.registry = registry;
        this.catalogo = catalogo;
        this.publicador = publicador;
        this.temporizador = temporizador;
    }

    /** Onde pré-calcular os desafios de posse de cada chunk selado (E2-04). */
    public void setDesafios(Desafios desafios) {
        this.desafios = desafios;
    }

    /**
     * Arranca a replicação de um chunk acabado de selar.
     * Os bytes enviados são o .bin (cifrado) e o .hdr; nada em claro.
     */
    public void onChunkSelado(String chunkId, long lsnDe, long lsnAte, Path bin, Path hdr)
            throws IOException {
        byte[] b = Files.readAllBytes(bin);
        byte[] h = Files.readAllBytes(hdr);
        Desafios d = desafios;
        if (d != null) {
            d.gerar(chunkId, b); // pré-cálculo dos desafios enquanto o líder tem os bytes
        }
        String store = "STORE;" + chunkId + ";"
                + Base64.getEncoder().encodeToString(h) + ";"
                + Base64.getEncoder().encodeToString(b);

        catalogo.adicionar(new Catalog.EntradaCatalogo(chunkId, lsnDe, lsnAte, b.length));

        synchronized (this) {
            if (escritas.containsKey(chunkId)) {
                return;
            }
            Escrita e = new Escrita(chunkId, b.length, store);
            e.confirmadas.addAll(catalogo.copias(chunkId));
            escritas.put(chunkId, e);
            ronda(e);
        }
    }

    // Chamado com o lock do Replicador.
    private void ronda(Escrita e) {
        int r = Wire.R;
        int emFalta = r - e.confirmadas.size();
        if (emFalta <= 0) {
            terminar(e);
            return;
        }
        e.ronda++;
        if (e.ronda > 1) {
            Eventos.registar("RONDA " + e.chunkId + " " + e.ronda);
        }

        List<String> escolhidas = registry.reserveAndChoose(e.chunkId, e.tamanho, emFalta, e.tentadas);
        if (escolhidas.size() < emFalta) {
            int n = e.confirmadas.size() + escolhidas.size();
            Eventos.registar("SUBREPLICADO " + e.chunkId + " " + n + "/" + r);
        }
        for (String id : escolhidas) {
            e.tentadas.add(id);
            e.pendentes.add(id);
            publicador.publish(Wire.topicoReplica(id), e.mensagemStore);
            Eventos.registar("STORE " + e.chunkId + " -> " + id);
        }
        temporizador.schedule(() -> expirar(e.chunkId, e.ronda),
                Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /** ACK_TIMEOUT_MS da ronda 'ronda' expirou. */
    private synchronized void expirar(String chunkId, int ronda) {
        Escrita e = escritas.get(chunkId);
        if (e == null || e.terminada || e.ronda != ronda) {
            return;
        }
        for (String id : e.pendentes) {
            registry.libertar(id, e.tamanho);
        }
        e.pendentes.clear();

        if (e.confirmadas.size() >= Wire.R) {
            terminar(e);
            return;
        }
        if (e.ronda >= Wire.MAX_RONDAS) {
            terminar(e);
            Eventos.registar("SUBREPLICADO " + chunkId + " " + e.confirmadas.size() + "/" + Wire.R
                    + " (esgotadas " + Wire.MAX_RONDAS + " rondas)");
            return;
        }
        ronda(e);
    }

    /**
     * Trata ACK;<id>;<chunkId>;<sha256>, vindo da ligação autenticada como idLigacao.
     * Um ACK só é aceite se o hash for igual ao chunkId, se o id da mensagem for o
     * da ligação e se essa réplica tiver recebido o STORE deste chunk.
     */
    public synchronized void onAck(String idLigacao, String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 4) {
            Eventos.registar("ACK-REJEITADO ? " + idLigacao + " FORMATO");
            return;
        }
        String id = p[1];
        String chunkId = p[2];
        String hash = p[3];

        if (!id.equals(idLigacao)) {
            Eventos.registar("ACK-REJEITADO " + chunkId + " " + idLigacao
                    + " ID (mensagem diz " + id + ")");
            return;
        }
        if (!hash.equals(chunkId)) {
            Eventos.registar("ACK-REJEITADO " + chunkId + " " + id + " HASH");
            return;
        }
        Escrita e = escritas.get(chunkId);
        if (e == null || !e.pendentes.contains(id)) {
            String motivo;
            if (e != null && e.confirmadas.contains(id)) {
                motivo = "DUPLICADO";
            } else if (e != null && e.tentadas.contains(id)) {
                motivo = "FORA-DE-TEMPO";
            } else {
                motivo = "SEM-STORE";
            }
            Eventos.registar("ACK-REJEITADO " + chunkId + " " + id + " " + motivo);
            return;
        }

        e.pendentes.remove(id);
        e.confirmadas.add(id);
        registry.confirmarReserva(id, e.tamanho);
        Catalog.Confirmacao c = catalogo.confirmar(chunkId, id);
        Eventos.registar("ACK " + chunkId + " " + id);
        if (c == Catalog.Confirmacao.PASSOU_A_DURAVEL) {
            Eventos.registar("DURAVEL " + chunkId);
        }
        // Com STORE ainda pendentes (por exemplo, R baixou com /config), quem termina é o
        // expirar() da ronda, que liberta as reservas dessas pendentes.
        if (e.confirmadas.size() >= Wire.R && e.pendentes.isEmpty()) {
            terminar(e);
        }
    }

    // ================================================================
    // Reparação (E2-04)
    // ================================================================

    /**
     * Envia um STORE de reparação a 'destino' (já reservado com reserveAndChoose).
     * O ACK é tratado por onAck, exatamente como na escrita inicial: só é aceite se
     * 'destino' estiver nas pendentes deste chunk, e acrescenta a réplica ao catálogo.
     * Ao fim de ACK_TIMEOUT_MS sem ACK, a reserva é libertada e o reconciliador volta
     * a tentar numa ronda seguinte.
     */
    public synchronized boolean enviarReparacao(String chunkId, long tamanho, String mensagemStore,
                                                String destino) {
        Escrita e = escritas.get(chunkId);
        if (e == null) {
            e = new Escrita(chunkId, tamanho, null);
            e.terminada = true; // não é uma escrita inicial: não faz rondas próprias
            escritas.put(chunkId, e);
        } else if (!e.terminada) {
            return false; // a escrita inicial ainda está a decorrer
        }
        if (e.pendentes.contains(destino)) {
            return false;
        }
        // O catálogo é a fonte de verdade das cópias: uma cópia retirada (POSSE_FALHOU,
        // INTEGRIDADE, DELETE) pode voltar a ser escolhida como destino.
        e.confirmadas.retainAll(catalogo.copias(chunkId));
        e.confirmadas.remove(destino);
        e.tentadas.add(destino);
        e.pendentes.add(destino);
        publicador.publish(Wire.topicoReplica(destino), mensagemStore);
        Eventos.registar("STORE " + chunkId + " -> " + destino + " (reparação)");
        temporizador.schedule(() -> expirarReparacao(chunkId, destino),
                Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        return true;
    }

    private synchronized void expirarReparacao(String chunkId, String destino) {
        Escrita e = escritas.get(chunkId);
        if (e != null && e.pendentes.remove(destino)) {
            registry.libertar(destino, e.tamanho);
            Eventos.registar("REPARACAO-EXPIRADA " + chunkId + ";" + destino);
        }
    }

    /** O chunk tem uma escrita inicial em curso ou STORE pendentes: o reconciliador não lhe toca. */
    public synchronized boolean ocupado(String chunkId) {
        Escrita e = escritas.get(chunkId);
        return e != null && (!e.terminada || !e.pendentes.isEmpty());
    }

    /** Número de STORE de reparação à espera de ACK (para o /estado). */
    public synchronized int reparacoesEmCurso() {
        int n = 0;
        for (Escrita e : escritas.values()) {
            if (e.terminada) {
                n += e.pendentes.size();
            }
        }
        return n;
    }

    private static void terminar(Escrita e) {
        e.terminada = true;
        e.mensagemStore = null; // não guardar os bytes do chunk em memória para sempre
    }

    /** Usado nos testes. */
    synchronized boolean terminada(String chunkId) {
        Escrita e = escritas.get(chunkId);
        return e != null && e.terminada;
    }
}
