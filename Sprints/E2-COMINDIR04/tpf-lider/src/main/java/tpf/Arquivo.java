// Caminho de escrita local do líder (E2-02), ligado à replicação (E2-03).
//
//  registar(autor, canal, texto)  [synchronized]
//    1. atribui o próximo LSN
//    2. acrescenta "lsn;instante;autor;canal;textoB64" a registos.log
//    3. FileChannel.force(true)  (fsync)
//    4. só então devolve o LSN (e o comando responde)
//    5. junta o registo ao chunk aberto; se atingir CHUNK_MAX_BYTES, sela já
//  selagem por tempo: SELAGEM_MS depois do 1.º registo do chunk (ScheduledExecutorService)
//  selar: serializa + padding, cifra (ChunkCrypto), grava selados/<id>.hdr e .bin,
//         regista SELADO e entrega ao Replicador (E2-03).

package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class Arquivo {

    private final Path pastaSelados;
    private final Path ficheiroRegistos;
    private final byte[] masterKey;
    private final Catalog catalogo;
    private final Replicador replicador;

    // Tudo o que está abaixo é protegido por 'this'.
    private FileChannel log;
    private long proximoLsn = 1;
    private Chunk aberto = new Chunk();
    private long geracaoChunk = 0;   // muda a cada selagem; invalida temporizadores antigos
    private ScheduledExecutorService temporizador;

    public Arquivo(Path pastaSelados, Path ficheiroRegistos, Path ficheiroMasterKey,
                   Catalog catalogo, Replicador replicador) throws IOException {
        this.pastaSelados = pastaSelados;
        this.ficheiroRegistos = ficheiroRegistos;
        this.catalogo = catalogo;
        this.replicador = replicador;
        this.masterKey = ChunkCrypto.lerOuCriarMasterKey(ficheiroMasterKey);
        Files.createDirectories(pastaSelados);
    }

    // ================================================================
    // Arranque
    // ================================================================

    /**
     * Lê registos.log, continua a numeração a partir do último LSN e volta a pôr no
     * chunk aberto os registos que ainda não chegaram a ser selados (o líder caiu
     * antes da selagem). Também retoma chunks selados que não estão no catálogo.
     */
    public void iniciar(ScheduledExecutorService temporizador) throws IOException {
        List<Selado> paraReplicar = new ArrayList<>();
        synchronized (this) {
            this.temporizador = temporizador;
            List<Registo> todos = lerLog();
            long ultimo = todos.isEmpty() ? 0 : todos.get(todos.size() - 1).lsn();
            // Depois de uma recuperação total com chunks perdidos, o catálogo pode ter LSN
            // maiores do que o registos.log: nunca se reutiliza um LSN que já foi selado.
            proximoLsn = Math.max(ultimo, catalogo.maiorLsn()) + 1;

            long maiorSelado = catalogo.maiorLsn();
            for (Selado s : seladosForaDoCatalogo()) {
                paraReplicar.add(s);
                maiorSelado = Math.max(maiorSelado, s.lsnAte());
            }
            int retomados = 0;
            for (Registo r : todos) {
                if (r.lsn() > maiorSelado) {
                    adicionarAoAberto(r);
                    retomados++;
                }
            }
            log = FileChannel.open(ficheiroRegistos, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            Eventos.registar("ARRANQUE " + todos.size() + " registos em " + ficheiroRegistos
                    + "; próximo LSN " + proximoLsn + "; " + retomados + " por selar");
        }
        for (Selado s : paraReplicar) {
            Eventos.registar("RETOMAR " + s.sealed().chunkId());
            replicar(s);
        }
    }

    // ================================================================
    // Registo
    // ================================================================

    /** Método único para /registar, #arquivo e /rajada. Devolve o LSN já em disco. */
    public long registar(String autor, String canal, String texto) throws IOException {
        Selado s = null;
        Registo r;
        synchronized (this) {
            r = new Registo(proximoLsn, System.currentTimeMillis(), autor, canal, texto);
            byte[] linha = (r.linha() + "\n").getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.wrap(linha);
            while (buf.hasRemaining()) {
                log.write(buf);
            }
            log.force(true); // fsync: só depois disto o LSN é dado como registado
            proximoLsn++;
            Eventos.registar("REGISTO lsn=" + r.lsn() + " autor=" + r.autor() + " canal=" + r.canal());

            adicionarAoAberto(r);
            if (aberto.cheio()) {
                s = selar();
            }
        }
        // A replicação é feita fora do lock, para não atrasar novos registos.
        if (s != null) {
            replicar(s);
        }
        return r.lsn();
    }

    // Chamado com o lock.
    private void adicionarAoAberto(Registo r) {
        boolean primeiro = aberto.vazio();
        aberto.adicionar(r);
        if (primeiro && temporizador != null) {
            final long g = geracaoChunk;
            temporizador.schedule(() -> selarPorTempo(g), Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }
    }

    private void selarPorTempo(long geracao) {
        Selado s = null;
        try {
            synchronized (this) {
                // Se o chunk já foi selado por tamanho, este temporizador é de um chunk antigo.
                if (geracao == geracaoChunk && !aberto.vazio()) {
                    s = selar();
                }
            }
            if (s != null) {
                replicar(s);
            }
        } catch (Exception e) {
            Eventos.registar("ERRO selagem: " + e);
        }
    }

    // ================================================================
    // Selagem
    // ================================================================

    private record Selado(Sealed sealed, long lsnDe, long lsnAte) {
    }

    // Chamado com o lock. O chunk selado nunca mais muda: o próximo registo abre outro.
    private Selado selar() throws IOException {
        Chunk c = aberto;
        aberto = new Chunk();
        geracaoChunk++;

        byte[] claro = c.serializar(Wire.PAD_BYTES);
        Sealed s = ChunkCrypto.selar(masterKey, claro);
        s.gravar(pastaSelados);
        Eventos.registar("SELADO " + s.chunkId() + " lsn=" + c.lsnDe() + ".." + c.lsnAte()
                + " registos=" + c.numRegistos() + " bytes=" + s.cifrado().length);
        return new Selado(s, c.lsnDe(), c.lsnAte());
    }

    private void replicar(Selado s) throws IOException {
        if (replicador != null) {
            replicador.onChunkSelado(s.sealed().chunkId(), s.lsnDe(), s.lsnAte(),
                    s.sealed().bin(pastaSelados), s.sealed().hdr(pastaSelados));
        }
    }

    // ================================================================
    // Leitura (verificação e arranque)
    // ================================================================

    /** A master key (só para o reconciliador e a recuperação; nunca sai do líder). */
    byte[] masterKey() {
        return masterKey;
    }

    /** Abre um chunk de selados/ e devolve os registos (verifica hash, versão e GCM). */
    public List<Registo> abrir(String chunkId) throws IOException {
        return Sealed.carregar(pastaSelados, chunkId).registos(masterKey);
    }

    private List<Selado> seladosForaDoCatalogo() throws IOException {
        List<Selado> l = new ArrayList<>();
        try (Stream<Path> st = Files.list(pastaSelados)) {
            for (Path p : st.filter(x -> x.toString().endsWith(".bin")).sorted().toList()) {
                String nome = p.getFileName().toString();
                String id = nome.substring(0, nome.length() - 4);
                if (!Wire.chunkIdValido(id) || catalogo.contem(id)) {
                    continue;
                }
                Sealed s = Sealed.carregar(pastaSelados, id);
                List<Registo> rs = s.registos(masterKey); // a MK está no líder: sabe as LSN
                if (!rs.isEmpty()) {
                    l.add(new Selado(s, rs.get(0).lsn(), rs.get(rs.size() - 1).lsn()));
                }
            }
        }
        return l;
    }

    /**
     * Lê registos.log. Se a última linha ficou a meio (o líder caiu durante a escrita),
     * o ficheiro é cortado no último '\n': esse registo nunca foi confirmado a ninguém,
     * porque a resposta só sai depois do fsync.
     */
    private List<Registo> lerLog() throws IOException {
        List<Registo> l = new ArrayList<>();
        if (!Files.exists(ficheiroRegistos)) {
            return l;
        }
        byte[] tudo = Files.readAllBytes(ficheiroRegistos);
        int fim = tudo.length;
        while (fim > 0 && tudo[fim - 1] != '\n') {
            fim--;
        }
        if (fim < tudo.length) {
            try (FileChannel ch = FileChannel.open(ficheiroRegistos, StandardOpenOption.WRITE)) {
                ch.truncate(fim);
                ch.force(true);
            }
            Eventos.registar("ERRO registos.log tinha uma linha incompleta no fim; foi cortada");
        }
        String texto = new String(tudo, 0, fim, StandardCharsets.UTF_8);
        for (String linha : texto.split("\n")) {
            if (!linha.isBlank()) {
                l.add(Registo.deLinha(linha));
            }
        }
        return l;
    }
}
