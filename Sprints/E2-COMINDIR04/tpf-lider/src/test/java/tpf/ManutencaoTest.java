// Testes do E2-04: mensagens novas, manifesto, catálogo e desafios de posse.

package tpf;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ManutencaoTest {

    @TempDir
    static Path tmp;

    private static final byte[] MK = new byte[32];

    @BeforeAll
    static void preparar() {
        new SecureRandom().nextBytes(MK);
        Eventos.usarFicheiro(tmp.resolve("eventos-teste.txt"));
    }

    private static String id(char c) {
        return String.valueOf(c).repeat(64);
    }

    // ---------------------------------------------------------------- Wire

    @Test
    void mensagensIdaEVolta() {
        byte[] b = {1, 2, 3, (byte) 0xFF};
        assertEquals("FETCH;p1;" + id('a'), new Wire.Fetch("p1", id('a')).encode());
        assertEquals(new Wire.Fetch("p1", id('a')), Wire.Fetch.decode("FETCH;p1;" + id('a')));

        Wire.Data d = Wire.Data.decode(new Wire.Data("A", "p2", id('b'), 1, b, b, b).encode());
        assertEquals("A", d.replica());
        assertEquals(1, d.versaoChave());
        assertArrayEquals(b, d.dados());

        assertEquals(id('c'), Wire.Delete.decode("DELETE;" + id('c')).chunkId());
        assertEquals("p3", Wire.PedidoManifesto.decode("MANIFESTO?;p3").pedido());
        assertEquals("p4", Wire.PedidoInventario.decode("INVENTARIO?;p4").pedido());

        Wire.Inventario inv = Wire.Inventario.decode(
                new Wire.Inventario("B", "0", List.of(id('a'), id('b'))).encode());
        assertEquals(List.of(id('a'), id('b')), inv.chunkIds());
        assertEquals(List.of(), Wire.Inventario.decode("INVENTARIO;B;0;0;").chunkIds());
        assertThrows(IllegalArgumentException.class,
                () -> Wire.Inventario.decode("INVENTARIO;B;0;3;" + id('a')));

        Wire.PedidoPosse pp = Wire.PedidoPosse.decode(new Wire.PedidoPosse("p5", id('d'), 10, 1024, b).encode());
        assertEquals(10, pp.inicio());
        assertEquals(1024, pp.comprimento());
        assertEquals(new Wire.Posse("C", "p5", "ab"), Wire.Posse.decode("POSSE;C;p5;ab"));

        Wire.Manifesto m = Wire.Manifesto.decode(new Wire.Manifesto(7, id('e'), 1, b, b, b).encode());
        assertEquals(7, m.versao());
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;so-um-campo"));
    }

    // ---------------------------------------------------------------- Manifesto

    private static Catalog catalogoCom(Path f, int n) {
        Catalog c = new Catalog(f);
        for (int i = 0; i < n; i++) {
            String cid = ChunkCrypto.sha256Hex(new byte[]{(byte) i});
            c.adicionar(new Catalog.EntradaCatalogo(cid, i * 10L + 1, i * 10L + 10, 4112));
            c.confirmar(cid, "A");
            c.confirmar(cid, "B");
        }
        return c;
    }

    @Test
    void manifestoIdaEVolta() throws Exception {
        Catalog c = catalogoCom(tmp.resolve("cat1.txt"), 5);
        Wire.Manifesto m = Manifesto.selar(MK, 3, c.paraManifesto());
        assertEquals(ChunkCrypto.sha256Hex(m.dados()), m.chunkId());
        assertEquals(0, (m.dados().length - 16) % Wire.PAD_BYTES);

        Manifesto.Aberto a = Manifesto.abrir(MK, Wire.Manifesto.decode(m.encode()));
        assertEquals(3, a.versao());

        Catalog d = new Catalog(tmp.resolve("cat2.txt"));
        d.deManifesto(a.catalogo());
        assertEquals(5, d.tamanho());
        assertEquals(Files.readString(tmp.resolve("cat1.txt")), Files.readString(tmp.resolve("cat2.txt")));
        assertEquals(Set.of("A", "B"), d.copias(ChunkCrypto.sha256Hex(new byte[]{0})));
    }

    @Test
    void manifestoComVersaoTrocadaERejeitado() {
        Wire.Manifesto m = Manifesto.selar(MK, 1, "TPF-CATALOGO;1;0\n".getBytes(StandardCharsets.UTF_8));
        // Uma réplica anuncia o manifesto v1 como v9: a versão cifrada não bate certo.
        Wire.Manifesto forjado = new Wire.Manifesto(9, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> Manifesto.abrir(MK, forjado));
    }

    @Test
    void manifestoAlteradoFalhaNoHashAntesDeDecifrar() {
        Wire.Manifesto m = Manifesto.selar(MK, 2, "TPF-CATALOGO;1;0\n".getBytes(StandardCharsets.UTF_8));
        byte[] alterado = m.dados().clone();
        alterado[5] ^= 1;
        Wire.Manifesto mau = new Wire.Manifesto(2, m.chunkId(), 1, m.salt(), m.nonce(), alterado);
        ChunkCrypto.ChunkInvalidoException e = assertThrows(ChunkCrypto.ChunkInvalidoException.class,
                () -> Manifesto.abrir(MK, mau));
        assertTrue(e.getMessage().contains("hash"), e.getMessage());

        // Id recalculado (passa no hash): é o GCM que falha.
        Wire.Manifesto mau2 = new Wire.Manifesto(2, ChunkCrypto.sha256Hex(alterado), 1, m.salt(), m.nonce(), alterado);
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> Manifesto.abrir(MK, mau2));
    }

    @Test
    void manifestoDeOutraChaveNaoAbre() {
        byte[] outra = new byte[32];
        Wire.Manifesto m = Manifesto.selar(outra, 4, "TPF-CATALOGO;1;0\n".getBytes(StandardCharsets.UTF_8));
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> Manifesto.abrir(MK, m));
    }

    // ---------------------------------------------------------------- Catalog

    @Test
    void catalogoMetodosDoReconciliador() {
        Catalog c = catalogoCom(tmp.resolve("cat3.txt"), 3);
        String c0 = ChunkCrypto.sha256Hex(new byte[]{0});
        long g = c.geracao();
        assertTrue(c.removerReplica(c0, "A"));
        assertFalse(c.removerReplica(c0, "A"));
        assertTrue(c.geracao() > g);
        c.adicionarReplica(c0, "C");
        assertEquals(Set.of("B", "C"), c.copias(c0));
        assertEquals(Set.of(c0), c.chunksDe("C"));

        assertEquals(1, c.chunksEntre(5, 5).size());
        assertEquals(2, c.chunksEntre(10, 11).size());
        assertEquals(3, c.chunksEntre(1, 30).size());
        assertEquals(0, c.chunksEntre(31, 40).size());

        ReplicaRegistry reg = new ReplicaRegistry();
        long agora = System.currentTimeMillis();
        reg.onHeartbeat("B", 0, 1 << 20, 0, agora);
        reg.onHeartbeat("C", 0, 1 << 20, 0, agora - Wire.MORTA_MS - 1);
        reg.atualizarEstados(agora);
        assertEquals(Set.of("B"), c.copiasNaoMortas(c0, reg));
    }

    // ---------------------------------------------------------------- Desafios

    @Test
    void desafiosUsoUnicoEPersistencia() throws Exception {
        byte[] bin = new byte[8192 + 16];
        new SecureRandom().nextBytes(bin);
        String cid = ChunkCrypto.sha256Hex(bin);
        Path f = tmp.resolve("desafios.txt");
        Desafios d = new Desafios(f);
        d.gerar(cid, bin);
        assertEquals(Wire.DESAFIOS_POR_CHUNK, Files.readAllLines(f).size());

        Desafios.Desafio x = d.usar(cid);
        assertEquals(Wire.DESAFIO_BYTES, x.comprimento());
        assertTrue(x.inicio() >= 0 && x.inicio() + x.comprimento() <= bin.length);
        assertEquals(x.esperado(), Desafios.resposta(x.nonce(), bin, (int) x.inicio(), x.comprimento()));

        Desafios recarregado = new Desafios(f);
        recarregado.carregar();
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 1, recarregado.total());
        for (int i = 1; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            Desafios.Desafio y = recarregado.usar(cid);
            assertFalse(y.esperado().equals(x.esperado()));
        }
        assertNull(recarregado.usar(cid));

        // Um byte alterado no intervalo muda a resposta.
        Desafios.Desafio z;
        d.gerar(cid, bin);
        z = d.usar(cid);
        byte[] mau = bin.clone();
        mau[(int) z.inicio()] ^= 1;
        assertFalse(z.esperado().equals(Desafios.resposta(z.nonce(), mau, (int) z.inicio(), z.comprimento())));
    }
}
