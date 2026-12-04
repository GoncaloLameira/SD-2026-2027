// Testes do formato binário do chunk (serializar / ler).

package tpf;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChunkTest {

    @Test
    void serializarELerIgnoraPadding() {
        Chunk c = new Chunk();
        c.adicionar(new Registo(7, 111, "ana", "arquivo", "olá 👋"));
        c.adicionar(new Registo(8, 222, "rui", "arquivo", ""));
        c.adicionar(new Registo(9, 333, "eva", "geral", "linha1\nlinha2;x"));
        byte[] b = c.serializar(4096);
        assertEquals(0, b.length % 4096);
        assertEquals(c.registos(), Chunk.ler(b));
    }

    @Test
    void tamanhoSemPaddingBate() {
        Chunk c = new Chunk();
        c.adicionar(new Registo(1, 1, "a", "b", "xyz"));
        // cabeçalho 9 + lsn 8 + instante 8 + 2+1 + 2+1 + 4+3 = 38
        assertEquals(38, c.tamanho());
        byte[] b = c.serializar(1);
        assertEquals(38, b.length);
    }

    @Test
    void magicErradoFalha() {
        byte[] b = new byte[4096];
        assertThrows(IllegalArgumentException.class, () -> Chunk.ler(b));
    }

    @Test
    void registoTemQuebrasDeLinhaNoTextoMasNaoNoAutor() {
        Registo r = new Registo(1, 2, "a;b\nc", "can;al", "t;e\nx");
        assertEquals("a_b c", r.autor());
        assertEquals("can_al", r.canal());
        Registo de = Registo.deLinha(r.linha());
        assertEquals(r, de);
        assertTrue(!r.linha().contains("\n"));
    }

    @Test
    void lerChunkVazio() {
        assertEquals(List.of(), Chunk.ler(new Chunk().serializar(4096)));
    }
}
