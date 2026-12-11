// Um registo do arquivo.
//
// Linha em registos.log:  lsn;instante;autor;canal;textoB64
//   instante: milissegundos desde 1970 (UTC)
//   texto:    em Base64 (pode ter ';', quebras de linha, emojis...)
//   autor e canal: sem ';' nem quebras de linha (são limpos ao criar o registo)

package tpf;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

public record Registo(long lsn, long instante, String autor, String canal, String texto) {

    public Registo {
        autor = limpar(autor);
        canal = limpar(canal);
        texto = texto == null ? "" : texto;
    }

    public String linha() {
        return lsn + ";" + instante + ";" + autor + ";" + canal + ";"
                + Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));
    }

    public static Registo deLinha(String linha) {
        String[] p = linha.split(";", -1);
        if (p.length != 5) {
            throw new IllegalArgumentException("linha com " + p.length + " campos");
        }
        return new Registo(Long.parseLong(p[0]), Long.parseLong(p[1]), p[2], p[3],
                new String(Base64.getDecoder().decode(p[4]), StandardCharsets.UTF_8));
    }

    private static String limpar(String s) {
        if (s == null) {
            return "";
        }
        return s.replace(';', '_').replace('\n', ' ').replace('\r', ' ');
    }
}
