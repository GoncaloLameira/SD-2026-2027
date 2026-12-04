// Registo de eventos do líder (eventos-lider.txt e consola).
// Formato de cada linha: instante;evento;detalhe

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public final class Eventos {

    private static final DateTimeFormatter FORMATO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private static volatile Path ficheiro = Wire.FICH_EVENTOS;

    private Eventos() {
    }

    /** Permite aos testes escrever noutro ficheiro. */
    public static void usarFicheiro(Path p) {
        ficheiro = p;
    }

    /**
     * Acrescenta "instante;EVENTO;detalhe" ao ficheiro de eventos.
     * A primeira palavra de 'texto' é o evento e o resto é o detalhe.
     * É synchronized porque é chamado a partir de várias threads
     * (JDA, WebSocket, temporizadores) e as linhas não se podem misturar.
     */
    public static synchronized void registar(String texto) {
        int i = texto.indexOf(' ');
        String evento = i < 0 ? texto : texto.substring(0, i);
        String detalhe = i < 0 ? "" : texto.substring(i + 1).replace('\n', ' ');
        String linha = LocalDateTime.now().format(FORMATO) + ";" + evento + ";" + detalhe;
        System.out.println(linha);
        try {
            Files.writeString(ficheiro, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Erro a escrever eventos: " + e.getMessage());
        }
    }
}
