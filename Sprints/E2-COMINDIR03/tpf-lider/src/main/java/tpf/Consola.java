// Modo consola, para testar o hub e as réplicas sem o Discord.
// Uso: java tpf.LeaderBot --consola
// Comandos: token | estado | registar <texto> | rajada <n> <ms> | remover <id> | sair

package tpf;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

public class Consola {

    private final Lider lider;

    public Consola(Lider lider) {
        this.lider = lider;
    }

    public void correr() throws IOException, InterruptedException {
        System.out.println("Modo consola. Comandos: token | estado | registar <texto> | "
                + "rajada <n> <ms> | remover <id> | sair");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            String[] p = linha.strip().split("\\s+", 2);
            switch (p[0]) {
                case "token" -> System.out.println("TOKEN " + lider.hub.gerarToken());
                case "estado" -> System.out.println(lider.textoEstado());
                case "registar" -> System.out.println("LSN " + lider.arquivo.registar("consola", "consola", p.length > 1 ? p[1] : ""));
                case "rajada" -> {
                    String[] a = p.length > 1 ? p[1].split("\\s+") : new String[0];
                    long n = Long.parseLong(a[0]);
                    long ms = a.length > 1 ? Long.parseLong(a[1]) : 0;
                    lider.iniciarRajada("consola", "consola", n, ms);
                    System.out.println("rajada de " + n + " iniciada");
                }
                case "remover" -> System.out.println(lider.removerReplica(p[1]) ? "removida" : "não existe");
                case "sair" -> {
                    lider.hub.stop();
                    System.exit(0);
                }
                case "" -> {
                }
                default -> System.out.println("comando desconhecido");
            }
        }
        // stdin fechado (por exemplo, a correr em segundo plano): fica a servir o hub.
        Thread.currentThread().join();
    }
}
