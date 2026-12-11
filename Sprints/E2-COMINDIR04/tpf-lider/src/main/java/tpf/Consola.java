// Modo de testes sem Discord: lê comandos do teclado.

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
                + "rajada <n> <ms> | remover <id> | config r <n> | recuperar <de> <ate> | sair");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            String[] p = linha.strip().split("\\s+", 2);
            String[] a = p.length > 1 ? p[1].split("\\s+") : new String[0];
            try {
                switch (p[0]) {
                    case "token" -> System.out.println("TOKEN " + lider.hub.gerarToken());
                    case "estado" -> System.out.println(lider.textoEstado());
                    case "registar" -> System.out.println("LSN " + lider.arquivo.registar("consola", "consola", p.length > 1 ? p[1] : ""));
                    case "rajada" -> {
                        long n = Long.parseLong(a[0]);
                        long ms = a.length > 1 ? Long.parseLong(a[1]) : 0;
                        lider.iniciarRajada("consola", "consola", n, ms);
                        System.out.println("rajada de " + n + " iniciada");
                    }
                    case "remover" -> System.out.println(lider.removerReplica(p[1]) ? "removida" : "não existe");
                    case "config" -> {
                        if (a.length != 2 || !a[0].equals("r")) {
                            System.out.println("uso: config r <n>");
                        } else {
                            lider.configurarR(Integer.parseInt(a[1]));
                            System.out.println("R = " + Wire.R);
                        }
                    }
                    case "recuperar" -> {
                        long de = Long.parseLong(a[0]);
                        long ate = Long.parseLong(a[1]);
                        Recovery.Resultado res = lider.recuperar(de, ate);
                        System.out.print(Recovery.linhas(res));
                        System.out.println(Recovery.resumo(de, ate, res));
                    }
                    case "sair" -> {
                        lider.hub.stop();
                        System.exit(0);
                    }
                    case "" -> {
                    }
                    default -> System.out.println("comando desconhecido");
                }
            } catch (RuntimeException e) {
                System.out.println("erro: " + e);
            }
        }
        // stdin fechado (por exemplo, a correr em segundo plano): fica a servir o hub.
        Thread.currentThread().join();
    }
}
