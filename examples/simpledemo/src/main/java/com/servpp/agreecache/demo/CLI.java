package com.servpp.agreecache.demo;

import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.impl.completer.StringsCompleter;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;

import java.io.IOException;
import java.util.List;

/** Tiny interactive shell for {@link AllInOneDemo}. */
public class CLI {
    private final AllInOneDemo demo;

    public CLI(AllInOneDemo demo) throws IOException {
        this.demo = demo;
        Terminal terminal = TerminalBuilder.builder().system(true).build();
        LineReader reader = LineReaderBuilder.builder().terminal(terminal)
                .completer(new StringsCompleter("get", "update", "exit", "help")).build();
        System.out.println("commands: get <client 0-" + (AllInOneDemo.CLIENTS - 1) + "> <key 0-" + (AllInOneDemo.KEYS - 1)
                + ">  |  update <key>  |  exit");
        String line;
        while ((line = reader.readLine("> ")) != null) {
            if (line.isBlank()) {
                continue;
            }
            List<String> w = reader.getParsedLine().words();
            try {
                switch (w.get(0)) {
                    case "get" -> System.out.println(demo.get(Integer.parseInt(w.get(1)), Integer.parseInt(w.get(2))));
                    case "update" -> {
                        demo.update(Integer.parseInt(w.get(1)));
                        System.out.println("agreement reached");
                    }
                    case "exit" -> {
                        return;
                    }
                    default -> System.out.println("get <client> <key> | update <key> | exit");
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }
}
