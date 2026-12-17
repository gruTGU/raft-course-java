package course.tools;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * 日志过滤器：把 Raft 的日志按 topic 过滤/上色。
 *
 * <pre>
 *   VERBOSE=1 ./run-tests.sh solution raft PartA 2>&1 | java -cp out/solution course.tools.Dslogs --just VOTE,LEAD
 *   ... | java -cp out/solution course.tools.Dslogs --ignore DBUG,APLY
 * </pre>
 *
 * <p>行格式：{@code 012345 T0004 VOTE S1 消息}，第三个字段是 topic。
 */
public final class Dslogs {

    private static final String[] TOPICS = {
            "ERRO", "WARN", "INFO", "DBUG", "CLNT", "CMIT", "DROP", "LEAD",
            "LOG1", "LOG2", "PERS", "SNAP", "TERM", "TEST", "TIMR", "TRCE", "VOTE", "APLY"
    };

    private Dslogs() {
    }

    public static void main(String[] args) throws Exception {
        List<String> just = new ArrayList<>();
        List<String> ignore = new ArrayList<>();
        boolean color = true;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--just", "-j" -> just = List.of(args[++i].toUpperCase(Locale.ROOT).split(","));
                case "--ignore", "-i" -> ignore = List.of(args[++i].toUpperCase(Locale.ROOT).split(","));
                case "--no-color" -> color = false;
                default -> {
                    System.out.println("用法: dslogs [--just A,B] [--ignore C,D] [--no-color]");
                    return;
                }
            }
        }
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            String topic = topicOf(line);
            if (topic == null) {
                System.out.println(line);          // 不是日志行（比如测试输出）直接透传
                continue;
            }
            if (!just.isEmpty() && !just.contains(topic)) {
                continue;
            }
            if (ignore.contains(topic)) {
                continue;
            }
            System.out.println(color ? colorize(topic) + line + "\u001b[0m" : line);
        }
    }

    private static String topicOf(String line) {
        String[] parts = line.split(" ", 4);
        if (parts.length < 3) {
            return null;
        }
        for (String t : TOPICS) {
            if (t.equals(parts[2])) {
                return t;
            }
        }
        return null;
    }

    private static String colorize(String topic) {
        return switch (topic) {
            case "ERRO", "TRCE", "DROP" -> "\u001b[31m";     // 红
            case "WARN", "PERS" -> "\u001b[33m";             // 黄
            case "VOTE" -> "\u001b[36m";                     // 青
            case "LEAD" -> "\u001b[35m";                     // 品红
            case "LOG1", "LOG2" -> "\u001b[34m";             // 蓝
            case "SNAP" -> "\u001b[38;5;208m";               // 橙
            case "APLY", "CMIT" -> "\u001b[32m";             // 绿
            default -> "";
        };
    }
}
