package com.you.minidis.web;

import java.util.*;

/**
 * Tiny zero-dependency JSON builder and flat-object parser for the embedded Live Studio HTTP API.
 * Keeps Minidis 100% pure JDK 21 with zero external production libraries.
 */
public final class JsonUtil {

    private JsonUtil() {}

    public static String escape(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder(s.length() + 8);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    /**
     * Parses a simple flat JSON object {"key":"val","num":123} into a String map.
     */
    public static Map<String, String> parseFlatObject(String json) {
        Map<String, String> result = new LinkedHashMap<>();
        if (json == null) return result;
        int n = json.length();
        int i = 0;
        while (i < n && json.charAt(i) != '{') i++;
        if (i >= n) return result;
        i++; // skip '{'

        while (i < n) {
            i = skipWs(json, i);
            if (i >= n || json.charAt(i) == '}') break;
            if (json.charAt(i) == ',') { i++; continue; }
            if (json.charAt(i) != '"') break;

            StringBuilder key = new StringBuilder();
            i = readJsonString(json, i, key);
            i = skipWs(json, i);
            if (i >= n || json.charAt(i) != ':') break;
            i = skipWs(json, i + 1);
            if (i >= n) break;

            String val;
            if (json.charAt(i) == '"') {
                StringBuilder sb = new StringBuilder();
                i = readJsonString(json, i, sb);
                val = sb.toString();
            } else {
                int start = i;
                while (i < n && json.charAt(i) != ',' && json.charAt(i) != '}' && !Character.isWhitespace(json.charAt(i))) {
                    i++;
                }
                val = json.substring(start, i);
            }
            result.put(key.toString(), val);
        }
        return result;
    }

    private static int skipWs(String s, int i) {
        while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++;
        return i;
    }

    private static int readJsonString(String s, int i, StringBuilder out) {
        i++; // skip opening '"'
        int n = s.length();
        while (i < n) {
            char c = s.charAt(i++);
            if (c == '"') return i;
            if (c == '\\' && i < n) {
                char esc = s.charAt(i++);
                switch (esc) {
                    case '"' -> out.append('"');
                    case '\\' -> out.append('\\');
                    case '/' -> out.append('/');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'u' -> {
                        if (i + 4 <= n) {
                            int code = Integer.parseInt(s.substring(i, i + 4), 16);
                            out.append((char) code);
                            i += 4;
                        }
                    }
                    default -> out.append(esc);
                }
            } else {
                out.append(c);
            }
        }
        return i;
    }
}
