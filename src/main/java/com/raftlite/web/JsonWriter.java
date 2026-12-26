package com.raftlite.web;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Minimal zero-dependency RFC 8259 JSON encoder and flat-object decoder for the visualizer bridge.
 */
public final class JsonWriter {

    private JsonWriter() {
    }

    public static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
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
     * Parses a flat JSON object whose values are strings (e.g., {@code {"key":"a","value":"b"}}).
     */
    public static Map<String, String> parseFlatObject(String json) {
        Map<String, String> result = new LinkedHashMap<>();
        if (json == null) {
            return result;
        }
        Parser parser = new Parser(json);
        parser.skipWhitespace();
        if (!parser.consume('{')) {
            throw new IllegalArgumentException("Expected JSON object starting with '{'");
        }
        parser.skipWhitespace();
        if (parser.consume('}')) {
            return result;
        }
        while (true) {
            parser.skipWhitespace();
            String key = parser.parseString();
            parser.skipWhitespace();
            if (!parser.consume(':')) {
                throw new IllegalArgumentException("Expected ':' after key '" + key + "'");
            }
            parser.skipWhitespace();
            String value = parser.parseScalarAsString();
            result.put(key, value);
            parser.skipWhitespace();
            if (parser.consume(',')) {
                continue;
            }
            if (parser.consume('}')) {
                break;
            }
            throw new IllegalArgumentException("Expected ',' or '}' in JSON object");
        }
        return result;
    }

    private static final class Parser {
        private final String input;
        private int pos = 0;

        Parser(String input) {
            this.input = input;
        }

        void skipWhitespace() {
            while (pos < input.length() && Character.isWhitespace(input.charAt(pos))) {
                pos++;
            }
        }

        boolean consume(char expected) {
            if (pos < input.length() && input.charAt(pos) == expected) {
                pos++;
                return true;
            }
            return false;
        }

        String parseString() {
            if (!consume('"')) {
                throw new IllegalArgumentException("Expected '\"' at position " + pos);
            }
            StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw new IllegalArgumentException("Unterminated escape sequence");
                    }
                    char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw new IllegalArgumentException("Invalid unicode escape");
                            }
                            int code = Integer.parseInt(input.substring(pos, pos + 4), 16);
                            sb.append((char) code);
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Unknown escape '\\" + esc + "'");
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        String parseScalarAsString() {
            if (pos >= input.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON input");
            }
            char c = input.charAt(pos);
            if (c == '"') {
                return parseString();
            }
            int start = pos;
            while (pos < input.length()) {
                char ch = input.charAt(pos);
                if (ch == ',' || ch == '}' || Character.isWhitespace(ch)) {
                    break;
                }
                pos++;
            }
            String token = input.substring(start, pos);
            if (token.isEmpty()) {
                throw new IllegalArgumentException("Empty value at position " + start);
            }
            return "null".equals(token) ? "" : token;
        }
    }
}
