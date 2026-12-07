package com.you.minidis.store;

/**
 * Redis-compatible glob pattern matcher supporting {@code *}, {@code ?},
 * character classes {@code [abc]}, ranges {@code [a-z]}, negated classes {@code [^a]},
 * and backslash escapes.
 */
public final class GlobMatcher {

    private GlobMatcher() {}

    public static boolean matches(String pattern, String text) {
        if ("*".equals(pattern)) {
            return true;
        }
        return match(pattern, 0, text, 0);
    }

    private static boolean match(String p, int pi, String s, int si) {
        int pLen = p.length();
        int sLen = s.length();

        while (pi < pLen) {
            char pc = p.charAt(pi);
            switch (pc) {
                case '*' -> {
                    while (pi + 1 < pLen && p.charAt(pi + 1) == '*') {
                        pi++;
                    }
                    if (pi == pLen - 1) {
                        return true;
                    }
                    for (int k = si; k <= sLen; k++) {
                        if (match(p, pi + 1, s, k)) {
                            return true;
                        }
                    }
                    return false;
                }
                case '?' -> {
                    if (si >= sLen) {
                        return false;
                    }
                    pi++;
                    si++;
                }
                case '[' -> {
                    if (si >= sLen) {
                        return false;
                    }
                    pi++;
                    boolean negate = false;
                    if (pi < pLen && (p.charAt(pi) == '^' || p.charAt(pi) == '!')) {
                        negate = true;
                        pi++;
                    }
                    boolean matched = false;
                    char sc = s.charAt(si);
                    while (pi < pLen && p.charAt(pi) != ']') {
                        if (p.charAt(pi) == '\\' && pi + 1 < pLen) {
                            pi++;
                            if (p.charAt(pi) == sc) {
                                matched = true;
                            }
                            pi++;
                        } else if (pi + 2 < pLen && p.charAt(pi + 1) == '-' && p.charAt(pi + 2) != ']') {
                            char start = p.charAt(pi);
                            char end = p.charAt(pi + 2);
                            if (start > end) {
                                char tmp = start;
                                start = end;
                                end = tmp;
                            }
                            if (sc >= start && sc <= end) {
                                matched = true;
                            }
                            pi += 3;
                        } else {
                            if (p.charAt(pi) == sc) {
                                matched = true;
                            }
                            pi++;
                        }
                    }
                    if (pi < pLen && p.charAt(pi) == ']') {
                        pi++;
                    }
                    if (negate) {
                        matched = !matched;
                    }
                    if (!matched) {
                        return false;
                    }
                    si++;
                }
                case '\\' -> {
                    if (pi + 1 < pLen) {
                        pi++;
                    }
                    if (si >= sLen || p.charAt(pi) != s.charAt(si)) {
                        return false;
                    }
                    pi++;
                    si++;
                }
                default -> {
                    if (si >= sLen || pc != s.charAt(si)) {
                        return false;
                    }
                    pi++;
                    si++;
                }
            }
        }
        return si == sLen;
    }
}
