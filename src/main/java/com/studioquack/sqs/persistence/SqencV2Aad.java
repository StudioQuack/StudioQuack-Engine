package com.studioquack.sqs.persistence;

/**
 * Row id bound for the duration of one insert or update so a column converter can seal under
 * {@code table|id|column}. Cleared after the flush callback returns.
 */
public final class SqencV2Aad {

    private static final ThreadLocal<String> ROW = new ThreadLocal<>();

    private SqencV2Aad() {
    }

    public static void bind(String table, String id) {
        ROW.set(table + "|" + (id == null ? "" : id));
    }

    public static void clear() {
        ROW.remove();
    }

    public static String aad(String table, String column) {
        String row = ROW.get();
        if (row != null && row.startsWith(table + "|")) {
            return row + "|" + column;
        }
        return table + "|" + column;
    }
}
