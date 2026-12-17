package io.github.damiangrudzien.cursus.jdbc.internal;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/**
 * The SQL dialect of the outbox datasource. MariaDB counts as MySQL: they share every statement.
 */
public enum JdbcDialect {
    POSTGRESQL, MYSQL, OTHER;

    public static JdbcDialect of(Connection conn) throws SQLException {
        String product = conn.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
        if (product.contains("postgresql")) {
            return POSTGRESQL;
        }
        if (product.contains("mysql") || product.contains("mariadb")) {
            return MYSQL;
        }
        return OTHER;
    }
}
