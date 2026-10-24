package io.github.damiangrudzien.cursus.stress.jdbc;

/** The few places the JDBC stress code differs per database, keyed by {@code quarkus.datasource.db-kind}. */
enum Dialect {
    POSTGRESQL, MYSQL;

    static Dialect of(String dbKind) {
        return switch (dbKind) {
            case "postgresql", "pgsql", "pg" -> POSTGRESQL;
            case "mysql", "mariadb" -> MYSQL;
            default -> throw new IllegalStateException("No stress app dialect for db-kind " + dbKind);
        };
    }
}
