package io.github.dataconnector.connector.mysql;

import io.github.dataconnector.spi.DataSink;
import io.github.dataconnector.spi.DataSource;
import io.github.dataconnector.spi.DataStreamSink;
import io.github.dataconnector.spi.DataStreamSource;
import io.github.dataconnector.spi.model.ConnectorContext;
import io.github.dataconnector.spi.model.ConnectorMetadata;
import io.github.dataconnector.spi.model.ConnectorResult;
import io.github.dataconnector.spi.stream.StreamCancellable;
import io.github.dataconnector.spi.stream.StreamObserver;
import io.github.dataconnector.spi.stream.StreamWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class MysqlConnector implements DataSource, DataSink, DataStreamSource, DataStreamSink {

    private static final Logger logger = LoggerFactory.getLogger(MysqlConnector.class);
    private final ExecutorService executor = Executors.newCachedThreadPool();

    @Override
    public String getType() {
        return "mysql";
    }

    @Override
    public ConnectorMetadata getMetadata() {
        return ConnectorMetadata.builder()
                .name("MySQL Connector")
                .description("High-performance MySQL Connector supporting Streaming ResultSets and Batch Inserts")
                .version("0.0.1")
                .author("Hai Pham Ngoc <ngochai285nd@gmail.com>")
                .build();
    }

    @Override
    public List<String> validateConfiguration(ConnectorContext context) {
        List<String> errors = new ArrayList<>();
        Map<String, Object> config = context.getConfiguration();
        if (config == null) {
            errors.add("Configuration is missing");
            return errors;
        }

        if (!config.containsKey("jdbc_url")) {
            errors.add("Missing 'jdbc_url'");
        }
        if (!config.containsKey("username")) {
            errors.add("Missing 'username'");
        }
        if (!config.containsKey("password")) {
            errors.add("Missing 'password'");
        }

        return errors;
    }

    @Override
    public ConnectorResult read(ConnectorContext context) throws Exception {
        long startTime = System.currentTimeMillis();
        String query = context.getConfiguration("query", String.class)
                .orElseThrow(() -> new IllegalArgumentException("Read operation requires 'query' config"));

        try (Connection conn = createConnection(context);
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(query)) {

            List<Map<String, Object>> records = new ArrayList<>();
            ResultSetMetaData metaData = rs.getMetaData();
            int columnCount = metaData.getColumnCount();

            while (rs.next()) {
                records.add(mapResultSetToMap(rs, metaData, columnCount));
            }

            return ConnectorResult.builder()
                    .success(true)
                    .message("Query executed successfully")
                    .recordsProcessed(records.size())
                    .records(records)
                    .executionTimeMillis(System.currentTimeMillis() - startTime)
                    .build();
        }
    }

    @Override
    public StreamCancellable startStream(ConnectorContext context, StreamObserver observer) throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        String query = context.getConfiguration("query", String.class)
                .orElseThrow(() -> new IllegalArgumentException("Stream read requires 'query' config"));

        int limit = context.getConfiguration("limit", Integer.class).orElse(-1);

        executor.submit(() -> {
            Connection conn = null;
            Statement stmt = null;
            ResultSet rs = null;
            try {
                logger.info("Starting MySQL Stream...");
                conn = createConnection(context);

                stmt = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                stmt.setFetchSize(Integer.MIN_VALUE);

                rs = stmt.executeQuery(query);
                ResultSetMetaData metaData = rs.getMetaData();
                int columnCount = metaData.getColumnCount();
                int processed = 0;

                while (rs.next() && running.get()) {
                    if (limit != -1 && processed >= limit) {
                        break;
                    }

                    Map<String, Object> record = mapResultSetToMap(rs, metaData, columnCount);
                    observer.onNext(record);
                    processed++;
                }

                logger.info("MySQL Stream completed. Processed: {}", processed);
                observer.onComplete();

            } catch (Exception e) {
                logger.error("MySQL Stream Error", e);
                observer.onError(e);
            } finally {
                closeResources(rs, stmt, conn);
            }
        });

        return () -> {
            logger.info("Requesting stop MySQL stream...");
            running.set(false);
        };
    }

    @Override
    public ConnectorResult write(ConnectorContext context, List<Map<String, Object>> data) throws Exception {
        long startTime = System.currentTimeMillis();

        if (data == null || data.isEmpty()) {
            return ConnectorResult.builder().success(true).recordsProcessed(0).build();
        }

        try (StreamWriter writer = createWriter(context)) {
            writer.writeBatch(data);
        }

        return ConnectorResult.builder()
                .success(true)
                .message("Batch inserted " + data.size() + " records")
                .recordsProcessed(data.size())
                .executionTimeMillis(System.currentTimeMillis() - startTime)
                .build();
    }

    @Override
    public StreamWriter createWriter(ConnectorContext context) throws IOException {
        try {
            return new MysqlStreamWriter(context);
        } catch (SQLException e) {
            throw new IOException("Failed to connect to MySQL", e);
        }
    }

    private class MysqlStreamWriter implements StreamWriter {
        private final ConnectorContext context;
        private final String tableName;
        private Connection connection;
        private PreparedStatement preparedStatement;
        private boolean isClosed = false;
        private List<String> columns;

        public MysqlStreamWriter(ConnectorContext context) throws SQLException {
            this.context = context;
            this.tableName = context.getConfiguration("table_name", String.class)
                    .orElseThrow(() -> new IllegalArgumentException("Write requires 'table_name'"));

            this.connection = createConnection(context);
            this.connection.setAutoCommit(false);
        }

        @Override
        public void writeBatch(List<Map<String, Object>> batch) throws IOException {
            if (isClosed) {
                throw new IOException("Writer is closed");
            }
            if (batch == null || batch.isEmpty()) {
                return;
            }

            try {
                if (preparedStatement == null) {
                    initializeStatement(batch.get(0).keySet());
                }

                for (Map<String, Object> record : batch) {
                    for (int i = 0; i < columns.size(); i++) {
                        String colName = columns.get(i);
                        Object val = record.get(colName);
                        preparedStatement.setObject(i + 1, val);
                    }
                    preparedStatement.addBatch();
                }

                int[] results = preparedStatement.executeBatch();
                connection.commit();
                preparedStatement.clearBatch();

                logger.debug("Committed batch of {} records to {}", results.length, tableName);

            } catch (SQLException e) {
                try {
                    connection.rollback();
                } catch (SQLException ex) {
                    logger.error("Failed to rollback", ex);
                }
                throw new IOException("SQL Batch Error", e);
            }
        }

        private void initializeStatement(Set<String> keys) throws SQLException {
            this.columns = new ArrayList<>(keys);

            String colNames = String.join(",", columns);
            String placeHolders = columns.stream().map(c -> "?").collect(Collectors.joining(","));
            String sql = String.format("INSERT INTO %s (%s) VALUES (%s)", tableName, colNames, placeHolders);

            logger.info("Initialized Insert SQL: {}", sql);
            this.preparedStatement = connection.prepareStatement(sql);
        }

        @Override
        public void close() throws IOException {
            if (isClosed) {
                return;
            }
            isClosed = true;
            try {
                closeResources(null, preparedStatement, connection);
            } catch (Exception e) {
                throw new IOException("Error closing DB resources", e);
            }
        }
    }

    private Connection createConnection(ConnectorContext context) throws SQLException {
        String url = context.getConfiguration("jdbc_url", String.class).orElseThrow();
        String user = context.getConfiguration("username", String.class).orElseThrow();
        String pass = context.getConfiguration("password", String.class).orElse("");

        try {
            Class.forName("com.mysql.cj.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            throw new SQLException("MySQL Driver not found", e);
        }

        return DriverManager.getConnection(url, user, pass);
    }

    private Map<String, Object> mapResultSetToMap(ResultSet rs, ResultSetMetaData meta, int colCount)
            throws SQLException {
        Map<String, Object> row = new HashMap<>();
        for (int i = 1; i <= colCount; i++) {
            String colName = meta.getColumnLabel(i);
            Object val = rs.getObject(i);
            row.put(colName, val);
        }
        return row;
    }

    private void closeResources(ResultSet rs, Statement stmt, Connection conn) {
        try {
            if (rs != null)
                rs.close();
        } catch (Exception e) {
            /* ignore */ }
        try {
            if (stmt != null)
                stmt.close();
        } catch (Exception e) {
            /* ignore */ }
        try {
            if (conn != null)
                conn.close();
        } catch (Exception e) {
            /* ignore */ }
    }
}