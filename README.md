# MySQL Connector

A high-performance MySQL connector implementation for the Universal Data Connectors framework. This connector provides seamless integration with MySQL databases, supporting both batch and streaming operations for reading and writing data.

## Features

- **Batch Read Operations**: Execute SQL queries and retrieve results as a collection of records
- **Streaming Read Operations**: Stream large result sets efficiently using forward-only cursors
- **Batch Write Operations**: Insert data in batches with automatic transaction management
- **Streaming Write Operations**: Write data streams with configurable batch sizes
- **Connection Management**: Automatic connection pooling and resource cleanup
- **Error Handling**: Comprehensive error handling with rollback support for failed transactions
- **Configuration Validation**: Built-in validation for required configuration parameters

## Requirements

- Java 8 or higher
- MySQL Server 5.7+ or MySQL 8.0+
- MySQL Connector/J 9.5.0+ (included as dependency)

## Installation

Add the following dependency to your `pom.xml`:

```xml
<dependency>
    <groupId>io.github.dataconnector</groupId>
    <artifactId>connector-mysql</artifactId>
    <version>0.0.1</version>
</dependency>
```

## Configuration

The MySQL connector requires the following configuration parameters:

### Required Parameters

- `jdbc_url` (String): JDBC connection URL for MySQL database
  - Example: `jdbc:mysql://localhost:3306/mydatabase?useSSL=false&serverTimezone=UTC`
- `username` (String): Database username
- `password` (String): Database password (can be empty string)

### Optional Parameters

#### For Read Operations

- `query` (String): SQL SELECT query to execute (required for read operations)
- `limit` (Integer): Maximum number of records to process in streaming mode (optional, -1 for unlimited)

#### For Write Operations

- `table_name` (String): Target table name for insert operations (required for write operations)

## Usage Examples

### Batch Read Operation

```java
import io.github.dataconnector.spi.model.ConnectorContext;
import io.github.dataconnector.connector.mysql.MysqlConnector;
import java.util.Map;

// Create connector instance
MysqlConnector connector = new MysqlConnector();

// Create context with configuration
Map<String, Object> config = new HashMap<>();
config.put("jdbc_url", "jdbc:mysql://localhost:3306/mydb");
config.put("username", "user");
config.put("password", "password");
config.put("query", "SELECT id, name, email FROM users WHERE status = 'active'");

ConnectorContext context = ConnectorContext.builder()
    .configuration(config)
    .build();

// Execute read operation
ConnectorResult result = connector.read(context);

// Process results
List<Map<String, Object>> records = result.getRecords();
for (Map<String, Object> record : records) {
    System.out.println(record);
}
```

### Streaming Read Operation

```java
import io.github.dataconnector.spi.stream.StreamObserver;
import io.github.dataconnector.spi.stream.StreamCancellable;

// Create observer to handle stream events
StreamObserver observer = new StreamObserver() {
    @Override
    public void onNext(Map<String, Object> record) {
        // Process each record as it arrives
        System.out.println("Received: " + record);
    }
    
    @Override
    public void onComplete() {
        System.out.println("Stream completed");
    }
    
    @Override
    public void onError(Exception error) {
        System.err.println("Stream error: " + error.getMessage());
    }
};

// Add limit to configuration (optional)
config.put("limit", 1000); // Process maximum 1000 records

// Start streaming
StreamCancellable cancellable = connector.startStream(context, observer);

// To cancel the stream later
// cancellable.cancel();
```

### Batch Write Operation

```java
// Prepare data
List<Map<String, Object>> data = new ArrayList<>();
Map<String, Object> record1 = new HashMap<>();
record1.put("id", 1);
record1.put("name", "John Doe");
record1.put("email", "john@example.com");
data.add(record1);

Map<String, Object> record2 = new HashMap<>();
record2.put("id", 2);
record2.put("name", "Jane Smith");
record2.put("email", "jane@example.com");
data.add(record2);

// Add table name to configuration
config.put("table_name", "users");

// Execute write operation
ConnectorResult result = connector.write(context, data);
System.out.println("Inserted " + result.getRecordsProcessed() + " records");
```

### Streaming Write Operation

```java
import io.github.dataconnector.spi.stream.StreamWriter;

// Create writer
StreamWriter writer = connector.createWriter(context);

try {
    // Write data in batches
    List<Map<String, Object>> batch1 = /* ... */;
    writer.writeBatch(batch1);
    
    List<Map<String, Object>> batch2 = /* ... */;
    writer.writeBatch(batch2);
    
    // Writer automatically handles transactions and commits
} finally {
    writer.close(); // Ensure resources are cleaned up
}
```

## Performance Considerations

### Streaming Reads

The connector uses MySQL's streaming ResultSet feature (`ResultSet.TYPE_FORWARD_ONLY` with `fetchSize = Integer.MIN_VALUE`) to efficiently process large datasets without loading everything into memory. This is ideal for:

- Processing millions of records
- Real-time data processing
- Memory-constrained environments

### Batch Writes

Write operations use JDBC batch inserts with prepared statements for optimal performance:

- Automatic transaction management
- Rollback on errors
- Efficient memory usage
- Configurable batch sizes

## Error Handling

The connector provides comprehensive error handling:

- **Connection Errors**: Throws `SQLException` with descriptive messages
- **Query Errors**: Returns error information in `ConnectorResult`
- **Stream Errors**: Notifies observers via `onError()` callback
- **Write Errors**: Automatically rolls back transactions on failure

## Logging

The connector uses SLF4J for logging. Configure your logging framework to see:

- Connection establishment
- Query execution
- Batch operations
- Stream progress
- Error details

Example log configuration (logback.xml):

```xml
<logger name="io.github.dataconnector.connector.mysql" level="INFO"/>
```

## Thread Safety

- The `MysqlConnector` class is thread-safe for creating multiple instances
- Each `StreamWriter` instance should be used by a single thread
- Streaming operations run in a separate executor thread pool

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.

## Contributing

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) for details on our code of conduct and the process for submitting pull requests.

## Support

- **Issues**: [GitHub Issues](https://github.com/dataconnector/connector-mysql/issues)
- **Author**: Hai Pham Ngoc <ngochai285nd@gmail.com>

## Version

Current version: **0.0.1**

See [CHANGELOG.md](CHANGELOG.md) for version history and release notes.
