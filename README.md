# MongoTester

MongoTester is a JUnit 5 framework for writing integration tests against MongoDB clusters. It provides annotations and utilities to automatically launch and manage clusters during test execution, supporting both local and Atlas deployments.

## Features

- **JUnit 5 Integration**: Seamless integration with JUnit 5 test framework
- **Automatic Cluster Management**: Clusters are launched before tests and cleaned up afterward
- **Multiple Cluster Types**: Support for local and Atlas clusters
- **Flexible Scoping**: Class-level or method-level cluster lifecycle
- **Parameter Injection**: Automatic injection of MongoClient and ClusterInstance
- **Test Utilities**: Helper methods for common test operations
- **MongoLauncher Integration**: Uses MongoLauncher API for cluster management

## Quick Start

### Add Dependency

```xml
<dependency>
    <groupId>com.mongodb</groupId>
    <artifactId>mongo-tester</artifactId>
    <version>1.0-SNAPSHOT</version>
    <scope>test</scope>
</dependency>
```

### Basic Test

```java
@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(
    name = "my-test-cluster",
    type = MongoClusterTest.ClusterType.LOCAL
)
public class MyMongoTest {
    
    @Test
    public void testBasicOperations(MongoClient client) {
        // Test code here - cluster is automatically available
        MongoTestUtils.insertTestData(client, "testdb", "testcol", 100);
        assertEquals(100, MongoTestUtils.countDocuments(client, "testdb", "testcol"));
    }
}
```

## Annotation Configuration

### @MongoClusterTest

The `@MongoClusterTest` annotation configures cluster behavior:

```java
@MongoClusterTest(
    name = "test-cluster",              // Cluster name
    type = ClusterType.LOCAL,           // LOCAL or ATLAS
    mongoVersion = "7.0",               // MongoDB version
    topology = LocalTopology.REPLICA_SET, // STANDALONE, REPLICA_SET, SHARDED
    replicaSetSize = 3,                 // Size of replica set
    port = 27017,                       // Starting port for local clusters
    enableAuth = false,                 // Enable authentication
    projectId = "atlas-project-id",     // Atlas project ID
    instanceSize = "M10"                // Atlas instance size
)
```

### Annotation Scoping

#### Class-Level (Default)
```java
@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(name = "class-cluster")
public class ClassLevelTest {
    // All test methods share the same cluster
    
    @Test void test1(MongoClient client) { /* ... */ }
    
    @Test void test2(MongoClient client) { /* ... */ }
}
```

#### Method-Level
```java
@ExtendWith(MongoClusterExtension.class)
public class MethodLevelTest {
    
    @Test
    @MongoClusterTest(name = "method-cluster-1")
    public void test1(MongoClient client) {
        // This test gets its own cluster
    }
    
    @Test 
    @MongoClusterTest(name = "method-cluster-2")
    public void test2(MongoClient client) {
        // This test gets a different cluster
    }
}
```

## Parameter Injection

The framework automatically injects parameters into test methods:

```java
@Test
public void myTest(MongoClient client, ClusterInstance cluster) {
    // client - Ready-to-use MongoClient connected to test cluster
    // cluster - ClusterInstance with metadata and connection details
    
    assertNotNull(client);
    assertEquals("my-cluster", cluster.getName());
    assertTrue(cluster.getConnectionString().startsWith("mongodb://"));
}
```

## Test Utilities

MongoTester provides utility methods for common test operations:

```java
// Insert test data
MongoTestUtils.insertTestData(client, "mydb", "mycol", 1000);

// Count documents
long count = MongoTestUtils.countDocuments(client, "mydb", "mycol");

// Check existence
boolean dbExists = MongoTestUtils.databaseExists(client, "mydb");
boolean colExists = MongoTestUtils.collectionExists(client, "mydb", "mycol");

// Cleanup
MongoTestUtils.dropDatabase(client, "mydb");
MongoTestUtils.dropCollection(client, "mydb", "mycol");

// Wait for replica set readiness
MongoTestUtils.waitForReplicaSet(client);
```

## Example Tests

### Local Standalone Cluster
```java
@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(
    name = "standalone-test",
    type = MongoClusterTest.ClusterType.LOCAL,
    topology = MongoClusterTest.LocalTopology.STANDALONE,
    port = 27018
)
public class StandaloneTest {
    
    @Test
    public void testCRUD(MongoClient client) {
        MongoTestUtils.insertTestData(client, "testdb", "testcol", 100);
        assertEquals(100, MongoTestUtils.countDocuments(client, "testdb", "testcol"));
    }
}
```

### Local Replica Set
```java
@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(
    name = "replica-set-test",
    type = MongoClusterTest.ClusterType.LOCAL,
    topology = MongoClusterTest.LocalTopology.REPLICA_SET,
    replicaSetSize = 3,
    port = 27020
)
public class ReplicaSetTest {
    
    @Test
    public void testReplication(MongoClient client) throws Exception {
        MongoTestUtils.waitForReplicaSet(client);
        
        // Test operations that require replica set
        MongoTestUtils.insertTestData(client, "rsdb", "rscol", 500);
        assertEquals(500, MongoTestUtils.countDocuments(client, "rsdb", "rscol"));
    }
}
```

### Atlas Cluster
```java
@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(
    name = "atlas-integration-test",
    type = MongoClusterTest.ClusterType.ATLAS,
    projectId = "your-project-id",
    instanceSize = "M10"
)
public class AtlasIntegrationTest {
    
    @Test
    public void testAtlasFeatures(MongoClient client, ClusterInstance cluster) {
        // Test Atlas-specific functionality
        assertTrue(cluster.getConnectionString().contains("mongodb+srv://"));
        
        MongoTestUtils.insertTestData(client, "atlasdb", "atlascol", 1000);
        assertEquals(1000, MongoTestUtils.countDocuments(client, "atlasdb", "atlascol"));
    }
}
```

## Lifecycle Management

The MongoClusterExtension manages cluster lifecycle automatically:

1. **Before Tests**: Launch cluster according to annotation configuration
2. **During Tests**: Inject MongoClient and ClusterInstance parameters
3. **After Tests**: Clean up cluster and close connections

## Configuration Tips

### Test Isolation
- Use unique cluster names to avoid conflicts
- Consider method-level clusters for tests that modify cluster state
- Use different ports for concurrent local clusters

### Performance
- Class-level clusters are faster for multiple tests
- Local clusters start faster than Atlas clusters
- Consider reusing clusters across test classes where appropriate

### Atlas Testing
- Requires valid Atlas credentials and project access
- Atlas clusters take longer to provision
- Consider cost implications for frequent test runs

## Requirements

- Java 17+
- JUnit 5
- MongoLauncher dependency
- MongoDB binaries (for local clusters)
- Atlas API access (for Atlas clusters)

## License

[License details]
