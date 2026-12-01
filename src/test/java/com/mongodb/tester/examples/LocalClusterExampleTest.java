package com.mongodb.tester.examples;

import com.mongodb.client.MongoClient;
import com.mongodb.launcher.ClusterInstance;
import com.mongodb.tester.MongoClusterExtension;
import com.mongodb.tester.MongoClusterTest;
import com.mongodb.tester.MongoTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MongoClusterExtension.class)
@MongoClusterTest(
    name = "local-test-cluster",
    type = MongoClusterTest.ClusterType.LOCAL,
    topology = MongoClusterTest.LocalTopology.STANDALONE,
    port = 27018
)
public class LocalClusterExampleTest {
    
    @Test
    public void testBasicOperations(MongoClient client, ClusterInstance cluster) {
        assertNotNull(client);
        assertNotNull(cluster);
        assertEquals("local-test-cluster", cluster.getName());
        
        // Test basic database operations
        String dbName = "testdb";
        String collectionName = "testcollection";
        
        MongoTestUtils.insertTestData(client, dbName, collectionName, 100);
        
        long count = MongoTestUtils.countDocuments(client, dbName, collectionName);
        assertEquals(100, count);
        
        assertTrue(MongoTestUtils.databaseExists(client, dbName));
        assertTrue(MongoTestUtils.collectionExists(client, dbName, collectionName));
        
        MongoTestUtils.dropDatabase(client, dbName);
        assertFalse(MongoTestUtils.databaseExists(client, dbName));
    }
    
    @Test 
    @MongoClusterTest(
        name = "method-level-cluster",
        type = MongoClusterTest.ClusterType.LOCAL,
        port = 27019
    )
    public void testMethodLevelCluster(MongoClient client) {
        // This test uses its own cluster instance
        assertNotNull(client);
        
        MongoTestUtils.insertTestData(client, "methoddb", "methodcol", 50);
        assertEquals(50, MongoTestUtils.countDocuments(client, "methoddb", "methodcol"));
    }
}