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
    name = "replica-set-test",
    type = MongoClusterTest.ClusterType.LOCAL,
    topology = MongoClusterTest.LocalTopology.REPLICA_SET,
    replicaSetSize = 3,
    port = 27020
)
public class ReplicaSetExampleTest {
    
    @Test
    public void testReplicaSetOperations(MongoClient client, ClusterInstance cluster) throws Exception {
        assertNotNull(client);
        assertNotNull(cluster);
        
        // Wait for replica set to be ready
        MongoTestUtils.waitForReplicaSet(client);
        
        // Test write operations with read concern
        String dbName = "replicadb";
        String collectionName = "replicacol";
        
        MongoTestUtils.insertTestData(client, dbName, collectionName, 1000);
        
        long count = MongoTestUtils.countDocuments(client, dbName, collectionName);
        assertEquals(1000, count);
        
        // Test that connection string indicates replica set
        assertTrue(cluster.getConnectionString().contains("replicaSet="));
    }
}