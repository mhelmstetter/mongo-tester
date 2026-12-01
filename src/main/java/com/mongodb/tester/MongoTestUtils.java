package com.mongodb.tester;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.util.List;
import java.util.stream.IntStream;

public class MongoTestUtils {
    
    public static void insertTestData(MongoClient client, String databaseName, 
                                    String collectionName, int documentCount) {
        MongoDatabase database = client.getDatabase(databaseName);
        MongoCollection<Document> collection = database.getCollection(collectionName);
        
        List<Document> documents = IntStream.range(0, documentCount)
            .mapToObj(i -> new Document("_id", i)
                .append("name", "test-document-" + i)
                .append("value", i * 10)
                .append("timestamp", System.currentTimeMillis()))
            .toList();
        
        collection.insertMany(documents);
    }
    
    public static void dropDatabase(MongoClient client, String databaseName) {
        client.getDatabase(databaseName).drop();
    }
    
    public static void dropCollection(MongoClient client, String databaseName, String collectionName) {
        client.getDatabase(databaseName).getCollection(collectionName).drop();
    }
    
    public static long countDocuments(MongoClient client, String databaseName, String collectionName) {
        return client.getDatabase(databaseName).getCollection(collectionName).countDocuments();
    }
    
    public static boolean databaseExists(MongoClient client, String databaseName) {
        return client.listDatabaseNames()
            .into(new java.util.ArrayList<>())
            .contains(databaseName);
    }
    
    public static boolean collectionExists(MongoClient client, String databaseName, String collectionName) {
        return client.getDatabase(databaseName)
            .listCollectionNames()
            .into(new java.util.ArrayList<>())
            .contains(collectionName);
    }
    
    public static void waitForReplicaSet(MongoClient client) throws InterruptedException {
        // Wait for replica set to be ready
        int maxAttempts = 30;
        int attempt = 0;
        
        while (attempt < maxAttempts) {
            try {
                // Try to run a simple command
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                Thread.sleep(1000);
                
                // Check replica set status
                Document result = client.getDatabase("admin")
                    .runCommand(new Document("replSetGetStatus", 1));
                
                if (result.getInteger("ok") == 1) {
                    break;
                }
            } catch (Exception e) {
                // Replica set not ready yet
            }
            
            attempt++;
            Thread.sleep(2000);
        }
        
        if (attempt >= maxAttempts) {
            throw new RuntimeException("Replica set failed to become ready within timeout");
        }
    }
}