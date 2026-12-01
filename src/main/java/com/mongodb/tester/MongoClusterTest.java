package com.mongodb.tester;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface MongoClusterTest {
    
    String name() default "";
    
    ClusterType type() default ClusterType.LOCAL;
    
    String mongoVersion() default "7.0";
    
    LocalTopology topology() default LocalTopology.STANDALONE;
    
    int replicaSetSize() default 3;
    
    int port() default 27017;
    
    String projectId() default "";
    
    String instanceSize() default "M10";
    
    boolean enableAuth() default false;
    
    String[] additionalOptions() default {};
    
    enum ClusterType {
        LOCAL, ATLAS
    }
    
    enum LocalTopology {
        STANDALONE, REPLICA_SET, SHARDED
    }
}