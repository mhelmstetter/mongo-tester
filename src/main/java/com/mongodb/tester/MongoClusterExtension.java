package com.mongodb.tester;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.launcher.*;
import com.mongodb.launcher.atlas.AtlasClusterLauncher;
import com.mongodb.launcher.local.LocalClusterLauncher;
import org.junit.jupiter.api.extension.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class MongoClusterExtension implements BeforeAllCallback, AfterAllCallback, 
                                             BeforeEachCallback, AfterEachCallback, 
                                             ParameterResolver {
    
    private static final Logger logger = LoggerFactory.getLogger(MongoClusterExtension.class);
    private static final String CLUSTER_INSTANCE_KEY = "cluster_instance";
    private static final String MONGO_CLIENT_KEY = "mongo_client";
    
    private final ClusterManager clusterManager;
    private final ConcurrentHashMap<String, ClusterInstance> clusters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MongoClient> clients = new ConcurrentHashMap<>();
    
    public MongoClusterExtension() {
        this.clusterManager = new ClusterManager(List.of(
            new AtlasClusterLauncher(),
            new LocalClusterLauncher()
        ));
    }
    
    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
        MongoClusterTest annotation = findAnnotation(context);
        if (annotation != null) {
            startCluster(context, annotation);
        }
    }
    
    @Override
    public void afterAll(ExtensionContext context) throws Exception {
        String key = getClusterKey(context);
        ClusterInstance instance = clusters.get(key);
        if (instance != null) {
            stopCluster(key, instance);
        }
    }
    
    @Override
    public void beforeEach(ExtensionContext context) throws Exception {
        MongoClusterTest annotation = findAnnotation(context);
        if (annotation != null && !clusters.containsKey(getClusterKey(context))) {
            startCluster(context, annotation);
        }
    }
    
    @Override
    public void afterEach(ExtensionContext context) throws Exception {
        MongoClusterTest annotation = findAnnotation(context);
        if (annotation != null && isMethodLevel(context)) {
            String key = getClusterKey(context);
            ClusterInstance instance = clusters.get(key);
            if (instance != null) {
                stopCluster(key, instance);
            }
        }
    }
    
    @Override
    public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) 
            throws ParameterResolutionException {
        Class<?> type = parameterContext.getParameter().getType();
        return type == MongoClient.class || type == ClusterInstance.class;
    }
    
    @Override
    public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) 
            throws ParameterResolutionException {
        Class<?> type = parameterContext.getParameter().getType();
        String key = getClusterKey(extensionContext);
        
        if (type == MongoClient.class) {
            return clients.get(key);
        } else if (type == ClusterInstance.class) {
            return clusters.get(key);
        }
        
        throw new ParameterResolutionException("Unsupported parameter type: " + type);
    }
    
    private void startCluster(ExtensionContext context, MongoClusterTest annotation) throws ClusterLaunchException {
        String key = getClusterKey(context);
        
        if (clusters.containsKey(key)) {
            return; // Already started
        }
        
        logger.info("Starting cluster for test: {}", key);
        
        ClusterSpec spec = createClusterSpec(annotation, context);
        ClusterInstance instance = clusterManager.launch(spec);
        
        clusters.put(key, instance);
        
        // Create MongoClient
        MongoClient client = MongoClients.create(instance.getConnectionString());
        clients.put(key, client);
        
        // Store in context for parameter injection
        context.getStore(ExtensionContext.Namespace.GLOBAL).put(CLUSTER_INSTANCE_KEY, instance);
        context.getStore(ExtensionContext.Namespace.GLOBAL).put(MONGO_CLIENT_KEY, client);
        
        logger.info("Cluster started successfully: {}", instance.getId());
    }
    
    private void stopCluster(String key, ClusterInstance instance) {
        try {
            logger.info("Stopping cluster: {}", instance.getId());
            
            MongoClient client = clients.remove(key);
            if (client != null) {
                client.close();
            }
            
            clusterManager.destroy(instance);
            clusters.remove(key);
            
            logger.info("Cluster stopped: {}", instance.getId());
        } catch (Exception e) {
            logger.error("Failed to stop cluster: " + instance.getId(), e);
        }
    }
    
    private ClusterSpec createClusterSpec(MongoClusterTest annotation, ExtensionContext context) {
        String name = annotation.name().isEmpty() ? 
            context.getDisplayName().replaceAll("[^a-zA-Z0-9-]", "-") : 
            annotation.name();
        
        if (annotation.type() == MongoClusterTest.ClusterType.ATLAS) {
            AtlasClusterSpec spec = new AtlasClusterSpec(name, annotation.mongoVersion());
            if (!annotation.projectId().isEmpty()) {
                spec.setProjectId(annotation.projectId());
            }
            spec.setInstanceSize(annotation.instanceSize());
            return spec;
        } else {
            LocalClusterSpec spec = new LocalClusterSpec(name, annotation.mongoVersion());
            spec.setPort(annotation.port());
            spec.setReplicaSetSize(annotation.replicaSetSize());
            spec.setEnableAuth(annotation.enableAuth());
            
            switch (annotation.topology()) {
                case REPLICA_SET:
                    spec.setTopology(LocalClusterSpec.LocalTopology.REPLICA_SET);
                    break;
                case SHARDED:
                    spec.setTopology(LocalClusterSpec.LocalTopology.SHARDED);
                    break;
                default:
                    spec.setTopology(LocalClusterSpec.LocalTopology.STANDALONE);
            }
            
            return spec;
        }
    }
    
    private MongoClusterTest findAnnotation(ExtensionContext context) {
        return context.getTestClass()
            .map(testClass -> testClass.getAnnotation(MongoClusterTest.class))
            .or(() -> context.getTestMethod()
                .map(method -> method.getAnnotation(MongoClusterTest.class)))
            .orElse(null);
    }
    
    private String getClusterKey(ExtensionContext context) {
        return context.getTestClass().map(Class::getName).orElse("unknown") + 
               "#" + context.getTestMethod().map(Method::getName).orElse("class");
    }
    
    private boolean isMethodLevel(ExtensionContext context) {
        return context.getTestMethod().isPresent();
    }
}