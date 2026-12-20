package com.sid.app.kinesis.support;

import java.time.Duration;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Starts the Docker containers of the integration tests, ONCE per test run, and shares them between all test classes
 * (starting MongoDB takes a few seconds, LocalStack longer). Testcontainers removes them when the tests end.
 *
 * <p>The image versions come from the file ".env" (the same one docker-compose uses). Gradle passes them in as the
 * system properties {@code it.mongo.image} and {@code it.localstack.image}.
 */
public final class TestContainers {

    private static final int MONGO_PORT = 27017;
    private static final int LOCALSTACK_PORT = 4566;

    private static GenericContainer<?> mongo;
    private static GenericContainer<?> localStack;

    private TestContainers() {
    }

    /** URL of the test MongoDB, including the database name, for example mongodb://localhost:55012/device_details_it. */
    public static synchronized String mongoUri(String database) {
        if (mongo == null) {
            mongo = new GenericContainer<>(DockerImageName.parse(System.getProperty("it.mongo.image", "mongo:7")))
                    .withExposedPorts(MONGO_PORT)
                    .waitingFor(Wait.forLogMessage(".*[Ww]aiting for connections.*", 1))
                    .withStartupTimeout(Duration.ofMinutes(2));
            mongo.start();
            stopAtEndOfTestRun(mongo);
        }
        return "mongodb://" + mongo.getHost() + ":" + mongo.getMappedPort(MONGO_PORT) + "/" + database;
    }

    /** URL of the fake AWS (Kinesis, DynamoDB, CloudWatch), for example http://localhost:55013. */
    public static synchronized String localStackEndpoint() {
        if (localStack == null) {
            localStack = new GenericContainer<>(DockerImageName.parse(
                    System.getProperty("it.localstack.image", "localstack/localstack:4.1.1")))
                    .withEnv("SERVICES", "kinesis,dynamodb,cloudwatch")
                    .withExposedPorts(LOCALSTACK_PORT)
                    .waitingFor(Wait.forHttp("/_localstack/health").forPort(LOCALSTACK_PORT).forStatusCode(200))
                    .withStartupTimeout(Duration.ofMinutes(3));
            localStack.start();
            stopAtEndOfTestRun(localStack);
        }
        return "http://" + localStack.getHost() + ":" + localStack.getMappedPort(LOCALSTACK_PORT);
    }

    private static void stopAtEndOfTestRun(GenericContainer<?> container) {
        Runtime.getRuntime().addShutdownHook(new Thread(container::stop));
    }
}
