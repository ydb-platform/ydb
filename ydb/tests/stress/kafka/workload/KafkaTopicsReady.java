import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.RetriableException;

public class KafkaTopicsReady {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        config.put("bootstrap.servers", args[0]);
        int partitions = Integer.parseInt(args[1]);
        List<String> topics = Arrays.asList(args).subList(2, args.length);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        Exception lastError = null;
        Admin admin = Admin.create(config);
        try {
            do {
                try {
                    Map<String, TopicDescription> descriptions = admin.describeTopics(
                        topics, new DescribeTopicsOptions().timeoutMs(3000)).allTopicNames().get();
                    if (topics.stream().allMatch(name -> descriptions.get(name).partitions().size() == partitions
                            && descriptions.get(name).partitions().stream().allMatch(
                                p -> p.leader() != null && p.leader().id() >= 0))) {
                        return;
                    }
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof RetriableException)) {
                        throw e;
                    }
                    lastError = e;
                }
                Thread.sleep(250);
            } while (System.nanoTime() < deadline);
            throw new IllegalStateException("Kafka leaders did not become available for " + topics, lastError);
        } finally {
            admin.close(Duration.ofSeconds(1));
        }
    }
}
