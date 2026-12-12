import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.flink.AbstractTestFlinkContainer;
import org.apache.seatunnel.e2e.common.container.flink.Flink13Container;
import org.apache.seatunnel.e2e.common.container.flink.Flink15Container;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Check only (#13775 review 6308845226), never committed to SeaTunnel. On Flink 1.13 or 1.15: runs a
 * Kafka to Doris job with sink.enable-2pc = true on the SeaTunnel 3.1.0 release jars (Doris committer
 * replaced by one that does not commit, so the savepoint holds pre-committed transactions), stops it
 * with a savepoint, then restores that savepoint as is with the build of the PR. Checks the rows in
 * Doris and the final state of each held transaction.
 *
 * <p>args: flink version (13 or 15), staging dir of the old home, staging dir of the new home,
 * parallelism (source topic partitions, source and sink parallelism).
 */
public class DorisFlinkUpgradeCheck {

    private static final String MNT = "/tmp/seatunnel_mnt";
    private static final String SRC = "upg_src";
    private static final String DB = "upg";
    private static final String TABLE = "upg_sink";
    private static final String DORIS_HOST = "doris_e2e";
    private static final int ROWS = 200;
    private static final int OLD_ROWS = 150;
    private static final Pattern JOB_ID = Pattern.compile("(?i)(?:JobID|Job ID)[: ]+([0-9a-f]{32})");
    private static final HttpClient HTTP =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

    private static AbstractTestFlinkContainer flink;
    private static KafkaContainer kafka;
    private static GenericContainer<?> doris;
    private static Connection jdbc;
    private static String version;
    private static int parallelism;

    public static void main(String[] args) throws Exception {
        version = args[0];
        Path oldStage = Paths.get(args[1]);
        Path newStage = Paths.get(args[2]);
        parallelism = Integer.parseInt(args[3]);
        int exit = 1;
        try {
            exit = run(oldStage, newStage);
        } catch (Throwable t) {
            log("ERROR " + t);
            t.printStackTrace(System.out);
        } finally {
            try {
                if (flink != null) {
                    flink.tearDown();
                }
            } catch (Throwable t) {
                log("tearDown flink: " + t);
            }
            if (jdbc != null) {
                jdbc.close();
            }
            if (doris != null) {
                doris.stop();
            }
            if (kafka != null) {
                kafka.stop();
            }
        }
        log("EXIT " + exit);
        System.exit(exit);
    }

    private static int run(Path oldStage, Path newStage) throws Exception {
        kafka =
                new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.0.9"))
                        .withNetwork(TestContainer.NETWORK)
                        .withNetworkAliases("kafkaCluster");
        kafka.start();
        startDoris();
        flink = "15".equals(version) ? new Flink15Container() : new Flink13Container();
        flink.startUp();
        log("Flink 1." + version + ", Kafka and Doris started");

        // startUp() recreated MNT, so the homes are copied in now.
        copyTree(oldStage, Paths.get(MNT, "old"));
        copyTree(newStage, Paths.get(MNT, "new"));
        // The Doris catalog of the sink needs the MySQL driver, as in DorisIT.
        Path driver = Paths.get(com.mysql.cj.jdbc.Driver.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        for (String home : Arrays.asList("old", "new")) {
            Path lib = Paths.get(MNT, home, "plugins", "jdbc", "lib");
            Files.createDirectories(lib);
            Files.copy(driver, lib.resolve(driver.getFileName()));
        }
        Files.createDirectories(Paths.get(MNT, "flink-savepoints"));
        // The Flink processes run as the image's user and write here.
        openUp(Paths.get(MNT));
        exec("cp -r /tmp/seatunnel/starter/logging " + MNT + "/old/starter/ && cp -r /tmp/seatunnel/starter/logging " + MNT + "/new/starter/");
        log("homes: " + exec("ls -l " + MNT + "/old/starter " + MNT + "/old/connectors " + MNT + "/new/starter " + MNT + "/new/connectors " + MNT + "/new/plugins/jdbc/lib"));
        // The Kafka source enumerator of this branch ignores its restored state on Flink (#13962), so a
        // restored job also gets a second split of each partition. The new job starts such new splits
        // at latest: they then read nothing, and the restored split alone continues from the savepoint.
        Files.write(Paths.get(MNT, "job-old.conf"), jobConf("earliest", 86400000).getBytes(StandardCharsets.UTF_8));
        Files.write(Paths.get(MNT, "job-new.conf"), jobConf("latest", 5000).getBytes(StandardCharsets.UTF_8));
        openUp(Paths.get(MNT, "job-old.conf"));
        openUp(Paths.get(MNT, "job-new.conf"));

        try (AdminClient admin = AdminClient.create(kafkaProps())) {
            admin.createTopics(Arrays.asList(new NewTopic(SRC, parallelism, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }

        // A. the 3.1.0 job writes 150 rows into open Doris loads, no checkpoint yet
        produce(0, OLD_ROWS);
        String oldJob = submit("old", null);
        log("STEP A old job " + oldJob + " state " + (oldJob == null ? "NOT SUBMITTED" : jobState(oldJob)));
        if (oldJob == null) {
            throw new IllegalStateException("the old job was not submitted");
        }
        awaitSourceRecords(oldJob, OLD_ROWS, 240);
        String checkpoints = rest("GET", "/jobs/" + oldJob + "/checkpoints", null);
        Matcher counts = Pattern.compile("\"counts\":\\{[^}]*}").matcher(checkpoints);
        String count = counts.find() ? counts.group() : checkpoints;
        log("STEP A checkpoints " + count + ", visible rows " + rows().size());
        if (!count.contains("\"total\":0")) {
            throw new IllegalStateException("a checkpoint ran before the savepoint, run the check again");
        }

        // B. stop with a savepoint; the 3.1.0 writer pre-commits, the replaced committer does not commit
        String savepoint = stopWithSavepoint(oldJob);
        log("STEP B savepoint " + savepoint + ", old job state " + jobState(oldJob));
        Thread.sleep(5000);
        int visibleAfterStop = rows().size();
        List<Map<String, String>> running = transactions("running");
        log("STEP B running transactions " + running);
        List<Map<String, String>> held =
                running.stream().filter(t -> "PRECOMMITTED".equals(t.get("TransactionStatus"))).collect(Collectors.toList());
        log("STEP B visible rows after stop: " + visibleAfterStop + " (must be 0), pre-committed transactions " + held.size()
                + " (must be " + parallelism + ")");
        if (visibleAfterStop != 0 || held.size() != parallelism) {
            throw new IllegalStateException("the savepoint does not hold one pending transaction per writer, the check proves nothing");
        }

        // C. rows written while the job is stopped
        produce(OLD_ROWS, ROWS);

        // D. build of the PR, strict restore
        String newJob = submit("new", savepoint);
        Thread.sleep(30000);
        String state = newJob == null ? "NOT SUBMITTED" : jobState(newJob);
        log("RESULT restore: job " + newJob + " state " + state);
        if (newJob == null || !"RUNNING".equals(state)) {
            if (newJob != null) {
                log("RESULT exceptions: " + rootException(newJob));
                cancelQuietly(newJob);
            }
            return 1;
        }
        boolean exact = awaitExactly(180);
        List<String> finalRows = rows();
        log("RESULT rows " + finalRows.size() + ", exactly r-000..r-199 once: " + exact + ", missing " + missing(finalRows)
                + ", not exactly once " + notOnce(finalRows));
        boolean allVisible = true;
        for (Map<String, String> t : held) {
            Map<String, String> now = transaction(t.get("TransactionId"));
            String status = now == null ? "UNKNOWN" : now.get("TransactionStatus");
            log("RESULT held transaction " + t.get("TransactionId") + " label " + t.get("Label") + " is now " + status
                    + (now == null ? "" : ", " + now));
            allVisible &= "VISIBLE".equals(status);
        }
        log("RESULT finished transactions " + transactions("finished"));
        log("RESULT exceptions: " + rootException(newJob));
        cancel(newJob);
        boolean pass = exact && allVisible;
        log("RESULT " + (pass ? "PASS" : "FAIL") + ": rows exactly once " + exact + ", every held transaction VISIBLE " + allVisible);
        return pass ? 0 : 1;
    }

    private static void startDoris() throws Exception {
        doris =
                new GenericContainer<>(DockerImageName.parse("apache/doris:doris-all-in-one-2.1.0"))
                        .withNetwork(TestContainer.NETWORK)
                        .withNetworkAliases(DORIS_HOST)
                        .withExposedPorts(9030, 8030, 8040)
                        .withPrivilegedMode(true)
                        .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(10)));
        doris.start();
        String url = "jdbc:mysql://" + doris.getHost() + ":" + doris.getMappedPort(9030) + "/?useSSL=false";
        long deadline = System.currentTimeMillis() + 360000;
        while (jdbc == null) {
            try {
                jdbc = DriverManager.getConnection(url, "root", "");
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(5000);
            }
        }
        // As in AbstractDorisIT: the image registers its BE as 127.0.0.1, which other containers cannot reach.
        List<Map<String, String>> backends = query("SHOW BACKENDS");
        if (backends.stream().anyMatch(b -> "127.0.0.1".equals(b.get("Host")))) {
            List<Map<String, String>> frontends = query("SHOW FRONTENDS");
            String feIp = frontends.get(frontends.size() - 1).get("Host");
            update("ALTER SYSTEM DROPP BACKEND \"127.0.0.1:9050\"");
            update("ALTER SYSTEM ADD BACKEND \"" + feIp + ":9050\"");
        }
        deadline = System.currentTimeMillis() + 360000;
        while (true) {
            List<Map<String, String>> be = query("SHOW BACKENDS");
            boolean ready = !be.isEmpty() && "true".equalsIgnoreCase(be.get(0).get("Alive"))
                    && !"0.000".equals(String.valueOf(be.get(0).get("TotalCapacity")).trim());
            if (ready) {
                log("Doris BE ready: " + be.get(0).get("Host") + " " + be.get(0).get("TotalCapacity"));
                break;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Doris BE not ready: " + be);
            }
            Thread.sleep(2000);
        }
        update("CREATE DATABASE IF NOT EXISTS " + DB);
        deadline = System.currentTimeMillis() + 180000;
        while (true) {
            try {
                // DUPLICATE KEY keeps every loaded row, so a row loaded twice shows up twice.
                update("CREATE TABLE IF NOT EXISTS " + DB + "." + TABLE + " (content VARCHAR(32)) DUPLICATE KEY(content)"
                        + " DISTRIBUTED BY HASH(content) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
                break;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                log("create table: " + e.getMessage());
                Thread.sleep(5000);
            }
        }
        log("Doris table " + DB + "." + TABLE + " created");
    }

    private static String jobConf(String startMode, long checkpointInterval) {
        return String.join(
                "\n",
                "env {",
                "  parallelism = " + parallelism,
                "  job.mode = \"STREAMING\"",
                "  checkpoint.interval = " + checkpointInterval,
                "  checkpoint.timeout = 60000",
                "}",
                "source {",
                "  Kafka {",
                "    bootstrap.servers = \"kafkaCluster:9092\"",
                "    topic = \"" + SRC + "\"",
                "    consumer.group = \"upg_group\"",
                "    format = text",
                "    start_mode = " + startMode,
                "    kafka.config = {",
                "      auto.offset.reset = \"earliest\"",
                "      enable.auto.commit = \"false\"",
                "    }",
                "  }",
                "}",
                "sink {",
                "  Doris {",
                "    fenodes = \"" + DORIS_HOST + ":8030\"",
                "    username = root",
                "    password = \"\"",
                "    database = \"" + DB + "\"",
                "    table = \"" + TABLE + "\"",
                "    sink.enable-2pc = \"true\"",
                "    sink.label-prefix = \"upg\"",
                "    schema_save_mode = \"ERROR_WHEN_SCHEMA_NOT_EXIST\"",
                "    data_save_mode = \"APPEND_DATA\"",
                "    doris.config = {",
                "      format = \"json\"",
                "      read_json_by_line = \"true\"",
                "    }",
                "  }",
                "}",
                "");
    }

    private static String submit(String home, String savepoint) throws Exception {
        StringBuilder cmd = new StringBuilder("bash " + MNT + "/" + home + "/bin/start-seatunnel-flink-" + version + "-connector-v2.sh -d");
        // On the 1.15.3 image, flink run -s dies with NoSuchMethodError (old commons-cli from the
        // hadoop uber jar), while the -D savepoint path works.
        if (savepoint != null) {
            cmd.append("15".equals(version) ? " -Dexecution.savepoint.path=" : " -s ").append(savepoint);
        }
        cmd.append(" --config ").append(MNT).append("/job-").append(home).append(".conf --name upg_").append(home).append(" 2>&1");
        String out = exec(cmd.toString());
        log("submit " + home + (savepoint == null ? "" : " from savepoint (strict)") + " output tail:\n" + tail(out, 25));
        Matcher m = JOB_ID.matcher(out);
        return m.find() ? m.group(1) : null;
    }

    /**
     * Waits until the job has handed the given number of records to its sink writers: the larger of
     * the source operators' numRecordsOut and the writer operators' numRecordsIn. If the Flink
     * version reports neither, it logs the metric names and waits the whole time instead.
     */
    private static void awaitSourceRecords(String jobId, int records, int seconds) throws Exception {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        long seen = -1;
        while (System.currentTimeMillis() < deadline) {
            seen = recordsToWriters(jobId, false);
            if (seen >= records) {
                log("STEP A records handed to the writers: " + seen);
                return;
            }
            Thread.sleep(2000);
        }
        if (seen < 0) {
            recordsToWriters(jobId, true);
            log("STEP A no record metric found, waited " + seconds + " s instead");
            return;
        }
        throw new IllegalStateException("the writers got " + seen + " records, expected " + records);
    }

    private static long recordsToWriters(String jobId, boolean logNames) throws Exception {
        long best = -1;
        Pattern wanted = Pattern.compile("(?i).*(source.*\\.numRecordsOut|writer.*\\.numRecordsIn)");
        Matcher v = Pattern.compile("\"id\":\"([0-9a-f]{32})\",\"name\":\"([^\"]*)\"").matcher(rest("GET", "/jobs/" + jobId, null));
        while (v.find()) {
            String base = "/jobs/" + jobId + "/vertices/" + v.group(1) + "/subtasks/metrics";
            String list = rest("GET", base, null);
            if (logNames) {
                log("metrics of vertex " + v.group(2) + ": " + list);
            }
            Matcher ids = Pattern.compile("\"id\":\"([^\"]*)\"").matcher(list);
            while (ids.find()) {
                if (!wanted.matcher(ids.group(1)).matches()) {
                    continue;
                }
                String r = rest("GET", base + "?get=" + java.net.URLEncoder.encode(ids.group(1), "UTF-8") + "&agg=sum", null);
                Matcher sum = Pattern.compile("\"sum\":([0-9.]+)").matcher(r);
                if (sum.find()) {
                    best = Math.max(best, (long) Double.parseDouble(sum.group(1)));
                }
            }
        }
        return best;
    }

    private static String stopWithSavepoint(String jobId) throws Exception {
        String body = "{\"targetDirectory\":\"file://" + MNT + "/flink-savepoints\",\"drain\":false}";
        String resp = rest("POST", "/jobs/" + jobId + "/stop", body);
        String trigger = field(resp, "request-id");
        long deadline = System.currentTimeMillis() + 180000;
        while (System.currentTimeMillis() < deadline) {
            String status = rest("GET", "/jobs/" + jobId + "/savepoints/" + trigger, null);
            if (status.contains("\"COMPLETED\"")) {
                String location = field(status, "location");
                if (location == null) {
                    throw new IllegalStateException("stop with savepoint failed: " + status);
                }
                return location;
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("stop with savepoint timed out");
    }

    private static String jobState(String jobId) throws Exception {
        return field(rest("GET", "/jobs/" + jobId, null), "state");
    }

    private static String rootException(String jobId) throws Exception {
        String r = rest("GET", "/jobs/" + jobId + "/exceptions", null);
        return r.length() > 3000 ? r.substring(0, 3000) : r;
    }

    private static void cancel(String jobId) throws Exception {
        rest("PATCH", "/jobs/" + jobId + "?mode=cancel", null);
    }

    private static void cancelQuietly(String jobId) {
        try {
            cancel(jobId);
        } catch (Exception e) {
            log("cancel " + jobId + ": " + e);
        }
    }

    private static String rest(String method, String path, String body) throws Exception {
        HttpRequest.Builder b =
                HttpRequest.newBuilder(URI.create("http://" + flink.getJobManagerHost() + ":" + flink.getJobManagerRestPort() + path))
                        .timeout(Duration.ofSeconds(30))
                        .header("Content-Type", "application/json")
                        .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString()).body();
    }

    private static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(name) + "\"\\s*:\\s*\"([^\"]*)\"").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    private static String exec(String command) throws Exception {
        return flink.executeJobManagerInnerCommand(command);
    }

    private static void produce(int from, int to) throws Exception {
        Properties p = kafkaProps();
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("acks", "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = from; i < to; i++) {
                producer.send(new ProducerRecord<String, String>(SRC, i % parallelism, null, String.format("r-%03d", i))).get(30, TimeUnit.SECONDS);
            }
        }
    }

    /** The rows a query sees in the Doris table, so only rows of VISIBLE transactions. */
    private static List<String> rows() throws Exception {
        return query("SELECT content FROM " + DB + "." + TABLE).stream().map(r -> r.get("content")).collect(Collectors.toList());
    }

    private static List<Map<String, String>> transactions(String state) throws Exception {
        String dbId = null;
        for (Map<String, String> db : query("SHOW PROC '/transactions'")) {
            String name = db.get("DbName");
            if (name != null && (name.equals(DB) || name.endsWith(":" + DB))) {
                dbId = db.get("DbId");
            }
        }
        if (dbId == null) {
            throw new IllegalStateException("no transaction list for database " + DB);
        }
        return query("SHOW PROC '/transactions/" + dbId + "/" + state + "'");
    }

    private static Map<String, String> transaction(String id) throws Exception {
        List<Map<String, String>> r = query("SHOW TRANSACTION FROM " + DB + " WHERE ID = " + id);
        return r.isEmpty() ? null : r.get(0);
    }

    private static List<Map<String, String>> query(String sql) throws Exception {
        List<Map<String, String>> result = new ArrayList<>();
        try (Statement s = jdbc.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                Map<String, String> row = new LinkedHashMap<>();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    row.put(md.getColumnLabel(i), rs.getString(i));
                }
                result.add(row);
            }
        }
        return result;
    }

    private static void update(String sql) throws Exception {
        try (Statement s = jdbc.createStatement()) {
            s.execute(sql);
        }
    }

    private static boolean awaitExactly(int seconds) throws Exception {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        List<String> values = rows();
        while (values.size() < ROWS && System.currentTimeMillis() < deadline) {
            Thread.sleep(2000);
            values = rows();
        }
        // A duplicate load would arrive with the next checkpoint, so wait for a few more of them.
        Thread.sleep(20000);
        values = rows();
        return values.size() == ROWS && new TreeSet<>(values).size() == ROWS && missing(values).isEmpty();
    }

    private static Map<String, Long> notOnce(List<String> values) {
        Map<String, Long> counts = values.stream().collect(Collectors.groupingBy(v -> v, TreeMap::new, Collectors.counting()));
        counts.values().removeIf(c -> c == 1L);
        return counts;
    }

    private static Set<String> missing(List<String> values) {
        Set<String> expected = new TreeSet<>();
        for (int i = 0; i < ROWS; i++) {
            expected.add(String.format("r-%03d", i));
        }
        expected.removeAll(values);
        return expected;
    }

    private static Properties kafkaProps() {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka.getBootstrapServers());
        return p;
    }

    private static void copyTree(Path from, Path to) throws IOException {
        try (Stream<Path> paths = Files.walk(from)) {
            for (Path src : paths.collect(Collectors.toList())) {
                Path dst = to.resolve(from.relativize(src).toString());
                if (Files.isDirectory(src)) {
                    Files.createDirectories(dst);
                } else {
                    Files.copy(src, dst);
                }
            }
        }
    }

    private static void openUp(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.collect(Collectors.toList())) {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwxrwxrwx"));
            }
        }
    }

    private static String tail(String s, int lines) {
        String[] all = s.split("\n");
        return String.join("\n", Arrays.copyOfRange(all, Math.max(0, all.length - lines), all.length));
    }

    private static void log(String s) {
        System.out.println("UPG[doris 1." + version + " p" + parallelism + "] " + s);
    }
}
