package io.github.mostavassoli.streamjack.ciroute;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Decides which CI jobs a change needs. Everything that is not clearly safe to skip gets the full run.
 *
 * <p>CI starts this file directly with {@code java CiRoute.java}, so it must not use other classes or libraries.
 */
public final class CiRoute {

    enum Mode { FULL, DOCS, REUSE }

    record Decision(Mode mode, String reason) {
    }

    /** What GitHub says about this run. {@code before} is the old tip of the branch, for a push only. */
    record Event(String name, String repository, String before) {
    }

    record Change(String status, String path) {
    }

    /** Runs git or gh and returns its output. Fails if the command does. */
    interface Commands {
        String run(String... command) throws IOException;
    }

    private static final Set<String> CONSUMER_SAMPLES = Set.of("sample.yaml", "orders-postgres.yaml");
    private static final Set<String> RELEASE_ASSETS =
            Set.of("streamjack-consumer-cli.jar", "streamjack-kafka-all.jar", "sample.yaml", "orders-postgres.yaml");
    private static final Set<String> LONG_JOBS = Set.of("build", "explore", "verified");
    private static final Pattern COMMIT = Pattern.compile("[0-9a-f]{40}");
    private static final Pattern RELEASE = Pattern.compile("\\d+\\.\\d+\\.\\d+");
    private static final Pattern PROJECT_VERSION =
            Pattern.compile("<artifactId>streamjack-parent</artifactId>\\s*<version>([^<]+)</version>");
    private static final Pattern LINK =
            Pattern.compile("\\]\\(([^)\\s]+)\\)|(?:href|src|srcset)=\"([^\"]+)\"");
    private static final Pattern DOWNLOAD = Pattern.compile("/releases/(?:latest/download|download/[^/]+)/([^/?#]+)$");
    private static final Pattern RUN_JAR = Pattern.compile("java\\h+-jar\\h+(\\S+)(?:\\h+run\\h+(\\S+))?");

    private final Commands commands;

    CiRoute(Commands commands) {
        this.commands = commands;
    }

    public static void main(String[] args) throws IOException {
        var command = args.length == 1 ? args[0] : "";
        switch (command) {
            case "route" -> route();
            case "readme" -> {
                var problems = readmeProblems(Path.of(""));
                problems.forEach(System.err::println);
                if (!problems.isEmpty()) {
                    System.exit(1);
                }
                System.out.println("README.md: links and download names are fine");
            }
            default -> {
                System.err.println("Usage: java CiRoute.java route|readme");
                System.exit(2);
            }
        }
    }

    private static void route() throws IOException {
        var event = new Event(env("GITHUB_EVENT_NAME"), env("GITHUB_REPOSITORY"), env("PUSH_BEFORE"));
        var decision = new CiRoute(CiRoute::execute).decide(event);
        var mode = decision.mode().name().toLowerCase(Locale.ROOT);
        var text = "CI route: " + mode + ". " + decision.reason();
        System.out.println(text);
        append("GITHUB_STEP_SUMMARY", text);
        append("GITHUB_OUTPUT", "mode=" + mode);
    }

    Decision decide(Event event) {
        try {
            var base = base(event);
            var changes = changes(base);
            if (isReadmeChange(changes)) {
                // Otherwise a README change would turn a broken main green.
                if (event.name().equals("push") && !isVerified(event.repository(), base)) {
                    return new Decision(Mode.FULL, "Only the README changed, but CI did not pass for " + base + ".");
                }
                return new Decision(Mode.DOCS, "Only README.md and openspec/ changed.");
            }
            if (!event.name().equals("push")) {
                return new Decision(Mode.FULL, "The change is more than the README.");
            }
            var notRelease = whyNotVersionOnly(base, changes);
            if (notRelease != null) {
                return new Decision(Mode.FULL, notRelease);
            }
            return reuse(event.repository());
        } catch (IOException | RuntimeException e) {
            return new Decision(Mode.FULL, "Could not decide: " + e.getMessage());
        }
    }

    private String base(Event event) throws IOException {
        if (event.name().equals("push")) {
            if (!COMMIT.matcher(event.before()).matches() || event.before().chars().allMatch(c -> c == '0')) {
                throw new IllegalStateException("the push names no previous commit");
            }
            return event.before();
        }
        if (event.name().equals("pull_request")) {
            // GitHub checks out the merge of the pull request into its base, so the first parent is the base.
            commit("HEAD^2");
            return commit("HEAD^1");
        }
        throw new IllegalStateException("unknown event " + event.name());
    }

    private String commit(String name) throws IOException {
        return commands.run("git", "rev-parse", "--verify", name + "^{commit}").strip();
    }

    /** A rename counts as a deletion and an addition, so that both paths are judged. */
    private List<Change> changes(String base) throws IOException {
        var fields = commands.run("git", "diff", "--no-renames", "--name-status", "-z", base, "HEAD").split("\0");
        var changes = new ArrayList<Change>();
        for (int i = 0; i + 1 < fields.length; i += 2) {
            changes.add(new Change(fields[i], fields[i + 1]));
        }
        return changes;
    }

    private static boolean isReadmeChange(List<Change> changes) {
        return changes.contains(new Change("M", "README.md")) && changes.stream()
                .allMatch(change -> change.path().equals("README.md") || change.path().startsWith("openspec/"));
    }

    /** A docs run on main also needs this, so there is always a full run, or a reused one, at the start of the chain. */
    private boolean isVerified(String repository, String commit) throws IOException {
        for (var run : rows("repos/" + repository + "/actions/workflows/ci.yml/runs?event=push&branch=main&head_sha="
                + commit, ".workflow_runs[] | [.id] | @tsv", 1)) {
            if ("success".equals(jobResults(repository, run[0]).get("verified"))) {
                return true;
            }
        }
        return false;
    }

    /** Returns null if the project version changed, and nothing else except documentation. */
    private String whyNotVersionOnly(String base, List<Change> changes) throws IOException {
        var before = version(base);
        var after = version("HEAD");
        if (before.equals(after) || !RELEASE.matcher(before).matches() || !RELEASE.matcher(after).matches()) {
            return "Not a release: the version went from " + before + " to " + after + ".";
        }
        for (var change : changes) {
            var path = change.path();
            if (path.startsWith(".github/workflows/")) {
                return "Not a version-only release: " + path + " changed.";
            }
            if (path.endsWith(".md") || path.startsWith("openspec/") || path.startsWith(".github/ISSUE_TEMPLATE/")) {
                continue;
            }
            if (!change.status().equals("M") || !file(base, path).replace(before, after).equals(file("HEAD", path))) {
                return "Not a version-only release: " + path + " has other changes.";
            }
        }
        return null;
    }

    private String version(String commit) throws IOException {
        var matcher = PROJECT_VERSION.matcher(file(commit, "pom.xml"));
        if (!matcher.find()) {
            throw new IllegalStateException("no project version in pom.xml of " + commit);
        }
        return matcher.group(1);
    }

    private String file(String commit, String path) throws IOException {
        return commands.run("git", "show", commit + ":" + path);
    }

    /** Looks for a full run of the merged pull request that tested exactly the files that are now on main. */
    private Decision reuse(String repository) throws IOException {
        var merged = commit("HEAD");
        var heads = new ArrayList<String>();
        for (var row : rows("repos/" + repository + "/commits/" + merged + "/pulls",
                ".[] | [.merged_at, .merge_commit_sha, .base.ref, .head.repo.full_name, .head.sha] | @tsv", 5)) {
            if (!row[0].isEmpty() && row[1].equals(merged) && row[2].equals("main") && row[3].equals(repository)) {
                heads.add(row[4]);
            }
        }
        if (heads.size() != 1) {
            return new Decision(Mode.FULL, "Found " + heads.size() + " merged pull requests of this repository.");
        }
        var head = heads.getFirst();
        var tree = commands.run("git", "rev-parse", "--verify", "HEAD^{tree}").strip();
        for (var artifact : rows("repos/" + repository + "/actions/artifacts?per_page=100&name=full-ci-" + tree,
                ".artifacts[] | [.expired, .workflow_run.id] | @tsv", 2)) {
            if (artifact[0].equals("false") && isFullRun(repository, artifact[1], head)) {
                return new Decision(Mode.REUSE, "Run " + artifact[1] + " of the pull request tested the same tree " + tree
                        + ".");
            }
        }
        return new Decision(Mode.FULL, "No full run of the pull request tested the tree " + tree + ".");
    }

    private boolean isFullRun(String repository, String run, String head) throws IOException {
        var path = "repos/" + repository + "/actions/runs/" + run;
        var facts = rows(path, "[.event, .path, .head_repository.full_name, .head_sha] | @tsv", 4);
        if (facts.size() != 1 || !List.of(facts.getFirst())
                .equals(List.of("pull_request", ".github/workflows/ci.yml", repository, head))) {
            return false;
        }
        var results = jobResults(repository, run);
        return LONG_JOBS.stream().allMatch(job -> "success".equals(results.get(job)));
    }

    private Map<String, String> jobResults(String repository, String run) throws IOException {
        var results = new HashMap<String, String>();
        for (var job : rows("repos/" + repository + "/actions/runs/" + run + "/jobs?filter=latest&per_page=100",
                ".jobs[] | [.name, .conclusion] | @tsv", 2)) {
            // Two jobs with the same name must both be good.
            results.merge(job[0], job[1], (one, other) -> one.equals(other) ? one : "mixed");
        }
        return results;
    }

    private List<String[]> rows(String path, String filter, int columns) throws IOException {
        var rows = new ArrayList<String[]>();
        for (var line : commands.run("gh", "api", path, "--jq", filter).split("\r?\n")) {
            if (line.isEmpty()) {
                continue;
            }
            var row = line.split("\t", -1);
            if (row.length != columns) {
                throw new IllegalStateException("unexpected answer from GitHub for " + path);
            }
            rows.add(row);
        }
        return rows;
    }

    /** Checks the links inside the repository, and the names of the files to download. */
    static List<String> readmeProblems(Path root) throws IOException {
        var base = root.toAbsolutePath().normalize();
        var text = Files.readString(base.resolve("README.md"));
        var problems = new ArrayList<String>();
        var links = LINK.matcher(text);
        while (links.find()) {
            var link = links.group(1) != null ? links.group(1) : links.group(2);
            var download = DOWNLOAD.matcher(link);
            if (download.find()) {
                if (!RELEASE_ASSETS.contains(download.group(1))) {
                    problems.add("Not a release file: " + link);
                }
            } else if (!link.matches("[a-zA-Z][a-zA-Z0-9+.-]*:.*")) {
                var parts = link.split("#", 2);
                var target = parts[0].isEmpty() ? base.resolve("README.md") : base.resolve(parts[0]).normalize();
                if (!target.startsWith(base) || !Files.exists(target)) {
                    problems.add("Broken link: " + link);
                } else if (parts.length == 2 && target.toString().endsWith(".md")
                        && !anchors(Files.readString(target)).contains(parts[1])) {
                    problems.add("No such heading: " + link);
                }
            }
        }
        var jars = RUN_JAR.matcher(text);
        while (jars.find()) {
            var fine = jars.group(2) == null ? RELEASE_ASSETS.contains(jars.group(1))
                    : jars.group(1).equals("streamjack-consumer-cli.jar") && CONSUMER_SAMPLES.contains(jars.group(2));
            if (!fine) {
                problems.add("Not a release file: " + jars.group());
            }
        }
        return problems;
    }

    /** The anchors that GitHub makes for headings, and the ones written by hand. */
    private static Set<String> anchors(String markdown) {
        var anchors = new HashSet<String>();
        Map<String, Integer> seen = new HashMap<>();
        var inCode = false;
        for (var line : markdown.split("\r?\n")) {
            if (line.startsWith("```")) {
                inCode = !inCode;
            } else if (!inCode && line.matches("#{1,6} .*")) {
                var slug = line.replaceFirst("#+ +", "").strip()
                        .replaceAll("\\[([^]]*)]\\([^)]*\\)", "$1")
                        .toLowerCase(Locale.ROOT)
                        .replaceAll("[^\\p{L}\\p{N}_ -]", "")
                        .replace(' ', '-');
                var count = seen.merge(slug, 1, Integer::sum);
                anchors.add(count == 1 ? slug : slug + "-" + (count - 1));
            }
        }
        var names = Pattern.compile("<a (?:name|id)=\"([^\"]+)\"").matcher(markdown);
        while (names.find()) {
            anchors.add(names.group(1));
        }
        return anchors;
    }

    static String execute(String... command) throws IOException {
        var process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        process.getOutputStream().close();
        var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        try {
            var exit = process.waitFor();
            if (exit != 0) {
                throw new IOException(command[0] + " " + command[1] + " ended with " + exit);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
        return output;
    }

    private static String env(String name) {
        var value = System.getenv(name);
        return value == null ? "" : value;
    }

    private static void append(String variable, String line) throws IOException {
        var file = env(variable);
        if (!file.isEmpty()) {
            Files.writeString(Path.of(file), line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }
}
