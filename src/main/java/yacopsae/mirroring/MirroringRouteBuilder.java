package yacopsae.mirroring;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Header;
import org.apache.camel.builder.RouteBuilder;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.PullResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.*;

import static org.apache.camel.model.dataformat.JsonLibrary.Jackson;

@Component
public class MirroringRouteBuilder extends RouteBuilder {

    @Value("${github.token}")
    private String githubToken;

    @Value("${github.username}")
    private String githubUsername;

    @Value("${github.encrypt.password}")
    private String encryptPassword;

    @Value("${github.excluded}")
    private List<String> excludedRepos;

    private final Set<String> repositories = new HashSet<>();

    private final ObjectMapper objectMapper = new ObjectMapper();

    public boolean isExcludedRepo(@Header("name") String repo) {
        return excludedRepos.contains(repo);
    }

    @Override
    public void configure() {
        try {
            var client = HttpClient
                    .newBuilder()
                    .build();
            var request = HttpRequest.newBuilder()
                    .GET()
                    .header("Accept", "application/vnd.github+json")
                    .header("Authorization", "Bearer " + githubToken)
                    .uri(URI.create("https://api.github.com/users/" + githubUsername + "/repos"))
            .build();
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            var mapList = (List<Map>) objectMapper.readValue(response.body(), List.class);
            mapList.forEach(map -> {
                var name = map.get("name");
                repositories.add((String) name);
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        from("scheduler:every_12_hours?delay=12&timeUnit=HOURS")
            .to("http:1.gitea:4000/api/v1/repos/search?limit=100")
            .convertBodyTo(String.class)
            .unmarshal(Jackson.getDataFormatName())
            .setBody(exchange -> {
                var map = exchange.getIn().getBody(Map.class);
                return (List<Map>) map.get("data");
            })
            .split(body())
                .process(exchange -> {
                    var map = exchange.getIn().getBody(Map.class);
                    var url = map.get("clone_url");
                    var name = map.get("name");
                    var branch = map.get("default_branch");

                    exchange.getIn().setHeader("branch", branch);
                    exchange.getIn().setHeader("name", name);
                    exchange.getIn().setHeader("gitea_url", url);
                    exchange.getIn().setBody(url);
                })
                .choice()
                    .when(method(this, "isExcludedRepo"))
                        .log("Skip repository ${header.name} execution")
                    .otherwise()
                        .log("Start repository ${header.name} process")
                        .setHeader("origin_directory", simple("./clone/${header.name}"))
                        .doTry()
                            .log("Try to clone repository ${header.name}")
                            .toD("git:${header.origin_directory}?remoteName=origin&operation=clone&remotePath=${body}&branchName=${header.branch}")
                            .to("direct:mirroring_github")
                        .doCatch(IllegalArgumentException.class)
                            .log("Repository ${header.name} clone error (Fallback to pull): ${exception}.")
                            .toD("git:${header.origin_directory}?remoteName=origin&operation=pull&remotePath=${body}&branchName=${header.branch}")
                            .setBody(exchange -> {
                                var pr = exchange.getIn().getBody(PullResult.class);
                                var mr = pr.getMergeResult();
                                    return mr.getMergeStatus() != MergeResult.MergeStatus.ALREADY_UP_TO_DATE;
                            })
                            .choice()
                                .when(simple("${body}"))
                                    .log("Repository ${header.name} need to push")
                                    .to("direct:mirroring_github")
                                .otherwise()
                                    .log("Repository ${header.name} nothing to push")
                            .endChoice()
                        .end()
                .end()
            .end()
            .log("Finishing mirroring")
        ;

        from("direct:mirroring_github")
            .filter(method(this, "repositoryNotExists(${header.name})"))
                .bean(this, "createRepository(${header.name})")
            .end()
            .setHeader("encrypted_repository", simple("./encrypted/${header.name}"))
            .setHeader("remote_url", simple("https://github.com/Y4CXP543/${header.name}.git"))
            .bean(this, "cryptoBlobs(${header.origin_directory}, ${header.encrypted_repository}, ${header.remote_url})")
            .toD("git:${header.encrypted_repository}?force=true&remoteName=origin&operation=push&remotePath=${body}&branchName=${header.branch}")
            .process(exchange -> {
                System.out.println("dad");
            })
            //.bean(this, "deleteFile(${header.encrypted_repository})")
            //.bean(this, "deleteFile(${header.origin_directory}/encrypted.blob)")
        ;
    }

    public String cryptoBlobs(String repositoryDir,
                              String encryptedRepositoryDir,
                              String remoteUrl) throws IOException, InterruptedException {
        var encryptedFilename = "encrypted.blob";
        var encryptedFilePath = Paths.get(repositoryDir, encryptedFilename);
        var encryptedFile = encryptedFilePath.toAbsolutePath().toFile();
        var encryptedRepository = new File(encryptedRepositoryDir);
        encryptedRepository.mkdirs();

        var originRepository = new File(repositoryDir);

        var executeResult = ProcessBuilder.startPipeline(List.of(
                new ProcessBuilder()
                        .directory(originRepository)
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .redirectOutput(ProcessBuilder.Redirect.PIPE)
                        .command("git", "fast-export", "--all"),
                new ProcessBuilder()
                        .directory(originRepository)
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .redirectInput(ProcessBuilder.Redirect.PIPE)
                        .redirectOutput(ProcessBuilder.Redirect.to(encryptedFile))
                        .command("../../git-crypto", "-k", encryptPassword, "-e",
                                "-a", "Karev",
                                "-a", "yacopsae",
                                "-a", "Y4CXP543",
                                "-c", "zlib")));

        log.info("Work on {} (fast-export, git-crypto)", originRepository);

        var last = executeResult.get(1);
<<<<<<< HEAD
        if (last.waitFor() != 0) {
            throw new RuntimeException("   ERR");
=======
        var exitCode = last.waitFor();
        if (exitCode != 0) {
            log.error("git-crypto process failed with exit code: {}, working dir: {}, encrypted file: {}", 
                    exitCode, originRepository.getAbsolutePath(), encryptedFile.getAbsolutePath());
            throw new RuntimeException("git-crypto failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (init)", originRepository);
        var exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .inheritIO()
                .command("git", "init")
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("ERR");
=======
            log.error("git init failed with exit code: {}", exitCode);
            throw new RuntimeException("git init failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (fast-import)", originRepository);
        exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .redirectInput(encryptedFile)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .command("git", "fast-import")
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("   ERR");
=======
            log.error("git fast-import failed with exit code: {}", exitCode);
            throw new RuntimeException("git fast-import failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (restore --staged)", originRepository);
        exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .inheritIO()
                .command("git", "restore", "--staged", ".")
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("   ERR");
=======
            log.error("git restore --staged failed with exit code: {}", exitCode);
            throw new RuntimeException("git restore --staged failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (restore)", originRepository);
        exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .inheritIO()
                .command("git", "restore", ".")
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("   ERR");
=======
            log.error("git restore failed with exit code: {}", exitCode);
            throw new RuntimeException("git restore failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (gc)", originRepository);
        exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .inheritIO()
                .command("git", "gc")
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("   ERR");
=======
            log.error("git gc failed with exit code: {}", exitCode);
            throw new RuntimeException("git gc failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }

        log.info("Work on {} (remote add)", originRepository);
        exitCode = new ProcessBuilder()
                .directory(encryptedRepository)
                .inheritIO()
                .command("git", "remote", "add", "origin", remoteUrl)
                .start()
                .waitFor();
        if (exitCode != 0) {
<<<<<<< HEAD
            throw new RuntimeException("   ERR");
=======
            log.error("git remote add failed with exit code: {}", exitCode);
            throw new RuntimeException("git remote add failed with exit code: " + exitCode);
>>>>>>> fa37066 (Fix ERROR logging in github-mirroring cryptoBlobs)
        }
        return encryptedRepositoryDir;
    }

    public void createRepository(String name) {
        var body = new HashMap<>();
        body.put("name", name);
        body.put("description", "Encrypted private repository");
        body.put("private", false);
        try  {
            var client = HttpClient.newBuilder()
                    .build();

            var json = objectMapper.writeValueAsString(body);
            var request = HttpRequest.newBuilder()
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .header("Accept", "application/vnd.github+json")
                    .header("Authorization", "Bearer " + githubToken)
                    .uri(URI.create("https://api.github.com/user/repos"))
                    .build();

            var response = client.send(request,
                    HttpResponse.BodyHandlers.ofString()
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to create repository " + name, e);
        }
    }

    public boolean repositoryNotExists(String name) {
        return !repositories.contains(name);
    }

    public void deleteFile(String path) {
        var file = new File(path);
        if (!file.exists()) {
            throw new RuntimeException("File " + file + " does not exist");
        }

        try {
            new ProcessBuilder()
                    .command("rm", "-rf", file.getAbsolutePath())
                    .start()
                    .waitFor();
        } catch (Exception e) {
            log.error("Exception when deleting file {}", file);
        }
    }
}
