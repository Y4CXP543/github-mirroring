package yacopsae.mirroring;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class MirroringRouteBuilderTest {

    @Autowired
    private MirroringRouteBuilder mirroringRouteBuilder;

    @Test
    void testRepositoryNotExists() {
        assertTrue(mirroringRouteBuilder.repositoryNotExists("nonexistent"));
    }

    @Test
    void testIsExcludedRepo() {
        assertFalse(mirroringRouteBuilder.isExcludedRepo("test-repo"));
    }
}
