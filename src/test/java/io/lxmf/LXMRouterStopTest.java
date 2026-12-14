package io.lxmf;

import io.lxmf.support.StubIdentity;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Lifecycle of {@link LXMRouter#stop()}: an embedding host (for example an Android
 * service) must be able to stop the router without ending its process and without a
 * JVM shutdown hook.
 */
@DisplayName("LXMRouter.stop()")
class LXMRouterStopTest {

    @BeforeAll
    static void installProvider() {
        TestProvider.install();
    }

    @TempDir
    Path storage;

    @Test
    @DisplayName("stops the job loop and is idempotent")
    void stopEndsTheJobLoopAndIsIdempotent() throws Exception {
        LXMRouter router = new LXMRouter(new StubIdentity(), storage.toString(),
                new LXMRouter.Builder().installShutdownHook(false));

        Thread loop = (Thread) field(router, "jobLoopThread");
        assertNotNull(loop, "the router starts its job loop");
        assertTrue(loop.isAlive());

        router.stop();
        router.stop(); // second call must not throw or resave

        loop.join(5_000L);
        assertFalse(loop.isAlive(), "the job loop must stop");
        assertNull(field(router, "jobLoopThread"));
    }

    @Test
    @DisplayName("installs the JVM shutdown hook only when asked to")
    void shutdownHookIsOptional() throws Exception {
        LXMRouter withHook = new LXMRouter(new StubIdentity(), storage.resolve("hooked").toString());
        assertNotNull(field(withHook, "shutdownHook"), "the default keeps the JVM hook");

        LXMRouter withoutHook = new LXMRouter(new StubIdentity(), storage.resolve("free").toString(),
                new LXMRouter.Builder().installShutdownHook(false));
        assertNull(field(withoutHook, "shutdownHook"), "hosts opt out of the JVM hook");

        withoutHook.stop();
        withHook.stop();
    }

    @Test
    @DisplayName("releases its JVM shutdown hook on stop")
    void stopRemovesTheShutdownHookItInstalled() throws Exception {
        LXMRouter router = new LXMRouter(new StubIdentity(), storage.resolve("removed").toString());
        Thread hook = (Thread) field(router, "shutdownHook");
        assertNotNull(hook);

        router.stop();
        assertNull(field(router, "shutdownHook"));

        // Removing a hook that is still registered throws IllegalArgumentException, so a
        // successful re-registration proves stop() really released it.
        Runtime.getRuntime().addShutdownHook(hook);
        Runtime.getRuntime().removeShutdownHook(hook);
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = LXMRouter.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
