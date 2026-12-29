package io.lxmf;

import io.lxmf.rns.RNS;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/** Writes files so that a crash leaves either the old or the new content, but never a part of it. */
final class AtomicFile {

    private static final String TEMP_PREFIX = ".lxmf-tmp-";

    private AtomicFile() { }

    /**
     * Replace a file.
     *
     * @param durable whether to wait until the content has reached the disk
     */
    static void write(Path file, byte[] content, boolean durable) throws IOException {
        // Created by name rather than createTempFile(), which would restrict access to the owner
        Path temp = file.resolveSibling(TEMP_PREFIX + RNS.hexrep(RNS.randomBytes(8), false));
        try {
            try (FileChannel channel = FileChannel.open(temp,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) channel.write(buffer);
                if (durable) channel.force(true);
            }
            try {
                Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    /** Remove temporary files that an interrupted write has left in a directory. */
    static void removeLeftovers(Path directory) {
        if (!Files.isDirectory(directory)) return;
        try (DirectoryStream<Path> leftovers = Files.newDirectoryStream(directory, TEMP_PREFIX + "*")) {
            for (Path p : leftovers) Files.deleteIfExists(p);
        } catch (IOException e) {
            RNS.log("Could not clean temporary files in " + directory + ": " + e.getMessage(), RNS.LOG_WARNING);
        }
    }

    /** Keep an unreadable file under another name, so that the next write doesn't replace it. */
    static void setAside(Path file) {
        Path target = file.resolveSibling(file.getFileName() + ".corrupt");
        try {
            Files.move(file, target, StandardCopyOption.REPLACE_EXISTING);
            RNS.log("Kept the unreadable file as " + target, RNS.LOG_WARNING);
        } catch (IOException e) {
            RNS.log("Could not keep the unreadable file " + file + ": " + e.getMessage(), RNS.LOG_ERROR);
        }
    }
}
