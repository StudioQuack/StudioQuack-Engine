package com.studioquack.sqs.secrets;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryFlag;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.nio.file.attribute.UserPrincipalLookupService;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Atomic, owner-restricted file custody helpers for secret, key, token, and state files.
 *
 * <p>Guarantees that temporary staging files are created with {@code 0600} (POSIX) or an
 * owner/SYSTEM ACL (Windows) before any sensitive bytes touch disk, refuses symlink targets,
 * fsyncs file data, and replaces the target atomically.
 */
public final class OwnerOnlyFiles {

    private static final boolean POSIX = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");

    private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> FILE_PERMS = PosixFilePermissions.fromString("rw-------");
    private static final Set<PosixFilePermission> EXEC_PERMS = PosixFilePermissions.fromString("rwx------");

    private OwnerOnlyFiles() {
    }

    /**
     * Ensures {@code dir} exists, is not a symbolic link, and carries {@code 0700} (POSIX) or
     * owner/SYSTEM/Administrators ACLs (Windows).
     */
    public static Path ensureOwnerOnlyDir(Path dir) throws IOException {
        if (dir == null) {
            throw new IllegalArgumentException("dir must not be null");
        }
        if (Files.exists(dir, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(dir)) {
            throw new IOException("Refusing symbolic link directory: " + dir);
        }
        if (POSIX) {
            FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(DIR_PERMS);
            Files.createDirectories(dir, attr);
            Files.setPosixFilePermissions(dir, DIR_PERMS);
        } else {
            Files.createDirectories(dir);
            applyWindowsOwnerAcl(dir, true);
        }
        return dir;
    }

    /**
     * Applies {@code 0600} (POSIX) or owner/SYSTEM/Administrators ACL (Windows) to an existing non-symlink file.
     */
    public static void restrictFileToOwner(Path file) throws IOException {
        if (file == null) {
            return;
        }
        if (Files.exists(file, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(file)) {
            throw new IOException("Refusing symbolic link file: " + file);
        }
        if (POSIX) {
            Files.setPosixFilePermissions(file, FILE_PERMS);
        } else {
            applyWindowsOwnerAcl(file, false);
        }
    }

    /**
     * Creates an empty temporary file in {@code dir} with {@code 0600} (or {@code 0700} when {@code executable})
     * permissions atomically before returning its {@link Path}.
     */
    public static Path createOwnerOnlyTempFile(Path dir, String prefix, String suffix, boolean executable)
            throws IOException {
        ensureOwnerOnlyDir(dir);
        if (POSIX) {
            FileAttribute<Set<PosixFilePermission>> attr =
                    PosixFilePermissions.asFileAttribute(executable ? EXEC_PERMS : FILE_PERMS);
            return Files.createTempFile(dir, prefix, suffix, attr);
        }
        Path tmp = Files.createTempFile(dir, prefix, suffix);
        try {
            applyWindowsOwnerAcl(tmp, false);
            return tmp;
        } catch (IOException | RuntimeException ex) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
            }
            throw ex;
        }
    }

    /**
     * Writes {@code bytes} atomically to {@code target} via a sibling {@code 0600} temporary file,
     * fsyncing contents before atomic replacement.
     */
    public static void writeAtomic(Path target, byte[] bytes) throws IOException {
        if (target == null) {
            throw new IllegalArgumentException("target must not be null");
        }
        if (bytes == null) {
            throw new IllegalArgumentException("bytes must not be null");
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(target)) {
            throw new IOException("Refusing to overwrite symbolic link: " + target);
        }
        Path parent = target.toAbsolutePath().getParent();
        if (parent == null) {
            throw new IOException("Target has no parent directory: " + target);
        }
        ensureOwnerOnlyDir(parent);
        String prefix = sanitizePrefix(target.getFileName().toString());
        Path tmp = createOwnerOnlyTempFile(parent, prefix, ".tmp", false);
        boolean moved = false;
        try {
            try (FileChannel ch = FileChannel.open(
                    tmp,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    LinkOption.NOFOLLOW_LINKS)) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException ignored) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;
            restrictFileToOwner(target);
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                }
            }
        }
    }

    private static String sanitizePrefix(String fileName) {
        String base = fileName == null || fileName.isBlank() ? "sq-secret" : fileName;
        if (base.length() < 3) {
            base = base + "___";
        }
        return base + ".";
    }

    private static void applyWindowsOwnerAcl(Path path, boolean directory) throws IOException {
        AclFileAttributeView view = Files.getFileAttributeView(path, AclFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (view == null) {
            return;
        }
        UserPrincipal owner = view.getOwner();
        UserPrincipalLookupService lookup = path.getFileSystem().getUserPrincipalLookupService();
        List<AclEntry> entries = new ArrayList<>(4);
        if (owner != null) {
            entries.add(buildAclEntry(owner, directory));
        }
        // Grant the current process account explicitly when elevation assigns Administrators as file owner.
        String currentUser = System.getProperty("user.name");
        if (currentUser != null && !currentUser.isBlank()) {
            addWellKnownPrincipal(lookup, currentUser.trim(), directory, entries);
        }
        addWellKnownPrincipal(lookup, "NT AUTHORITY\\SYSTEM", directory, entries);
        addWellKnownPrincipal(lookup, "BUILTIN\\Administrators", directory, entries);
        if (!entries.isEmpty()) {
            view.setAcl(entries);
        }
    }

    private static void addWellKnownPrincipal(UserPrincipalLookupService lookup,
                                              String name,
                                              boolean directory,
                                              List<AclEntry> out) {
        try {
            UserPrincipal principal = lookup.lookupPrincipalByName(name);
            for (AclEntry existing : out) {
                if (principal.equals(existing.principal())) {
                    return;
                }
            }
            out.add(buildAclEntry(principal, directory));
        } catch (IOException ignored) {
            // Non-English or non-Windows environment where well-known SID lookup by name is absent; owner entry still applies.
        }
    }

    private static AclEntry buildAclEntry(UserPrincipal principal, boolean directory) {
        AclEntry.Builder b = AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(principal)
                .setPermissions(EnumSet.allOf(AclEntryPermission.class));
        if (directory) {
            b.setFlags(AclEntryFlag.DIRECTORY_INHERIT, AclEntryFlag.FILE_INHERIT);
        }
        return b.build();
    }
}
