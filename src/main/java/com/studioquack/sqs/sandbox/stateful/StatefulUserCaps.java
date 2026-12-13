package com.studioquack.sqs.sandbox.stateful;

import com.studioquack.sqs.sandbox.oci.SandboxHostBudget;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Caps for a newly created user stateful instance. A zero setting derives that dimension from the
 * host. An instance that already exists does not read these values.
 */
@Component
public class StatefulUserCaps {

    private final int cpus;
    private final int ramMb;
    private final int diskMb;
    private final int sandboxMaxRamMb;

    public StatefulUserCaps(
            @Value("${sqs.sandbox.stateful-default-cpus:0}") int cpus,
            @Value("${sqs.sandbox.stateful-default-ram-mb:0}") int ramMb,
            @Value("${sqs.sandbox.stateful-default-disk-mb:0}") int diskMb,
            @Value("${sqs.sandbox.max-ram-mb:0}") int sandboxMaxRamMb) {
        this.cpus = cpus;
        this.ramMb = ramMb;
        this.diskMb = diskMb;
        this.sandboxMaxRamMb = sandboxMaxRamMb;
    }

    /** Host-sized caps. Disk is the overlay writable layer; the named volume is separate. */
    public StatefulCaps forNewInstance() {
        int cpu = cpus > 0
                ? Math.min(64, cpus)
                : Math.min(64, Math.max(1, Runtime.getRuntime().availableProcessors()));
        int ram = ramMb > 0
                ? Math.min(262_144, ramMb)
                : SandboxHostBudget.maxRamMb(sandboxMaxRamMb);
        int disk = diskMb > 0 ? Math.min(524_288, diskMb) : hostDiskMb();
        return new StatefulCaps(cpu, Math.max(1, ram), Math.max(0, disk), null);
    }

    /** Half of the usable space on the data directory's filesystem, floored and capped. */
    static int hostDiskMb() {
        try {
            long usable = Files.getFileStore(Path.of(System.getProperty("user.dir", "."))).getUsableSpace();
            long mb = usable / (1024L * 1024L);
            long half = mb / 2L;
            if (half < 1024L) {
                half = 1024L;
            }
            if (half > 102_400L) {
                half = 102_400L;
            }
            return (int) half;
        } catch (Exception ex) {
            return 10_240;
        }
    }
}
